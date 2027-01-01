import { Database } from 'bun:sqlite';
import { describe, expect, it } from 'bun:test';
import { existsSync, mkdtempSync, readFileSync, rmSync, statSync } from 'node:fs';
import { tmpdir, uptime } from 'node:os';
import { join } from 'node:path';
import { Cause, Clock, Effect, Layer, Logger, Option, Redacted } from 'effect';
import { TestClock } from 'effect/testing';
import { LictorConfig, stateDirOf } from '../src/config.ts';
import type { Grant } from '../src/github/grant.ts';
import { processAlive } from '../src/process-liveness.ts';
import { probe } from '../src/queue/waits.ts';
import {
  type CollectedArtifact,
  claimOwnerRow,
  QueueFull,
  WorkQueue,
} from '../src/queue/work-queue.ts';
import type { WorkItem } from '../src/work-item.ts';

/**
 * The message of the error a `QueueError` wrapped. `QueueError` carries no
 * message of its own, so neither `String(exit)` nor `describeCause` reaches
 * what actually went wrong.
 */
const wrappedMessage = (cause: Cause.Cause<unknown>): string => {
  const failure = Cause.findErrorOption(cause);
  if (Option.isNone(failure)) return '';
  const inner = (failure.value as { readonly cause?: unknown }).cause;
  return inner instanceof Error ? inner.message : String(inner ?? '');
};

const config = (databasePath: string) =>
  LictorConfig.of({
    githubToken: Redacted.make('test-token'),
    expectedLogin: 'adiutriel',
    trustedSenders: ['edloidas'],
    autoAcceptInviters: [],
    databasePath,
    stateDir: stateDirOf(databasePath),
    policyPath: 'policy.toml',
    controlSocketPath: '/tmp/lictor.sock',
    deliveryMaxBytes: 1024,
    executor: 'disabled',
    codexModel: 'gpt-5.6-luna',
    codexHome: '',
    agentWorkdir: '.',
    executorTimeoutMs: 1000,
    executorOutputBytes: 1024,
    executorResultBytes: 1024,
    gitTimeoutMs: 180_000,
    workerPollMs: 10,
    workerMaxAttempts: 3,
    workerRetryBaseMs: 100,
    notificationPollMs: 60_000,
  });

const queueLayer = (databasePath = ':memory:') =>
  WorkQueue.layer.pipe(Layer.provide(Layer.succeed(LictorConfig, config(databasePath))));

const run = <A, E>(effect: Effect.Effect<A, E, WorkQueue>) =>
  Effect.runPromise(Effect.scoped(Effect.provide(effect, queueLayer())));

const work = (deliveryId: string): WorkItem => ({
  deliveryId,
  interactionId: `interaction-${deliveryId}`,
  repository: 'edloidas/lictor',
  sender: 'edloidas',
  targets: ['adiutriel'],
  reasons: ['assigned'],
  subject: {
    kind: 'issue',
    number: 17,
    title: 'Queue this',
    url: 'https://github.com/edloidas/lictor/issues/17',
  },
});

/**
 * Posts whatever message is waiting, which for a parked job is its question.
 * A question still in the outbox is not on the thread, and `pendingQuestion`
 * deliberately refuses to match one — so a test that parks and then expects a
 * reply to answer has to put the question on the thread first.
 */
describe('WorkQueue trigger record', () => {
  it('round-trips the accepted request through the payload', async () => {
    const trigger = {
      source: { kind: 'issue_comment', id: 200 },
      url: 'https://github.com/edloidas/lictor/issues/17#issuecomment-200',
      text: 'ship the parser fix',
      clipped: false,
      poster: 'edloidas',
      editor: 'friend',
      revision: '2026-08-21T11:00:00Z',
      observedAt: 1_700_000_000_000,
    } as const;

    const claimed = await run(
      Effect.gen(function* () {
        const queue = yield* WorkQueue;
        yield* queue.enqueue({ ...work('with-trigger'), trigger });
        return yield* queue.claim;
      }),
    );

    expect(claimed?.work.trigger).toEqual(trigger);
  });

  // ! The reason the field is optional. A job queued before it existed must
  // ! still claim; a required field would dead-letter the whole backlog as
  // ! invalid payloads the first time this build ran.
  it('claims a job queued before the record existed', async () => {
    const claimed = await run(
      Effect.gen(function* () {
        const queue = yield* WorkQueue;
        yield* queue.enqueue(work('no-trigger'));
        return yield* queue.claim;
      }),
    );

    expect(claimed?.work.trigger).toBeUndefined();
    expect(claimed?.status).toBe('running');
  });
});

describe('WorkQueue', () => {
  it('persists a delivery once and claims it exactly once', async () => {
    const result = await run(
      Effect.gen(function* () {
        const queue = yield* WorkQueue;
        const delivery = {
          id: 'delivery-1',
          event: 'notification',
          body: '{"action":"opened"}',
          source: 'notification',
        } as const;
        const first = yield* queue.receiveDelivery(delivery);
        const duplicate = yield* queue.receiveDelivery(delivery);
        const claimed = yield* queue.claimDelivery;
        const empty = yield* queue.claimDelivery;
        return { first, duplicate, claimed, empty };
      }),
    );

    expect(result.first.inserted).toBe(true);
    expect(result.duplicate.inserted).toBe(false);
    expect(result.claimed).toMatchObject({
      id: 'delivery-1',
      source: 'notification',
      status: 'processing',
      attempts: 1,
    });
    expect(result.empty).toBeUndefined();
  });

  it('records completed and failed delivery processing', async () => {
    const result = await run(
      Effect.gen(function* () {
        const queue = yield* WorkQueue;
        yield* queue.receiveDelivery({
          id: 'completed',
          event: 'notification',
          body: '{}',
          source: 'notification',
        });
        yield* queue.claimDelivery;
        yield* queue.finishDelivery('completed', 1, 'completed');
        yield* queue.receiveDelivery({
          id: 'failed',
          event: 'notification',
          body: '{}',
          source: 'notification',
        });
        yield* queue.claimDelivery;
        yield* queue.finishDelivery('failed', 1, 'failed', 'invalid payload');
        return {
          completed: yield* queue.deliveryStatus('completed'),
          failed: yield* queue.deliveryStatus('failed'),
        };
      }),
    );

    expect(result).toEqual({ completed: 'completed', failed: 'failed' });
  });

  it('makes a failed delivery pending when GitHub redelivers it', async () => {
    const result = await run(
      Effect.gen(function* () {
        const queue = yield* WorkQueue;
        const delivery = {
          id: 'redelivery',
          event: 'notification',
          body: '{"version":1}',
          source: 'notification',
        } as const;
        yield* queue.receiveDelivery(delivery);
        yield* queue.claimDelivery;
        yield* queue.finishDelivery(delivery.id, 1, 'failed', 'old decoder');
        const received = yield* queue.receiveDelivery({ ...delivery, body: '{"version":2}' });
        return { received, claimed: yield* queue.claimDelivery };
      }),
    );
    expect(result.received.inserted).toBe(true);
    expect(result.claimed).toMatchObject({ id: 'redelivery', body: '{"version":2}' });
  });

  it('enqueues a delivery once and returns its existing job for duplicates', async () => {
    const result = await run(
      Effect.gen(function* () {
        const queue = yield* WorkQueue;
        const first = yield* queue.enqueue(work('delivery-1'));
        const duplicate = yield* queue.enqueue(work('delivery-1'));
        return { first, duplicate, counts: yield* queue.counts };
      }),
    );

    expect(result.first).toEqual({ jobId: 1, inserted: true, fromThisDelivery: true });
    // The same delivery retried after its insert committed: the job's origin.
    expect(result.duplicate).toEqual({ jobId: 1, inserted: false, fromThisDelivery: true });
    expect(result.counts.pending).toBe(1);
  });

  it('deduplicates the same interaction across different delivery ids', async () => {
    const result = await run(
      Effect.gen(function* () {
        const queue = yield* WorkQueue;
        const first = work('delivery-1');
        const redelivery = { ...work('delivery-2'), interactionId: first.interactionId };
        yield* queue.enqueue(first);
        return yield* queue.enqueue(redelivery);
      }),
    );

    expect(result).toEqual({ jobId: 1, inserted: false, fromThisDelivery: false });
  });

  it('claims pending jobs in insertion order exactly once', async () => {
    const result = await run(
      Effect.gen(function* () {
        const queue = yield* WorkQueue;
        yield* queue.enqueue(work('delivery-1'));
        yield* queue.enqueue(work('delivery-2'));
        const first = yield* queue.claim;
        const second = yield* queue.claim;
        const empty = yield* queue.claim;
        return { first, second, empty };
      }),
    );

    expect(result.first?.work.deliveryId).toBe('delivery-1');
    expect(result.first?.attempts).toBe(1);
    expect(result.second?.work.deliveryId).toBe('delivery-2');
    expect(result.empty).toBeUndefined();
  });

  it('keeps approval-required jobs pending and unclaimable', async () => {
    const result = await run(
      Effect.gen(function* () {
        const queue = yield* WorkQueue;
        yield* queue.enqueue({ ...work('approval'), approvalRequired: true });
        return { claimed: yield* queue.claim, counts: yield* queue.counts };
      }),
    );
    expect(result.claimed).toBeUndefined();
    expect(result.counts.pending).toBe(1);
  });

  it('never claims an approval-required job on age alone', async () => {
    // The claim used to admit one past `maxJobAgeMs` so it could be aged out.
    // It reached the worker's policy gate instead, which failed it into a
    // status `approve` refuses — so expiry destroyed the approval it was
    // waiting for. Expiry is `maintenance`'s job now.
    const result = await run(
      Effect.gen(function* () {
        const queue = yield* WorkQueue;
        yield* queue.enqueue({ ...work('aged'), approvalRequired: true }, 10_000, 1);
        yield* TestClock.adjust('1 hour');
        return { claimed: yield* queue.claim, counts: yield* queue.counts };
      }).pipe(Effect.provide(TestClock.layer())),
    );
    expect(result.claimed).toBeUndefined();
    expect(result.counts.pending).toBe(1);
    expect(result.counts.failed).toBe(0);
  });

  it('sweeps only thread windows that ended before the supplied maintenance time', async () => {
    const result = await run(
      Effect.gen(function* () {
        const queue = yield* WorkQueue;
        const now = yield* Clock.currentTimeMillis;
        for (const number of [17, 18]) {
          yield* queue.markLive({
            repository: 'edloidas/lictor',
            subjectKind: 'issue',
            subjectNumber: number,
            expiresAt: now + number,
          });
        }
        // Keep the reader before both deadlines so only deletion can make a thread disappear.
        yield* queue.maintenance(0, 0, now + 18);
        return [
          yield* queue.livenessFor('edloidas/lictor', 'issue', 17),
          yield* queue.livenessFor('edloidas/lictor', 'issue', 18),
        ];
      }).pipe(Effect.provide(TestClock.layer())),
    );
    expect(result).toEqual([false, true]);
  });

  it('expires an unapproved job to its own outcome without spending an attempt', async () => {
    const result = await run(
      Effect.gen(function* () {
        const queue = yield* WorkQueue;
        const { jobId } = yield* queue.enqueue(
          { ...work('expiring'), approvalRequired: true },
          10_000,
          1,
        );
        yield* TestClock.adjust('1 hour');
        const now = yield* Clock.currentTimeMillis;
        const swept = yield* queue.maintenance(0, 0, now);
        return { swept, job: yield* queue.job(jobId) };
      }).pipe(Effect.provide(TestClock.layer())),
    );
    expect(result.swept.expired).toBe(1);
    expect(result.job?.status).toBe('failed');
    expect(result.job?.outcome).toBe('expired');
    expect(result.job?.attempts).toBe(0);
  });

  it('leaves a held job alone until its deadline actually passes', async () => {
    const result = await run(
      Effect.gen(function* () {
        const queue = yield* WorkQueue;
        const { jobId } = yield* queue.enqueue(
          { ...work('still-waiting'), approvalRequired: true },
          10_000,
          60 * 60 * 1000,
        );
        yield* TestClock.adjust('30 minutes');
        const now = yield* Clock.currentTimeMillis;
        const swept = yield* queue.maintenance(0, 0, now);
        return { swept, job: yield* queue.job(jobId) };
      }).pipe(Effect.provide(TestClock.layer())),
    );
    expect(result.swept.expired).toBe(0);
    expect(result.job?.status).toBe('pending');
    expect(result.job?.outcome).toBeUndefined();
  });

  it('lets an approval land after the runnable age limit has passed', async () => {
    // The regression this pins: approving a long-held job used to hand the
    // worker a row whose age already exceeded the limit, so the policy gate
    // refused it on the next claim. `ready_at` restarts at the approval.
    const result = await run(
      Effect.gen(function* () {
        const queue = yield* WorkQueue;
        const { jobId } = yield* queue.enqueue(
          { ...work('late-approval'), approvalRequired: true },
          10_000,
          // Deliberately shorter than the wait below, so the hold deadline is
          // already behind us when the approval lands and only clearing it
          // keeps the sweep off the row.
          60 * 60 * 1000,
        );
        yield* TestClock.adjust('48 hours');
        const approved = yield* queue.approve(jobId);
        const now = yield* Clock.currentTimeMillis;
        // An approved job is still `pending` until something claims it, so the
        // sweep runs over it. Approving has to clear the hold or this expires
        // the very approval it was waiting for.
        const swept = yield* queue.maintenance(0, 0, now);
        const claimed = yield* queue.claim;
        return { approved, claimed, now, swept };
      }).pipe(Effect.provide(TestClock.layer())),
    );
    expect(result.approved).toBe(true);
    expect(result.swept.expired).toBe(0);
    expect(result.claimed?.id).toBe(1);
    // The gate reads this, and 48 hours of waiting must not count against it.
    expect(result.claimed?.readyAt).toBe(result.now);
    expect(result.claimed?.createdAt).toBeLessThan(result.claimed?.readyAt ?? 0);
  });

  it('returns a retried approval job to a state approval and expiry can still reach', async () => {
    // Removing the age arm from the claim took away the escape hatch this row
    // used to have: left at `retry` it is unclaimable (approval-required),
    // unapprovable (`approve` wants `pending`) and unexpirable, while still
    // counting against the queue depth.
    const result = await run(
      Effect.gen(function* () {
        const queue = yield* WorkQueue;
        const { jobId } = yield* queue.enqueue(
          { ...work('retry-held'), approvalRequired: true },
          10_000,
          60 * 60 * 1000,
        );
        yield* TestClock.adjust('2 hours');
        yield* queue.maintenance(0, 0, yield* Clock.currentTimeMillis);
        const expired = yield* queue.job(jobId);
        const retried = yield* queue.retry(jobId, 60 * 60 * 1000);
        const afterRetry = yield* queue.job(jobId);
        const approved = yield* queue.approve(jobId);
        return { expired: expired?.outcome, retried, afterRetry, approved };
      }).pipe(Effect.provide(TestClock.layer())),
    );
    expect(result.expired).toBe('expired');
    expect(result.retried).toBe(true);
    expect(result.afterRetry?.status).toBe('pending');
    expect(result.afterRetry?.outcome).toBeUndefined();
    // A fresh deadline, or the sweep can never collect it either.
    expect(result.afterRetry?.holdExpiresAt).toBeGreaterThan(0);
    expect(result.approved).toBe(true);
  });

  it('does not re-expire a held job the operator just retried', async () => {
    // The two halves interact: retry may leave no explicit deadline, and the
    // sweep dates a missing one from when the row became ready. Dated from
    // creation instead, an already-expired job is past due the moment it is
    // retried, so the next sweep undoes the operator's action.
    const result = await run(
      Effect.gen(function* () {
        const queue = yield* WorkQueue;
        const { jobId } = yield* queue.enqueue(
          { ...work('retry-then-sweep'), approvalRequired: true },
          10_000,
          60 * 60 * 1000,
        );
        yield* TestClock.adjust('2 hours');
        yield* queue.maintenance(0, 0, yield* Clock.currentTimeMillis, 60 * 60 * 1000);
        // Deliberately the bare form — no window — which is what makes the
        // deadline implicit.
        yield* queue.retry(jobId);
        const swept = yield* queue.maintenance(
          0,
          0,
          yield* Clock.currentTimeMillis,
          60 * 60 * 1000,
        );
        return { swept, job: yield* queue.job(jobId) };
      }).pipe(Effect.provide(TestClock.layer())),
    );
    expect(result.swept.expired).toBe(0);
    expect(result.job?.status).toBe('pending');
    expect(result.job?.outcome).toBeUndefined();
  });

  it('expires a hold that predates the deadline column', async () => {
    const result = await run(
      Effect.gen(function* () {
        const queue = yield* WorkQueue;
        // No expiry window at enqueue is what a pre-upgrade row looks like:
        // approval-required and pending, with no deadline of its own.
        const { jobId } = yield* queue.enqueue({
          ...work('legacy-hold'),
          approvalRequired: true,
        });
        const before = yield* queue.job(jobId);
        yield* TestClock.adjust('2 hours');
        const swept = yield* queue.maintenance(
          0,
          0,
          yield* Clock.currentTimeMillis,
          60 * 60 * 1000,
        );
        return { before: before?.holdExpiresAt, swept, job: yield* queue.job(jobId) };
      }).pipe(Effect.provide(TestClock.layer())),
    );
    expect(result.before).toBeUndefined();
    expect(result.swept.expired).toBe(1);
    expect(result.job?.outcome).toBe('expired');
  });

  it('holds a parked job back from the claim and releases it on an answer', async () => {
    const result = await run(
      Effect.gen(function* () {
        const queue = yield* WorkQueue;
        const { jobId } = yield* queue.enqueue({
          ...work('asked'),
          answerUrl: 'https://github.com/edloidas/lictor/issues/17#issuecomment-9',
          answerRevision: '2026-08-21T10:00:00Z',
        });
        const claimed = yield* queue.claim;
        yield* queue.park({
          jobId,
          attemptNumber: claimed?.attempts ?? 1,
          repository: 'edloidas/lictor',
          subjectNumber: 17,
          question: 'which branch?',
          answerers: ['edloidas'],
          askedAt: Date.now(),
          expiresAt: Date.now() + 3_600_000,
        });
        const whileWaiting = yield* queue.claim;
        const parked = yield* queue.job(jobId);
        const resumed = yield* queue.answerQuestion({
          jobId,
          questionId: parked?.questionId ?? 'none',
          answerUrl: 'https://github.com/edloidas/lictor/issues/17#issuecomment-9',
        });
        return {
          jobId,
          whileWaiting,
          parked,
          resumed,
          answered: yield* queue.job(jobId),
          claimedAfter: yield* queue.claim,
        };
      }),
    );

    expect(result.whileWaiting).toBeUndefined();
    expect(result.parked?.status).toBe('pending');
    expect(result.parked?.questionAnswerers).toEqual(['edloidas']);
    expect(result.resumed).toBe(true);
    expect(result.answered?.questionId).toBeUndefined();
    expect(result.answered?.work.answerUrl).toBe(
      'https://github.com/edloidas/lictor/issues/17#issuecomment-9',
    );
    expect(result.answered?.work.answerRevision).toBeUndefined();
    expect(result.answered?.work.sender).toBe('edloidas');
    expect(result.answered?.work.reasons).toEqual(['assigned']);
    expect(result.claimedAfter?.id).toBe(result.jobId);
  });

  it('cannot start a second run from a redelivered answer', async () => {
    const result = await run(
      Effect.gen(function* () {
        const queue = yield* WorkQueue;
        const { jobId } = yield* queue.enqueue(work('asked-once'));
        const claimed = yield* queue.claim;
        yield* queue.park({
          jobId,
          attemptNumber: claimed?.attempts ?? 1,
          repository: 'edloidas/lictor',
          subjectNumber: 17,
          question: 'which branch?',
          answerers: ['edloidas'],
          askedAt: Date.now(),
          expiresAt: Date.now() + 3_600_000,
        });
        const questionId = (yield* queue.job(jobId))?.questionId ?? 'none';
        const answer = {
          jobId,
          questionId,
          answerUrl: 'https://github.com/edloidas/lictor/issues/17#issuecomment-9',
        };
        const first = yield* queue.answerQuestion(answer);
        const before = yield* queue.counts;
        const again = yield* queue.answerQuestion(answer);
        const afterRedelivery = yield* queue.counts;
        const resumed = yield* queue.claim;
        // The resumed run finishes. Claiming past that is the assertion that
        // matters: only an answer that took a second time could make the row
        // runnable again, and `claim` against a `running` row proves nothing.
        yield* queue.complete(jobId, resumed?.attempts ?? 2, '{}');
        return {
          first,
          again,
          before,
          afterRedelivery,
          finished: yield* queue.counts,
          second: yield* queue.claim,
        };
      }),
    );

    expect(result.first).toBe(true);
    expect(result.again).toBe(false);
    // The redelivery moved nothing at all — no new row, no state change.
    expect(result.afterRedelivery).toEqual(result.before);
    expect(result.finished.completed).toBe(1);
    expect(result.second).toBeUndefined();
  });

  it('expires an unanswered question as its own hold, not as an approval', async () => {
    const result = await run(
      Effect.gen(function* () {
        const queue = yield* WorkQueue;
        const { jobId } = yield* queue.enqueue(work('unanswered'));
        const claimed = yield* queue.claim;
        yield* queue.park({
          jobId,
          attemptNumber: claimed?.attempts ?? 1,
          repository: 'edloidas/lictor',
          subjectNumber: 17,
          question: 'which branch?',
          answerers: ['edloidas'],
          askedAt: Date.now(),
          expiresAt: (yield* Clock.currentTimeMillis) + 60 * 60 * 1000,
        });
        const held = yield* queue.enqueue(
          { ...work('unapproved'), approvalRequired: true },
          10_000,
          60 * 60 * 1000,
        );
        yield* TestClock.adjust('2 hours');
        const parked = yield* queue.job(jobId);
        const lateAnswer = yield* queue.answerQuestion({
          jobId,
          questionId: parked?.questionId ?? 'none',
          answerUrl: 'https://github.com/edloidas/lictor/issues/17#issuecomment-99',
        });
        const swept = yield* queue.maintenance(
          0,
          0,
          yield* Clock.currentTimeMillis,
          60 * 60 * 1000,
        );
        return {
          lateAnswer,
          swept,
          question: yield* queue.job(jobId),
          approval: yield* queue.job(held.jobId),
          messages: yield* queue.outboxFor(jobId),
        };
      }).pipe(Effect.provide(TestClock.layer())),
    );

    expect(result.lateAnswer).toBe(false);
    expect(result.swept.expired).toBe(2);
    // Its own outcome, not the approval one, because the thread renders it: an
    // `expired` here would tell the person who was asked that the daemon had
    // been waiting on an approver.
    expect(result.question?.outcome).toBe('unanswered');
    expect(result.approval?.outcome).toBe('expired');
    expect(result.question?.questionId).toBeUndefined();
    // Which sweep took which row: both park at `pending` and both read
    // `hold_expires_at`, so the reason is the only thing that tells them apart.
    expect(result.question?.lastError).toBe('answer expired');
    expect(result.approval?.lastError).toBe('approval expired');
    // The park owed the thread nothing; only its expiry does.
    expect(result.messages.map((message) => message.outcome)).toEqual(['unanswered']);
  });

  it('reports the question a subject is waiting on, and nothing once it is answered', async () => {
    const result = await run(
      Effect.gen(function* () {
        const queue = yield* WorkQueue;
        // Stored with the case GitHub sent, and looked up both ways below: a
        // fixture that is lowercase on both sides proves neither fold.
        const { jobId } = yield* queue.enqueue({
          ...work('waiting'),
          repository: 'EDLOIDAS/Lictor',
        });
        const claimed = yield* queue.claim;
        const before = yield* queue.pendingQuestion('edloidas/lictor', 'issue', 17);
        const askedAt = Date.now();
        yield* queue.park({
          jobId,
          attemptNumber: claimed?.attempts ?? 1,
          repository: 'EDLOIDAS/Lictor',
          subjectNumber: 17,
          question: 'which branch?',
          answerers: ['edloidas', 'adiutriel'],
          askedAt,
          expiresAt: Date.now() + 3_600_000,
        });
        const byLowercase = yield* queue.pendingQuestion('edloidas/lictor', 'issue', 17);
        const byStoredCase = yield* queue.pendingQuestion('EDLOIDAS/Lictor', 'issue', 17);
        const elsewhere = yield* queue.pendingQuestion('edloidas/lictor', 'issue', 18);
        const otherKind = yield* queue.pendingQuestion('edloidas/lictor', 'pull_request', 17);
        yield* queue.answerQuestion({
          jobId,
          questionId: byLowercase?.questionId ?? 'none',
          answerUrl: 'https://github.com/edloidas/lictor/issues/17#issuecomment-9',
        });
        return {
          jobId,
          askedAt,
          before,
          byLowercase,
          byStoredCase,
          elsewhere,
          otherKind,
          message: (yield* queue.outboxFor(jobId))[0],
          after: yield* queue.pendingQuestion('edloidas/lictor', 'issue', 17),
        };
      }),
    );

    expect(result.before).toBeUndefined();
    expect(result.byLowercase?.jobId).toBe(result.jobId);
    expect(result.byStoredCase?.jobId).toBe(result.jobId);
    expect(result.byLowercase?.answerers).toEqual(['edloidas', 'adiutriel']);
    // The floor a reply has to beat, taken from the caller's `askedAt` — the
    // agent's own comment — and not from this write.
    expect(result.byLowercase?.askedAt).toBe(result.askedAt);
    // A parked question owes the thread nothing: the agent published it.
    expect(result.message).toBeUndefined();
    expect(result.elsewhere).toBeUndefined();
    expect(result.otherKind).toBeUndefined();
    expect(result.after).toBeUndefined();
  });

  it('refuses to park a second question on a subject, and writes nothing for it', async () => {
    const parkOn = (item: WorkItem) =>
      Effect.gen(function* () {
        const queue = yield* WorkQueue;
        const { jobId } = yield* queue.enqueue(item);
        const claimed = yield* queue.claim;
        const questionId = yield* queue.park({
          jobId,
          attemptNumber: claimed?.attempts ?? 1,
          repository: item.repository,
          subjectNumber: item.subject.number,
          question: 'which branch?',
          answerers: ['edloidas'],
          askedAt: Date.now(),
          expiresAt: Date.now() + 3_600_000,
        });
        return { jobId, questionId, job: yield* queue.job(jobId) };
      });
    const result = await run(
      Effect.gen(function* () {
        const queue = yield* WorkQueue;
        const first = yield* parkOn(work('first'));
        // Case folded like every other subject match: GitHub hands back either.
        const second = yield* parkOn({
          ...work('second'),
          repository: 'EDLOIDAS/Lictor',
        });
        const otherNumber = yield* parkOn({
          ...work('other-number'),
          subject: { ...work('x').subject, number: 18 },
        });
        const otherKind = yield* parkOn({
          ...work('other-kind'),
          subject: { ...work('x').subject, kind: 'pull_request' },
        });
        const otherRepo = yield* parkOn({ ...work('other-repo'), repository: 'edloidas/other' });
        return {
          first,
          second,
          otherNumber,
          otherKind,
          otherRepo,
          waiting: yield* queue.pendingQuestion('edloidas/lictor', 'issue', 17),
        };
      }),
    );

    expect(result.first.questionId).toBeString();
    expect(result.second.questionId).toBeUndefined();
    // Still the running row the claim left: the caller finishes it.
    expect(result.second.job?.status).toBe('running');
    expect(result.second.job?.questionId).toBeUndefined();
    expect(result.waiting?.jobId).toBe(result.first.jobId);
    expect(result.otherNumber.questionId).toBeString();
    expect(result.otherKind.questionId).toBeString();
    expect(result.otherRepo.questionId).toBeString();
  });

  it('retires an expired question the sweep has not reached rather than park beside it', async () => {
    const result = await run(
      Effect.gen(function* () {
        const queue = yield* WorkQueue;
        const parked = [] as { jobId: number; questionId: string | undefined }[];
        for (const [deliveryId, expiresAt] of [
          ['expired', Date.now() - 5_000],
          ['live', Date.now() + 3_600_000],
        ] as const) {
          const { jobId } = yield* queue.enqueue(work(deliveryId));
          const claimed = yield* queue.claim;
          const questionId = yield* queue.park({
            jobId,
            attemptNumber: claimed?.attempts ?? 1,
            repository: 'edloidas/lictor',
            subjectNumber: 17,
            question: 'which branch?',
            answerers: ['edloidas'],
            askedAt: Date.now(),
            expiresAt,
          });
          parked.push({ jobId, questionId });
        }
        const [expired, live] = parked;
        return {
          live,
          expired: yield* queue.job(expired?.jobId ?? 0),
          expiredMessages: yield* queue.outboxFor(expired?.jobId ?? 0),
          waiting: yield* queue.pendingQuestion('edloidas/lictor', 'issue', 17),
        };
      }),
    );

    expect(result.live?.questionId).toBeString();
    expect(result.waiting?.questionId).toBe(result.live?.questionId as string);
    // Failed as the sweep would have failed it, owing the thread the same reaction.
    expect(result.expired?.status).toBe('failed');
    expect(result.expired?.outcome).toBe('unanswered');
    expect(result.expired?.questionId).toBeUndefined();
    expect(result.expiredMessages.map((message) => message.outcome)).toEqual(['unanswered']);
  });

  it('makes a parked question answerable at once, owing the thread nothing', async () => {
    // `askedAt` is the whole proof the question was shown, so the row is
    // answerable the moment it is written.
    const result = await run(
      Effect.gen(function* () {
        const queue = yield* WorkQueue;
        const { jobId } = yield* queue.enqueue(work('asked-once'));
        const claimed = yield* queue.claim;
        const askedAt = (yield* Clock.currentTimeMillis) - 5_000;
        yield* queue.park({
          jobId,
          attemptNumber: claimed?.attempts ?? 1,
          repository: 'edloidas/lictor',
          subjectNumber: 17,
          question: 'which branch?',
          answerers: ['edloidas'],
          askedAt,
          expiresAt: Date.now() + 3_600_000,
        });
        return {
          askedAt,
          question: yield* queue.pendingQuestion('edloidas/lictor', 'issue', 17),
          messages: yield* queue.outboxFor(jobId),
        };
      }),
    );

    expect(result.question?.askedAt).toBe(result.askedAt);
    expect(result.messages).toEqual([]);
  });

  it('leaves a parked job answerable after a retention sweep shorter than its hold', async () => {
    // `retention.failedDays` can be shorter than the answer window. The question
    // lives on the job row, which is `pending` and so out of the sweep's reach.
    const result = await run(
      Effect.gen(function* () {
        const queue = yield* WorkQueue;
        const { jobId } = yield* queue.enqueue(work('long-wait'));
        const claimed = yield* queue.claim;
        yield* queue.park({
          jobId,
          attemptNumber: claimed?.attempts ?? 1,
          repository: 'edloidas/lictor',
          subjectNumber: 17,
          question: 'which branch?',
          answerers: ['edloidas'],
          askedAt: Date.now(),
          expiresAt: (yield* Clock.currentTimeMillis) + 30 * 24 * 3_600_000,
        });
        yield* TestClock.adjust('2 days');
        const now = yield* Clock.currentTimeMillis;
        // Retention far shorter than the hold the job is still sitting in.
        yield* queue.maintenance(now, now, now, 60 * 60 * 1000);
        return {
          question: yield* queue.pendingQuestion('edloidas/lictor', 'issue', 17),
          job: yield* queue.job(jobId),
        };
      }).pipe(Effect.provide(TestClock.layer())),
    );

    expect(result.job?.status).toBe('pending');
    expect(result.question?.questionId).toBe(result.job?.questionId);
  });

  it('reports an answer already taken so a replayed delivery cannot re-use it', async () => {
    const result = await run(
      Effect.gen(function* () {
        const queue = yield* WorkQueue;
        const { jobId } = yield* queue.enqueue(work('replayed'));
        const claimed = yield* queue.claim;
        yield* queue.park({
          jobId,
          attemptNumber: claimed?.attempts ?? 1,
          repository: 'edloidas/lictor',
          subjectNumber: 17,
          question: 'which branch?',
          answerers: ['edloidas'],
          askedAt: Date.now(),
          expiresAt: Date.now() + 3_600_000,
        });
        const before = yield* queue.answersTaken('edloidas/lictor', 'issue', 17);
        yield* queue.answerQuestion({
          jobId,
          questionId: (yield* queue.job(jobId))?.questionId ?? 'none',
          answerUrl: 'https://github.com/edloidas/lictor/issues/17#issuecomment-9',
        });
        return {
          before,
          after: yield* queue.answersTaken('edloidas/lictor', 'issue', 17),
          elsewhere: yield* queue.answersTaken('edloidas/lictor', 'issue', 18),
          // The question is gone by now, which is exactly why this second
          // record has to exist: a replay would otherwise see an ordinary
          // comment with an identity no job carries.
          question: yield* queue.pendingQuestion('edloidas/lictor', 'issue', 17),
        };
      }),
    );

    expect(result.before).toEqual([]);
    expect(result.after).toEqual(['https://github.com/edloidas/lictor/issues/17#issuecomment-9']);
    expect(result.elsewhere).toEqual([]);
    expect(result.question).toBeUndefined();
  });

  it('lets an unreadable answer policy expire the question rather than kill the row', async () => {
    // `decodeJob` throwing is how a row gets dead-lettered as an undecodable
    // payload, and this column is not part of the payload. Nobody may answer,
    // so the question runs out its clock — the job is not destroyed over it.
    const directory = mkdtempSync(join(tmpdir(), 'lictor-queue-'));
    const path = join(directory, 'queue.sqlite');
    await Effect.runPromise(
      Effect.scoped(
        Effect.gen(function* () {
          const queue = yield* WorkQueue;
          const { jobId } = yield* queue.enqueue(work('garbled-policy'));
          const claimed = yield* queue.claim;
          yield* queue.park({
            jobId,
            attemptNumber: claimed?.attempts ?? 1,
            repository: 'edloidas/lictor',
            subjectNumber: 17,
            question: 'which branch?',
            answerers: ['edloidas'],
            askedAt: Date.now(),
            expiresAt: Date.now() + 3_600_000,
          });
        }).pipe(Effect.provide(queueLayer(path))),
      ),
    );
    const raw = new Database(path);
    raw.query('UPDATE jobs SET question_answerers = ? WHERE id = 1').run('{not json');
    raw.close();

    try {
      const result = await Effect.runPromise(
        Effect.scoped(
          Effect.gen(function* () {
            const queue = yield* WorkQueue;
            return {
              job: yield* queue.job(1),
              question: yield* queue.pendingQuestion('edloidas/lictor', 'issue', 17),
            };
          }).pipe(Effect.provide(queueLayer(path))),
        ),
      );

      expect(result.job?.status).toBe('pending');
      expect(result.job?.questionId).toBeString();
      expect(result.job?.questionAnswerers).toEqual([]);
      // Still found, still waiting — with nobody authorized to answer it.
      expect(result.question?.answerers).toEqual([]);
    } finally {
      rmSync(directory, { recursive: true, force: true });
    }
  });

  it('gives a dead-lettered job the same outcome a migrated one carries', async () => {
    const result = await run(
      Effect.gen(function* () {
        const queue = yield* WorkQueue;
        const { jobId } = yield* queue.enqueue(work('exhausted'));
        for (let attempt = 1; attempt <= 3; attempt += 1) {
          const job = yield* queue.claim;
          yield* queue.fail(jobId, job?.attempts ?? attempt, 'boom', Date.now() - 1, 'failed');
        }
        yield* queue.claim;
        return yield* queue.job(jobId);
      }),
    );
    expect(result?.status).toBe('dead_letter');
    expect(result?.outcome).toBe('failed');
  });

  it('records a distinct outcome for each way a job finishes', async () => {
    const result = await run(
      Effect.gen(function* () {
        const queue = yield* WorkQueue;
        const outcomes: Record<string, unknown> = {};
        for (const [name, outcome] of [
          ['rejected', 'rejected'],
          ['question', 'needs_input'],
          ['broken', 'failed'],
        ] as const) {
          const { jobId } = yield* queue.enqueue(work(name));
          const job = yield* queue.claim;
          yield* queue.fail(jobId, job?.attempts ?? 1, 'summary', undefined, outcome);
          outcomes[name] = yield* queue.job(jobId);
        }
        const { jobId } = yield* queue.enqueue(work('done'));
        const job = yield* queue.claim;
        yield* queue.complete(jobId, job?.attempts ?? 1, '{}');
        outcomes.done = yield* queue.job(jobId);
        return outcomes as Record<string, { status: string; outcome?: string }>;
      }),
    );
    // A refusal is terminal and is not a completion — the defect was that it
    // reached `complete` and read as one.
    expect(result.rejected).toMatchObject({ status: 'failed', outcome: 'rejected' });
    expect(result.question).toMatchObject({ status: 'failed', outcome: 'needs_input' });
    expect(result.broken).toMatchObject({ status: 'failed', outcome: 'failed' });
    expect(result.done).toMatchObject({ status: 'completed', outcome: 'completed' });
  });

  it('leaves a retrying job without an outcome until it finishes', async () => {
    const result = await run(
      Effect.gen(function* () {
        const queue = yield* WorkQueue;
        const { jobId } = yield* queue.enqueue(work('retrying'));
        const job = yield* queue.claim;
        yield* queue.fail(jobId, job?.attempts ?? 1, 'transient', Date.now() + 60_000, 'failed');
        return yield* queue.job(jobId);
      }),
    );
    expect(result?.status).toBe('retry');
    expect(result?.outcome).toBeUndefined();
  });

  it('rejects enqueue when the configured queue depth is exhausted', async () => {
    const result = await run(
      Effect.gen(function* () {
        const queue = yield* WorkQueue;
        yield* queue.enqueue(work('depth-1'), 1);
        return yield* Effect.flip(queue.enqueue(work('depth-2'), 1));
      }),
    );
    expect(result.operation).toBe('enqueue');
    expect(result.cause).toBeInstanceOf(QueueFull);
    expect(result.cause).toMatchObject({ limit: 1 });
  });

  it('counts a claimed job toward queue depth and frees it on completion', async () => {
    const result = await run(
      Effect.gen(function* () {
        const queue = yield* WorkQueue;
        yield* queue.enqueue(work('depth-held'), 1);
        const job = yield* queue.claim;
        const whileRunning = yield* Effect.flip(queue.enqueue(work('depth-next'), 1));
        yield* queue.complete(job?.id ?? -1, job?.attempts ?? -1, 'done');
        const afterCompletion = yield* queue.enqueue(work('depth-next'), 1);
        return { whileRunning, afterCompletion, counts: yield* queue.counts };
      }),
    );

    expect(result.whileRunning.cause).toBeInstanceOf(QueueFull);
    expect(result.afterCompletion.inserted).toBe(true);
    expect(result.counts.completed).toBe(1);
    expect(result.counts.pending).toBe(1);
  });

  // One status per queue: parked together at depth 1 they trip the limit either
  // way, so a merged case would pin neither status.
  it.each(['retry', 'interrupted'] as const)(
    'counts a job parked in %s toward queue depth',
    async (status) => {
      const result = await run(
        Effect.gen(function* () {
          const queue = yield* WorkQueue;
          yield* queue.enqueue(work('depth-parked'), 1);
          const job = yield* queue.claim;
          if (status === 'retry') {
            const now = yield* Clock.currentTimeMillis;
            yield* queue.fail(job?.id ?? -1, job?.attempts ?? -1, 'temporary', now + 60_000);
          } else {
            yield* queue.recoverStale((job?.leaseExpiresAt ?? 0) + 1);
          }
          const rejected = yield* Effect.flip(queue.enqueue(work('depth-next'), 1));
          return { rejected, counts: yield* queue.counts };
        }),
      );

      // pending and running at 0 leave the parked status as the only row the
      // depth count could be reading.
      expect(result.counts).toMatchObject({ [status]: 1, pending: 0, running: 0 });
      expect(result.rejected.operation).toBe('enqueue');
      expect(result.rejected.cause).toBeInstanceOf(QueueFull);
      expect(result.rejected.cause).toMatchObject({ limit: 1 });
    },
  );

  // The counterpart to the two above: `retry` and `interrupted` are work the
  // daemon owes itself and stay counted, but a job waiting on a person is not
  // work the daemon is behind on. Counted, it deferred the sweep its own answer
  // arrives through, and the answer expiry then failed it as `unanswered` on a
  // thread that had answered.
  it('leaves a job waiting on a question outside the depth budget', async () => {
    const result = await run(
      Effect.gen(function* () {
        const queue = yield* WorkQueue;
        yield* queue.enqueue(work('depth-asked'), 1);
        const claimed = yield* queue.claim;
        const whileRunning = yield* Effect.flip(queue.enqueue(work('depth-next'), 1));
        yield* queue.park({
          jobId: claimed?.id ?? -1,
          attemptNumber: claimed?.attempts ?? 1,
          repository: 'edloidas/lictor',
          subjectNumber: 17,
          question: 'which branch?',
          answerers: ['edloidas'],
          askedAt: Date.now(),
          expiresAt: Date.now() + 3_600_000,
        });
        return {
          whileRunning,
          backlog: yield* queue.backlog,
          admitted: yield* queue.enqueue(work('depth-next'), 1),
          counts: yield* queue.counts,
        };
      }),
    );

    // Counted while it ran, so the exclusion is the park and not the fixture.
    expect(result.whileRunning.cause).toBeInstanceOf(QueueFull);
    expect(result.backlog).toBe(0);
    // The row is still there and still `pending` — excluded from the count, not
    // finished. A test asserting only `backlog` would pass on a deleted job.
    expect(result.counts.pending).toBe(2);
    // The subset property, which is the invariant a later edit would break:
    // `enqueue` must admit whatever a `backlog` under the limit admitted, or
    // the sweep marks a thread read that `enqueue` then refuses.
    expect(result.admitted.inserted).toBe(true);
  });

  // The same exclusion one population over: `claimFor` will not take a job held
  // for an operator approval either, and while it counted, a budget full of
  // holds deferred the sweep every parked job's answer arrives through.
  it('leaves a job held for an operator approval out of the queue depth', async () => {
    const result = await run(
      Effect.gen(function* () {
        const queue = yield* WorkQueue;
        yield* queue.enqueue({ ...work('depth-held'), approvalRequired: true }, 1, 3_600_000);
        return {
          held: yield* queue.job(1),
          backlog: yield* queue.backlog,
          admitted: yield* queue.enqueue(work('depth-next'), 1),
          counts: yield* queue.counts,
        };
      }),
    );

    // The hold is real, so the exclusion below is the predicate and not a
    // fixture that failed to set `approvalRequired`.
    expect(result.held?.work.approvalRequired).toBe(true);
    expect(result.held?.holdExpiresAt).toBeDefined();
    expect(result.backlog).toBe(0);
    expect(result.counts.pending).toBe(2);
    expect(result.admitted.inserted).toBe(true);
  });

  // `approvalExpiryMs` omitted, so `hold_expires_at` is NULL — a shape
  // `maintenance` supports by dating it one window from `ready_at`. It is what
  // proves the exclusion reads the payload and not the deadline column.
  it('leaves an undated approval hold out of the queue depth', async () => {
    const result = await run(
      Effect.gen(function* () {
        const queue = yield* WorkQueue;
        yield* queue.enqueue({ ...work('depth-undated'), approvalRequired: true }, 1);
        return {
          held: yield* queue.job(1),
          backlog: yield* queue.backlog,
          admitted: yield* queue.enqueue(work('depth-next'), 1),
        };
      }),
    );

    expect(result.held?.holdExpiresAt).toBeUndefined();
    expect(result.backlog).toBe(0);
    expect(result.admitted.inserted).toBe(true);
  });

  // Why the predicate is a disjunction rather than a plain `approvalRequired
  // = 0`: a held payload the claim cannot route is claimed anyway, since
  // dead-lettering it is the only way it finishes, so it stays counted.
  it.each(['repository', 'subject'] as const)(
    'claims and dead-letters a held job missing %s',
    async (field) => {
      const { [field]: _dropped, ...unroutable } = work(`depth-unroutable-${field}`);
      const result = await run(
        Effect.gen(function* () {
          const queue = yield* WorkQueue;
          yield* queue.enqueue({ ...unroutable, approvalRequired: true } as WorkItem, 1, 3_600_000);
          return {
            backlog: yield* queue.backlog,
            claimed: yield* queue.claim,
            counts: yield* queue.counts,
          };
        }),
      );

      expect(result.backlog).toBe(1);
      // The outcome is also the fixture guard: `queue.job` cannot stand in,
      // because decoding this payload throws.
      expect(result.claimed).toBeUndefined();
      expect(result.counts.dead_letter).toBe(1);
    },
  );

  it('dedupes a replay at full queue depth on either key', async () => {
    const result = await run(
      Effect.gen(function* () {
        const queue = yield* WorkQueue;
        yield* queue.enqueue(work('depth-drained'));
        const drained = yield* queue.claim;
        yield* queue.complete(drained?.id ?? -1, drained?.attempts ?? -1, 'done');
        const queued = work('depth-replay');
        const redelivery = { ...work('depth-redelivered'), interactionId: queued.interactionId };
        const first = yield* queue.enqueue(queued, 1);
        const sameDelivery = yield* queue.enqueue(queued, 1);
        const sameInteraction = yield* queue.enqueue(redelivery, 1);
        return { first, sameDelivery, sameInteraction };
      }),
    );

    expect(result.first).toEqual({ jobId: 2, inserted: true, fromThisDelivery: true });
    expect(result.sameDelivery).toEqual({
      jobId: result.first.jobId,
      inserted: false,
      fromThisDelivery: true,
    });
    expect(result.sameInteraction).toEqual({
      jobId: result.first.jobId,
      inserted: false,
      fromThisDelivery: false,
    });
  });

  it('completes a claimed job', async () => {
    const counts = await run(
      Effect.gen(function* () {
        const queue = yield* WorkQueue;
        yield* queue.enqueue(work('delivery-1'));
        const job = yield* queue.claim;
        yield* queue.complete(job?.id ?? -1, job?.attempts ?? -1, 'done');
        return yield* queue.counts;
      }),
    );

    expect(counts.completed).toBe(1);
    expect(counts.running).toBe(0);
  });

  it('does not claim a retry before its availability time', async () => {
    const result = await run(
      Effect.gen(function* () {
        const queue = yield* WorkQueue;
        yield* queue.enqueue(work('delivery-1'));
        const job = yield* queue.claim;
        const now = yield* Clock.currentTimeMillis;
        yield* queue.fail(job?.id ?? -1, job?.attempts ?? -1, 'temporary', now + 60_000);
        return { next: yield* queue.claim, counts: yield* queue.counts };
      }),
    );

    expect(result.next).toBeUndefined();
    expect(result.counts.retry).toBe(1);
  });

  it('opens a fresh budget on operator retry without deleting or renumbering attempts', async () => {
    const directory = mkdtempSync(join(tmpdir(), 'lictor-retry-'));
    const path = join(directory, 'queue.sqlite');
    try {
      const result = await Effect.runPromise(
        Effect.scoped(
          Effect.gen(function* () {
            const queue = yield* WorkQueue;
            const { jobId } = yield* queue.enqueue(work('operator-retry'));
            const first = yield* queue.claim;
            yield* queue.recoverStale((first?.leaseExpiresAt ?? 0) + 1);
            const exhausted = (yield* queue.job(jobId))?.status;
            yield* queue.retry(jobId);
            const second = yield* queue.claim;
            yield* queue.recoverStale((second?.leaseExpiresAt ?? 0) + 1);
            yield* queue.retry(jobId);
            const third = yield* queue.claim;
            return { exhausted, second, third };
          }).pipe(
            Effect.provide(
              WorkQueue.layer.pipe(
                Layer.provide(
                  Layer.succeed(LictorConfig, { ...config(path), workerMaxAttempts: 1 }),
                ),
              ),
            ),
          ),
        ),
      );

      expect(result.exhausted).toBe('dead_letter');
      // Past `workerMaxAttempts` by number and still claimed: the budget is
      // measured from the retry, the identity from the job's first run.
      expect(result.second).toMatchObject({ attempts: 2, attemptsSpent: 1 });
      expect(result.third).toMatchObject({ attempts: 3, attemptsSpent: 1 });

      const side = new Database(path);
      const rows = side
        .query('SELECT number FROM attempts WHERE job_id = ? ORDER BY number')
        .all(result.third?.id ?? -1);
      side.close();
      expect(rows).toEqual([{ number: 1 }, { number: 2 }, { number: 3 }]);
    } finally {
      rmSync(directory, { recursive: true, force: true });
    }
  });

  it('measures stale recovery against the budget a retry opened', async () => {
    const result = await run(
      Effect.gen(function* () {
        const queue = yield* WorkQueue;
        const { jobId } = yield* queue.enqueue(work('retry-then-stale'));
        for (let index = 0; index < 3; index += 1) {
          const claimed = yield* queue.claim;
          yield* queue.recoverStale((claimed?.leaseExpiresAt ?? 0) + 1);
        }
        const exhausted = (yield* queue.job(jobId))?.status;
        yield* queue.retry(jobId);
        const fourth = yield* queue.claim;
        yield* queue.recoverStale((fourth?.leaseExpiresAt ?? 0) + 1);
        return {
          exhausted,
          afterStale: yield* queue.job(jobId),
          outbox: (yield* queue.outboxFor(jobId)).map((message) => message.status),
        };
      }),
    );

    expect(result.exhausted).toBe('dead_letter');
    // Attempt 4 is past the limit of 3 by number, but only the first of the
    // new budget: it is interrupted and claimable again, not dead-lettered.
    expect(result.afterStale).toMatchObject({
      status: 'interrupted',
      attempts: 4,
      attemptsSpent: 1,
    });
    expect(result.afterStale?.outcome).toBeUndefined();
    // Only the first dead-letter's message, superseded by the retry: a still
    // runnable job owes its thread no failure.
    expect(result.outbox).toEqual(['canceled']);
  });

  it('recovers stale running work as retryable', async () => {
    const result = await run(
      Effect.gen(function* () {
        const queue = yield* WorkQueue;
        yield* queue.enqueue(work('delivery-1'));
        yield* queue.claim;
        const now = yield* Clock.currentTimeMillis;
        const recovered = yield* queue.recoverStale(now + 60_001);
        const retried = yield* queue.claim;
        return { recovered, retried, counts: yield* queue.counts };
      }),
    );

    expect(result.recovered).toBe(1);
    expect(result.retried?.work.deliveryId).toBe('delivery-1');
    expect(result.retried?.attempts).toBe(2);
    expect(result.counts.running).toBe(1);
  });

  // The cutoff is exclusive and `daemonTick` passes the current tick as it, so a
  // lease expiring exactly on one belongs to the pass after. Both arms run off the
  // lease the claim reported; a `Clock` read taken beside it would fall on either
  // side by accident.
  it('holds a job whose lease expires exactly on the reclaim cutoff', async () => {
    const directory = mkdtempSync(join(tmpdir(), 'lictor-job-cutoff-'));
    const path = join(directory, 'queue.sqlite');
    const attemptStatus = (side: Database) =>
      (side.query('SELECT status FROM attempts WHERE job_id = ?').get(1) as { status: string })
        .status;
    let side: Database | undefined;

    try {
      const result = await Effect.runPromise(
        Effect.scoped(
          Effect.gen(function* () {
            const queue = yield* WorkQueue;
            yield* queue.enqueue(work('delivery-1'));
            const lease = (yield* queue.claim)?.leaseExpiresAt ?? 0;
            side = new Database(path);
            const onCutoff = yield* queue.recoverStale(lease);
            const held = yield* queue.counts;
            const heldAttempt = attemptStatus(side);
            const pastCutoff = yield* queue.recoverStale(lease + 1);
            const sweptAttempt = attemptStatus(side);
            return { onCutoff, held, heldAttempt, pastCutoff, sweptAttempt };
          }).pipe(Effect.provide(queueLayer(path))),
        ),
      );

      expect(result.onCutoff).toBe(0);
      expect(result.held.running).toBe(1);
      expect(result.heldAttempt).toBe('running');
      expect(result.pastCutoff).toBe(1);
      expect(result.sweptAttempt).toBe('interrupted');
    } finally {
      side?.close();
      rmSync(directory, { recursive: true, force: true });
    }
  });

  it('rejects completion from a stale attempt without changing the newer claim', async () => {
    const result = await run(
      Effect.gen(function* () {
        const queue = yield* WorkQueue;
        yield* queue.enqueue(work('delivery-1'));
        const stale = yield* queue.claim;
        const now = yield* Clock.currentTimeMillis;
        yield* queue.recoverStale(now + 60_001);
        const current = yield* queue.claim;
        const staleResult = yield* Effect.result(
          queue.complete(stale?.id ?? -1, stale?.attempts ?? -1, 'stale'),
        );
        yield* queue.complete(current?.id ?? -1, current?.attempts ?? -1, 'current');
        return { staleResult, counts: yield* queue.counts };
      }),
    );

    expect(result.staleResult._tag).toBe('Failure');
    expect(result.counts.completed).toBe(1);
  });

  it('recovers a prior process claim when reopening a file database', async () => {
    const directory = mkdtempSync(join(tmpdir(), 'lictor-queue-'));
    const path = join(directory, 'queue.sqlite');

    try {
      await Effect.runPromise(
        Effect.scoped(
          Effect.gen(function* () {
            const queue = yield* WorkQueue;
            yield* queue.enqueue(work('delivery-1'));
            yield* queue.claim;
          }).pipe(Effect.provide(queueLayer(path))),
        ),
      );

      const recovered = await Effect.runPromise(
        Effect.scoped(
          Effect.gen(function* () {
            const queue = yield* WorkQueue;
            const beforeClaim = yield* queue.counts;
            const claimed = yield* queue.claim;
            return { beforeClaim, claimed };
          }).pipe(Effect.provide(queueLayer(path))),
        ),
      );

      expect(recovered.beforeClaim.interrupted).toBe(1);
      expect(recovered.claimed?.attempts).toBe(2);
    } finally {
      rmSync(directory, { recursive: true, force: true });
    }
  });

  // Startup reads its cutoff from `Clock` while the layer is still being built,
  // so landing it exactly on a lease means stopping the clock first. The first
  // boot's own claim cannot serve as the stale row: releasing ownership
  // interrupts it on the way out, so the row is rewritten by hand.
  it('holds a job whose lease expires exactly on the startup cutoff', async () => {
    const directory = mkdtempSync(join(tmpdir(), 'lictor-startup-'));
    const path = join(directory, 'queue.sqlite');
    const boot = <A, E>(effect: Effect.Effect<A, E, WorkQueue>) =>
      Effect.scoped(Effect.provide(effect, queueLayer(path)));
    const countsAtBoot = boot(Effect.flatMap(WorkQueue, (queue) => queue.counts));
    const attemptStatus = (side: Database) =>
      (side.query('SELECT status FROM attempts WHERE job_id = ?').get(1) as { status: string })
        .status;
    let side: Database | undefined;

    try {
      const result = await Effect.runPromise(
        Effect.gen(function* () {
          yield* boot(
            Effect.gen(function* () {
              const queue = yield* WorkQueue;
              yield* queue.enqueue(work('delivery-1'));
              yield* queue.claim;
            }),
          );
          side = new Database(path);
          side
            .query(
              `UPDATE jobs SET status = 'running', worker_id = 'dead-worker',
                 lease_expires_at = ? WHERE delivery_id = ?`,
            )
            .run(60_000, 'delivery-1');
          side.query("UPDATE attempts SET status = 'running', finished_at = NULL").run();
          yield* TestClock.adjust('60 seconds');
          const onCutoff = yield* countsAtBoot;
          const heldAttempt = attemptStatus(side);
          yield* TestClock.adjust('1 millis');
          const pastCutoff = yield* countsAtBoot;
          const sweptAttempt = attemptStatus(side);
          return { onCutoff, heldAttempt, pastCutoff, sweptAttempt };
        }).pipe(Effect.provide(TestClock.layer())),
      );

      expect(result.onCutoff.running).toBe(1);
      expect(result.onCutoff.interrupted).toBe(0);
      expect(result.heldAttempt).toBe('running');
      expect(result.pastCutoff.running).toBe(0);
      expect(result.pastCutoff.interrupted).toBe(1);
      expect(result.sweptAttempt).toBe('interrupted');
    } finally {
      side?.close();
      rmSync(directory, { recursive: true, force: true });
    }
  });

  it('recovers a processing delivery when reopening a file database', async () => {
    const directory = mkdtempSync(join(tmpdir(), 'lictor-inbox-'));
    const path = join(directory, 'queue.sqlite');

    try {
      await Effect.runPromise(
        Effect.scoped(
          Effect.gen(function* () {
            const queue = yield* WorkQueue;
            yield* queue.receiveDelivery({
              id: 'delivery-1',
              event: 'notification',
              body: '{}',
              source: 'notification',
            });
            yield* queue.claimDelivery;
          }).pipe(Effect.provide(queueLayer(path))),
        ),
      );

      const recovered = await Effect.runPromise(
        Effect.scoped(
          Effect.gen(function* () {
            const queue = yield* WorkQueue;
            return yield* queue.claimDelivery;
          }).pipe(Effect.provide(queueLayer(path))),
        ),
      );

      expect(recovered).toMatchObject({ id: 'delivery-1', attempts: 2, status: 'processing' });
    } finally {
      rmSync(directory, { recursive: true, force: true });
    }
  });

  it('reclaims a delivery whose lease expired', async () => {
    const result = await run(
      Effect.gen(function* () {
        const queue = yield* WorkQueue;
        yield* queue.receiveDelivery({
          id: 'stuck',
          event: 'notification',
          body: '{}',
          source: 'notification',
        });
        const claimed = yield* queue.claimDelivery;
        const now = yield* Clock.currentTimeMillis;
        const reclaimed = yield* queue.recoverStaleDeliveries(now + 60_001);
        return {
          claimed,
          reclaimed,
          status: yield* queue.deliveryStatus('stuck'),
          next: yield* queue.claimDelivery,
        };
      }),
    );

    expect(result.claimed).toMatchObject({ id: 'stuck', attempts: 1 });
    expect(result.reclaimed).toBe(1);
    expect(result.status).toBe('pending');
    expect(result.next).toMatchObject({ id: 'stuck', attempts: 2 });
  });

  it('leaves a live delivery lease alone', async () => {
    const result = await run(
      Effect.gen(function* () {
        const queue = yield* WorkQueue;
        yield* queue.receiveDelivery({
          id: 'live',
          event: 'notification',
          body: '{}',
          source: 'notification',
        });
        yield* queue.claimDelivery;
        const now = yield* Clock.currentTimeMillis;
        const reclaimed = yield* queue.recoverStaleDeliveries(now);
        return { reclaimed, status: yield* queue.deliveryStatus('live') };
      }),
    );

    expect(result.reclaimed).toBe(0);
    expect(result.status).toBe('processing');
  });

  // Same exclusive cutoff as `recoverStale`, read through a side handle because
  // a delivery claim does not report its lease.
  it('holds a delivery whose lease expires exactly on the reclaim cutoff', async () => {
    const directory = mkdtempSync(join(tmpdir(), 'lictor-cutoff-'));
    const path = join(directory, 'queue.sqlite');
    let side: Database | undefined;

    try {
      const result = await Effect.runPromise(
        Effect.scoped(
          Effect.gen(function* () {
            const queue = yield* WorkQueue;
            yield* queue.receiveDelivery({
              id: 'edge',
              event: 'notification',
              body: '{}',
              source: 'notification',
            });
            yield* queue.claimDelivery;
            side = new Database(path);
            const { leaseExpiresAt: lease } = side
              .query('SELECT lease_expires_at AS leaseExpiresAt FROM deliveries WHERE id = ?')
              .get('edge') as { leaseExpiresAt: number };
            const onCutoff = yield* queue.recoverStaleDeliveries(lease);
            const held = yield* queue.deliveryStatus('edge');
            const pastCutoff = yield* queue.recoverStaleDeliveries(lease + 1);
            return { onCutoff, held, pastCutoff, status: yield* queue.deliveryStatus('edge') };
          }).pipe(Effect.provide(queueLayer(path))),
        ),
      );

      expect(result.onCutoff).toBe(0);
      expect(result.held).toBe('processing');
      expect(result.pastCutoff).toBe(1);
      expect(result.status).toBe('pending');
    } finally {
      side?.close();
      rmSync(directory, { recursive: true, force: true });
    }
  });

  // The budget, not the expiry, is what condemns the row: a delivery whose
  // processing reliably kills the fiber stops after `workerMaxAttempts` instead
  // of cycling through the queue forever.
  it('condemns a delivery whose lease expires past the attempt budget', async () => {
    const result = await run(
      Effect.gen(function* () {
        const queue = yield* WorkQueue;
        yield* queue.receiveDelivery({
          id: 'doomed',
          event: 'notification',
          body: '{}',
          source: 'notification',
        });
        const statuses: (string | undefined)[] = [];
        for (let pass = 0; pass < 3; pass += 1) {
          yield* queue.claimDelivery;
          const now = yield* Clock.currentTimeMillis;
          yield* queue.recoverStaleDeliveries(now + 60_001);
          statuses.push(yield* queue.deliveryStatus('doomed'));
        }
        return { statuses, next: yield* queue.claimDelivery };
      }),
    );

    expect(result.statuses).toEqual(['pending', 'pending', 'failed']);
    expect(result.next).toBeUndefined();
  });

  // The startup reset returns a `processing` row to `pending` without reading the
  // budget, so the claim is the only thing between a restart and one extra run.
  it('refuses a delivery a restart returned to pending past the attempt budget', async () => {
    const directory = mkdtempSync(join(tmpdir(), 'lictor-budget-'));
    const path = join(directory, 'queue.sqlite');

    try {
      const spent = await Effect.runPromise(
        Effect.scoped(
          Effect.gen(function* () {
            const queue = yield* WorkQueue;
            yield* queue.receiveDelivery({
              id: 'ceiling',
              event: 'notification',
              body: '{}',
              source: 'notification',
            });
            // Two expiries, then a claim that spends the last attempt the budget allows.
            for (let pass = 0; pass < 2; pass += 1) {
              yield* queue.claimDelivery;
              const now = yield* Clock.currentTimeMillis;
              yield* queue.recoverStaleDeliveries(now + 60_001);
            }
            return yield* queue.claimDelivery;
          }).pipe(Effect.provide(queueLayer(path))),
        ),
      );

      const logged: string[] = [];
      const afterRestart = await Effect.runPromise(
        Effect.scoped(
          Effect.gen(function* () {
            const queue = yield* WorkQueue;
            return {
              claimed: yield* queue.claimDelivery,
              status: yield* queue.deliveryStatus('ceiling'),
            };
          }).pipe(
            Effect.provide(queueLayer(path)),
            Effect.provide(
              Logger.layer([
                Logger.make<unknown, void>(({ message }) => {
                  logged.push(String(message));
                }),
              ]),
            ),
          ),
        ),
      );

      const side = new Database(path);
      const condemned = side
        .query('SELECT attempts, last_error AS lastError FROM deliveries WHERE id = ?')
        .get('ceiling') as { attempts: number; lastError: string | null };
      side.close();

      expect(spent).toMatchObject({ id: 'ceiling', attempts: 3, status: 'processing' });
      expect(afterRestart.claimed).toBeUndefined();
      expect(afterRestart.status).toBe('failed');
      // Refused before the increment, so the row records the three attempts it ran.
      expect(condemned).toEqual({ attempts: 3, lastError: 'attempt limit exhausted' });
      // The log is the drop's only trace; the caller just sees an empty claim.
      expect(logged).toContain('Refused a delivery past its attempt budget');
    } finally {
      rmSync(directory, { recursive: true, force: true });
    }
  });

  it('gives a redelivered failed delivery its whole budget back', async () => {
    const result = await run(
      Effect.gen(function* () {
        const queue = yield* WorkQueue;
        const delivery = {
          id: 'exhausted',
          event: 'notification',
          body: '{}',
          source: 'notification',
        } as const;
        yield* queue.receiveDelivery(delivery);
        const spent: (number | undefined)[] = [];
        for (let pass = 0; pass < 3; pass += 1) {
          const claimed = yield* queue.claimDelivery;
          spent.push(claimed?.attempts);
          if (claimed === undefined) break;
          yield* queue.retryDelivery(claimed.id, claimed.attempts, 'transport failed');
        }
        const exhausted = yield* queue.deliveryStatus('exhausted');
        yield* queue.receiveDelivery(delivery);
        return { spent, exhausted, revived: yield* queue.claimDelivery };
      }),
    );

    expect(result.spent).toEqual([1, 2, 3]);
    expect(result.exhausted).toBe('failed');
    expect(result.revived).toMatchObject({ id: 'exhausted', attempts: 1, status: 'processing' });
  });

  // Driven to the ceiling first: from a virgin row a refund and a reset to zero look
  // identical, and the raised ceiling is never exercised.
  it('spends no attempt on a retry that opts out of the budget', async () => {
    const result = await run(
      Effect.gen(function* () {
        const queue = yield* WorkQueue;
        yield* queue.receiveDelivery({
          id: 'dead-credential',
          event: 'notification',
          body: '{}',
          source: 'notification',
        });
        const spent: (number | undefined)[] = [];
        const claim = (terminalAfterAttempts: boolean) =>
          Effect.gen(function* () {
            const claimed = yield* queue.claimDelivery;
            spent.push(claimed?.attempts);
            if (claimed === undefined) return;
            yield* queue.retryDelivery(
              claimed.id,
              claimed.attempts,
              'identity rejected',
              terminalAfterAttempts,
            );
          });
        // Two budgeted failures leave the row one short of the budget.
        yield* claim(true);
        yield* claim(true);
        for (let cycle = 0; cycle < 3; cycle += 1) yield* claim(false);
        return { spent, status: yield* queue.deliveryStatus('dead-credential') };
      }),
    );

    // The row idles at the ceiling instead of crossing it: zeroing the count would
    // restart the sequence at 1, and a real ceiling would flip the status to `failed`.
    expect(result.spent).toEqual([1, 2, 3, 3, 3]);
    expect(result.status).toBe('pending');
  });

  // Aged and read through a side handle rather than timed: the renewal has to
  // be observed as a value, and racing two `Clock` reads milliseconds apart
  // proves nothing about which one moved.
  it('renews a live delivery lease and clears it when the delivery finishes', async () => {
    const directory = mkdtempSync(join(tmpdir(), 'lictor-lease-'));
    const path = join(directory, 'queue.sqlite');
    const lease = (side: Database) =>
      (
        side
          .query('SELECT lease_expires_at AS leaseExpiresAt FROM deliveries WHERE id = ?')
          .get('renewed') as { leaseExpiresAt: number | null }
      ).leaseExpiresAt;

    try {
      const result = await Effect.runPromise(
        Effect.scoped(
          Effect.gen(function* () {
            const queue = yield* WorkQueue;
            yield* queue.receiveDelivery({
              id: 'renewed',
              event: 'notification',
              body: '{}',
              source: 'notification',
            });
            yield* queue.claimDelivery;
            const now = yield* Clock.currentTimeMillis;
            const side = new Database(path);
            side
              .query('UPDATE deliveries SET lease_expires_at = ? WHERE id = ?')
              .run(now + 5_000, 'renewed');
            yield* queue.heartbeatDelivery('renewed', 1);
            const renewed = lease(side);
            yield* queue.finishDelivery('renewed', 1, 'completed');
            const finished = lease(side);
            side.close();
            return { now, renewed, finished };
          }).pipe(Effect.provide(queueLayer(path))),
        ),
      );

      // A band, not a floor: the renewal must land a full lease out, so
      // shortening `DELIVERY_LEASE_MS` fails here rather than passing on any
      // value that merely beats the aged one.
      expect(result.renewed).toBeGreaterThanOrEqual(result.now + 59_000);
      expect(result.renewed).toBeLessThanOrEqual(result.now + 61_000);
      expect(result.finished).toBeNull();
    } finally {
      rmSync(directory, { recursive: true, force: true });
    }
  });

  // Each case is a state the row can reach while a worker still believes it
  // holds the claim. The third is the one the `attempts` fence exists for: the
  // row is `processing` again with a live lease, owned by a newer claim.
  it.each(['expired', 'reclaimed', 'reclaimed and taken by a newer attempt'])(
    'refuses to renew a delivery lease that is %s',
    async (state) => {
      const directory = mkdtempSync(join(tmpdir(), 'lictor-lease-'));
      const path = join(directory, 'queue.sqlite');

      try {
        const exit = await Effect.runPromise(
          Effect.scoped(
            Effect.gen(function* () {
              const queue = yield* WorkQueue;
              yield* queue.receiveDelivery({
                id: 'lost',
                event: 'notification',
                body: '{}',
                source: 'notification',
              });
              yield* queue.claimDelivery;
              const now = yield* Clock.currentTimeMillis;
              if (state === 'expired') {
                const side = new Database(path);
                side
                  .query('UPDATE deliveries SET lease_expires_at = ? WHERE id = ?')
                  .run(now - 1, 'lost');
                side.close();
              } else {
                yield* queue.recoverStaleDeliveries(now + 120_000);
                if (state !== 'reclaimed') yield* queue.claimDelivery;
              }
              return yield* Effect.exit(queue.heartbeatDelivery('lost', 1));
            }).pipe(Effect.provide(queueLayer(path))),
          ),
        );

        expect(exit._tag).toBe('Failure');
      } finally {
        rmSync(directory, { recursive: true, force: true });
      }
    },
  );

  // The heartbeat fence alone is not enough: a worker that lost its lease still
  // reaches the writes that end the delivery. Both are fenced on `attempts`, so
  // a stale one cannot complete, requeue, or condemn the claim that replaced it.
  it.each(['finish', 'retry'])(
    'refuses a stale %s against a delivery a newer claim owns',
    async (write) => {
      const result = await run(
        Effect.gen(function* () {
          const queue = yield* WorkQueue;
          yield* queue.receiveDelivery({
            id: 'stolen',
            event: 'notification',
            body: '{}',
            source: 'notification',
          });
          yield* queue.claimDelivery;
          const now = yield* Clock.currentTimeMillis;
          yield* queue.recoverStaleDeliveries(now + 120_000);
          const current = yield* queue.claimDelivery;
          const stale =
            write === 'finish'
              ? yield* Effect.exit(queue.finishDelivery('stolen', 1, 'completed'))
              : yield* Effect.exit(queue.retryDelivery('stolen', 1, 'stale worker', true));
          return { current, stale, status: yield* queue.deliveryStatus('stolen') };
        }),
      );

      expect(result.current).toMatchObject({ id: 'stolen', attempts: 2 });
      expect(result.stale._tag).toBe('Failure');
      // Untouched: the newer claim still holds it.
      expect(result.status).toBe('processing');
    },
  );

  // Both stamps rewind to the same pre-v10 shape: 9 exercises the version path,
  // 10 the presence guard, which is the only thing that heals a database
  // stamped current by a build that never ran the ALTERs. The two v10 cases
  // rewind one artifact each: breaking both at once passes with either guard
  // clause deleted, so neither would be pinned.
  it.each([
    [9, 'both'],
    [10, 'lease'],
    [10, 'installation'],
  ])('upgrades a version-%i database missing %s', async (version, artifact) => {
    const directory = mkdtempSync(join(tmpdir(), 'lictor-queue-'));
    const path = join(directory, 'queue.sqlite');
    await Effect.runPromise(
      Effect.scoped(
        Effect.flatMap(WorkQueue, (queue) => queue.counts).pipe(Effect.provide(queueLayer(path))),
      ),
    );
    const database = new Database(path);
    if (artifact !== 'installation') {
      database.exec('ALTER TABLE deliveries DROP COLUMN lease_expires_at');
    }
    if (artifact !== 'lease') {
      database.exec('ALTER TABLE capability_audit ADD COLUMN installation_id INTEGER');
    }
    // Written before the migration, so the drop is shown to carry existing rows
    // rather than merely leaving the table writable afterwards.
    database
      .query(
        `INSERT INTO capability_audit
           (job_id, repository, actor, capability, input, outcome, created_at)
         VALUES (1, 'edloidas/lictor', 'daemon', 'legacy', '{}', 'ok', 1)`,
      )
      .run();
    database.exec(`PRAGMA user_version = ${version}`);
    database.close();

    try {
      const result = await Effect.runPromise(
        Effect.scoped(
          Effect.gen(function* () {
            const queue = yield* WorkQueue;
            yield* queue.receiveDelivery({
              id: 'delivery-lease',
              event: 'notification',
              body: '{}',
              source: 'notification',
            });
            yield* queue.claimDelivery;
            const now = yield* Clock.currentTimeMillis;
            const reclaimed = yield* queue.recoverStaleDeliveries(now + 60_001);
            const enqueued = yield* queue.enqueue(work('delivery-audit'), 10);
            yield* queue.recordAudit({
              jobId: enqueued.jobId,
              repository: 'edloidas/lictor',
              actor: 'daemon',
              capability: 'get_issue',
              input: '{}',
              outcome: 'ok',
            });
            return {
              reclaimed,
              status: yield* queue.deliveryStatus('delivery-lease'),
              audit: yield* queue.auditLog(enqueued.jobId),
              legacy: yield* queue.auditLog(1),
            };
          }).pipe(Effect.provide(queueLayer(path))),
        ),
      );

      expect(result.reclaimed).toBe(1);
      expect(result.status).toBe('pending');
      expect(result.audit.at(-1)).toMatchObject({ actor: 'daemon', capability: 'get_issue' });
      expect(result.legacy.at(0)).toMatchObject({ actor: 'daemon', capability: 'legacy' });

      const after = new Database(path);
      const columns = (
        after.query('PRAGMA table_info(capability_audit)').all() as { name: string }[]
      ).map((column) => column.name);
      const indexes = (
        after.query('PRAGMA index_list(capability_audit)').all() as { name: string }[]
      ).map((index) => index.name);
      after.close();

      expect(columns).not.toContain('installation_id');
      expect(indexes).toContain('capability_audit_job');
    } finally {
      rmSync(directory, { recursive: true, force: true });
    }
  });

  // `capability_audit` is created with `IF NOT EXISTS`, so a database that
  // already has the table skips it entirely and needs the column added by
  // hand. Without the ALTER, every audit write on an existing install fails.
  it('adds the audit actor column to a database created before it existed', async () => {
    const directory = mkdtempSync(join(tmpdir(), 'lictor-queue-'));
    const path = join(directory, 'queue.sqlite');
    // Build a faithful pre-actor database: let the current schema create every
    // table, then take the column and the version back off.
    await Effect.runPromise(
      Effect.scoped(
        Effect.flatMap(WorkQueue, (queue) => queue.counts).pipe(Effect.provide(queueLayer(path))),
      ),
    );
    const database = new Database(path);
    database.exec('ALTER TABLE capability_audit DROP COLUMN actor');
    database.exec('PRAGMA user_version = 4');
    database.close();

    try {
      const audit = await Effect.runPromise(
        Effect.scoped(
          Effect.gen(function* () {
            const queue = yield* WorkQueue;
            const enqueued = yield* queue.enqueue(work('delivery-actor'), 10);
            yield* queue.recordAudit({
              jobId: enqueued.jobId,
              repository: 'edloidas/lictor',
              actor: 'adiutriel',
              capability: 'get_issue',
              input: '{}',
              outcome: 'ok',
            });
            return yield* queue.auditLog(enqueued.jobId);
          }).pipe(Effect.provide(queueLayer(path))),
        ),
      );

      expect(audit.at(-1)).toMatchObject({ actor: 'adiutriel', capability: 'get_issue' });
    } finally {
      rmSync(directory, { recursive: true, force: true });
    }
  });

  // The migration guard checks artifacts, not the version stamp, so a database
  // stamped current but missing one of them must still be repaired. Every
  // `recordAudit` names `actor`, so an unrepaired column fails every
  // acknowledgement — and the guard is the only thing standing between the two.
  it.each(['notification_cursors', 'poller_state', 'capability_audit.actor'])(
    'repairs a database stamped current but missing %s',
    async (artifact) => {
      const directory = mkdtempSync(join(tmpdir(), 'lictor-queue-'));
      const path = join(directory, 'queue.sqlite');
      await Effect.runPromise(
        Effect.scoped(
          Effect.flatMap(WorkQueue, (queue) => queue.counts).pipe(Effect.provide(queueLayer(path))),
        ),
      );
      const database = new Database(path);
      if (artifact === 'capability_audit.actor') {
        database.exec('ALTER TABLE capability_audit DROP COLUMN actor');
      } else {
        database.exec(`DROP TABLE ${artifact}`);
      }
      database.close();

      try {
        const repaired = await Effect.runPromise(
          Effect.scoped(
            Effect.gen(function* () {
              const queue = yield* WorkQueue;
              const enqueued = yield* queue.enqueue(work('delivery-repair'), 10);
              yield* queue.recordAudit({
                jobId: enqueued.jobId,
                repository: 'edloidas/lictor',
                actor: 'daemon',
                capability: 'react',
                input: '{}',
                outcome: 'ok',
              });
              yield* queue.advanceNotificationCursor('14567', 1);
              yield* queue.setPollerCursor('Thu, 21 Aug 2026 10:00:00 GMT');
              return {
                audit: yield* queue.auditLog(enqueued.jobId),
                cursor: yield* queue.notificationCursor('14567'),
                poller: yield* queue.pollerCursor,
              };
            }).pipe(Effect.provide(queueLayer(path))),
          ),
        );

        expect(repaired.audit.at(-1)).toMatchObject({ actor: 'daemon', capability: 'react' });
        expect(repaired.cursor).toBe(1);
        expect(repaired.poller).toBe('Thu, 21 Aug 2026 10:00:00 GMT');
      } finally {
        rmSync(directory, { recursive: true, force: true });
      }
    },
  );

  // `DeliverySource` no longer has a `webhook` member, so a leftover
  // claimable row would make the delivery worker look up a decoder that is
  // not there and die on a defect every cycle. The upgrade condemns them
  // instead, and says why in `last_error`.
  it('condemns undrained webhook deliveries when the transport is removed', async () => {
    const directory = mkdtempSync(join(tmpdir(), 'lictor-queue-'));
    const path = join(directory, 'queue.sqlite');
    await Effect.runPromise(
      Effect.scoped(
        Effect.flatMap(WorkQueue, (queue) => queue.counts).pipe(Effect.provide(queueLayer(path))),
      ),
    );
    const database = new Database(path);
    database.exec(
      `INSERT INTO deliveries (id, event, body, source, status, received_at)
       VALUES ('legacy-pending', 'issues', '{}', 'webhook', 'pending', 1),
              ('legacy-processing', 'issues', '{}', 'webhook', 'processing', 2),
              ('legacy-done', 'issues', '{}', 'webhook', 'completed', 3)`,
    );
    database.exec('PRAGMA user_version = 6');
    database.close();

    try {
      const statuses = await Effect.runPromise(
        Effect.scoped(
          Effect.gen(function* () {
            const queue = yield* WorkQueue;
            return {
              pending: yield* queue.deliveryStatus('legacy-pending'),
              processing: yield* queue.deliveryStatus('legacy-processing'),
              done: yield* queue.deliveryStatus('legacy-done'),
              claimed: yield* queue.claimDelivery,
            };
          }).pipe(Effect.provide(queueLayer(path))),
        ),
      );

      expect(statuses.pending).toBe('failed');
      expect(statuses.processing).toBe('failed');
      // A row already drained is history, not a hazard — leave it alone so the
      // retention window prunes it on schedule.
      expect(statuses.done).toBe('completed');
      expect(statuses.claimed).toBeUndefined();
    } finally {
      rmSync(directory, { recursive: true, force: true });
    }
  });

  // Every delivery stored before sources existed came from the webhook, so
  // the migration must backfill the column rather than leave old rows
  // unreadable by a consumer that switches over it. The seeds rewind to
  // faithful pre-source shapes — version 2 predates the table entirely, and
  // the audit table is dropped or stripped to match what each later version
  // actually held, since its own migration is equality-gated on version 4.
  it.each([2, 3, 4, 5])(
    'upgrades a version-%i database so deliveries carry a source',
    async (version) => {
      const directory = mkdtempSync(join(tmpdir(), 'lictor-queue-'));
      const path = join(directory, 'queue.sqlite');
      // Build the current schema first, then rewind it to the shape `version`
      // would have held.
      await Effect.runPromise(
        Effect.scoped(
          Effect.flatMap(WorkQueue, (queue) => queue.counts).pipe(Effect.provide(queueLayer(path))),
        ),
      );
      const database = new Database(path);
      if (version === 2) database.exec('DROP TABLE deliveries');
      else database.exec('ALTER TABLE deliveries DROP COLUMN source');
      if (version === 3) database.exec('DROP TABLE capability_audit');
      if (version === 4) database.exec('ALTER TABLE capability_audit DROP COLUMN actor');
      database.exec(`PRAGMA user_version = ${version}`);
      database.close();

      try {
        const claimed = await Effect.runPromise(
          Effect.scoped(
            Effect.gen(function* () {
              const queue = yield* WorkQueue;
              yield* queue.receiveDelivery({
                id: 'delivery-source',
                event: 'notification',
                body: '{}',
                source: 'notification',
              });
              return yield* queue.claimDelivery;
            }).pipe(Effect.provide(queueLayer(path))),
          ),
        );

        expect(claimed).toMatchObject({ id: 'delivery-source', source: 'notification' });
      } finally {
        rmSync(directory, { recursive: true, force: true });
      }
    },
  );

  it('upgrades a version-10 database without losing its jobs', async () => {
    const directory = mkdtempSync(join(tmpdir(), 'lictor-queue-'));
    const path = join(directory, 'queue.sqlite');
    // Build with the current schema, then strip it back to v10 — the same
    // fixture shape the older upgrade cases use.
    await Effect.runPromise(
      Effect.scoped(
        Effect.gen(function* () {
          const queue = yield* WorkQueue;
          yield* queue.enqueue(work('carried'));
          const claimed = yield* queue.claim;
          yield* queue.complete(1, claimed?.attempts ?? 1, '{}');
          yield* queue.enqueue(work('still-pending'));
        }).pipe(Effect.provide(queueLayer(path))),
      ),
    );
    const database = new Database(path);
    for (const column of [
      'outcome',
      'ready_at',
      'hold_expires_at',
      'question_id',
      'question_answerers',
    ]) {
      database.exec(`ALTER TABLE jobs DROP COLUMN ${column}`);
    }
    database.exec('PRAGMA user_version = 10');
    database.close();

    try {
      const result = await Effect.runPromise(
        Effect.scoped(
          Effect.gen(function* () {
            const queue = yield* WorkQueue;
            return {
              completed: yield* queue.job(1),
              pending: yield* queue.job(2),
              counts: yield* queue.counts,
            };
          }).pipe(Effect.provide(queueLayer(path))),
        ),
      );

      expect(result.counts).toMatchObject({ completed: 1, pending: 1 });
      // Backfilled from the status it already had, not left null.
      expect(result.completed?.outcome).toBe('completed');
      // The gate read `created_at` before this column existed, so that is what
      // a row predating it still means.
      expect(result.pending?.readyAt).toBe(result.pending?.createdAt);

      const after = new Database(path);
      expect(
        (after.query('PRAGMA user_version').get() as { user_version: number }).user_version,
      ).toBe(18);
      after.close();
    } finally {
      rmSync(directory, { recursive: true, force: true });
    }
  });

  it('leaves a job already terminal on needs_input terminal', async () => {
    // Its question was asked before one had an identity anything could name, so
    // parking it on the upgrade would produce waiting work with no way out.
    const directory = mkdtempSync(join(tmpdir(), 'lictor-queue-'));
    const path = join(directory, 'queue.sqlite');
    await Effect.runPromise(
      Effect.scoped(
        Effect.gen(function* () {
          const queue = yield* WorkQueue;
          yield* queue.enqueue(work('asked'));
          const claimed = yield* queue.claim;
          yield* queue.fail(1, claimed?.attempts ?? 1, 'which branch?', undefined, 'needs_input');
        }).pipe(Effect.provide(queueLayer(path))),
      ),
    );
    const database = new Database(path);
    for (const column of ['question_id', 'question_answerers']) {
      database.exec(`ALTER TABLE jobs DROP COLUMN ${column}`);
    }
    database.exec('PRAGMA user_version = 12');
    database.close();

    try {
      const upgraded = await Effect.runPromise(
        Effect.scoped(
          Effect.gen(function* () {
            const queue = yield* WorkQueue;
            return { job: yield* queue.job(1), claimed: yield* queue.claim };
          }).pipe(Effect.provide(queueLayer(path))),
        ),
      );

      expect(upgraded.job?.status).toBe('failed');
      expect(upgraded.job?.outcome).toBe('needs_input');
      expect(upgraded.job?.questionId).toBeUndefined();
      // Terminal means terminal: the upgrade must not make it runnable either.
      expect(upgraded.claimed).toBeUndefined();
    } finally {
      rmSync(directory, { recursive: true, force: true });
    }
  });

  it('does not count children behind a parked question and retries pre-launch failures', async () => {
    const layer = WorkQueue.layer.pipe(
      Layer.provide(
        Layer.succeed(
          LictorConfig,
          LictorConfig.of({ ...config(':memory:'), autonomousTokens: 100000 }),
        ),
      ),
    );
    await Effect.runPromise(
      Effect.gen(function* () {
        const q = yield* WorkQueue;
        yield* q.enqueue(work('root'));
        yield* q.claim;
        yield* q.fail(1, 1, 'clone failed', 0);
        expect((yield* q.claim)?.attempts).toBe(2);
        yield* q.recordGrant(1, 2, q.ownerId, grant('parent'));
        yield* q.followUp(1, 2, q.ownerId, grant('parent'), {
          key: 'later',
          purpose: 'check result',
        });
        yield* q.park({
          jobId: 1,
          attemptNumber: 2,
          repository: 'edloidas/lictor',
          subjectNumber: 17,
          question: 'which branch?',
          answerers: ['edloidas'],
          askedAt: Date.now(),
          expiresAt: Date.now() + 3600000,
        });
        expect(yield* q.backlog).toBe(0);
        expect(yield* q.claim).toBeUndefined();
      }).pipe(Effect.provide(layer)),
    );
  });
  it('restores a scoped follow-up once and cancels outstanding siblings', async () => {
    const dir = mkdtempSync(join(tmpdir(), 'follow-'));
    try {
      const layer = () =>
        WorkQueue.layer.pipe(
          Layer.provide(
            Layer.succeed(
              LictorConfig,
              LictorConfig.of({ ...config(join(dir, 'db')), autonomousTokens: 100000 }),
            ),
          ),
        );
      await Effect.runPromise(
        Effect.gen(function* () {
          const q = yield* WorkQueue;
          yield* q.enqueue(work('root'));
          yield* q.claim;
          yield* q.recordGrant(1, 1, q.ownerId, grant('parent'));
          const create = (key: string) =>
            q.followUp(1, 1, q.ownerId, grant('parent'), {
              key,
              purpose: 'check CI',
              contextRefs: ['subject', 'parent_result'],
            });
          expect(yield* create('first')).toBe(2);
          expect(yield* create('first')).toBe(2);
          expect(
            yield* q.followUp(1, 1, q.ownerId, grant('parent'), {
              key: 'second',
              purpose: 'check merge',
              event: 'reply',
            }),
          ).toBe(3);
          expect(yield* q.backlog).toBe(1);
          expect(yield* q.claim).toBeUndefined();
          yield* q.recordUsage(
            1,
            1,
            '{"type":"turn.completed","usage":{"input_tokens":10,"output_tokens":5}}',
          );
          yield* q.complete(1, 1, 'done');
        }).pipe(Effect.provide(layer())),
      );
      await Effect.runPromise(
        Effect.gen(function* () {
          const q = yield* WorkQueue;
          const child = yield* q.claim;
          expect(child?.work.followUp?.parent).toBe(1);
          expect(child?.work.followUp?.parentResult).toBe('done');
          expect(child?.work.followUp?.contextRefs).toEqual(['subject', 'parent_result']);
          const now = yield* Clock.currentTimeMillis;
          const [event] = yield* q.dueTasks(now);
          if (!event) throw new Error('lost wait');
          expect(yield* q.fireTask(event, now)).toBe(true);
          expect(yield* q.fireTask(event, now)).toBe(false);
          expect(child?.grant?.fingerprint).toBe('parent');
          yield* q.cancel(1);
          yield* q.recordUsage(
            2,
            1,
            '{"type":"turn.completed","usage":{"input_tokens":10,"output_tokens":5}}',
          );
          expect((yield* q.job(2))?.status).toBe('failed');
          expect(yield* q.claim).toBeUndefined();
        }).pipe(Effect.provide(layer())),
      );
    } finally {
      rmSync(dir, { recursive: true, force: true });
    }
  });
  it('coalesces missed timestamps, ignores replay and times out without dispatch', async () => {
    const layer = WorkQueue.layer.pipe(
      Layer.provide(
        Layer.succeed(
          LictorConfig,
          LictorConfig.of({ ...config(':memory:'), autonomousTokens: 100000 }),
        ),
      ),
    );
    await Effect.runPromise(
      Effect.gen(function* () {
        const q = yield* WorkQueue;
        yield* q.enqueue(work('timer'));
        yield* q.claim;
        yield* q.recordGrant(1, 1, q.ownerId, grant('parent'));
        const wait = (key: string, params: object) =>
          q.followUp(1, 1, q.ownerId, grant('parent'), { key, purpose: 'check CI', ...params });
        yield* wait('timer', { at: 10000, everyMs: 60000 });
        yield* wait('reply', { event: 'reply', deadline: 200000 });
        yield* wait('expired', { at: 500, deadline: 600 });
        yield* wait('cancelled', { at: 500 });
        yield* q.cancel(5);
        yield* q.recordUsage(
          1,
          1,
          '{"type":"turn.completed","usage":{"input_tokens":10,"output_tokens":5}}',
        );
        yield* q.complete(1, 1, 'done');
        expect(yield* q.claim).toBeUndefined();
        yield* TestClock.adjust('150 seconds');
        const now = yield* Clock.currentTimeMillis;
        const due = yield* q.dueTasks(now);
        expect((yield* q.dueTasks(now + 1)).map((r) => [r.job, r.due])).toEqual([[2, 10000]]);
        expect(due.map((r) => r.job)).toEqual([3, 2]);
        const [reply, timer] = due;
        if (!timer || !reply) throw new Error();
        expect(probe(reply).matches([])).toBe(false);
        expect(
          probe(reply).matches([
            { created_at: new Date(now).toISOString(), user: { login: 'edloidas' } },
          ]),
        ).toBe(true);
        expect(
          probe({ ...reply, event: 'ci_failure' }).matches({
            total_count: 1,
            check_runs: [{ conclusion: 'failure' }],
          }),
        ).toBe(true);
        expect(probe({ ...reply, event: 'merge' }).matches({ merged: true })).toBe(true);
        expect(
          probe({ ...reply, event: 'change' }).matches({ updated_at: new Date(now).toISOString() }),
        ).toBe(true);
        expect(yield* q.fireTask(timer, now)).toBe(true);
        expect(yield* q.fireTask(timer, now)).toBe(false);
        expect((yield* q.claim)?.id).toBe(2);
        expect((yield* q.dueTasks(190000)).map((r) => r.job)).toEqual([6, 3]);
        expect(yield* q.fireTask(reply, 200000)).toBe(false);
        yield* q.cancel(2);
        expect((yield* q.job(6))?.status).toBe('failed');
      }).pipe(Effect.provide(layer), Effect.provide(TestClock.layer())),
    );
  });
  const grant = (fingerprint: string): Grant => ({
    version: 1,
    repository: 'edloidas/lictor',
    interactionId: 'interaction-granted',
    decision: 'automatic',
    continuation: false,
    mintedAt: 1_700_000_000_000,
    capabilities: {
      read: true,
      comment: false,
      issues: false,
      branches: false,
      pullRequests: false,
      review: false,
      merge: false,
      forcePush: false,
      deleteBranches: false,
    },
    maxAttempts: 3,
    maxDurationMs: 1000,
    fingerprint,
  });

  // ! `COALESCE` on the approve write, not `AND grant IS NULL`: an approval must
  // ! never replace a recorded ceiling, and — unlike `recordGrant`, where a lost
  // ! race is a no-op — must still approve the job when one is already there.
  it('records the approved scope without replacing a ceiling already on the row', async () => {
    const directory = mkdtempSync(join(tmpdir(), 'lictor-approve-'));
    const path = join(directory, 'queue.sqlite');
    try {
      const held = { ...work('held'), approvalRequired: true } as const;
      const carried = { ...work('carried'), approvalRequired: true } as const;
      await Effect.runPromise(
        Effect.scoped(
          Effect.gen(function* () {
            const queue = yield* WorkQueue;
            yield* queue.enqueue(held);
            yield* queue.enqueue(carried);
          }).pipe(Effect.provide(queueLayer(path))),
        ),
      );
      // The one state no queue call can reach: a held row already carrying a
      // ceiling. It is what the `COALESCE` exists for.
      const database = new Database(path);
      database
        .query('UPDATE jobs SET grant = ? WHERE id = 2')
        .run(JSON.stringify(grant('already-recorded')));
      database.close();

      const result = await Effect.runPromise(
        Effect.scoped(
          Effect.gen(function* () {
            const queue = yield* WorkQueue;
            const fresh = yield* queue.approve(1, grant('minted-at-approval'));
            const occupied = yield* queue.approve(2, grant('minted-at-approval'));
            return {
              fresh,
              occupied,
              first: yield* queue.job(1),
              second: yield* queue.job(2),
            };
          }).pipe(Effect.provide(queueLayer(path))),
        ),
      );

      expect(result.fresh).toBe(true);
      expect(result.first?.grant?.fingerprint).toBe('minted-at-approval');
      expect(result.first?.work.approvalRequired).toBe(false);
      expect(result.occupied).toBe(true);
      expect(result.second?.grant?.fingerprint).toBe('already-recorded');
      expect(result.second?.work.approvalRequired).toBe(false);
    } finally {
      rmSync(directory, { recursive: true, force: true });
    }
  });

  // ! The `AND grant IS NULL` clause is what makes the mint once. Without it a
  // ! later attempt could replace the ceiling with a grant derived from policy
  // ! edited since — the widening the record exists to block.
  it('records a grant once and refuses to replace it', async () => {
    const result = await run(
      Effect.gen(function* () {
        const queue = yield* WorkQueue;
        const { jobId } = yield* queue.enqueue(work('granted'));
        const claimed = yield* queue.claim;
        const attemptNumber = claimed?.attempts ?? 1;
        const workerId = claimed?.workerId ?? '';
        const first = yield* queue.recordGrant(jobId, attemptNumber, workerId, grant('first'));
        const second = yield* queue.recordGrant(jobId, attemptNumber, workerId, grant('second'));
        return { first, second, stored: (yield* queue.job(jobId))?.grant };
      }),
    );

    expect(result.first).toBe(true);
    expect(result.second).toBe(false);
    expect(result.stored?.fingerprint).toBe('first');
  });

  it('refuses a grant offered against a stale attempt or another worker', async () => {
    const result = await run(
      Effect.gen(function* () {
        const queue = yield* WorkQueue;
        const { jobId } = yield* queue.enqueue(work('granted'));
        const claimed = yield* queue.claim;
        const attemptNumber = claimed?.attempts ?? 1;
        const workerId = claimed?.workerId ?? '';
        return {
          staleAttempt: yield* queue.recordGrant(
            jobId,
            attemptNumber + 1,
            workerId,
            grant('stale'),
          ),
          otherWorker: yield* queue.recordGrant(
            jobId,
            attemptNumber,
            'someone-else',
            grant('other'),
          ),
          stored: (yield* queue.job(jobId))?.grant,
        };
      }),
    );

    expect(result.staleAttempt).toBe(false);
    expect(result.otherWorker).toBe(false);
    expect(result.stored).toBeUndefined();
  });

  // Not dead-lettered: the row still claims, flagged for the worker to refuse.
  it('marks a job whose stored grant cannot be decoded rather than reading it as absent', async () => {
    const directory = mkdtempSync(join(tmpdir(), 'lictor-queue-'));
    const path = join(directory, 'queue.sqlite');
    await Effect.runPromise(
      Effect.scoped(
        Effect.gen(function* () {
          const queue = yield* WorkQueue;
          yield* queue.enqueue(work('undecodable'));
        }).pipe(Effect.provide(queueLayer(path))),
      ),
    );
    const database = new Database(path);
    database.query('UPDATE jobs SET grant = ? WHERE id = 1').run('{"version":99,"nope":true}');
    database.close();

    try {
      const claimed = await Effect.runPromise(
        Effect.scoped(
          Effect.gen(function* () {
            const queue = yield* WorkQueue;
            return yield* queue.claim;
          }).pipe(Effect.provide(queueLayer(path))),
        ),
      );

      expect(claimed?.work.deliveryId).toBe('undecodable');
      expect(claimed?.grant).toBeUndefined();
      expect(claimed?.grantUnreadable).toBe(true);
    } finally {
      rmSync(directory, { recursive: true, force: true });
    }
  });

  // The v14 fast path returns before the migration body, so a deployed database
  // reaches the new column only if the guard names it. Miss that and nothing
  // fails on upgrade: the daemon starts, and every statement naming `grant`
  // dies afterwards.
  it('adds the grant column to a database already stamped version 14', async () => {
    const directory = mkdtempSync(join(tmpdir(), 'lictor-queue-'));
    const path = join(directory, 'queue.sqlite');
    await Effect.runPromise(
      Effect.scoped(
        Effect.gen(function* () {
          const queue = yield* WorkQueue;
          yield* queue.enqueue(work('carried'));
        }).pipe(Effect.provide(queueLayer(path))),
      ),
    );
    const database = new Database(path);
    database.exec('ALTER TABLE jobs DROP COLUMN grant');
    database.exec('PRAGMA user_version = 14');
    database.close();

    try {
      const result = await Effect.runPromise(
        Effect.scoped(
          Effect.gen(function* () {
            const queue = yield* WorkQueue;
            return yield* queue.job(1);
          }).pipe(Effect.provide(queueLayer(path))),
        ),
      );

      expect(result?.work.deliveryId).toBe('carried');
      expect(result?.grant).toBeUndefined();
      const after = new Database(path);
      expect(
        (after.query('PRAGMA table_info(jobs)').all() as { name: string }[]).map(
          (column) => column.name,
        ),
      ).toContain('grant');
      expect(
        (after.query('PRAGMA user_version').get() as { user_version: number }).user_version,
      ).toBe(18);
      after.close();
    } finally {
      rmSync(directory, { recursive: true, force: true });
    }
  });

  // The case the presence checks exist for, and the one the stamp cannot catch:
  // `narrowing` ships without a version bump, so a database already carrying the
  // current stamp is exactly where it is missing. Miss it in the guard and the
  // fast path returns before the ALTER, and every statement naming the column
  // dies afterwards.
  it('adds the narrowing column to a database already carrying the current stamp', async () => {
    const directory = mkdtempSync(join(tmpdir(), 'lictor-narrowing-'));
    const path = join(directory, 'queue.sqlite');
    try {
      await Effect.runPromise(
        Effect.scoped(
          Effect.gen(function* () {
            const queue = yield* WorkQueue;
            yield* queue.enqueue(work('carried'));
          }).pipe(Effect.provide(queueLayer(path))),
        ),
      );
      const stripped = new Database(path);
      stripped.exec('ALTER TABLE jobs DROP COLUMN narrowing');
      stripped.close();

      const result = await Effect.runPromise(
        Effect.scoped(
          Effect.gen(function* () {
            const queue = yield* WorkQueue;
            return yield* queue.job(1);
          }).pipe(Effect.provide(queueLayer(path))),
        ),
      );

      expect(result?.work.deliveryId).toBe('carried');
      expect(result?.narrowing).toBeUndefined();
      const repaired = new Database(path);
      const columns = (repaired.query('PRAGMA table_info(jobs)').all() as { name: string }[]).map(
        (column) => column.name,
      );
      const stamp = (repaired.query('PRAGMA user_version').get() as { user_version: number })
        .user_version;
      repaired.close();

      expect(columns).toContain('narrowing');
      // Diagnostic column, so a daemon rolled back past it still starts. The
      // stamp is the current one.
      expect(stamp).toBe(18);
    } finally {
      rmSync(directory, { recursive: true, force: true });
    }
  });

  // 18 is the stamp that already claims the column: only the fast-path presence
  // check keeps it from returning before the ALTER.
  it.each([17, 18])(
    'repairs a version-%i database missing the retry base, keeping spent attempts',
    async (version) => {
      const directory = mkdtempSync(join(tmpdir(), 'lictor-retry-base-'));
      const path = join(directory, 'queue.sqlite');
      try {
        await Effect.runPromise(
          Effect.scoped(
            Effect.gen(function* () {
              const queue = yield* WorkQueue;
              yield* queue.enqueue(work('pre-retry-base'));
              yield* queue.claim;
            }).pipe(Effect.provide(queueLayer(path))),
          ),
        );
        const stripped = new Database(path);
        stripped.exec('ALTER TABLE jobs DROP COLUMN retry_base');
        stripped.exec(`PRAGMA user_version = ${version}`);
        stripped.close();

        const result = await Effect.runPromise(
          Effect.scoped(
            Effect.gen(function* () {
              const queue = yield* WorkQueue;
              return yield* queue.job(1);
            }).pipe(Effect.provide(queueLayer(path))),
          ),
        );

        // An attempt spent before the column existed still counts against the budget.
        expect(result).toMatchObject({ attempts: 1, attemptsSpent: 1 });
        const repaired = new Database(path);
        const stamp = (repaired.query('PRAGMA user_version').get() as { user_version: number })
          .user_version;
        repaired.close();
        expect(stamp).toBe(18);
      } finally {
        rmSync(directory, { recursive: true, force: true });
      }
    },
  );

  it.each([
    ['a question the outbox actually sent', 1, 'delivered', 500],
    ['a question the outbox never attempted', 0, 'pending', undefined],
    ['a question policy refused to publish', 0, 'blocked', undefined],
  ])(
    'carries the old send gate across the upgrade: %s',
    async (_name, attempts, status, askedAt) => {
      // `question_asked_at` is the only gate left. Backfilling a row that never
      // reached the thread arms an invisible question, and the next trusted
      // reply on that thread is consumed as its answer.
      const directory = mkdtempSync(join(tmpdir(), 'lictor-backfill-'));
      const path = join(directory, 'queue.sqlite');
      try {
        await Effect.runPromise(
          Effect.scoped(
            Effect.gen(function* () {
              const queue = yield* WorkQueue;
              const { jobId } = yield* queue.enqueue(work('upgraded'));
              const claimed = yield* queue.claim;
              yield* queue.park({
                jobId,
                attemptNumber: claimed?.attempts ?? 1,
                repository: 'edloidas/lictor',
                subjectNumber: 17,
                question: 'which branch?',
                answerers: ['edloidas'],
                askedAt: 1000,
                expiresAt: Date.now() + 3_600_000,
              });
            }).pipe(Effect.provide(queueLayer(path))),
          ),
        );

        // Rewind to what the previous schema held: the question's state lived
        // in an outbox row, and `jobs` carried no `question_asked_at`.
        const stripped = new Database(path);
        stripped.exec('ALTER TABLE jobs DROP COLUMN question_asked_at');
        stripped
          .query(
            `INSERT INTO outbox (message_id, job_id, attempt, repository, subject_number,
               outcome, note, status, attempts, available_at, created_at, updated_at)
             SELECT question_id, id, 1, 'edloidas/lictor', 17, 'needs_input', 'which branch?',
               ?, ?, 0, 500, 500 FROM jobs WHERE id = 1`,
          )
          .run(status, attempts);
        stripped.close();

        const found = await Effect.runPromise(
          Effect.scoped(
            Effect.gen(function* () {
              const queue = yield* WorkQueue;
              return yield* queue.pendingQuestion('edloidas/lictor', 'issue', 17);
            }).pipe(Effect.provide(queueLayer(path))),
          ),
        );

        // Dated from the row that published it, so a reply older than the
        // question still cannot answer it; absent entirely where it never did.
        expect(found?.askedAt).toBe(askedAt);
      } finally {
        rmSync(directory, { recursive: true, force: true });
      }
    },
  );

  it('refuses a database created by a newer queue schema', async () => {
    const directory = mkdtempSync(join(tmpdir(), 'lictor-queue-'));
    const path = join(directory, 'queue.sqlite');
    const database = new Database(path, { create: true });
    database.exec('PRAGMA user_version = 19');
    database.close();

    try {
      const exit = await Effect.runPromise(
        Effect.exit(
          Effect.scoped(
            Effect.gen(function* () {
              const queue = yield* WorkQueue;
              return yield* queue.counts;
            }).pipe(Effect.provide(queueLayer(path))),
          ),
        ),
      );

      expect(exit._tag).toBe('Failure');
      // The message, not just failure: falling through past an unrecognised
      // stamp into the migration body would die on an ALTER against a table it
      // never created, reading as a corrupt database rather than a newer one.
      expect(exit._tag === 'Failure' ? wrappedMessage(exit.cause) : '').toContain(
        'Unsupported queue schema version 19',
      );
    } finally {
      rmSync(directory, { recursive: true, force: true });
    }
  });

  it('rejects a second live daemon owner for one database', async () => {
    const directory = mkdtempSync(join(tmpdir(), 'lictor-owner-'));
    const path = join(directory, 'queue.sqlite');
    const logged: string[] = [];
    try {
      const { claimedPid, exit } = await Effect.runPromise(
        Effect.scoped(
          Effect.gen(function* () {
            yield* WorkQueue;
            // Re-pointed at a foreign live pid rather than stamped from
            // nothing, so the row under test is one the claim path really
            // wrote — read before the overwrite, since a claim recording no pid
            // would otherwise refuse on the number this test just supplied.
            const claimedPid = yield* Effect.sync(() => {
              const database = new Database(path);
              const row = database
                .query('SELECT pid FROM daemon_owner WHERE singleton = 1')
                .get() as { readonly pid: number | null };
              database.exec('UPDATE daemon_owner SET pid = 1 WHERE singleton = 1');
              database.close();
              return row.pid;
            });
            const exit = yield* Effect.exit(
              Effect.scoped(Effect.provide(WorkQueue, Layer.fresh(queueLayer(path)))).pipe(
                Effect.provide(
                  Logger.layer([
                    Logger.make<unknown, void>(({ message }) => {
                      logged.push(String(message));
                    }),
                  ]),
                ),
              ),
            );
            return { claimedPid, exit };
          }).pipe(Effect.provide(queueLayer(path))),
        ),
      );
      expect(claimedPid).toBe(process.pid);
      expect(exit._tag).toBe('Failure');
      // The pid, not just the operation name: an operator who cannot see which
      // process holds the directory has nothing to act on.
      expect(logged.join('\n')).toContain('pid 1,');
    } finally {
      rmSync(directory, { recursive: true, force: true });
    }
  });

  /** The ownership row as it stands, read through a handle of the test's own. */
  const readOwner = (path: string) => {
    const database = new Database(path);
    const row = database
      .query('SELECT owner_id AS ownerId, pid FROM daemon_owner WHERE singleton = 1')
      .get() as { readonly ownerId: string; readonly pid: number | null } | null;
    database.close();
    return row;
  };

  /** The process groups recorded in a database, read through its own handle. */
  const readGroups = (path: string): number[] => {
    const database = new Database(path);
    const rows = database.query('SELECT pgid FROM agent_processes ORDER BY pgid').all() as {
      readonly pgid: number;
    }[];
    database.close();
    return rows.map((row) => row.pgid);
  };

  /**
   * Stamps a synthetic owner row onto an initialized database, then reports
   * what a fresh daemon makes of it. Building the queue once creates the
   * schema; releasing that scope clears the row it claimed for itself.
   */
  const claimAgainstOwner = async (owner: {
    readonly pid: number | null;
    readonly expiresAt: number;
  }) => {
    const directory = mkdtempSync(join(tmpdir(), 'lictor-owner-'));
    const path = join(directory, 'queue.sqlite');
    const logged: string[] = [];
    try {
      await Effect.runPromise(Effect.scoped(Effect.provide(WorkQueue, queueLayer(path))));
      const database = new Database(path);
      database
        .query(
          `INSERT INTO daemon_owner (singleton, owner_id, heartbeat_at, expires_at, pid)
           VALUES (1, 'other-daemon', ?, ?, ?)`,
        )
        .run(owner.expiresAt - 30_000, owner.expiresAt, owner.pid);
      database.close();
      const exit = await Effect.runPromise(
        Effect.exit(
          Effect.scoped(
            // Read from inside the scope, through a handle of its own: the
            // release deletes the row, so a claim that recorded a wrong pid is
            // indistinguishable from a right one once the scope has closed.
            Effect.gen(function* () {
              yield* WorkQueue;
              return readOwner(path);
            }).pipe(Effect.provide(queueLayer(path))),
          ).pipe(
            Effect.provide(
              Logger.layer([
                Logger.make<unknown, void>(({ message }) => {
                  logged.push(String(message));
                }),
              ]),
            ),
          ),
        ),
      );
      return { exit, logged, recorded: exit._tag === 'Success' ? exit.value : undefined };
    } finally {
      rmSync(directory, { recursive: true, force: true });
    }
  };

  // pid 1 is alive and is not ours, and `kill(1, 0)` unprivileged fails with
  // `EPERM` rather than `ESRCH` — the answer that must not read as dead.
  it('refuses an owner whose lease lapsed while its process is still alive', async () => {
    const { exit, logged } = await claimAgainstOwner({ pid: 1, expiresAt: Date.now() - 60_000 });

    expect(exit._tag).toBe('Failure');
    expect(logged.join('\n')).toContain('pid 1,');
  });

  it('takes over from an owner whose process is gone', async () => {
    const { exit, recorded } = await claimAgainstOwner({
      pid: Bun.spawnSync(['true']).pid,
      expiresAt: Date.now() - 60_000,
    });

    expect(exit._tag).toBe('Success');
    // Every later ownership decision reads this pid; recorded wrong or absent,
    // `ownerIsGone` has only the grace left to go on.
    expect(recorded?.pid).toBe(process.pid);
    expect(recorded?.ownerId).not.toBe('other-daemon');
  });

  it('takes over a lapsed lease once it is past the takeover grace', async () => {
    const { exit } = await claimAgainstOwner({ pid: 1, expiresAt: Date.now() - 11 * 60_000 });

    expect(exit._tag).toBe('Success');
  });

  it('takes over a record that holds its own pid', async () => {
    const { exit } = await claimAgainstOwner({
      pid: process.pid,
      expiresAt: Date.now() - 60_000,
    });

    expect(exit._tag).toBe('Success');
  });

  // The watch-mode reload: `bun --watch` re-executes the image in place, so no
  // finalizer releases the row and the lease it left behind is still live.
  it('takes over a record that holds its own pid before the lease lapses', async () => {
    const { exit } = await claimAgainstOwner({
      pid: process.pid,
      expiresAt: Date.now() + 30_000,
    });

    expect(exit._tag).toBe('Success');
  });

  it('refuses a record whose pid is unrecorded until the grace passes', async () => {
    const { exit, logged } = await claimAgainstOwner({
      pid: null,
      expiresAt: Date.now() - 60_000,
    });

    expect(exit._tag).toBe('Failure');
    expect(logged.join('\n')).toContain('pid unrecorded');
  });

  it('takes over a record whose pid is unrecorded once the grace passes', async () => {
    const { exit } = await claimAgainstOwner({ pid: null, expiresAt: Date.now() - 11 * 60_000 });

    expect(exit._tag).toBe('Success');
  });

  // The state the presence checks exist for: a database carrying the current
  // stamp while its table lacks the column. Without the repair, claiming
  // ownership tries an INSERT naming a column that is not there, which reads
  // as a corrupt database rather than an old one.
  it('adds the daemon owner pid column to a database that carries the stamp without it', async () => {
    const directory = mkdtempSync(join(tmpdir(), 'lictor-owner-'));
    const path = join(directory, 'queue.sqlite');
    try {
      await Effect.runPromise(Effect.scoped(Effect.provide(WorkQueue, queueLayer(path))));
      const stripped = new Database(path);
      stripped.exec('ALTER TABLE daemon_owner DROP COLUMN pid');
      stripped.exec('PRAGMA user_version = 14');
      stripped.close();

      const exit = await Effect.runPromise(
        Effect.exit(Effect.scoped(Effect.provide(WorkQueue, queueLayer(path)))),
      );

      const repaired = new Database(path);
      const columns = (
        repaired.query('PRAGMA table_info(daemon_owner)').all() as { name: string }[]
      ).map((column) => column.name);
      repaired.close();

      expect(exit._tag).toBe('Success');
      expect(columns).toContain('pid');
    } finally {
      rmSync(directory, { recursive: true, force: true });
    }
  });

  /**
   * The takeover grace, and the moment the claim reads as its `now`. The fixtures
   * below are offsets from that moment, which is the only way to sit a row
   * exactly on a boundary: the claim reads `Clock.currentTimeMillis`, so a
   * fixture built from `Date.now()` lands a few milliseconds off it, and both
   * comparisons survive being flipped.
   */
  const graceMs = 10 * 60_000;
  const claimNow = 3_600_000;

  /**
   * A pid belonging to nothing, checked rather than assumed. A recycled number
   * reads as alive, which silently turns a case about the lease into a case
   * about liveness and passes for the wrong reason.
   */
  const reapedPid = (): number => {
    const pid = Bun.spawnSync(['true']).pid;
    // `processAlive`, not a bare `toThrow()`: it reads `EPERM` as alive on
    // purpose, so a reused number throws here while the claim sees a live owner
    // and the lease case below passes on the arm it means to exclude.
    expect(processAlive(pid)).toBe(false);
    return pid;
  };

  /**
   * Claims against a synthetic owner on a clock the test holds still, reporting
   * the fatal log beside the exit.
   *
   * The exit tag alone cannot grade these: a refusal and the claim's
   * zero-change guard are both `Failure`, and at exactly `expires_at === now`
   * reading the lease as `>` moves the refusal from the first to the second —
   * a real regression a tag assertion passes.
   */
  const claimAtBoundary = (owner: { readonly pid: number | null; readonly offsetMs: number }) => {
    const directory = mkdtempSync(join(tmpdir(), 'lictor-owner-'));
    const path = join(directory, 'queue.sqlite');
    const logged: string[] = [];
    return Effect.runPromise(
      Effect.gen(function* () {
        yield* Effect.scoped(Effect.provide(WorkQueue, queueLayer(path)));
        yield* TestClock.adjust(claimNow);
        const expiresAt = claimNow + owner.offsetMs;
        yield* Effect.sync(() => {
          const database = new Database(path);
          database
            .query(
              `INSERT INTO daemon_owner (singleton, owner_id, heartbeat_at, expires_at, pid)
               VALUES (1, 'other-daemon', ?, ?, ?)`,
            )
            .run(expiresAt - 30_000, expiresAt, owner.pid);
          database.close();
        });
        const exit = yield* Effect.exit(
          Effect.scoped(Effect.provide(WorkQueue, queueLayer(path))).pipe(
            Effect.provide(
              Logger.layer([
                Logger.make<unknown, void>(({ message }) => {
                  logged.push(String(message));
                }),
              ]),
            ),
          ),
        );
        return { tag: exit._tag, logged: logged.join('\n') };
      }).pipe(
        Effect.provide(TestClock.layer()),
        Effect.ensuring(Effect.sync(() => rmSync(directory, { recursive: true, force: true }))),
      ),
    );
  };

  const refusedTheOwner = 'Another Lictor daemon owns this database';

  // Exactly on the grace, not a millisecond past it: `>` and `>=` differ only
  // here, and both leave the suite green anywhere else.
  it('refuses a live owner still exactly on the takeover grace', async () => {
    const result = await claimAtBoundary({ pid: 1, offsetMs: -graceMs });

    expect(result.tag).toBe('Failure');
    expect(result.logged).toContain(refusedTheOwner);
  });

  it('takes over a live owner one millisecond past the takeover grace', async () => {
    const result = await claimAtBoundary({ pid: 1, offsetMs: -graceMs - 1 });

    expect(result.tag).toBe('Success');
  });

  it('refuses an unrecorded pid still exactly on the takeover grace', async () => {
    const result = await claimAtBoundary({ pid: null, offsetMs: -graceMs });

    expect(result.tag).toBe('Failure');
    expect(result.logged).toContain(refusedTheOwner);
  });

  it('takes over an unrecorded pid one millisecond past the takeover grace', async () => {
    const result = await claimAtBoundary({ pid: null, offsetMs: -graceMs - 1 });

    expect(result.tag).toBe('Success');
  });

  // A lease expiring this instant has not expired. The pid is reaped, so the
  // lease is the only thing left refusing — and it has to be the thing that
  // refuses, not the guarded write discovering the same boundary in SQL.
  it('refuses an owner whose lease expires exactly now', async () => {
    const result = await claimAtBoundary({ pid: reapedPid(), offsetMs: 0 });

    expect(result.tag).toBe('Failure');
    expect(result.logged).toContain(refusedTheOwner);
  });

  it('takes over an owner whose lease expired one millisecond ago', async () => {
    const result = await claimAtBoundary({ pid: reapedPid(), offsetMs: -1 });

    expect(result.tag).toBe('Success');
  });

  /**
   * The claim's own write, against a row that changed after the read admitted
   * it. Called directly because nothing else can produce that state: every row
   * the read admits satisfies this `WHERE`, so in a running daemon only a
   * second process writing between the two statements makes the count zero, and
   * the loud failure is all that keeps this one from serving a database it does
   * not own.
   */
  it('refuses to take an ownership row a foreign owner holds unexpired', async () => {
    const directory = mkdtempSync(join(tmpdir(), 'lictor-owner-'));
    const path = join(directory, 'queue.sqlite');
    try {
      await Effect.runPromise(Effect.scoped(Effect.provide(WorkQueue, queueLayer(path))));
      const database = new Database(path);
      database
        .query(
          `INSERT INTO daemon_owner (singleton, owner_id, heartbeat_at, expires_at, pid)
           VALUES (1, 'foreign-daemon', ?, ?, 1)`,
        )
        .run(Date.now(), Date.now() + 30_000);

      expect(() => claimOwnerRow(database, 'ours', Date.now())).toThrow(
        'Another Lictor daemon claimed this database first',
      );
      const after = readOwner(path);
      database.close();

      expect(after?.ownerId).toBe('foreign-daemon');
    } finally {
      rmSync(directory, { recursive: true, force: true });
    }
  });

  // An unexpired lease still refuses on its own: the probe only ever adds a
  // reason to refuse, never removes one.
  it('refuses an owner whose lease has not lapsed', async () => {
    const { exit, logged } = await claimAgainstOwner({ pid: 1, expiresAt: Date.now() + 30_000 });

    expect(exit._tag).toBe('Failure');
    expect(logged.join('\n')).toContain('pid 1,');
  });

  /**
   * Leaves the state a `bun --watch` reload leaves: the row this pid claimed is
   * still there with a live lease, and so is the job it was running, because
   * nothing ran a finalizer. Written through a second handle rather than by
   * releasing a scope, which is exactly the cleanup that does not happen.
   */
  const stranded = (path: string, setUp: (database: Database) => void) => {
    const database = new Database(path);
    database
      .query(
        `INSERT INTO daemon_owner (singleton, owner_id, heartbeat_at, expires_at, pid)
         VALUES (1, 'previous-daemon', ?, ?, ?)`,
      )
      .run(Date.now(), Date.now() + 30_000, process.pid);
    setUp(database);
    database.close();
  };

  it('reclaims the displaced owner’s running jobs while their leases are still live', async () => {
    const directory = mkdtempSync(join(tmpdir(), 'lictor-owner-'));
    const path = join(directory, 'queue.sqlite');
    try {
      await Effect.runPromise(
        Effect.scoped(
          Effect.gen(function* () {
            const queue = yield* WorkQueue;
            yield* queue.enqueue(work('stranded'));
          }).pipe(Effect.provide(queueLayer(path))),
        ),
      );
      stranded(path, (database) => {
        database
          .query(
            `UPDATE jobs SET status = 'running', attempts = 1, worker_id = 'previous-daemon',
               claimed_at = ?, lease_expires_at = ? WHERE id = 1`,
          )
          .run(Date.now(), Date.now() + 60_000);
      });

      const job = await Effect.runPromise(
        Effect.scoped(
          Effect.flatMap(WorkQueue, (queue) => queue.job(1)).pipe(Effect.provide(queueLayer(path))),
        ),
      );

      // Without the worker arm this row waits out its live lease and only
      // `recoverStale` frees it, a minute into a daemon that is already serving.
      expect(job?.status).toBe('interrupted');
      expect(job?.workerId).toBeUndefined();
    } finally {
      rmSync(directory, { recursive: true, force: true });
    }
  });

  /** Polls until a pid names nothing, or the deadline passes. */
  const awaitGone = async (pid: number, budgetMs = 5000): Promise<boolean> => {
    const deadline = Date.now() + budgetMs;
    while (Date.now() < deadline) {
      if (!processAlive(pid)) return true;
      await Bun.sleep(25);
    }
    return false;
  };

  /**
   * A detached shell holding a `sleep` of its own, and the grandchild's pid.
   *
   * ! The grandchild is what makes this a test of the signal's *group*. A lone
   * ! detached child leads a group whose only member is itself, so a bare-pid
   * ! kill reaches it identically and the distinction the reap rests on goes
   * ! unmeasured. Signal the group and both die; signal the pid and the
   * ! grandchild is orphaned and runs on — which is the production failure.
   */
  const orphanedGroup = async (directory: string) => {
    const marker = join(directory, 'grandchild.pid');
    const leader = Bun.spawn(['sh', '-c', `sleep 30 & echo $! > ${marker}; wait`], {
      detached: true,
      stdout: 'ignore',
      stderr: 'ignore',
    });
    const deadline = Date.now() + 5000;
    while (Date.now() < deadline && !existsSync(marker)) await Bun.sleep(25);
    const grandchild = Number(readFileSync(marker, 'utf8').trim());
    expect(grandchild).toBeGreaterThan(1);
    return { leader, grandchild };
  };

  it('kills the agent process groups a displaced owner left recorded', async () => {
    const directory = mkdtempSync(join(tmpdir(), 'lictor-owner-'));
    const path = join(directory, 'queue.sqlite');
    const { leader, grandchild } = await orphanedGroup(directory);
    try {
      await Effect.runPromise(Effect.scoped(Effect.provide(WorkQueue, queueLayer(path))));
      stranded(path, (database) => {
        database
          .query('INSERT INTO agent_processes (pgid, owner_id, started_at) VALUES (?, ?, ?)')
          .run(leader.pid, 'previous-daemon', Date.now());
      });

      await Effect.runPromise(Effect.scoped(Effect.provide(WorkQueue, queueLayer(path))));

      const leaderGone = await awaitGone(leader.pid);
      const grandchildGone = await awaitGone(grandchild);
      const remaining = readGroups(path);

      expect(leaderGone).toBe(true);
      expect(grandchildGone).toBe(true);
      expect(remaining).toEqual([]);
    } finally {
      leader.kill('SIGKILL');
      try {
        process.kill(grandchild, 'SIGKILL');
      } catch {
        // Already reaped, which is what the assertions above expect.
      }
      rmSync(directory, { recursive: true, force: true });
    }
    // The reap's SIGTERM grace is a real two seconds against bun's 5s default.
  }, 20_000);

  /**
   * A record older than the boot names nothing this daemon started, so the
   * bystander must survive untouched. See `bootedAt` for why.
   */
  it('deletes a recorded group predating the boot instead of signalling it', async () => {
    const directory = mkdtempSync(join(tmpdir(), 'lictor-owner-'));
    const path = join(directory, 'queue.sqlite');
    const bystander = Bun.spawn(['sleep', '30'], { detached: true, stdout: 'ignore' });
    try {
      await Effect.runPromise(Effect.scoped(Effect.provide(WorkQueue, queueLayer(path))));
      stranded(path, (database) => {
        database
          .query('INSERT INTO agent_processes (pgid, owner_id, started_at) VALUES (?, ?, ?)')
          // One second before this machine booted, which no record written by a
          // daemon running on it can be.
          .run(bystander.pid, 'previous-daemon', Date.now() - uptime() * 1000 - 1000);
      });

      await Effect.runPromise(Effect.scoped(Effect.provide(WorkQueue, queueLayer(path))));

      expect(processAlive(bystander.pid)).toBe(true);
      expect(readGroups(path)).toEqual([]);
    } finally {
      bystander.kill('SIGKILL');
      rmSync(directory, { recursive: true, force: true });
    }
  });

  /**
   * The daemon surviving a row that names its own pid — deleted, not signalled.
   *
   * Asserts the outcome, not the guard: `kill(-pid)` reaches a group only
   * where the daemon leads one, which a test runner does not, so the guard and
   * its absence both end in `ESRCH` here. Kept because the self-kill was
   * measured on a process that did lead its group, and reproducing that needs
   * `setsid` — Linux-only, so pinning it would cost the macOS run.
   */
  it('deletes a recorded group holding the daemon’s own pid rather than signalling it', async () => {
    const directory = mkdtempSync(join(tmpdir(), 'lictor-owner-'));
    const path = join(directory, 'queue.sqlite');
    try {
      await Effect.runPromise(Effect.scoped(Effect.provide(WorkQueue, queueLayer(path))));
      stranded(path, (database) => {
        database
          .query('INSERT INTO agent_processes (pgid, owner_id, started_at) VALUES (?, ?, ?)')
          .run(process.pid, 'previous-daemon', Date.now());
      });

      const exit = await Effect.runPromise(
        Effect.exit(Effect.scoped(Effect.provide(WorkQueue, queueLayer(path)))),
      );

      // Alive to assert it at all, which is the point: the mutant dies here.
      expect(processAlive(process.pid)).toBe(true);
      expect(exit._tag).toBe('Success');
      expect(readGroups(path)).toEqual([]);
    } finally {
      rmSync(directory, { recursive: true, force: true });
    }
  });

  /**
   * The second pgid is never forgotten, so it is the only thing that proves
   * the release clears what this owner still holds.
   */
  it('records and forgets an agent process group against the running owner', async () => {
    const directory = mkdtempSync(join(tmpdir(), 'lictor-owner-'));
    const path = join(directory, 'queue.sqlite');
    try {
      const seen = await Effect.runPromise(
        Effect.scoped(
          Effect.gen(function* () {
            const queue = yield* WorkQueue;
            yield* queue.registerAgentProcess(4242);
            yield* queue.registerAgentProcess(4243);
            const recorded = readGroups(path);
            yield* queue.forgetAgentProcess(4242);
            return { recorded, afterForget: readGroups(path) };
          }).pipe(Effect.provide(queueLayer(path))),
        ),
      );

      expect(seen.recorded).toEqual([4242, 4243]);
      expect(seen.afterForget).toEqual([4243]);
      // Past the scope: the release owes the table the rows this owner kept.
      expect(readGroups(path)).toEqual([]);
    } finally {
      rmSync(directory, { recursive: true, force: true });
    }
  });

  /**
   * The log order is what pins the reap-before-requeue rule; see
   * `reapOrphanedAgents` for why that order is the fix rather than a detail.
   */
  it('kills the orphaned agents before returning their jobs to the queue', async () => {
    const directory = mkdtempSync(join(tmpdir(), 'lictor-owner-'));
    const path = join(directory, 'queue.sqlite');
    const logged: string[] = [];
    const orphan = Bun.spawn(['sleep', '30'], { detached: true, stdout: 'ignore' });
    try {
      await Effect.runPromise(
        Effect.scoped(
          Effect.gen(function* () {
            const queue = yield* WorkQueue;
            yield* queue.enqueue(work('ordered'));
          }).pipe(Effect.provide(queueLayer(path))),
        ),
      );
      stranded(path, (database) => {
        database
          .query(
            `UPDATE jobs SET status = 'running', attempts = 1, worker_id = 'previous-daemon',
               claimed_at = ?, lease_expires_at = ? WHERE id = 1`,
          )
          .run(Date.now(), Date.now() + 60_000);
        database
          .query('INSERT INTO agent_processes (pgid, owner_id, started_at) VALUES (?, ?, ?)')
          .run(orphan.pid, 'previous-daemon', Date.now());
      });

      await Effect.runPromise(
        Effect.scoped(Effect.provide(WorkQueue, queueLayer(path))).pipe(
          Effect.provide(
            Logger.layer([
              Logger.make<unknown, void>(({ message }) => {
                logged.push(String(message));
              }),
            ]),
          ),
        ),
      );

      const killed = logged.indexOf('Reaping agents a previous daemon left behind');
      const recovered = logged.indexOf('Recovered interrupted work');

      expect(killed).toBeGreaterThanOrEqual(0);
      expect(recovered).toBeGreaterThanOrEqual(0);
      expect(killed).toBeLessThan(recovered);
    } finally {
      orphan.kill('SIGKILL');
      rmSync(directory, { recursive: true, force: true });
    }
  }, 20_000);

  // The v14 fast path returns before the migration body, so a deployed database
  // reaches a table added after it only if the guard names that table too.
  it('adds the agent process table to a database already stamped version 14', async () => {
    const directory = mkdtempSync(join(tmpdir(), 'lictor-queue-'));
    const path = join(directory, 'queue.sqlite');
    try {
      await Effect.runPromise(Effect.scoped(Effect.provide(WorkQueue, queueLayer(path))));
      const stripped = new Database(path);
      stripped.exec('DROP TABLE agent_processes');
      stripped.exec('PRAGMA user_version = 14');
      stripped.close();

      const exit = await Effect.runPromise(
        Effect.exit(Effect.scoped(Effect.provide(WorkQueue, queueLayer(path)))),
      );

      const repaired = new Database(path);
      const tables = (
        repaired.query("SELECT name FROM sqlite_master WHERE type = 'table'").all() as {
          name: string;
        }[]
      ).map((table) => table.name);
      const stamp = (repaired.query('PRAGMA user_version').get() as { user_version: number })
        .user_version;
      repaired.close();

      expect(exit._tag).toBe('Success');
      expect(tables).toContain('agent_processes');
      // Re-stamped as well as repaired: a migration that creates the table and
      // leaves the stamp behind runs its whole body again on every open.
      expect(stamp).toBe(18);
    } finally {
      rmSync(directory, { recursive: true, force: true });
    }
  });

  it('dead-letters an expired claim at the attempt limit', async () => {
    const counts = await Effect.runPromise(
      Effect.scoped(
        Effect.gen(function* () {
          const queue = yield* WorkQueue;
          yield* queue.enqueue(work('delivery-dead'));
          const claimed = yield* queue.claim;
          yield* queue.recoverStale((claimed?.leaseExpiresAt ?? 0) + 1);
          return yield* queue.counts;
        }).pipe(
          Effect.provide(
            WorkQueue.layer.pipe(
              Layer.provide(
                Layer.succeed(LictorConfig, { ...config(':memory:'), workerMaxAttempts: 1 }),
              ),
            ),
          ),
        ),
      ),
    );
    expect(counts.dead_letter).toBe(1);
  });

  it('dead-letters a corrupt stored payload without wedging the queue', async () => {
    const directory = mkdtempSync(join(tmpdir(), 'lictor-poison-'));
    const path = join(directory, 'queue.sqlite');
    try {
      const counts = await Effect.runPromise(
        Effect.scoped(
          Effect.gen(function* () {
            const queue = yield* WorkQueue;
            yield* Effect.sync(() => {
              const writer = new Database(path);
              writer
                .query(
                  `INSERT INTO jobs (delivery_id, interaction_id, payload, status, available_at, created_at, updated_at)
                   VALUES ('poison', 'poison', '{}', 'pending', 0, 0, 0)`,
                )
                .run();
              writer.close();
            });
            expect(yield* queue.claim).toBeUndefined();
            return yield* queue.counts;
          }).pipe(Effect.provide(queueLayer(path))),
        ),
      );
      expect(counts.dead_letter).toBe(1);
    } finally {
      rmSync(directory, { recursive: true, force: true });
    }
  });

  // Liveness feeds the sweep predicate, where absence means deletable. The
  // result must therefore be exhaustive over every non-terminal status — a
  // page cap here would name live sessions dead — while every terminal
  // status is absent. Live ids span both ends of the table so a
  // newest-first limit of any small size would miss one. `recoverStale`
  // recovers every stale running job, so the interrupted fixture lives in a
  // scope of its own rather than beside the others.
  it('lists live job ids exhaustively across non-terminal statuses', async () => {
    const result = await run(
      Effect.gen(function* () {
        const queue = yield* WorkQueue;
        const now = yield* Clock.currentTimeMillis;

        // Dead-letter first: its recovery passes would flip any other
        // running job, so nothing else may be running yet.
        yield* queue.enqueue(work('j-dead'));
        for (let cycle = 0; cycle < 3; cycle++) {
          const claimed = yield* queue.claim;
          yield* queue.recoverStale((claimed?.leaseExpiresAt ?? 0) + 1);
        }

        yield* queue.enqueue(work('j-running'));
        const running = yield* queue.claim;

        yield* queue.enqueue(work('j-completed'));
        const completed = yield* queue.claim;
        yield* queue.complete(completed?.id ?? -1, completed?.attempts ?? -1, 'done');

        yield* queue.enqueue(work('j-failed'));
        const failed = yield* queue.claim;
        yield* queue.fail(failed?.id ?? -1, failed?.attempts ?? -1, 'final');

        yield* queue.enqueue(work('j-retry'));
        const retried = yield* queue.claim;
        yield* queue.fail(retried?.id ?? -1, retried?.attempts ?? -1, 'temporary', now + 60_000);

        const pending = yield* queue.enqueue(work('j-pending'));

        return {
          live: yield* queue.liveJobIds,
          counts: yield* queue.counts,
          liveIds: [pending.jobId, running?.id, retried?.id].filter(
            (id): id is number => id !== undefined,
          ),
          deadIds: [completed?.id, failed?.id].filter((id): id is number => id !== undefined),
        };
      }),
    );

    expect(result.counts).toMatchObject({
      pending: 1,
      running: 1,
      retry: 1,
      completed: 1,
      failed: 1,
      dead_letter: 1,
    });
    expect(result.live).toEqual(new Set(result.liveIds));
    for (const id of result.deadIds) {
      expect(result.live.has(id)).toBe(false);
    }

    const interruptedResult = await run(
      Effect.gen(function* () {
        const queue = yield* WorkQueue;
        yield* queue.enqueue(work('j-interrupted'));
        const claimed = yield* queue.claim;
        yield* queue.recoverStale((claimed?.leaseExpiresAt ?? 0) + 1);
        return { live: yield* queue.liveJobIds, counts: yield* queue.counts };
      }),
    );
    expect(interruptedResult.counts).toMatchObject({ interrupted: 1 });
    expect(interruptedResult.live.size).toBe(1);
  });

  it('prunes completed jobs at the retention boundary and reports size', async () => {
    const directory = mkdtempSync(join(tmpdir(), 'lictor-maintenance-'));
    const path = join(directory, 'queue.sqlite');
    try {
      const result = await Effect.runPromise(
        Effect.scoped(
          Effect.gen(function* () {
            const queue = yield* WorkQueue;
            yield* queue.enqueue(work('delivery-prune'));
            const job = yield* queue.claim;
            yield* queue.complete(job?.id ?? -1, job?.attempts ?? -1, 'done');
            const now = yield* Clock.currentTimeMillis;
            yield* queue.maintenance(now, now, now);
            const at = yield* queue.counts;
            const report = yield* queue.maintenance(now + 1, now + 1, now + 1);
            return { at, report, counts: yield* queue.counts };
          }).pipe(Effect.provide(queueLayer(path)), Effect.provide(TestClock.layer())),
        ),
      );
      expect(result.at.completed).toBe(1);
      expect(result.report.completed).toBeGreaterThanOrEqual(1);
      expect(result.report.sizeBytes).toBeGreaterThan(0);
      expect(result.counts.completed).toBe(0);
    } finally {
      rmSync(directory, { recursive: true, force: true });
    }
  });

  it('creates an owner-only WAL-consistent backup that SQLite can restore', async () => {
    const directory = mkdtempSync(join(tmpdir(), 'lictor-backup-'));
    const path = join(directory, 'queue.sqlite');
    const backupPath = join(directory, 'backup', 'lictor.sqlite');
    try {
      const report = await Effect.runPromise(
        Effect.scoped(
          Effect.gen(function* () {
            const queue = yield* WorkQueue;
            yield* queue.enqueue(work('delivery-backup'));
            return yield* queue.backup(backupPath);
          }).pipe(Effect.provide(queueLayer(path))),
        ),
      );
      const restored = new Database(backupPath, { readonly: true });
      const jobs = restored.query('SELECT COUNT(*) AS count FROM jobs').get() as { count: number };
      restored.close();
      expect(report.sizeBytes).toBeGreaterThan(0);
      expect(jobs.count).toBe(1);
      expect(statSync(path).mode & 0o777).toBe(0o600);
      expect(statSync(backupPath).mode & 0o777).toBe(0o600);
    } finally {
      rmSync(directory, { recursive: true, force: true });
    }
  });

  it('arms liveness per subject and reports it only inside the window', async () => {
    const result = await run(
      Effect.gen(function* () {
        const queue = yield* WorkQueue;
        yield* queue.markLive({
          repository: 'edloidas/lictor',
          subjectKind: 'issue',
          subjectNumber: 17,
          expiresAt: (yield* Clock.currentTimeMillis) + 60_000,
        });
        const live = yield* queue.livenessFor('edloidas/lictor', 'issue', 17);
        // Case-insensitive on the repository, like every other name compare.
        const liveCanonical = yield* queue.livenessFor('EDLOIDAS/LICTOR', 'issue', 17);
        const expired = yield* queue.livenessFor('edloidas/lictor', 'issue', 18);
        return { live, liveCanonical, expired };
      }),
    );

    expect(result).toEqual({ live: true, liveCanonical: true, expired: false });
  });

  describe('outcome outbox', () => {
    const finish = (deliveryId: string) =>
      Effect.gen(function* () {
        const queue = yield* WorkQueue;
        const { jobId } = yield* queue.enqueue(work(deliveryId));
        const claimed = yield* queue.claim;
        return { queue, jobId, attempts: claimed?.attempts ?? 0 };
      });

    it('records the message in the transaction that records the outcome', async () => {
      const result = await run(
        Effect.gen(function* () {
          const { queue, jobId, attempts } = yield* finish('outbox-complete');
          yield* queue.complete(jobId, attempts, '{}', {
            repository: 'edloidas/lictor',
            subjectNumber: 17,
            outcome: 'completed',
            note: 'Opened the pull request.',
          });
          return yield* queue.outboxFor(jobId);
        }),
      );

      expect(result).toHaveLength(1);
      expect(result[0]).toMatchObject({
        outcome: 'completed',
        note: 'Opened the pull request.',
        repository: 'edloidas/lictor',
        subjectNumber: 17,
        status: 'pending',
      });
    });

    it('gives every message an identity of its own', async () => {
      const result = await run(
        Effect.gen(function* () {
          const queue = yield* WorkQueue;
          const ids: string[] = [];
          for (const name of ['outbox-id-a', 'outbox-id-b']) {
            const { jobId } = yield* queue.enqueue(work(name));
            const claimed = yield* queue.claim;
            yield* queue.complete(jobId, claimed?.attempts ?? 0, '{}', {
              repository: 'edloidas/lictor',
              subjectNumber: 17,
              outcome: 'completed',
            });
            const [message] = yield* queue.outboxFor(jobId);
            ids.push(message?.messageId ?? '');
          }
          return ids;
        }),
      );

      // A constant identity would reconcile the second message against the
      // first comment and drop it.
      expect(result[0]).not.toBe(result[1]);
      expect(result[0]).toMatch(/^[0-9a-f-]{36}$/u);
    });

    it('writes no message when the outcome write is stale', async () => {
      const result = await run(
        Effect.gen(function* () {
          const { queue, jobId, attempts } = yield* finish('outbox-stale');
          const exit = yield* Effect.exit(
            queue.complete(jobId, attempts + 1, '{}', {
              repository: 'edloidas/lictor',
              subjectNumber: 17,
              outcome: 'completed',
            }),
          );
          return { exit, messages: yield* queue.outboxFor(jobId) };
        }),
      );

      expect(result.exit._tag).toBe('Failure');
      expect(result.messages).toHaveLength(0);
    });

    it('owes nothing while a failure is going back to retry', async () => {
      const result = await run(
        Effect.gen(function* () {
          const { queue, jobId, attempts } = yield* finish('outbox-retry');
          const now = yield* Clock.currentTimeMillis;
          yield* queue.fail(jobId, attempts, 'temporary', now + 60_000, 'failed', {
            repository: 'edloidas/lictor',
            subjectNumber: 17,
            outcome: 'failed',
          });
          return yield* queue.outboxFor(jobId);
        }),
      );

      expect(result).toHaveLength(0);
    });

    it('claims a message once, and again only after its lease lapses', async () => {
      const result = await run(
        Effect.gen(function* () {
          const { queue, jobId, attempts } = yield* finish('outbox-claim');
          yield* queue.fail(jobId, attempts, 'refused', undefined, 'rejected', {
            repository: 'edloidas/lictor',
            subjectNumber: 17,
            outcome: 'rejected',
            note: 'I will not do that.',
          });
          const first = yield* queue.claimOutbox;
          const contended = yield* queue.claimOutbox;
          yield* TestClock.adjust('30 seconds');
          const held = yield* queue.recoverStaleOutbox(yield* Clock.currentTimeMillis);
          yield* TestClock.adjust('31 seconds');
          const lapsed = yield* queue.recoverStaleOutbox(yield* Clock.currentTimeMillis);
          return { first, contended, held, lapsed, second: yield* queue.claimOutbox };
        }).pipe(Effect.provide(TestClock.layer())),
      );

      expect(result.first).toMatchObject({ outcome: 'rejected', status: 'sending', attempts: 1 });
      expect(result.contended).toBeUndefined();
      // Half a minute in, the lease still holds it.
      expect(result.held).toBe(0);
      expect(result.lapsed).toBe(1);
      expect(result.second).toMatchObject({ status: 'sending', attempts: 2 });
    });

    it('refuses a terminal write from a stale claim', async () => {
      const result = await run(
        Effect.gen(function* () {
          const { queue, jobId, attempts } = yield* finish('outbox-fenced');
          yield* queue.complete(jobId, attempts, '{}', {
            repository: 'edloidas/lictor',
            subjectNumber: 17,
            outcome: 'completed',
          });
          const claimed = yield* queue.claimOutbox;
          const stale = yield* Effect.exit(
            queue.deliverOutbox(claimed?.id ?? 0, (claimed?.attempts ?? 0) + 1),
          );
          return { stale, messages: yield* queue.outboxFor(jobId) };
        }),
      );

      expect(result.stale._tag).toBe('Failure');
      expect(result.messages[0]?.status).toBe('sending');
    });

    it('returns an interrupted send to pending rather than failing it', async () => {
      const result = await run(
        Effect.gen(function* () {
          const { queue, jobId, attempts } = yield* finish('outbox-interrupted');
          yield* queue.complete(jobId, attempts, '{}', {
            repository: 'edloidas/lictor',
            subjectNumber: 17,
            outcome: 'completed',
          });
          yield* queue.claimOutbox;
          yield* TestClock.adjust('61 seconds');
          const recovered = yield* queue.recoverStaleOutbox(yield* Clock.currentTimeMillis);
          return { recovered, messages: yield* queue.outboxFor(jobId) };
        }).pipe(Effect.provide(TestClock.layer())),
      );

      expect(result.recovered).toBe(1);
      // The attempt stays spent, so the sender knows to reconcile before posting.
      expect(result.messages[0]).toMatchObject({ status: 'pending', attempts: 1 });
    });

    it('gives a held job that expired unapproved a message of its own', async () => {
      const result = await run(
        Effect.gen(function* () {
          const queue = yield* WorkQueue;
          const { jobId } = yield* queue.enqueue(
            { ...work('outbox-expired'), approvalRequired: true },
            10_000,
            60 * 60 * 1000,
          );
          yield* TestClock.adjust('2 hours');
          const swept = yield* queue.maintenance(
            0,
            0,
            yield* Clock.currentTimeMillis,
            60 * 60 * 1000,
          );
          return { swept, messages: yield* queue.outboxFor(jobId) };
        }).pipe(Effect.provide(TestClock.layer())),
      );

      expect(result.swept.expired).toBe(1);
      expect(result.messages).toHaveLength(1);
      expect(result.messages[0]).toMatchObject({ outcome: 'expired', status: 'pending' });
      expect(result.messages[0]?.note).toBeUndefined();
    });

    it('gives a dead-lettered job a message when its attempts run out', async () => {
      const result = await run(
        Effect.gen(function* () {
          const queue = yield* WorkQueue;
          const { jobId } = yield* queue.enqueue(work('outbox-dead-letter'));
          for (let round = 0; round < 3; round += 1) {
            const claimed = yield* queue.claim;
            yield* queue.fail(jobId, claimed?.attempts ?? 0, 'temporary', 0, 'failed', {
              repository: 'edloidas/lictor',
              subjectNumber: 17,
              outcome: 'failed',
            });
          }
          // The fourth claim is the one that finds the budget spent.
          yield* queue.claim;
          return { job: yield* queue.job(jobId), messages: yield* queue.outboxFor(jobId) };
        }),
      );

      expect(result.job?.status).toBe('dead_letter');
      expect(result.messages).toHaveLength(1);
      expect(result.messages[0]?.outcome).toBe('failed');
    });

    it('gives a job dead-lettered by lease recovery a message of its own', async () => {
      const result = await run(
        Effect.gen(function* () {
          const queue = yield* WorkQueue;
          const { jobId } = yield* queue.enqueue(work('outbox-recovered'));
          // Spend the budget, then leave the last attempt running so recovery
          // is what finishes it — a crash mid-attempt, not a reported failure.
          for (let round = 0; round < 2; round += 1) {
            const claimed = yield* queue.claim;
            yield* queue.fail(jobId, claimed?.attempts ?? 0, 'temporary', 0);
          }
          yield* queue.claim;
          yield* TestClock.adjust('61 seconds');
          const recovered = yield* queue.recoverStale(yield* Clock.currentTimeMillis);
          return {
            recovered,
            job: yield* queue.job(jobId),
            messages: yield* queue.outboxFor(jobId),
          };
        }).pipe(Effect.provide(TestClock.layer())),
      );

      expect(result.recovered).toBe(1);
      expect(result.job?.status).toBe('dead_letter');
      expect(result.messages).toHaveLength(1);
      expect(result.messages[0]).toMatchObject({ outcome: 'failed', status: 'pending' });
    });

    it('gives a canceled job a message of its own', async () => {
      const result = await run(
        Effect.gen(function* () {
          const queue = yield* WorkQueue;
          const { jobId } = yield* queue.enqueue(work('outbox-canceled'));
          const changed = yield* queue.cancel(jobId);
          return { changed, job: yield* queue.job(jobId), messages: yield* queue.outboxFor(jobId) };
        }),
      );

      expect(result.changed).toBe(true);
      expect(result.job?.outcome).toBe('canceled');
      // The thread saw the eyes reaction; cancelling in silence is the same
      // hole every other terminal outcome now closes.
      expect(result.messages).toHaveLength(1);
      expect(result.messages[0]).toMatchObject({ outcome: 'canceled', status: 'pending' });
      expect(result.messages[0]?.note).toBeUndefined();
    });

    it('gives a job dead-lettered for an unreadable payload a message when it can be routed', async () => {
      const directory = mkdtempSync(join(tmpdir(), 'lictor-outbox-'));
      const path = join(directory, 'queue.sqlite');
      try {
        const enqueued = await Effect.runPromise(
          Effect.scoped(
            Effect.gen(function* () {
              const queue = yield* WorkQueue;
              return yield* queue.enqueue(work('outbox-undecodable'));
            }).pipe(Effect.provide(queueLayer(path))),
          ),
        );

        // Valid JSON, still routable, no longer a `WorkItem`. The claim has to
        // dead-letter it, and the thread still has somewhere to hear about it.
        const raw = new Database(path);
        const payload = JSON.parse(
          (
            raw.query('SELECT payload FROM jobs WHERE id = ?').get(enqueued.jobId) as {
              payload: string;
            }
          ).payload,
        ) as Record<string, unknown>;
        raw
          .query('UPDATE jobs SET payload = ? WHERE id = ?')
          .run(JSON.stringify({ ...payload, reasons: 'not-an-array' }), enqueued.jobId);
        raw.close();

        const result = await Effect.runPromise(
          Effect.scoped(
            Effect.gen(function* () {
              const queue = yield* WorkQueue;
              const claimed = yield* queue.claim;
              return { claimed, messages: yield* queue.outboxFor(enqueued.jobId) };
            }).pipe(Effect.provide(queueLayer(path))),
          ),
        );

        // Read back raw: `queue.job` decodes the payload, which is the very
        // thing this row can no longer do.
        const after = new Database(path);
        const row = after
          .query('SELECT status, last_error AS lastError FROM jobs WHERE id = ?')
          .get(enqueued.jobId) as { status: string; lastError: string };
        after.close();

        expect(result.claimed).toBeUndefined();
        expect(row).toMatchObject({ status: 'dead_letter', lastError: 'invalid stored payload' });
        expect(result.messages).toHaveLength(1);
        expect(result.messages[0]?.outcome).toBe('failed');
      } finally {
        rmSync(directory, { recursive: true, force: true });
      }
    });

    it('tells a lost claim apart from a superseded message', async () => {
      const result = await run(
        Effect.gen(function* () {
          const { queue, jobId, attempts } = yield* finish('outbox-claim-state');
          // Finished as `rejected`, because `job.retry` only accepts a failed
          // job and the supersede half of this test needs one.
          yield* queue.fail(jobId, attempts, 'no', undefined, 'rejected', {
            repository: 'edloidas/lictor',
            subjectNumber: 17,
            outcome: 'rejected',
          });
          const claimed = yield* queue.claimOutbox;
          const holding = yield* queue.outboxHeld(claimed?.id ?? 0, claimed?.attempts ?? 0);
          // A lapsed lease returns the row to `pending`: still owed, just not
          // to this pass.
          yield* queue.recoverStaleOutbox(Number.MAX_SAFE_INTEGER);
          const lost = yield* queue.outboxHeld(claimed?.id ?? 0, claimed?.attempts ?? 0);
          yield* queue.claimOutbox;
          yield* queue.retry(jobId);
          const gone = yield* queue.outboxHeld(claimed?.id ?? 0, claimed?.attempts ?? 0);
          return { holding, lost, gone };
        }),
      );

      expect(result.holding).toMatchObject({ held: true, superseded: false });
      // Not superseded — a message the sender must not give up on.
      expect(result.lost).toMatchObject({ held: false, superseded: false, status: 'pending' });
      expect(result.gone).toMatchObject({ held: false, superseded: true, status: 'canceled' });
    });

    it('cancels an undelivered message when the operator retries the job', async () => {
      const result = await run(
        Effect.gen(function* () {
          const { queue, jobId, attempts } = yield* finish('outbox-superseded');
          yield* queue.fail(jobId, attempts, 'no', undefined, 'rejected', {
            repository: 'edloidas/lictor',
            subjectNumber: 17,
            outcome: 'rejected',
            note: 'Refused.',
          });
          yield* queue.retry(jobId);
          return {
            messages: yield* queue.outboxFor(jobId),
            claimable: yield* queue.claimOutbox,
          };
        }),
      );

      expect(result.messages[0]?.status).toBe('canceled');
      expect(result.claimable).toBeUndefined();
    });

    it('prunes a delivered message but keeps one still owed', async () => {
      const result = await run(
        Effect.gen(function* () {
          const queue = yield* WorkQueue;
          const first = yield* queue.enqueue(work('outbox-pruned'));
          const firstClaim = yield* queue.claim;
          yield* queue.complete(first.jobId, firstClaim?.attempts ?? 0, '{}', {
            repository: 'edloidas/lictor',
            subjectNumber: 17,
            outcome: 'completed',
          });
          const delivered = yield* queue.claimOutbox;
          yield* queue.deliverOutbox(delivered?.id ?? 0, delivered?.attempts ?? 0);

          const second = yield* queue.enqueue(work('outbox-kept'));
          const secondClaim = yield* queue.claim;
          yield* queue.complete(second.jobId, secondClaim?.attempts ?? 0, '{}', {
            repository: 'edloidas/lictor',
            subjectNumber: 18,
            outcome: 'completed',
          });

          const now = (yield* Clock.currentTimeMillis) + 1;
          yield* queue.maintenance(now, now, now);
          return {
            pruned: yield* queue.outboxFor(first.jobId),
            kept: yield* queue.outboxFor(second.jobId),
          };
        }),
      );

      expect(result.pruned).toHaveLength(0);
      // Undelivered is an obligation, not history — retention leaves it alone.
      expect(result.kept).toHaveLength(1);
    });
  });
});

describe('WorkQueue operations', () => {
  const sendComment = (queue: typeof WorkQueue.Service, jobId: number, attemptNumber: number) =>
    queue.recordIntent({
      jobId,
      attemptNumber,
      tool: 'create_comment',
      operationClass: 'append',
      input: '{"number":17}',
    });

  it('holds a retried job whose earlier attempt left an append unsettled', async () => {
    const result = await run(
      Effect.gen(function* () {
        const queue = yield* WorkQueue;
        const { jobId } = yield* queue.enqueue(work('unsettled'));
        const first = yield* queue.claim;
        const operationId = yield* sendComment(queue, jobId, first?.attempts ?? 1);
        yield* queue.settleOperation(operationId, { state: 'unresolved', error: 'interrupted' });
        yield* queue.fail(jobId, first?.attempts ?? 1, 'timeout', Date.now() - 1, 'failed');
        const second = yield* queue.claimFor(queue.ownerId, 60_000);
        return {
          second,
          held: yield* queue.job(jobId),
          operations: yield* queue.operationsFor(jobId),
        };
      }),
    );
    expect(result.second).toBeUndefined();
    expect(result.held?.status).toBe('pending');
    expect(result.held?.work.approvalRequired).toBe(true);
    // Holding spends nothing: the attempt the claim would have minted never ran.
    expect(result.held?.attempts).toBe(1);
    expect(result.operations).toMatchObject([
      { attempt: 1, tool: 'create_comment', state: 'unresolved', error: 'interrupted' },
    ]);
  });

  it('holds a job whose attempt was lost with an intent still unsettled', async () => {
    const result = await run(
      Effect.gen(function* () {
        const queue = yield* WorkQueue;
        const { jobId } = yield* queue.enqueue(work('lost'));
        const first = yield* queue.claim;
        yield* sendComment(queue, jobId, first?.attempts ?? 1);
        yield* queue.recoverStale((first?.leaseExpiresAt ?? 0) + 1);
        return { second: yield* queue.claim, held: yield* queue.job(jobId) };
      }),
    );
    expect(result.second).toBeUndefined();
    expect(result.held?.work.approvalRequired).toBe(true);
  });

  it('holds a forced update lost across restart until approval, then guards the next stale attempt', async () => {
    const directory = mkdtempSync(join(tmpdir(), 'lictor-queue-'));
    const path = join(directory, 'queue.sqlite');
    const boot = <A, E>(effect: Effect.Effect<A, E, WorkQueue>) =>
      Effect.runPromise(Effect.scoped(Effect.provide(effect, queueLayer(path))));
    const move = (queue: typeof WorkQueue.Service, jobId: number, attemptNumber: number) =>
      queue.recordIntent({
        jobId,
        attemptNumber,
        tool: 'update_branch',
        operationClass: 'state',
        input: '{"force":true,"ref":"heads/topic"}',
      });
    try {
      const jobId = await boot(
        Effect.gen(function* () {
          const queue = yield* WorkQueue;
          const { jobId } = yield* queue.enqueue(work('forced'));
          const first = yield* queue.claim;
          yield* move(queue, jobId, first?.attempts ?? -1);
          return jobId;
        }),
      );
      await boot(
        Effect.gen(function* () {
          const queue = yield* WorkQueue;
          expect(yield* queue.claim).toBeUndefined();
          expect((yield* queue.job(jobId))?.work.approvalRequired).toBe(true);
          expect(yield* queue.approve(jobId)).toBe(true);
          const second = yield* queue.claim;
          expect(second?.attempts).toBe(2);
          yield* move(queue, jobId, second?.attempts ?? -1);
          yield* queue.recoverStale((second?.leaseExpiresAt ?? 0) + 1);
          expect(yield* queue.claim).toBeUndefined();
          expect((yield* queue.job(jobId))?.work.approvalRequired).toBe(true);
          const operations = yield* queue.operationsFor(jobId);
          expect(operations[0]?.releasedAt).toBeNumber();
          expect(operations[1]?.releasedAt).toBeUndefined();
        }),
      );
    } finally {
      rmSync(directory, { recursive: true, force: true });
    }
  });

  it('runs again past settled appends and ordinary branch updates', async () => {
    const result = await run(
      Effect.gen(function* () {
        const queue = yield* WorkQueue;
        const { jobId } = yield* queue.enqueue(work('settled'));
        const first = yield* queue.claim;
        const landed = yield* sendComment(queue, jobId, first?.attempts ?? 1);
        yield* queue.settleOperation(landed, { state: 'landed', receipt: { id: 5 } });
        yield* queue.recordIntent({
          jobId,
          attemptNumber: first?.attempts ?? 1,
          tool: 'update_branch',
          operationClass: 'state',
          input: '{}',
        });
        yield* queue.fail(jobId, first?.attempts ?? 1, 'timeout', Date.now() - 1, 'failed');
        return yield* queue.claim;
      }),
    );
    expect(result?.attempts).toBe(2);
  });

  it('releases the rows it held on when the operator approves', async () => {
    const result = await run(
      Effect.gen(function* () {
        const queue = yield* WorkQueue;
        const { jobId } = yield* queue.enqueue(work('approved'));
        const first = yield* queue.claim;
        const operationId = yield* sendComment(queue, jobId, first?.attempts ?? 1);
        yield* queue.settleOperation(operationId, { state: 'unresolved', error: 'interrupted' });
        yield* queue.fail(jobId, first?.attempts ?? 1, 'timeout', Date.now() - 1, 'failed');
        yield* queue.claim;
        const approved = yield* queue.approve(jobId);
        return {
          approved,
          second: yield* queue.claim,
          operations: yield* queue.operationsFor(jobId),
        };
      }),
    );
    expect(result.approved).toBe(true);
    expect(result.second?.attempts).toBe(2);
    // Released, not rewritten: the outcome stays unknown in the record.
    expect(result.operations[0]?.state).toBe('unresolved');
    expect(result.operations[0]?.releasedAt).toBeNumber();
  });

  it('releases the rows it held on when the operator retries', async () => {
    const result = await run(
      Effect.gen(function* () {
        const queue = yield* WorkQueue;
        const { jobId } = yield* queue.enqueue(work('retried'));
        const first = yield* queue.claim;
        yield* sendComment(queue, jobId, first?.attempts ?? 1);
        yield* queue.fail(jobId, first?.attempts ?? 1, 'malformed', undefined, 'failed');
        yield* queue.retry(jobId);
        return yield* queue.claim;
      }),
    );
    expect(result?.attempts).toBe(2);
  });

  it('dead-letters an exhausted job rather than holding it', async () => {
    const result = await run(
      Effect.gen(function* () {
        const queue = yield* WorkQueue;
        const { jobId } = yield* queue.enqueue(work('exhausted-unsettled'));
        for (let attempt = 1; attempt <= 3; attempt += 1) {
          const job = yield* queue.claim;
          if (attempt === 3) yield* sendComment(queue, jobId, job?.attempts ?? attempt);
          yield* queue.fail(jobId, job?.attempts ?? attempt, 'boom', Date.now() - 1, 'failed');
        }
        yield* queue.claim;
        return yield* queue.job(jobId);
      }),
    );
    expect(result?.status).toBe('dead_letter');
  });

  it('lists only the operations of attempts before the one asked about', async () => {
    const result = await run(
      Effect.gen(function* () {
        const queue = yield* WorkQueue;
        const { jobId } = yield* queue.enqueue(work('prior'));
        const first = yield* queue.claim;
        const landed = yield* sendComment(queue, jobId, first?.attempts ?? 1);
        yield* queue.settleOperation(landed, { state: 'landed' });
        yield* queue.fail(jobId, first?.attempts ?? 1, 'timeout', Date.now() - 1, 'failed');
        const second = yield* queue.claim;
        yield* sendComment(queue, jobId, second?.attempts ?? 2);
        return yield* queue.priorOperations(jobId, second?.attempts ?? 2);
      }),
    );
    expect(result.map((operation) => operation.attempt)).toEqual([1]);
  });

  it('settles an intent once', async () => {
    const result = await run(
      Effect.gen(function* () {
        const queue = yield* WorkQueue;
        const { jobId } = yield* queue.enqueue(work('once'));
        const first = yield* queue.claim;
        const operationId = yield* sendComment(queue, jobId, first?.attempts ?? 1);
        yield* queue.settleOperation(operationId, { state: 'landed', receipt: { id: 9 } });
        yield* queue.settleOperation(operationId, { state: 'unresolved' });
        return yield* queue.operationsFor(jobId);
      }),
    );
    expect(result).toMatchObject([{ state: 'landed', receipt: { id: 9 } }]);
  });

  it('prunes the operations of a job retention removes', async () => {
    const result = await run(
      Effect.gen(function* () {
        const queue = yield* WorkQueue;
        const { jobId } = yield* queue.enqueue(work('pruned'));
        const first = yield* queue.claim;
        yield* sendComment(queue, jobId, first?.attempts ?? 1);
        yield* queue.fail(jobId, first?.attempts ?? 1, 'done', undefined, 'failed');
        const now = (yield* Clock.currentTimeMillis) + 1;
        yield* queue.maintenance(now, now, now);
        return yield* queue.operationsFor(jobId);
      }),
    );
    expect(result).toHaveLength(0);
  });
});

describe('WorkQueue artifacts', () => {
  const report: CollectedArtifact = {
    path: 'report.md',
    state: 'retained',
    content: new TextEncoder().encode('# findings'),
  };
  const refused: CollectedArtifact = {
    path: 'big.log',
    state: 'rejected',
    reason: 'too_large',
    bytes: 300_000,
  };

  it('keeps what an attempt retained, bytes intact, once it reaches an outcome', async () => {
    const result = await run(
      Effect.gen(function* () {
        const queue = yield* WorkQueue;
        const { jobId } = yield* queue.enqueue(work('artifacts'));
        const claimed = yield* queue.claim;
        yield* queue.recordArtifacts(jobId, claimed?.attempts ?? 1, [report, refused]);
        yield* queue.complete(jobId, claimed?.attempts ?? 1, '{}');
        return yield* queue.artifactsFor(jobId);
      }),
    );

    expect(result).toEqual([
      { ...report, attempt: 1 },
      { ...refused, attempt: 1 },
    ]);
  });

  it('records nothing for an attempt that is no longer running', async () => {
    const result = await run(
      Effect.gen(function* () {
        const queue = yield* WorkQueue;
        const { jobId } = yield* queue.enqueue(work('stale-artifacts'));
        const claimed = yield* queue.claim;
        yield* queue.complete(jobId, claimed?.attempts ?? 1, '{}');
        const recorded = yield* Effect.result(
          queue.recordArtifacts(jobId, claimed?.attempts ?? 1, [report]),
        );
        return { recorded, artifacts: yield* queue.artifactsFor(jobId) };
      }),
    );

    expect(result.recorded._tag).toBe('Failure');
    expect(result.artifacts).toEqual([]);
  });

  it('hides what an attempt recorded before it lost its lease', async () => {
    const result = await run(
      Effect.gen(function* () {
        const queue = yield* WorkQueue;
        const { jobId } = yield* queue.enqueue(work('lost-artifacts'));
        const first = yield* queue.claim;
        yield* queue.recordArtifacts(jobId, first?.attempts ?? 1, [report]);
        yield* queue.recoverStale((first?.leaseExpiresAt ?? 0) + 1);
        const second = yield* queue.claim;
        yield* queue.recordArtifacts(jobId, second?.attempts ?? 2, [refused]);
        yield* queue.complete(jobId, second?.attempts ?? 2, '{}');
        return yield* queue.artifactsFor(jobId);
      }),
    );

    expect(result).toEqual([{ ...refused, attempt: 2 }]);
  });

  it('prunes artifacts with the job they belong to', async () => {
    const directory = mkdtempSync(join(tmpdir(), 'lictor-queue-'));
    const path = join(directory, 'queue.sqlite');
    try {
      await Effect.runPromise(
        Effect.scoped(
          Effect.gen(function* () {
            const queue = yield* WorkQueue;
            const pruned = yield* queue.enqueue(work('pruned-artifacts'));
            const first = yield* queue.claim;
            yield* queue.recordArtifacts(pruned.jobId, first?.attempts ?? 1, [report]);
            yield* queue.complete(pruned.jobId, first?.attempts ?? 1, '{}');
            // Still running, so retention never reaches it.
            const kept = yield* queue.enqueue(work('kept-artifacts'));
            const second = yield* queue.claim;
            yield* queue.recordArtifacts(kept.jobId, second?.attempts ?? 1, [report]);
            const now = (yield* Clock.currentTimeMillis) + 1;
            yield* queue.maintenance(now, now, now);
            return kept.jobId;
          }).pipe(Effect.provide(queueLayer(path))),
        ),
      ).then((keptJobId) => {
        const database = new Database(path);
        const left = database.query('SELECT job_id AS jobId FROM artifacts').all();
        database.close();
        expect(left).toEqual([{ jobId: keptJobId }]);
      });
    } finally {
      rmSync(directory, { recursive: true, force: true });
    }
  });

  it('sweeps what an interrupted attempt staged without waiting for the job', async () => {
    const directory = mkdtempSync(join(tmpdir(), 'lictor-queue-'));
    const path = join(directory, 'queue.sqlite');
    try {
      const jobId = await Effect.runPromise(
        Effect.scoped(
          Effect.gen(function* () {
            const queue = yield* WorkQueue;
            const { jobId } = yield* queue.enqueue(work('interrupted-artifacts'));
            const first = yield* queue.claim;
            yield* queue.recordArtifacts(jobId, first?.attempts ?? 1, [report]);
            yield* queue.recoverStale((first?.leaseExpiresAt ?? 0) + 1);
            const second = yield* queue.claim;
            yield* queue.recordArtifacts(jobId, second?.attempts ?? 2, [refused]);
            yield* queue.maintenance(0, 0, yield* Clock.currentTimeMillis);
            return jobId;
          }).pipe(Effect.provide(queueLayer(path))),
        ),
      );
      const database = new Database(path);
      const left = database.query('SELECT attempt FROM artifacts WHERE job_id = ?').all(jobId) as {
        attempt: number;
      }[];
      database.close();
      // The running second attempt keeps its row; the interrupted first loses its own.
      expect(left).toEqual([{ attempt: 2 }]);
    } finally {
      rmSync(directory, { recursive: true, force: true });
    }
  });

  it('creates the table on a database stamped current without it', async () => {
    const directory = mkdtempSync(join(tmpdir(), 'lictor-queue-'));
    const path = join(directory, 'queue.sqlite');
    try {
      await Effect.runPromise(
        Effect.scoped(
          Effect.flatMap(WorkQueue, (queue) => queue.counts).pipe(Effect.provide(queueLayer(path))),
        ),
      );
      const database = new Database(path);
      database.exec('DROP TABLE artifacts');
      database.close();

      const result = await Effect.runPromise(
        Effect.scoped(
          Effect.gen(function* () {
            const queue = yield* WorkQueue;
            const { jobId } = yield* queue.enqueue(work('upgraded-artifacts'));
            const claimed = yield* queue.claim;
            yield* queue.recordArtifacts(jobId, claimed?.attempts ?? 1, [report]);
            yield* queue.complete(jobId, claimed?.attempts ?? 1, '{}');
            return yield* queue.artifactsFor(jobId);
          }).pipe(Effect.provide(queueLayer(path))),
        ),
      );

      expect(result).toEqual([{ ...report, attempt: 1 }]);
    } finally {
      rmSync(directory, { recursive: true, force: true });
    }
  });
});

describe('WorkQueue inspection', () => {
  it('lists every attempt with its timing, its stored result, and a bounded error', async () => {
    const result = await run(
      Effect.gen(function* () {
        const queue = yield* WorkQueue;
        const { jobId } = yield* queue.enqueue(work('attempts'));
        const first = yield* queue.claim;
        yield* queue.fail(jobId, first?.attempts ?? 1, 'é'.repeat(3000), 0);
        const second = yield* queue.claim;
        yield* queue.complete(
          jobId,
          second?.attempts ?? 2,
          JSON.stringify({ status: 'completed', summary: 'Opened the pull request.' }),
        );
        return yield* queue.attemptsFor(jobId);
      }),
    );

    expect(result).toEqual([
      {
        number: 1,
        status: 'failed',
        startedAt: expect.any(Number),
        finishedAt: expect.any(Number),
        error: 'é'.repeat(2048),
        errorClipped: true,
      },
      {
        number: 2,
        status: 'completed',
        startedAt: expect.any(Number),
        finishedAt: expect.any(Number),
        result: { status: 'completed', summary: 'Opened the pull request.' },
      },
    ]);
  });

  it('returns the newest audit rows, oldest first, with the total', async () => {
    const result = await run(
      Effect.gen(function* () {
        const queue = yield* WorkQueue;
        const { jobId } = yield* queue.enqueue(work('audit'));
        for (const capability of ['get_issue', 'create_comment', 'react'])
          yield* queue.recordAudit({
            jobId,
            repository: 'edloidas/lictor',
            ...(capability === 'react' ? {} : { actor: 'adiutriel' }),
            capability,
            input: capability === 'react' ? 'not json' : '{"number":17}',
            outcome: 'ok',
          });
        return yield* queue.auditFor(jobId, 2);
      }),
    );

    expect(result).toEqual({
      total: 3,
      entries: [
        {
          actor: 'adiutriel',
          capability: 'create_comment',
          input: { number: 17 },
          outcome: 'ok',
          createdAt: expect.any(Number),
        },
        { capability: 'react', input: 'not json', outcome: 'ok', createdAt: expect.any(Number) },
      ],
    });
  });

  const thread = (repository: string, number: number, reason = 'mention') =>
    JSON.stringify({
      id: `${repository}#${number}`,
      unread: true,
      reason,
      updated_at: '2026-08-21T10:00:00Z',
      subject: {
        title: `Subject ${number}`,
        url: `https://api.github.com/repos/${repository}/issues/${number}`,
        type: 'Issue',
      },
      repository: { full_name: repository },
    });

  it('finds deliveries by the repository and subject a thread shows', async () => {
    const result = await run(
      Effect.gen(function* () {
        const queue = yield* WorkQueue;
        const bodies: Record<string, string> = {
          'on-42': thread('edloidas/lictor', 42),
          'on-142': thread('edloidas/lictor', 142),
          elsewhere: thread('edloidas/other', 42),
          malformed: 'not json',
        };
        for (const [id, body] of Object.entries(bodies))
          yield* queue.receiveDelivery({ id, event: 'notification', body, source: 'notification' });
        return {
          subject: yield* queue.listDeliveries(10, {
            repository: 'Edloidas/Lictor',
            subjectNumber: 42,
          }),
          repository: yield* queue.listDeliveries(10, { repository: 'edloidas/lictor' }),
          all: yield* queue.listDeliveries(10),
          malformed: yield* queue.inspectDelivery('malformed'),
          missing: yield* queue.inspectDelivery('never-stored'),
        };
      }),
    );

    expect(result.subject).toMatchObject([
      {
        id: 'on-42',
        status: 'pending',
        repository: 'edloidas/lictor',
        subject: { kind: 'issue', number: 42 },
        title: 'Subject 42',
        threadReason: 'mention',
      },
    ]);
    expect(result.subject[0]).not.toHaveProperty('decision');
    expect(result.repository.map((delivery) => delivery.id).sort()).toEqual(['on-142', 'on-42']);
    expect(result.all).toHaveLength(4);
    expect(result.malformed).toEqual({
      id: 'malformed',
      source: 'notification',
      status: 'pending',
      attempts: 0,
      receivedAt: expect.any(Number),
    });
    expect(result.missing).toBeUndefined();
  });

  it('records the decision a delivery finished on, and drops it when GitHub resends', async () => {
    const result = await run(
      Effect.gen(function* () {
        const queue = yield* WorkQueue;
        const delivery = {
          id: 'decided',
          event: 'notification',
          body: thread('edloidas/lictor', 7),
          source: 'notification',
        } as const;
        yield* queue.receiveDelivery(delivery);
        const claimed = yield* queue.claimDelivery;
        yield* queue.finishDelivery('decided', claimed?.attempts ?? 1, 'completed', undefined, {
          decision: 'ignored',
          reason: 'no_trigger',
          notes: ['subject_closed'],
        });
        const decided = yield* queue.inspectDelivery('decided');

        yield* queue.receiveDelivery({ ...delivery, id: 'condemned' });
        const condemned = yield* queue.claimDelivery;
        yield* queue.finishDelivery(
          'condemned',
          condemned?.attempts ?? 1,
          'failed',
          'DELIVERY_PROCESSING_FAILED',
        );
        const quarantined = yield* queue.inspectDelivery('condemned');
        // A failed row is the only kind GitHub's resend revives; this one
        // stored a decision, which the resend must not carry onto the new run.
        yield* queue.receiveDelivery({ ...delivery, id: 'stale' });
        const stale = yield* queue.claimDelivery;
        yield* queue.finishDelivery('stale', stale?.attempts ?? 1, 'failed', 'gone', {
          decision: 'queued',
          jobId: 9,
        });
        yield* queue.receiveDelivery({ ...delivery, id: 'stale' });
        return { decided, quarantined, revived: yield* queue.inspectDelivery('stale') };
      }),
    );

    expect(result.decided?.decision).toEqual({
      decision: 'ignored',
      reason: 'no_trigger',
      notes: ['subject_closed'],
    });
    expect(result.quarantined).toMatchObject({
      status: 'failed',
      lastError: 'DELIVERY_PROCESSING_FAILED',
      decision: { decision: 'quarantined' },
    });
    expect(result.revived?.status).toBe('pending');
    expect(result.revived).not.toHaveProperty('decision');
    expect(result.revived).not.toHaveProperty('lastError');
  });

  // The v7 migration condemns webhook rows rather than deleting them, and no
  // decoder exists for their bodies.
  it('lists a webhook-era delivery without naming its subject', async () => {
    const directory = mkdtempSync(join(tmpdir(), 'lictor-queue-'));
    const path = join(directory, 'queue.sqlite');
    const inLayer = <A, E>(effect: Effect.Effect<A, E, WorkQueue>) =>
      Effect.runPromise(Effect.scoped(Effect.provide(effect, queueLayer(path))));
    try {
      await inLayer(Effect.flatMap(WorkQueue, (queue) => queue.counts));
      const database = new Database(path);
      database
        .query(
          `INSERT INTO deliveries (id, event, body, source, status, received_at, last_error)
           VALUES ('legacy', 'issue_comment', '{}', 'webhook', 'failed', 1, 'webhook transport removed')`,
        )
        .run();
      database.close();

      const listed = await inLayer(Effect.flatMap(WorkQueue, (queue) => queue.listDeliveries(10)));

      expect(listed).toEqual([
        {
          id: 'legacy',
          source: 'webhook',
          status: 'failed',
          attempts: 0,
          receivedAt: 1,
          lastError: 'webhook transport removed',
          decision: { decision: 'quarantined' },
        },
      ]);
    } finally {
      rmSync(directory, { recursive: true, force: true });
    }
  });

  it('reports a stored decision it cannot decode instead of failing the read', async () => {
    const directory = mkdtempSync(join(tmpdir(), 'lictor-queue-'));
    const path = join(directory, 'queue.sqlite');
    const inLayer = <A, E>(effect: Effect.Effect<A, E, WorkQueue>) =>
      Effect.runPromise(Effect.scoped(Effect.provide(effect, queueLayer(path))));
    try {
      await inLayer(
        Effect.flatMap(WorkQueue, (queue) =>
          queue.receiveDelivery({
            id: 'future',
            event: 'notification',
            body: thread('edloidas/lictor', 7),
            source: 'notification',
          }),
        ),
      );
      const database = new Database(path);
      database
        .query("UPDATE deliveries SET status = 'completed', decision = ? WHERE id = 'future'")
        .run(JSON.stringify({ decision: 'deferred' }));
      database.close();

      const shown = await inLayer(
        Effect.flatMap(WorkQueue, (queue) => queue.inspectDelivery('future')),
      );

      expect(shown).toMatchObject({ id: 'future', decisionUnreadable: true });
      expect(shown).not.toHaveProperty('decision');
    } finally {
      rmSync(directory, { recursive: true, force: true });
    }
  });

  // The early return in `migrate` skips every ALTER once the stamp reads 18,
  // so a column missing from its guard never reaches a database already there.
  it('adds the decision column to a version-18 database that predates it', async () => {
    const directory = mkdtempSync(join(tmpdir(), 'lictor-queue-'));
    const path = join(directory, 'queue.sqlite');
    const inLayer = <A, E>(effect: Effect.Effect<A, E, WorkQueue>) =>
      Effect.runPromise(Effect.scoped(Effect.provide(effect, queueLayer(path))));
    try {
      await inLayer(Effect.flatMap(WorkQueue, (queue) => queue.counts));
      const database = new Database(path);
      database.exec('ALTER TABLE deliveries DROP COLUMN decision');
      database.close();

      const shown = await inLayer(
        Effect.gen(function* () {
          const queue = yield* WorkQueue;
          yield* queue.receiveDelivery({
            id: 'upgraded',
            event: 'notification',
            body: thread('edloidas/lictor', 7),
            source: 'notification',
          });
          const claimed = yield* queue.claimDelivery;
          yield* queue.finishDelivery('upgraded', claimed?.attempts ?? 1, 'completed', undefined, {
            decision: 'queued',
            jobId: 3,
          });
          return yield* queue.inspectDelivery('upgraded');
        }),
      );

      expect(shown?.decision).toEqual({ decision: 'queued', jobId: 3 });
      const reopened = new Database(path);
      expect(
        (reopened.query('PRAGMA user_version').get() as { user_version: number }).user_version,
      ).toBe(18);
      reopened.close();
    } finally {
      rmSync(directory, { recursive: true, force: true });
    }
  });
});

describe('shared GitHub history', () => {
  it('retains revisions and attribution across restart, protecting active conversations', async () => {
    const dir = mkdtempSync(join(tmpdir(), 'lictor-history-'));
    const db = join(dir, 'history.sqlite');
    const session = <A, E>(effect: Effect.Effect<A, E, WorkQueue>) =>
      Effect.runPromise(Effect.scoped(Effect.provide(effect, queueLayer(db))));
    const source = { kind: 'issue_comment', id: 101 } as const;
    const first = {
      source,
      url: 'https://github.com/o/r/issues/17#issuecomment-101',
      text: 'First version',
      poster: 'Alice',
      revision: 'a',
      observedAt: 100,
      clipped: false,
    };
    const edited = {
      ...first,
      text: 'Next version',
      revision: 'b',
      editor: 'Bob',
      observedAt: 200,
    };
    const origin = { reason: 'mentioned', jobId: 55, source } as const;
    const repo = work('a').repository;
    try {
      await session(
        Effect.gen(function* () {
          const q = yield* WorkQueue;
          yield* q.rememberMessages(repo, 17, [first, first]);
          yield* q.rememberMessages('other/repo', 17, [first]);
          yield* q.rememberMessages(repo, 18, [first]);
          yield* q.markLive({
            repository: repo,
            subjectKind: 'issue',
            subjectNumber: 17,
            expiresAt: Date.now() + 120000,
            origin: { ...origin, jobId: 54 },
          });
          yield* q.markLive({
            repository: repo,
            subjectKind: 'issue',
            subjectNumber: 17,
            expiresAt: Date.now() + 60000,
            origin,
          });
        }),
      );
      const job = await session(
        Effect.gen(function* () {
          const q = yield* WorkQueue;
          const item = {
            ...work('next'),
            continuation: true,
            reasons: ['continued'],
            trigger: edited,
          } as const;
          const queued = yield* q.enqueue(item);
          yield* q.enqueue(item);
          return queued.jobId;
        }),
      );
      await session(
        Effect.gen(function* () {
          const q = yield* WorkQueue;
          expect((yield* q.job(job))?.work.origin).toEqual(origin);
          const scope = { repository: repo.toUpperCase(), number: 17, sender: 'alice', limit: 1 };
          const page = yield* q.history(scope);
          expect(page.items).toMatchObject([{ text: first.text }]);
          expect((yield* q.history({ ...scope, after: page.nextCursor })).items).toMatchObject([
            { jobId: job, origin, editor: 'Bob' },
          ]);
          expect(
            (yield* q.history({ sender: 'bob', since: 200, query: 'NEXT' })).items,
          ).toHaveLength(1);
          expect((yield* q.history({ until: 200 })).items).toHaveLength(3);
          yield* q.maintenance(0, 0, Date.now(), undefined, 300);
          expect((yield* q.history({})).items).toHaveLength(2);
          yield* q.cancel(job);
          yield* q.maintenance(0, 0, Date.now(), undefined, 300);
          expect((yield* q.history({})).items).toHaveLength(0);
        }),
      );
    } finally {
      rmSync(dir, { recursive: true, force: true });
    }
  });
  it('reports missing and expired provenance', async () => {
    await run(
      Effect.gen(function* () {
        const q = yield* WorkQueue;
        for (const state of ['missing', 'expired'] as const) {
          const item = { ...work(state), continuation: true };
          if (state === 'expired')
            yield* q.markLive({
              repository: item.repository,
              subjectNumber: 17,
              subjectKind: 'issue',
              expiresAt: 1,
            });
          const { jobId } = yield* q.enqueue(item);
          expect((yield* q.job(jobId))?.work.origin).toBe(state);
        }
      }),
    );
  });
});

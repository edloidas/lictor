import { describe, expect, it } from 'bun:test';
import {
  Clock,
  Effect,
  Fiber,
  identity,
  Layer,
  Logger,
  Option,
  Queue,
  Redacted,
  Schema,
} from 'effect';
import { HttpClient, HttpClientRequest, HttpClientResponse } from 'effect/http';
import { TestClock } from 'effect/testing';
import { LictorConfig, stateDirOf } from '../src/config.ts';
import { DeliveryWorker, isTerminalFailure } from '../src/delivery-worker.ts';
import { GitHubClient, GitHubRequestError } from '../src/github/client.ts';
import type { GitHubCredentialError } from '../src/github/credential.ts';
import {
  GitHubIdentity,
  GitHubIdentityError,
  type VerifiedIdentity,
} from '../src/github/identity.ts';
import { Policy, parsePolicy } from '../src/policy.ts';
import { QueueError, WorkQueue } from '../src/queue/work-queue.ts';
import type { WorkItem } from '../src/work-item.ts';

const config = LictorConfig.of({
  githubToken: Redacted.make('pat-value'),
  expectedLogin: 'adiutriel',
  trustedSenders: ['edloidas'],
  autoAcceptInviters: [],
  databasePath: ':memory:',
  stateDir: stateDirOf(':memory:'),
  policyPath: 'unused',
  controlSocketPath: '/tmp/lictor-delivery.sock',
  deliveryMaxBytes: 1024 * 1024,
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
  workerRetryBaseMs: 1,
  notificationPollMs: 60_000,
});

const body = JSON.stringify({
  id: '14567',
  unread: true,
  reason: 'mention',
  updated_at: '2026-08-21T10:00:00Z',
  subject: {
    title: 'Keep the queue moving',
    url: 'https://api.github.com/repos/edloidas/lictor/issues/17',
    latest_comment_url: 'https://api.github.com/repos/edloidas/lictor/issues/comments/99',
    type: 'Issue',
  },
  repository: { full_name: 'edloidas/lictor' },
});

const issue = {
  title: 'Keep the queue moving',
  html_url: 'https://github.com/edloidas/lictor/issues/17',
  body: 'no mention in the body',
  user: { login: 'edloidas' },
  created_at: '2026-08-20T08:00:00Z',
  updated_at: '2026-08-20T08:00:00Z',
};

const comments = [
  {
    id: 99,
    node_id: 'IC_99',
    html_url: 'https://github.com/edloidas/lictor/issues/17#issuecomment-99',
    body: '@adiutriel please look',
    user: { login: 'edloidas' },
    created_at: '2026-08-21T10:00:00Z',
    updated_at: '2026-08-21T10:00:00Z',
  },
];

const routesFor = (
  commentBody?: string,
  extraComments: readonly unknown[] = [],
): readonly (readonly [string, unknown])[] => [
  [
    '/issues/17/comments',
    [
      ...(commentBody === undefined ? comments : [{ ...comments[0], body: commentBody }]),
      ...extraComments,
    ],
  ],
  ['/pulls/17/comments', []],
  ['/issues/17', issue],
];

const services = (
  verified: Effect.Effect<VerifiedIdentity, GitHubIdentityError>,
  reactions: string[],
  options: {
    readonly reactionStatus?: number;
    readonly firstRequestDelayMs?: number;
    // Every GitHub request the stub sees. Required, not optional: a test that
    // cannot count requests cannot tell a stub that took from one that was
    // bypassed, and both leave the suite green.
    readonly requests: string[];
    readonly maxQueueDepth?: number;
    readonly queue?: (queue: typeof WorkQueue.Service) => typeof WorkQueue.Service;
    readonly deliveryMaxBytes?: number;
    readonly commentBody?: string;
    readonly policy?: string;
    readonly extraComments?: readonly unknown[];
    readonly routes?: () => ReturnType<typeof routesFor>;
  },
) => {
  const ConfigLive = Layer.succeed(
    LictorConfig,
    options.deliveryMaxBytes === undefined
      ? config
      : { ...config, deliveryMaxBytes: options.deliveryMaxBytes },
  );
  const QueueLive = Layer.effect(WorkQueue, Effect.map(WorkQueue, options.queue ?? identity)).pipe(
    Layer.provide(WorkQueue.layer.pipe(Layer.provide(ConfigLive))),
  );
  const IdentityLive = Layer.succeed(GitHubIdentity, GitHubIdentity.of({ verified }));
  let delayed = false;
  const client = HttpClient.make((request) => {
    options.requests.push(request.url);
    const routes = options.routes?.() ?? routesFor(options.commentBody, options.extraComments);
    const payload = routes.find(([fragment]) => request.url.includes(fragment))?.[1] ?? {};
    const respond = Effect.succeed(
      HttpClientResponse.fromWeb(
        request,
        new Response(JSON.stringify(payload), {
          status: 200,
          headers: { 'content-type': 'application/json' },
        }),
      ),
    );
    if (options.firstRequestDelayMs === undefined || delayed) return respond;
    delayed = true;
    return Effect.sleep(`${options.firstRequestDelayMs} millis`).pipe(Effect.andThen(respond));
  });
  const GitHubLive = Layer.succeed(
    GitHubClient,
    GitHubClient.of({
      reconcileReaction: () => Effect.void,
      authenticated: Effect.succeed(
        client.pipe(
          HttpClient.mapRequestEffect(
            (req): Effect.Effect<HttpClientRequest.HttpClientRequest, GitHubCredentialError> =>
              Effect.succeed(HttpClientRequest.prependUrl(req, 'https://api.github.test')),
          ),
        ),
      ),
      addReaction: (repository, target) =>
        options.reactionStatus !== undefined && options.reactionStatus >= 400
          ? Effect.fail(
              new GitHubRequestError({
                message: `Reacting returned status ${options.reactionStatus}`,
              }),
            )
          : Effect.sync(() => {
              reactions.push(`${repository}:${JSON.stringify(target)}`);
            }).pipe(Effect.as(undefined)),
    }),
  );
  const PolicyLive = Layer.effect(
    Policy,
    parsePolicy(
      options.policy ??
        `[defaults]\nexecution = "automatic"\n[limits]\nmaxQueueDepth = ${options.maxQueueDepth ?? 10_000}\n[repositories]\nallow = ["edloidas/lictor"]`,
      ['edloidas'],
    ).pipe(Effect.map(Policy.of)),
  );
  const Services = Layer.mergeAll(ConfigLive, QueueLive, GitHubLive, IdentityLive, PolicyLive);
  return Layer.merge(DeliveryWorker.layer.pipe(Layer.provide(Services)), Services);
};

const run = (
  verified: Effect.Effect<VerifiedIdentity, GitHubIdentityError>,
  passes = 1,
  deliveryBody: string = body,
  options: { readonly reactionStatus?: number; readonly policy?: string } = {},
) => {
  const reactions: string[] = [];
  const requests: string[] = [];
  return Effect.runPromise(
    Effect.scoped(
      Effect.gen(function* () {
        const queue = yield* WorkQueue;
        yield* queue.receiveDelivery({
          id: 'delivery-1',
          event: 'notification',
          body: deliveryBody,
          source: 'notification',
        });
        const worker = yield* DeliveryWorker;
        // Repeated deliberately. The drain loop reclaims a pending delivery
        // every cycle, and `claimDelivery` increments `attempts` each time, so
        // a branch that merely defers condemnation looks correct on the first
        // pass and destroys the inbox on the third.
        let processed = false;
        for (let pass = 0; pass < passes; pass += 1) {
          processed = yield* worker.runOnce;
        }
        return {
          processed,
          status: yield* queue.deliveryStatus('delivery-1'),
          counts: yield* queue.counts,
          reactions,
          requests,
          audit: yield* queue.auditLog(1),
          cursor: yield* queue.notificationCursor('14567'),
          delivery: yield* queue.inspectDelivery('delivery-1'),
        };
      }).pipe(
        Effect.provide(Logger.layer([])),
        Effect.provide(services(verified, reactions, { ...options, requests })),
      ),
    ),
  );
};

describe('DeliveryWorker', () => {
  it.each(['approval', 'automatic'])(
    'applies the %s policy through maintenance',
    async (execution) => {
      const policy = `[defaults]
execution = "${execution}"
[limits]
approvalExpiryHours = 6
[repositories]
allow = ["edloidas/lictor"]`;
      const result = await Effect.runPromise(
        Effect.gen(function* () {
          const queue = yield* WorkQueue;
          const sweep = queue.maintenanceFor(yield* Policy);
          yield* queue.receiveDelivery({
            id: 'delivery-1',
            event: 'notification',
            body,
            source: 'notification',
          });
          yield* TestClock.adjust('1 hour');
          const enqueuedAt = yield* Clock.currentTimeMillis;
          yield* (yield* DeliveryWorker).runOnce;
          const job = yield* queue.job(1);
          if (!job) throw new Error('Expected the delivery to enqueue a job');
          const deadline = enqueuedAt + 6 * 60 * 60 * 1000;
          yield* TestClock.setTime(deadline - 1);
          const before = yield* sweep;
          yield* TestClock.adjust(1);
          const at = yield* sweep;
          const pending = yield* queue.job(job.id);
          yield* TestClock.adjust(1);
          const after = yield* sweep;
          yield* TestClock.adjust(1);
          const again = yield* sweep;
          return {
            job,
            enqueuedAt,
            deadline,
            pending,
            expired: [before.expired, at.expired, after.expired, again.expired],
            final: yield* queue.job(job.id),
            messages: yield* queue.outboxFor(job.id),
          };
        }).pipe(
          Effect.provide(Logger.layer([])),
          Effect.provide(
            services(Effect.succeed({ login: 'adiutriel', tokenExpiresAt: undefined }), [], {
              requests: [],
              policy,
            }),
          ),
          Effect.provide(TestClock.layer()),
        ),
      );
      expect(result.job.createdAt).toBe(result.enqueuedAt);
      expect(result.pending?.status).toBe('pending');
      if (execution === 'automatic') {
        expect(result.job.work.approvalRequired).toBeUndefined();
        expect(result.job.holdExpiresAt).toBeUndefined();
        expect(result.expired).toEqual([0, 0, 0, 0]);
        expect(result.final?.status).toBe('pending');
        expect(result.messages).toHaveLength(0);
        return;
      }
      expect(result.job.work.approvalRequired).toBe(true);
      expect(result.job.holdExpiresAt).toBe(result.deadline);
      expect(result.expired).toEqual([0, 0, 1, 0]);
      expect(result.final).toMatchObject({
        status: 'failed',
        outcome: 'expired',
        updatedAt: result.deadline + 1,
        attempts: 0,
      });
      expect(result.messages).toHaveLength(1);
      expect(result.messages[0]).toMatchObject({
        outcome: 'expired',
        createdAt: result.deadline + 1,
        availableAt: result.deadline + 1,
      });
    },
  );

  // Qualification can outlast the lease, and the sweep reads only the row. The
  // threshold sits between the claim-time lease and the one heartbeat renews,
  // so a worker that never renews is reclaimed out from under itself here.
  it('renews the delivery lease while qualification runs', async () => {
    const reactions: string[] = [];
    const requests: string[] = [];
    const result = await Effect.runPromise(
      Effect.scoped(
        Effect.gen(function* () {
          const queue = yield* WorkQueue;
          yield* queue.receiveDelivery({
            id: 'delivery-1',
            event: 'notification',
            body,
            source: 'notification',
          });
          const worker = yield* DeliveryWorker;
          const claimedAt = yield* Clock.currentTimeMillis;
          const fiber = yield* Effect.forkChild(worker.runOnce);
          yield* Effect.sleep('1200 millis');
          const reclaimed = yield* queue.recoverStaleDeliveries(claimedAt + 60_500);
          const processed = yield* Fiber.join(fiber);
          return { reclaimed, processed, status: yield* queue.deliveryStatus('delivery-1') };
        }).pipe(
          Effect.provide(Logger.layer([])),
          Effect.provide(
            services(Effect.succeed({ login: 'adiutriel', tokenExpiresAt: undefined }), reactions, {
              firstRequestDelayMs: 1500,
              requests,
            }),
          ),
        ),
      ),
    );

    expect(result.reclaimed).toBe(0);
    expect(result.processed).toBe(true);
    expect(result.status).toBe('completed');
    expect(requests.length).toBeGreaterThan(0);
  });

  // The lease is a claim on the row, so losing it has to stop the work, not
  // just be noticed. The sweep steals the delivery before the first heartbeat
  // is due; the renewal that then fails is what aborts qualification. Counting
  // requests is the only way to tell that apart from a worker that merely
  // fails at the end — both leave the row `pending`, but one keeps calling
  // GitHub on a delivery it no longer owns. The cycle survives: the row is
  // already requeued, so there is nothing to write and nothing to fail over.
  it('abandons a delivery whose lease it lost mid-qualification', async () => {
    const reactions: string[] = [];
    const requests: string[] = [];
    const result = await Effect.runPromise(
      Effect.scoped(
        Effect.gen(function* () {
          const queue = yield* WorkQueue;
          yield* queue.receiveDelivery({
            id: 'delivery-1',
            event: 'notification',
            body,
            source: 'notification',
          });
          const worker = yield* DeliveryWorker;
          const fiber = yield* Effect.forkChild(worker.runOnce);
          // Inside the first request's delay, and before the heartbeat at 1s.
          yield* Effect.sleep('300 millis');
          const now = yield* Clock.currentTimeMillis;
          const stolen = yield* queue.recoverStaleDeliveries(now + 120_000);
          const exit = yield* Effect.exit(Fiber.join(fiber));
          return { stolen, exit, status: yield* queue.deliveryStatus('delivery-1') };
        }).pipe(
          Effect.provide(Logger.layer([])),
          Effect.provide(
            services(Effect.succeed({ login: 'adiutriel', tokenExpiresAt: undefined }), reactions, {
              firstRequestDelayMs: 1500,
              requests,
            }),
          ),
        ),
      ),
    );

    expect(result.stolen).toBe(1);
    // Absorbed, not failed: a lost lease must not cost the rest of the drain.
    expect(result.exit._tag).toBe('Success');
    // Left where the sweep put it — the worker wrote nothing on the way out.
    expect(result.status).toBe('pending');
    // One request in flight when the lease was lost, and none after.
    expect(requests).toHaveLength(1);
  });

  // The heartbeat is not the only way to learn the claim is gone. Here
  // qualification finishes inside the heartbeat interval, so `finishDelivery`
  // is what discovers it — and it has to be absorbed the same way, or a sweep
  // landing near the end of processing costs the whole drain cycle.
  it('abandons a delivery stolen just before it finished', async () => {
    const reactions: string[] = [];
    const requests: string[] = [];
    const result = await Effect.runPromise(
      Effect.scoped(
        Effect.gen(function* () {
          const queue = yield* WorkQueue;
          yield* queue.receiveDelivery({
            id: 'delivery-1',
            event: 'notification',
            body,
            source: 'notification',
          });
          const worker = yield* DeliveryWorker;
          const fiber = yield* Effect.forkChild(worker.runOnce);
          // Inside the first request's 400ms delay, so processing resumes and
          // completes well before the heartbeat at 1s ever fires.
          yield* Effect.sleep('200 millis');
          const now = yield* Clock.currentTimeMillis;
          const stolen = yield* queue.recoverStaleDeliveries(now + 120_000);
          const exit = yield* Effect.exit(Fiber.join(fiber));
          return { stolen, exit, status: yield* queue.deliveryStatus('delivery-1') };
        }).pipe(
          Effect.provide(Logger.layer([])),
          Effect.provide(
            services(Effect.succeed({ login: 'adiutriel', tokenExpiresAt: undefined }), reactions, {
              firstRequestDelayMs: 400,
              requests,
            }),
          ),
        ),
      ),
    );

    expect(requests.length).toBeGreaterThan(0);
    expect(result.stolen).toBe(1);
    expect(result.exit._tag).toBe('Success');
    // Not completed by the worker that lost it — the sweep's requeue stands.
    expect(result.status).toBe('pending');
  });

  it('completes a delivery it can qualify, and records the acknowledgement', async () => {
    const result = await run(Effect.succeed({ login: 'adiutriel', tokenExpiresAt: undefined }));

    expect(result.processed).toBe(true);
    expect(result.status).toBe('completed');
    expect(result.requests.length).toBeGreaterThan(0);
    expect(result.counts.pending).toBe(1);
    expect(result.audit.map((entry) => entry.capability)).toEqual(['react']);
    expect(result.audit[0]?.outcome).toBe('ok');
    expect(result.delivery).toMatchObject({
      status: 'completed',
      decision: { decision: 'queued', jobId: 1 },
      repository: 'edloidas/lictor',
      subject: { kind: 'issue', number: 17 },
      threadReason: 'mention',
    });
  });

  // The decision is the only record of why a notification produced no job: the
  // reason otherwise lives in a log line.
  it('records why a notification became no work', async () => {
    const result = await run(
      Effect.succeed({ login: 'adiutriel', tokenExpiresAt: undefined }),
      1,
      JSON.stringify({ ...JSON.parse(body), reason: 'ci_activity' }),
    );

    expect(result.status).toBe('completed');
    expect(result.counts.pending).toBe(0);
    expect(result.delivery?.decision).toEqual({ decision: 'ignored', reason: 'machine_traffic' });
  });

  it('records a policy refusal as an ignored delivery', async () => {
    const result = await run(
      Effect.succeed({ login: 'adiutriel', tokenExpiresAt: undefined }),
      1,
      body,
      {
        policy: '[defaults]\nexecution = "denied"\n[repositories]\nallow = ["edloidas/lictor"]',
      },
    );

    expect(result.counts.pending).toBe(0);
    expect(result.delivery?.decision).toEqual({ decision: 'ignored', reason: 'policy_denied' });
  });

  // A retry of the delivery whose enqueue committed before the attempt died is
  // the job's origin; another delivery naming the same interaction is not. The
  // third delivery matches both kinds of row at once, and its own one wins.
  it('tells the job a delivery created apart from one it duplicated', async () => {
    const reactions: string[] = [];
    const requests: string[] = [];
    const result = await Effect.runPromise(
      Effect.scoped(
        Effect.gen(function* () {
          const queue = yield* WorkQueue;
          const worker = yield* DeliveryWorker;
          for (const id of ['delivery-1', 'delivery-2']) {
            yield* queue.receiveDelivery({
              id,
              event: 'notification',
              body,
              source: 'notification',
            });
            yield* worker.runOnce;
          }
          const origin: WorkItem = {
            deliveryId: 'delivery-3',
            interactionId: 'interrupted-interaction',
            repository: 'edloidas/lictor',
            sender: 'edloidas',
            targets: ['adiutriel'],
            reasons: ['mentioned'],
            subject: {
              kind: 'issue',
              number: 17,
              title: 'Keep the queue moving',
              url: 'https://github.com/edloidas/lictor/issues/17',
            },
          };
          // What an attempt that died between enqueue and finish leaves behind.
          const { jobId } = yield* queue.enqueue(origin);
          yield* queue.receiveDelivery({
            id: 'delivery-3',
            event: 'notification',
            body,
            source: 'notification',
          });
          yield* worker.runOnce;
          return {
            jobId,
            first: yield* queue.inspectDelivery('delivery-1'),
            second: yield* queue.inspectDelivery('delivery-2'),
            third: yield* queue.inspectDelivery('delivery-3'),
          };
        }).pipe(
          Effect.provide(Logger.layer([])),
          Effect.provide(
            services(Effect.succeed({ login: 'adiutriel', tokenExpiresAt: undefined }), reactions, {
              requests,
            }),
          ),
        ),
      ),
    );

    expect(result.first?.decision).toEqual({ decision: 'queued', jobId: 1 });
    expect(result.second?.decision).toEqual({ decision: 'duplicate', jobId: 1 });
    expect(result.third?.decision).toEqual({ decision: 'queued', jobId: result.jobId });
  });

  // The first attempt commits the job and moves the cursor to the thread's
  // activity time, later than the comment; the retry then sees no trigger.
  it('records the job a retried delivery queued before its first attempt failed', async () => {
    const reactions: string[] = [];
    const requests: string[] = [];
    let finishes = 0;
    const result = await Effect.runPromise(
      Effect.scoped(
        Effect.gen(function* () {
          const queue = yield* WorkQueue;
          yield* queue.receiveDelivery({
            id: 'delivery-1',
            event: 'notification',
            body: JSON.stringify({ ...JSON.parse(body), updated_at: '2026-08-21T10:00:05Z' }),
            source: 'notification',
          });
          const worker = yield* DeliveryWorker;
          yield* worker.runOnce;
          yield* worker.runOnce;
          return {
            delivery: yield* queue.inspectDelivery('delivery-1'),
            jobs: yield* queue.listJobs(10),
          };
        }).pipe(
          Effect.provide(Logger.layer([])),
          Effect.provide(
            services(Effect.succeed({ login: 'adiutriel', tokenExpiresAt: undefined }), reactions, {
              requests,
              queue: (queue) =>
                WorkQueue.of({
                  ...queue,
                  finishDelivery: (...args) =>
                    finishes++ === 0
                      ? Effect.fail(new QueueError({ operation: 'finish', cause: 'disk full' }))
                      : queue.finishDelivery(...args),
                }),
            }),
          ),
        ),
      ),
    );

    expect(result.jobs).toHaveLength(1);
    expect(result.delivery).toMatchObject({
      status: 'completed',
      attempts: 2,
      decision: { decision: 'queued', jobId: 1 },
    });
  });

  // The cursor is what makes the next sweep scan from the right anchor. Moving
  // it is not optional bookkeeping: without it the same comment is re-examined
  // and re-attributed on every poll.
  it('advances the thread cursor once the job is committed', async () => {
    const result = await run(Effect.succeed({ login: 'adiutriel', tokenExpiresAt: undefined }));

    expect(result.cursor).toBe(Date.parse('2026-08-21T10:00:00Z'));
  });

  it('keeps the cursor through an unreadable timestamp and a failed enqueue, then replays once', async () => {
    let attempts = 0;
    const reactions: string[] = [];
    const before = Date.parse('2026-08-21T09:00:00Z');
    const updated_at = '2026-08-21T10:01:00Z';
    await Effect.runPromise(
      Effect.scoped(
        Effect.gen(function* () {
          const queue = yield* WorkQueue;
          const worker = yield* DeliveryWorker;
          const deliver = (id: string, time: string) =>
            queue
              .receiveDelivery({
                id,
                event: 'notification',
                source: 'notification',
                body: JSON.stringify({ ...JSON.parse(body), updated_at: time }),
              })
              .pipe(Effect.andThen(worker.runOnce));
          yield* queue.advanceNotificationCursor('14567', before);
          yield* deliver('invalid', 'bad-date');
          expect((yield* queue.inspectDelivery('invalid'))?.decision).toEqual({
            decision: 'ignored',
            reason: 'activity_time_unreadable',
          });
          expect(yield* queue.notificationCursor('14567')).toBe(before);
          yield* deliver('valid', updated_at);
          expect(yield* queue.deliveryStatus('valid')).toBe('pending');
          expect(yield* queue.notificationCursor('14567')).toBe(before);
          expect(yield* queue.listJobs(10)).toHaveLength(0);
          yield* worker.runOnce;
          expect(yield* queue.notificationCursor('14567')).toBe(Date.parse(updated_at));
          expect((yield* queue.inspectDelivery('valid'))?.decision?.decision).toBe('queued');
          yield* deliver('replay', updated_at);
          expect((yield* queue.inspectDelivery('replay'))?.decision).toEqual({
            decision: 'ignored',
            reason: 'no_trigger',
          });
          expect(yield* queue.listJobs(10)).toHaveLength(1);
          expect(reactions).toHaveLength(1);
        }).pipe(
          Effect.provide(Logger.layer([])),
          Effect.provide(
            services(Effect.succeed({ login: 'adiutriel', tokenExpiresAt: undefined }), reactions, {
              requests: [],
              queue: (queue) =>
                WorkQueue.of({
                  ...queue,
                  enqueue: (...args) =>
                    attempts++ === 0
                      ? Effect.fail(new QueueError({ operation: 'enqueue', cause: 'disk full' }))
                      : queue.enqueue(...args),
                }),
            }),
          ),
        ),
      ),
    );
  });

  it.each(['2026-08-21T10:00:00Z', '2026-08-21T10:01:00Z'])(
    'lets a reply at %s past a previously queued mention at the inclusive cursor',
    async (later) => {
      const extra: unknown[] = [];
      const addComment = (id: number, body: string, at: string) =>
        extra.push({
          ...comments[0],
          id,
          node_id: `IC_${id}`,
          html_url: `${issue.html_url}#issuecomment-${id}`,
          body,
          created_at: at,
          updated_at: at,
        });
      const reactions: string[] = [];
      await Effect.runPromise(
        Effect.scoped(
          Effect.gen(function* () {
            const queue = yield* WorkQueue;
            const worker = yield* DeliveryWorker;
            const deliver = (id: string, updated_at: string) =>
              Effect.gen(function* () {
                yield* queue.receiveDelivery({
                  id,
                  event: 'notification',
                  source: 'notification',
                  body: JSON.stringify({ ...JSON.parse(body), updated_at }),
                });
                yield* worker.runOnce;
                return (yield* queue.inspectDelivery(id))?.decision;
              });
            expect(yield* deliver('mention', '2026-08-21T10:00:00Z')).toEqual({
              decision: 'queued',
              jobId: 1,
            });
            addComment(98, 'earlier context', '2026-08-21T10:00:00Z');
            expect(yield* deliver('older', '2026-08-21T10:00:00Z')).toEqual({
              decision: 'duplicate',
              jobId: 1,
            });
            addComment(100, 'please check again', later);
            expect(yield* deliver('reply', later)).toEqual({ decision: 'queued', jobId: 2 });
            expect((yield* queue.job(2))?.work).toMatchObject({
              continuation: true,
              origin: { jobId: 1 },
              reasons: ['continued'],
              context: { kind: 'issue_comment', id: 100 },
            });
            expect(yield* deliver('replay', later)).toEqual({ decision: 'duplicate', jobId: 2 });
            expect(reactions).toHaveLength(2);
            const next = '2026-08-21T10:02:00Z';
            const latest = '2026-08-21T10:03:00Z';
            addComment(101, '@adiutriel new task', next);
            addComment(102, 'more context', latest);
            expect(yield* deliver('both', latest)).toEqual({ decision: 'queued', jobId: 3 });
            expect((yield* queue.job(3))?.work).toMatchObject({
              reasons: ['mentioned'],
              context: { kind: 'issue_comment', id: 101 },
            });
            expect(yield* queue.listJobs()).toHaveLength(3);
          }).pipe(
            Effect.provide(Logger.layer([])),
            Effect.provide(
              services(
                Effect.succeed({ login: 'adiutriel', tokenExpiresAt: undefined }),
                reactions,
                {
                  requests: [],
                  extraComments: extra,
                },
              ),
            ),
          ),
        ),
      );
    },
  );

  it.each(['assign', 'review_requested'])(
    'requires a new %s event after reopening even after cursor pruning',
    async (reason) => {
      const stamp = '2026-08-21T10:00:00Z';
      const request = {
        id: 1,
        created_at: stamp,
        actor: issue.user,
        ...(reason === 'assign'
          ? { event: 'assigned', assignee: { login: 'adiutriel' } }
          : {
              event: 'review_requested',
              review_requester: issue.user,
              requested_reviewer: { login: 'adiutriel' },
            }),
      };
      const events: unknown[] = [request, { id: 2, event: 'closed', created_at: stamp }];
      let state = 'closed';
      const thread = JSON.parse(body);
      const notification = JSON.stringify({
        ...thread,
        reason,
        last_read_at: '2026-08-21T09:00:00Z',
        subject: { ...thread.subject, type: reason === 'assign' ? 'Issue' : 'PullRequest' },
      });
      await Effect.runPromise(
        Effect.scoped(
          Effect.gen(function* () {
            const queue = yield* WorkQueue;
            const worker = yield* DeliveryWorker;
            const deliver = (id: string) =>
              Effect.gen(function* () {
                yield* queue.receiveDelivery({
                  id,
                  event: 'notification',
                  source: 'notification',
                  body: notification,
                });
                yield* worker.runOnce;
                expect(yield* queue.notificationCursor('14567')).toBe(Date.parse(stamp));
                return (yield* queue.inspectDelivery(id))?.decision;
              });
            expect(yield* deliver('closed')).toMatchObject({
              decision: 'ignored',
              notes: ['subject_closed'],
            });
            state = 'open';
            events.push({ id: 3, event: 'reopened', created_at: stamp });
            expect(yield* deliver('reopened')).toEqual({
              decision: 'ignored',
              reason: 'no_trigger',
            });
            const now = yield* Clock.currentTimeMillis;
            yield* queue.maintenance(0, now + 1, now + 1);
            expect(yield* queue.notificationCursor('14567')).toBeUndefined();
            expect(yield* deliver('pruned')).toEqual({ decision: 'ignored', reason: 'no_trigger' });
            events.push({ ...request, id: 4 });
            expect(yield* deliver('fresh')).toEqual({ decision: 'queued', jobId: 1 });
            expect((yield* queue.job(1))?.work.context).toEqual({
              kind: reason === 'assign' ? 'assigned' : 'review_requested',
              id: 4,
              number: 17,
            });
            expect(yield* deliver('repeat')).toEqual({ decision: 'duplicate', jobId: 1 });
            expect(yield* queue.listJobs(10)).toHaveLength(1);
          }).pipe(
            Effect.provide(Logger.layer([])),
            Effect.provide(
              services(Effect.succeed({ login: 'adiutriel', tokenExpiresAt: undefined }), [], {
                requests: [],
                routes: () => [
                  ['/issues/17/events', events],
                  [
                    '/issues/17/comments',
                    [
                      {
                        ...comments[0],
                        created_at: issue.created_at,
                        updated_at: issue.created_at,
                      },
                    ],
                  ],
                  ['/pulls/17/comments', []],
                  ['/pulls/17/reviews', []],
                  ['/issues/17', { ...issue, state }],
                ],
              }),
            ),
          ),
        ),
      );
    },
  );

  // A reaction is a courtesy, the job is the product. A refused reaction must
  // not reach the delivery worker's error channel, where a non-`QueueError`
  // failure marks the delivery permanently failed and throws away work that is
  // already durably queued.
  it('completes the delivery even when the reaction is refused', async () => {
    const result = await run(
      Effect.succeed({ login: 'adiutriel', tokenExpiresAt: undefined }),
      1,
      body,
      { reactionStatus: 403 },
    );

    expect(result.status).toBe('completed');
    expect(result.requests.length).toBeGreaterThan(0);
    expect(result.counts.pending).toBe(1);
    expect(result.audit[0]?.outcome).toBe('react_failed');
  });

  // The whole point of resolving the answer here rather than a stage later:
  // qualification would otherwise turn the reply into a second job and advance
  // the cursor past it, leaving the parked one waiting on a comment nothing
  // will look at again.
  it.each([false, true])(
    'routes a reply according to question expiry (expired %s)',
    async (expired) => {
      const reactions: string[] = [];
      const requests: string[] = [];
      const result = await Effect.runPromise(
        Effect.scoped(
          Effect.gen(function* () {
            const queue = yield* WorkQueue;
            const parked: WorkItem = {
              deliveryId: 'asking-delivery',
              interactionId: 'asking-interaction',
              repository: 'edloidas/lictor',
              sender: 'edloidas',
              targets: ['adiutriel'],
              reasons: ['mentioned'],
              subject: {
                kind: 'issue',
                number: 17,
                title: 'Keep the queue moving',
                url: 'https://github.com/edloidas/lictor/issues/17',
              },
            };
            const { jobId } = yield* queue.enqueue(parked);
            const claimed = yield* queue.claim;
            // Under the test clock the question is asked at the epoch, which puts
            // it before the fixture comment rather than after it.
            yield* queue.park({
              jobId,
              attemptNumber: claimed?.attempts ?? 1,
              repository: parked.repository,
              subjectNumber: parked.subject.number,
              question: 'which branch?',
              answerers: ['edloidas'],
              askedAt: yield* Clock.currentTimeMillis,
              expiresAt: expired ? 1 : 4_000_000_000_000,
            });
            if (expired) yield* TestClock.adjust('1 second');
            yield* queue.receiveDelivery({
              id: 'delivery-1',
              event: 'notification',
              body,
              source: 'notification',
            });
            const processed = yield* (yield* DeliveryWorker).runOnce;
            return {
              history: (yield* queue.history({})).items,
              jobId,
              processed,
              counts: yield* queue.counts,
              job: yield* queue.job(jobId),
              jobs: yield* queue.listJobs(10),
              cursor: yield* queue.notificationCursor('14567'),
              delivery: yield* queue.inspectDelivery('delivery-1'),
              reactions,
            };
          }).pipe(
            Effect.provide(Logger.layer([])),
            Effect.provide(
              services(
                Effect.succeed({ login: 'adiutriel', tokenExpiresAt: undefined }),
                reactions,
                {
                  requests,
                },
              ),
            ),
            Effect.provide(TestClock.layer()),
          ),
        ),
      );

      expect(result.processed).toBe(true);
      const reply = result.history.find((m) => m.url.endsWith('issuecomment-99'));
      if (expired) {
        expect(result.jobs).toHaveLength(2);
        expect(reply?.jobId).toBeGreaterThan(result.jobId);
        return;
      }
      expect(reply?.jobId).toBe(result.jobId);
      expect(result.job?.work.answerRevision).toBe(reply?.revision);
      // One job, not two: the reply resumed the row that asked.
      expect(result.jobs).toHaveLength(1);
      expect(result.job?.questionId).toBeUndefined();
      expect(result.job?.work.answerUrl).toBe(
        'https://github.com/edloidas/lictor/issues/17#issuecomment-99',
      );
      // Still the asking turn's, so resuming granted nothing the question did not
      // already hold.
      expect(result.job?.work.reasons).toEqual(['mentioned']);
      expect(result.counts.pending).toBe(1);
      expect(result.cursor).toBe(Date.parse('2026-08-21T10:00:00Z'));
      expect(result.delivery?.decision).toEqual({
        decision: 'answered',
        answered: { jobId: result.jobId, resumed: true },
      });
      // Recorded rather than endorsed: the eyes reaction rides a fresh insert, so
      // answering a question is currently acknowledged only by whatever the
      // resumed job eventually posts.
      expect(result.reactions).toEqual([]);
    },
  );

  // One window can answer the parked question and carry a new request from
  // someone else; the delivery did both, and the record keeps both.
  it('records an answer beside the job the same window queued', async () => {
    const reactions: string[] = [];
    const requests: string[] = [];
    const result = await Effect.runPromise(
      Effect.scoped(
        Effect.gen(function* () {
          const queue = yield* WorkQueue;
          const parked: WorkItem = {
            deliveryId: 'asking-delivery',
            interactionId: 'asking-interaction',
            repository: 'edloidas/lictor',
            sender: 'edloidas',
            targets: ['adiutriel'],
            reasons: ['mentioned'],
            subject: {
              kind: 'issue',
              number: 17,
              title: 'Keep the queue moving',
              url: 'https://github.com/edloidas/lictor/issues/17',
            },
          };
          const { jobId } = yield* queue.enqueue(parked);
          const claimed = yield* queue.claim;
          yield* queue.park({
            jobId,
            attemptNumber: claimed?.attempts ?? 1,
            repository: parked.repository,
            subjectNumber: parked.subject.number,
            question: 'which branch?',
            answerers: ['edloidas'],
            askedAt: yield* Clock.currentTimeMillis,
            expiresAt: 4_000_000_000_000,
          });
          yield* queue.receiveDelivery({
            id: 'delivery-1',
            event: 'notification',
            body,
            source: 'notification',
          });
          yield* (yield* DeliveryWorker).runOnce;
          return { jobId, delivery: yield* queue.inspectDelivery('delivery-1') };
        }).pipe(
          Effect.provide(Logger.layer([])),
          Effect.provide(
            services(Effect.succeed({ login: 'adiutriel', tokenExpiresAt: undefined }), reactions, {
              requests,
              policy:
                '[defaults]\nexecution = "automatic"\nsenders = ["edloidas", "octocat"]\n[repositories]\nallow = ["edloidas/lictor"]',
              extraComments: [
                {
                  ...comments[0],
                  id: 100,
                  node_id: 'IC_100',
                  html_url: 'https://github.com/edloidas/lictor/issues/17#issuecomment-100',
                  body: '@adiutriel also bump the changelog',
                  user: { login: 'octocat' },
                },
              ],
            }),
          ),
          Effect.provide(TestClock.layer()),
        ),
      ),
    );

    expect(result.delivery?.decision).toEqual({
      decision: 'queued',
      jobId: result.jobId + 1,
      answered: { jobId: result.jobId, resumed: true },
    });
  });

  // A dead credential says nothing about the delivery. `failed` is terminal —
  // neither the startup reset nor the control plane recovers such a row — so
  // condemning the inbox for a daemon-side misconfiguration silently voids the
  // guarantee that a committed delivery is durable.
  it.each([1, 3, 5])(
    'does not condemn a delivery when the credential cannot be verified, after %i passes',
    async (passes) => {
      const result = await run(
        Effect.fail(
          new GitHubIdentityError({
            message: 'Credential belongs to someone-else, not the expected adiutriel',
          }),
        ),
        passes,
      );

      expect(result.processed).toBe(true);
      expect(result.status).toBe('pending');
      expect(result.counts.pending).toBe(0);
    },
  );

  // Driven under the test clock because the assertion is the length of the
  // sleep: every pass leaves the same refunded `pending` row behind, so the row
  // alone cannot show it.
  it('waits the backoff cap on every pass while the job queue is full', async () => {
    const filler: WorkItem = {
      deliveryId: 'filler',
      interactionId: 'interaction-filler',
      repository: 'edloidas/lictor',
      sender: 'edloidas',
      targets: ['adiutriel'],
      reasons: ['assigned'],
      subject: {
        kind: 'issue',
        number: 1,
        title: 'Occupies the only slot',
        url: 'https://github.com/edloidas/lictor/issues/1',
      },
    };
    // The refund is the final write before the capped sleep.
    const refunded = await Effect.runPromise(Queue.unbounded<void>());
    const requests: string[] = [];
    const result = await Effect.runPromise(
      Effect.scoped(
        Effect.gen(function* () {
          const queue = yield* WorkQueue;
          yield* queue.enqueue(filler);
          yield* queue.receiveDelivery({
            id: 'delivery-1',
            event: 'notification',
            body,
            source: 'notification',
          });
          const worker = yield* DeliveryWorker;
          const pass = Effect.gen(function* () {
            const fiber = yield* Effect.forkChild(worker.runOnce);
            yield* Queue.take(refunded);
            yield* TestClock.adjust('59 seconds');
            const early = Option.fromNullishOr(fiber.pollUnsafe());
            yield* TestClock.adjust('1 second');
            const done = Option.fromNullishOr(fiber.pollUnsafe());
            return { early: early._tag, done: done._tag };
          });
          const passes = [yield* pass, yield* pass];
          return { passes, next: yield* queue.claimDelivery };
        }).pipe(
          Effect.provide(Logger.layer([])),
          Effect.provide(
            services(Effect.succeed({ login: 'adiutriel', tokenExpiresAt: undefined }), [], {
              requests,
              maxQueueDepth: 1,
              queue: (queue) =>
                WorkQueue.of({
                  ...queue,
                  retryDelivery: (...args) =>
                    queue
                      .retryDelivery(...args)
                      .pipe(Effect.tap(() => Queue.offer(refunded, undefined))),
                }),
            }),
          ),
          Effect.provide(TestClock.layer()),
        ),
      ),
    );

    expect(result.passes).toEqual([
      { early: 'None', done: 'Some' },
      { early: 'None', done: 'Some' },
    ]);
    expect(requests.length).toBeGreaterThan(0);
    // Two refunded passes leave the row where a fresh claim finds attempt 1.
    expect(result.next).toMatchObject({ id: 'delivery-1', status: 'processing', attempts: 1 });
  });

  // Parse and schema failures are properties of the stored bytes, so they are
  // condemned on the first pass and stay condemned — a later pass must not
  // resurrect them, which is what distinguishes terminal from budgeted. A
  // condemned delivery is not reclaimed, so a later pass finds an empty inbox.
  it.each([1, 3])('condemns an unparseable body after %i passes', async (passes) => {
    const result = await run(
      Effect.succeed({ login: 'adiutriel', tokenExpiresAt: undefined }),
      passes,
      'not-json',
    );

    expect(result.processed).toBe(passes === 1);
    expect(result.status).toBe('failed');
    expect(result.counts.pending).toBe(0);
  });

  it.each([1, 3])('condemns a body the thread schema rejects after %i passes', async (passes) => {
    const result = await run(
      Effect.succeed({ login: 'adiutriel', tokenExpiresAt: undefined }),
      passes,
      'null',
    );

    expect(result.processed).toBe(passes === 1);
    expect(result.status).toBe('failed');
    expect(result.counts.pending).toBe(0);
  });

  // Anything the worker cannot classify is presumed transient and retried
  // within the attempt budget — this is the path enrichment-fetch transport
  // errors land on. `Effect.die` stands in for such an error, because defects
  // skip every named branch by construction.
  it.each([1, 2])('keeps retrying an unclassifiable failure after %i passes', async (passes) => {
    const result = await run(Effect.die(new Error('enrichment fetch exploded')), passes);

    expect(result.processed).toBe(true);
    expect(result.status).toBe('pending');
  });

  it('condemns an unclassifiable failure once the attempt budget is spent', async () => {
    const result = await run(Effect.die(new Error('enrichment fetch exploded')), 3);

    expect(result.status).toBe('failed');
    // The budget flip finishes no decision, so the read names it.
    expect(result.delivery?.decision).toEqual({ decision: 'quarantined' });
    expect(result.delivery?.lastError).toContain('enrichment fetch exploded');
  });

  // The recording bound reaches qualification from here and nowhere else, so a
  // literal in its place would satisfy every test that only reads the record.
  // Asserted through the configured value: shrink it and the same fixture
  // comment has to come back clipped.
  it('records the trigger against the configured delivery bound', async () => {
    const requests: string[] = [];
    const reactions: string[] = [];
    const result = await Effect.runPromise(
      Effect.scoped(
        Effect.gen(function* () {
          const queue = yield* WorkQueue;
          yield* queue.receiveDelivery({
            id: 'delivery-1',
            event: 'notification',
            body,
            source: 'notification',
          });
          yield* (yield* DeliveryWorker).runOnce;
          return yield* queue.listJobs(10);
        }).pipe(
          Effect.provide(Logger.layer([])),
          Effect.provide(
            services(Effect.succeed({ login: 'adiutriel', tokenExpiresAt: undefined }), reactions, {
              requests,
              // One knob, two quantities: it also gates the stored delivery,
              // so it has to stay above the notification envelope while
              // falling below the comment this trigger is recorded from.
              deliveryMaxBytes: 512,
              commentBody: `@adiutriel ${'x'.repeat(600)}`,
            }),
          ),
        ),
      ),
    );

    const [listed] = result;
    if (listed === undefined || !('work' in listed)) throw new Error('expected a decoded job');
    expect(listed.work.trigger?.clipped).toBe(true);
    expect(Buffer.byteLength(listed.work.trigger?.text ?? '')).toBe(512);
  });
});

describe('isTerminalFailure', () => {
  // Built from a real schema rejection rather than a lookalike object: the
  // predicate must recognize the actual `SchemaError` the decoder produces.
  const parseError = Effect.runSync(
    Effect.flip(Schema.decodeUnknownEffect(Schema.Struct({ login: Schema.String }))({})),
  );

  it('names parse and schema failures terminal', () => {
    expect(isTerminalFailure(parseError)).toBe(true);
  });

  it('leaves everything else to the retry path', () => {
    expect(isTerminalFailure(new QueueError({ operation: 'claim', cause: undefined }))).toBe(false);
    expect(isTerminalFailure(new GitHubIdentityError({ message: 'nope' }))).toBe(false);
    expect(isTerminalFailure(new Error('transport down'))).toBe(false);
    expect(isTerminalFailure(undefined)).toBe(false);
  });
});

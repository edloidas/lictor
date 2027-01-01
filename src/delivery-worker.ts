import { Cause, Clock, Context, Data, Effect, Layer, Schedule, type Schema } from 'effect';
import { isTagged } from 'effect/Predicate';
import { LictorConfig } from './config.ts';
import { describeCause } from './diagnostics.ts';
import { GitHubClient } from './github/client.ts';
import { GitHubIdentity, type GitHubIdentityError } from './github/identity.ts';
import type { IntakeDecision } from './intake-decision.ts';
import { NotificationError, qualifyNotification } from './notifications/qualify.ts';
import { decodeThread, subjectRef } from './notifications/thread.ts';
import { Policy } from './policy.ts';
import {
  CLAIM_FENCED_OPERATIONS,
  type DeliverySource,
  type InboxDelivery,
  type QueueError,
  QueueFull,
  WorkQueue,
} from './queue/work-queue.ts';
import type { ContextRef, WorkItem } from './work-item.ts';

class InvalidStoredDelivery extends Data.TaggedError('InvalidStoredDelivery')<{
  readonly cause: unknown;
}> {}

/**
 * Whether a failed delivery is condemned on first sight.
 *
 * A body no decoder accepts describes the delivery alone: it fails identically
 * on every retry, so spending the attempt budget on it only delays the
 * inevitable by a fixed number of passes. Everything else — transport errors,
 * throttles, defects, tags this file has never seen — takes the retry path,
 * because the moment qualification grows enrichment fetches, a transient
 * GitHub 502 must cost an attempt, not the delivery.
 */
export const isTerminalFailure = (
  error: unknown,
): error is InvalidStoredDelivery | Schema.SchemaError =>
  isTagged('InvalidStoredDelivery')(error) || isTagged('SchemaError')(error);

type ProcessRequirements = GitHubClient | GitHubIdentity | LictorConfig | Policy | WorkQueue;

const DELIVERY_BACKOFF_CAP_MS = 60_000;

const claimLost: ReadonlySet<string> = new Set(Object.values(CLAIM_FENCED_OPERATIONS));

/** Whether a failure means this worker no longer holds the delivery. */
const isClaimLost = (error: unknown): error is QueueError =>
  isTagged('QueueError')(error) && claimLost.has((error as QueueError).operation);

const isQueueFull = (error: QueueError): boolean => error.cause instanceof QueueFull;

/**
 * Eyes reaction on the triggering comment, and the audit row recording it.
 * Strictly best-effort: a non-`QueueError` failure here marks the delivery
 * permanently `failed`, so no reaction GitHub refused may throw away durably
 * queued work.
 */
const acknowledge = (work: WorkItem, context: ContextRef, jobId: number) =>
  Effect.gen(function* () {
    const github = yield* GitHubClient;
    const queue = yield* WorkQueue;
    const content = work.reactions?.acknowledge ?? 'eyes';
    const input = JSON.stringify({ target: context, content });
    const outcome = yield* github.addReaction(work.repository, context, content).pipe(
      Effect.as('ok'),
      Effect.catch((error) =>
        Effect.logWarning('Could not acknowledge queued work').pipe(
          Effect.annotateLogs({ job: jobId, repository: work.repository, reason: error.message }),
          Effect.as('react_failed'),
        ),
      ),
    );
    yield* queue.recordAudit({
      jobId,
      repository: work.repository,
      actor: 'daemon',
      capability: 'react',
      input,
      outcome,
    });
  }).pipe(
    Effect.catchCause((cause) =>
      Cause.hasInterruptsOnly(cause)
        ? Effect.interrupt
        : Effect.logWarning('Acknowledgement failed').pipe(
            Effect.annotateLogs({ job: jobId, reason: describeCause(cause) }),
          ),
    ),
  );

const processBySource: Record<
  DeliverySource,
  (
    stored: InboxDelivery,
  ) => Effect.Effect<
    IntakeDecision,
    | InvalidStoredDelivery
    | Schema.SchemaError
    | NotificationError
    | GitHubIdentityError
    | QueueError,
    ProcessRequirements
  >
> = {
  /** One decoder per `DeliverySource`; the map forces each into existence. */
  notification: (stored) =>
    Effect.gen(function* () {
      // ! A throw inside `Effect.gen` is a defect, which none of the recovery
      // ! branches below would see — so `JSON.parse` goes through `Effect.try`.
      const raw = yield* Effect.try({
        try: () => JSON.parse(stored.body) as unknown,
        catch: (cause) => new InvalidStoredDelivery({ cause }),
      });
      const thread = yield* decodeThread(raw);
      const identity = yield* GitHubIdentity;
      const { login } = yield* identity.verified;
      const queue = yield* WorkQueue;
      const policy = yield* Policy;
      const config = yield* LictorConfig;
      // Trust is resolved per repository, not globally: trusted for one owner's
      // repositories is not trusted for every other one she can access.
      const threadPolicy = policy.forRepository(thread.repository.full_name);
      const cursorMs = yield* queue.notificationCursor(thread.id);
      const subject = subjectRef(thread);
      const live =
        subject === undefined
          ? false
          : yield* queue.livenessFor(thread.repository.full_name, subject.kind, subject.number);
      // Read in the same pass that qualifies, so an answer is recognised before
      // the cursor moves past it. Fetched once here rather than per candidate:
      // qualification already holds the comments, and a second walk would cost
      // the delivery another round trip to say the same thing.
      const pending =
        subject === undefined
          ? undefined
          : yield* queue.pendingQuestion(thread.repository.full_name, subject.kind, subject.number);
      const parked =
        pending?.expiresAt !== undefined && pending.expiresAt < (yield* Clock.currentTimeMillis)
          ? undefined
          : pending;
      const answersTaken =
        subject === undefined
          ? []
          : yield* queue.answersTaken(thread.repository.full_name, subject.kind, subject.number);
      const {
        work: primary,
        laterReply,
        answer,
        lastActivityAt,
        ignored,
        messages,
      } = yield* qualifyNotification({
        deliveryId: stored.id,
        thread,
        policy: {
          selfLogin: login,
          trustedSenders: threadPolicy.accepted ? threadPolicy.trustedSenders : [],
          routingFor: threadPolicy.routingFor,
        },
        cursorMs,
        live,
        answersTaken,
        triggerMaxBytes: config.deliveryMaxBytes,
        ...(parked === undefined
          ? {}
          : {
              question: {
                id: parked.questionId,
                answerers: parked.answerers,
                askedAt: parked.askedAt,
              },
            }),
      });

      if (subject && messages && threadPolicy.accepted && threadPolicy.execution !== 'denied') {
        yield* queue.rememberMessages(thread.repository.full_name, subject.number, messages);
      }
      // Before the enqueue below and before the cursor advances. Fenced on the
      // question id inside the queue, so a redelivered answer resumes nothing a
      // second time.
      let answered: Pick<IntakeDecision, 'answered'> = {};
      if (answer !== undefined && parked !== undefined) {
        const resumed = yield* queue.answerQuestion({
          jobId: parked.jobId,
          questionId: answer.questionId,
          answerUrl: answer.url,
          ...(subject && messages && threadPolicy.accepted && threadPolicy.execution !== 'denied'
            ? {
                history: {
                  repository: thread.repository.full_name,
                  number: subject.number,
                  records: messages.filter((m) => m.url === answer.url),
                },
              }
            : {}),
        });
        if (!resumed)
          return yield* new NotificationError({
            message: 'Question changed during qualification, retrying delivery',
          });
        yield* Effect.logInfo('Resumed parked work on an answer').pipe(
          Effect.annotateLogs({
            job: parked.jobId,
            delivery: stored.id,
            repository: thread.repository.full_name,
            answerer: answer.author,
          }),
        );
        answered = { answered: { jobId: parked.jobId, resumed } };
      }
      // ! Advanced only after the job commits, never before: a cursor moved
      // ! past a failed `enqueue` loses the comment that caused it all.
      const advance = Number.isFinite(lastActivityAt)
        ? queue.advanceNotificationCursor(thread.id, lastActivityAt)
        : Effect.void;

      if (primary === undefined) {
        yield* advance;
        // A retry after the cursor moved past the trigger qualifies nothing, yet
        // its first attempt may already have queued the job.
        const queued = yield* queue.jobForDelivery(stored.id);
        if (queued !== undefined) return { decision: 'queued', jobId: queued, ...answered };
        return answered.answered === undefined
          ? { decision: 'ignored', reason: 'no_trigger', ...ignored }
          : { decision: 'answered', ...answered };
      }

      const repositoryPolicy = policy.forRepository(primary.repository);
      if (!repositoryPolicy.accepted || repositoryPolicy.execution === 'denied') {
        yield* Effect.logInfo('Dropped notification denied by repository policy').pipe(
          Effect.annotateLogs({ delivery: stored.id, repository: primary.repository }),
        );
        yield* advance;
        return { decision: 'ignored', reason: 'policy_denied', ...answered };
      }

      const enqueue = (candidate: WorkItem) => {
        const routing = repositoryPolicy.routingFor?.(candidate.sender);
        const work = {
          ...candidate,
          ...(routing?.reactions ? { reactions: routing.reactions } : {}),
          ...(routing?.guidance ? { guidance: routing.guidance } : {}),
          ...(repositoryPolicy.execution === 'approval' ? { approvalRequired: true } : {}),
        };
        return queue
          .enqueue(work, policy.maxQueueDepth, policy.approvalExpiryMs)
          .pipe(Effect.map((enqueued) => ({ work, enqueued })));
      };
      // The inclusive cursor can return the trigger that armed this thread alongside a new reply.
      const first = yield* enqueue(primary);
      const { work, enqueued } =
        !first.enqueued.fromThisDelivery && laterReply ? yield* enqueue(laterReply) : first;
      yield* advance;

      yield* Effect.logInfo(
        enqueued.inserted ? 'Queued GitHub interaction' : 'Ignored duplicate notification',
      ).pipe(
        Effect.annotateLogs({
          job: enqueued.jobId,
          delivery: stored.id,
          repository: work.repository,
          sender: work.sender,
          targets: work.targets.join(','),
          reasons: work.reasons.join(','),
          subject: `${work.subject.kind}#${work.subject.number}`,
        }),
      );

      // Fresh inserts only: a replayed notification must not acknowledge twice.
      if (enqueued.inserted && work.context !== undefined) {
        yield* acknowledge(work, work.context, enqueued.jobId);
      }

      // ! Armed by triggering turns only, never by continuations: a follow-up
      // ! reply must not extend anyone's live window. Best-effort like the
      // ! acknowledgement — the job is already committed, so arming must not
      // ! burn the delivery's attempt budget.
      if (enqueued.inserted && work.continuation !== true && work.context !== undefined) {
        yield* queue
          .markLive({
            repository: work.repository,
            subjectKind: work.subject.kind,
            subjectNumber: work.subject.number,
            expiresAt: Date.now() + policy.livenessMs,
            origin: {
              jobId: enqueued.jobId,
              source: work.context,
              reason:
                work.context.kind === 'assigned' || work.context.kind === 'review_requested'
                  ? work.context.kind
                  : 'mentioned',
            },
          })
          .pipe(
            Effect.catch((error) =>
              Effect.logWarning('Could not arm the thread live window').pipe(
                Effect.annotateLogs({
                  job: enqueued.jobId,
                  reason: describeCause(Cause.fail(error)),
                }),
              ),
            ),
          );
      }
      return {
        decision: enqueued.fromThisDelivery ? 'queued' : 'duplicate',
        jobId: enqueued.jobId,
        ...answered,
      };
    }),
};

const makeDeliveryWorker = Effect.gen(function* () {
  const config = yield* LictorConfig;
  const queue = yield* WorkQueue;
  const runOnce = Effect.gen(function* () {
    const stored = yield* queue.claimDelivery;
    if (stored === undefined) return false;
    const backoff = Effect.sleep(
      Math.min(
        config.workerRetryBaseMs * 2 ** Math.max(0, stored.attempts - 1),
        DELIVERY_BACKOFF_CAP_MS,
      ),
    );
    const process = Effect.gen(function* () {
      const decision = yield* processBySource[stored.source](stored);
      yield* queue.finishDelivery(stored.id, stored.attempts, 'completed', undefined, decision);
    });
    // Raced, not forked: qualification outlasts the lease on a slow enough
    // repository, and a renewal that fails means the daemon tick already
    // reclaimed the row — carrying on would work a delivery someone else owns.
    const keepLease = Effect.forever(
      Effect.sleep('1 second').pipe(
        Effect.andThen(queue.heartbeatDelivery(stored.id, stored.attempts)),
      ),
    );
    yield* Effect.raceFirst(process, keepLease).pipe(
      // Absorbed, never retried: every branch below writes, and the claim is
      // gone. A renewal that failed for some other reason still resolves when
      // the lease runs out — guessing the other way corrupts a live claim.
      Effect.catchIf(isClaimLost, (error) =>
        Effect.logWarning('Abandoned a delivery this worker no longer holds').pipe(
          Effect.annotateLogs({
            delivery: stored.id,
            attempt: stored.attempts,
            operation: error.operation,
          }),
        ),
      ),
      // ! A dead credential says nothing about the delivery, and `failed` is
      // ! terminal and memoized — condemning one would destroy the whole inbox
      // ! at SQLite speed while shutdown propagates. Retry instead.
      Effect.catchTag('GitHubIdentityError', (error) =>
        queue
          .retryDelivery(stored.id, stored.attempts, String(error), false)
          .pipe(Effect.andThen(Effect.sleep(config.workerRetryBaseMs))),
      ),
      Effect.catchTag('QueueError', (error) => {
        // The opt-out refunds the attempt, so `attempts` does not climb on this
        // path and `backoff` would never ramp. Sleep the cap directly.
        const queueFull = isQueueFull(error);
        return queue
          .retryDelivery(stored.id, stored.attempts, String(error), !queueFull)
          .pipe(Effect.andThen(queueFull ? Effect.sleep(DELIVERY_BACKOFF_CAP_MS) : backoff));
      }),
      Effect.catchIf(isTerminalFailure, (error) =>
        // Terminal row: nothing reads it again, so log the reason here.
        Effect.logError('Delivery failed permanently').pipe(
          Effect.annotateLogs({
            delivery: stored.id,
            event: stored.event,
            reason: describeCause(Cause.fail(error)),
          }),
          Effect.andThen(
            queue.finishDelivery(
              stored.id,
              stored.attempts,
              'failed',
              'DELIVERY_PROCESSING_FAILED',
            ),
          ),
        ),
      ),
      // Retry rather than condemn: only parse/schema failures are provably
      // permanent (named above); the attempt budget stops the rest looping.
      Effect.catchCause((cause) =>
        Cause.hasInterruptsOnly(cause)
          ? Effect.interrupt
          : // Logged per retry: the eventual terminal flip writes only the row.
            Effect.logWarning('Retrying failed delivery')
              .pipe(
                Effect.annotateLogs({
                  delivery: stored.id,
                  event: stored.event,
                  reason: describeCause(cause),
                }),
              )
              .pipe(
                Effect.andThen(
                  queue
                    .retryDelivery(stored.id, stored.attempts, describeCause(cause), true)
                    .pipe(Effect.andThen(backoff)),
                ),
              ),
      ),
    );
    return true;
  });
  const drain = Effect.repeat(runOnce, { until: (processed) => !processed }).pipe(Effect.asVoid);
  const run = drain.pipe(
    Effect.catchCause((cause) => Effect.logError('Delivery worker cycle failed', cause)),
    Effect.repeat(Schedule.spaced(`${config.workerPollMs} millis`)),
  );
  return { runOnce, drain, run };
});
export class DeliveryWorker extends Context.Service<
  DeliveryWorker,
  Effect.Success<typeof makeDeliveryWorker>
>()('DeliveryWorker') {
  static readonly layer = Layer.effect(DeliveryWorker, makeDeliveryWorker);
}

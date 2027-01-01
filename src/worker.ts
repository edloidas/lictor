import { Cause, Clock, Context, Effect, Exit, Layer, PartitionedSemaphore, Ref } from 'effect';
import { LictorConfig } from './config.ts';
import { describeCause } from './diagnostics.ts';
import {
  AgentExecutor,
  ExecutorError,
  type ExecutorResult,
  reasonOf,
  responseRequirement,
} from './executor/agent-executor.ts';
import { CredentialHealth } from './github/credential-health.ts';
import {
  type Grant,
  grantedTools,
  grantNarrowing,
  intersectGrant,
  mintGrant,
} from './github/grant.ts';
import { canonicalRepository, Policy, policyRefusal } from './policy.ts';
import { WorkQueue } from './queue/work-queue.ts';
import type { WorkItem } from './work-item.ts';
import { RepositoryWorkspace, WorkspaceError } from './workspace/repository-workspace.ts';

/**
 * Who may answer a question this job asks, fixed when it is asked rather than
 * resolved when a reply arrives — resolving it later would let a change of
 * policy hand an old question to someone it was never asked of.
 */
const answerersFor = (
  sender: string,
  trustedSenders: readonly string[],
  selfLogin: string,
): readonly string[] => [
  ...new Set(
    [sender, ...trustedSenders]
      .map((login) => login.toLowerCase())
      .filter((login) => login !== '' && login !== selfLogin.toLowerCase()),
  ),
];

const approvedConversation = (work: WorkItem, grant: Grant) => {
  if (grant.decision !== 'approved' || work.approvalRequired !== false) return false;
  const reason = reasonOf(work);
  const trigger =
    reason === 'continued' && typeof work.origin === 'object' ? work.origin.reason : reason;
  if (trigger !== 'mentioned') return false;
  const { read, comment, ...other } = grant.capabilities;
  return read && comment && !Object.values(other).some(Boolean);
};

const makeWorker = Effect.gen(function* () {
  const config = yield* LictorConfig;
  const executor = yield* AgentExecutor;
  const queue = yield* WorkQueue;
  const policy = yield* Policy;
  const workspaces = yield* RepositoryWorkspace;
  const health = yield* CredentialHealth;
  // PartitionedSemaphore permits are global, shared across all keys
  // round-robin: `permits: 1` is a daemon-wide mutex with fair queuing, not
  // one permit per repository. Safe — each job's session is its own — but it
  // only orders work; genuine per-repository serialization needs a different
  // construct before any concurrent worker fiber exists.
  const locks = yield* PartitionedSemaphore.make<string>({ permits: 1 });

  const runOnce = Effect.gen(function* () {
    if (!executor.enabled) return false;
    // Before the claim, not after: a claimed job spends its attempt the moment
    // it runs, and a dead credential makes every claim burn it on a clone that
    // cannot push.
    if (yield* health.isRejected) return false;
    const job = yield* queue.claimFor(queue.ownerId, policy.approvalExpiryMs);
    if (job === undefined) return false;
    yield* Effect.logInfo('Claimed queued work').pipe(
      Effect.annotateLogs({ job: job.id, attempt: job.attempts }),
    );
    // Measured from the claim, not the child spawn, so clone and cleanup
    // count toward every outcome's duration.
    const claimedAt = yield* Clock.currentTimeMillis;
    const deliveryContext = job.work.context === undefined ? {} : { context: job.work.context };

    const keepLease = Effect.forever(
      Effect.sleep('1 second').pipe(
        Effect.andThen(queue.heartbeat(job.id, job.attempts, job.workerId ?? queue.ownerId)),
      ),
    ).pipe(
      Effect.mapError(
        (cause) =>
          new ExecutorError({ message: 'Worker lease renewal failed', retryable: true, cause }),
      ),
    );
    const repositoryPolicy = policy.forRepository(job.work.repository);
    // PR jobs clone at their head (`refs/pull/<n>/head` works for forks too;
    // the default branch would review the wrong tree). A branch a previous
    // interaction created wins over both: continuing her own work beats
    // re-reading a moved head.
    const priorBranch = yield* queue.branchForSubject(
      job.work.repository,
      job.work.subject.kind,
      job.work.subject.number,
    );
    let ref: string | undefined;
    if (priorBranch !== undefined) {
      // Stored bare; the workspace fetches full refs.
      ref = `refs/heads/${priorBranch}`;
    } else if (job.work.subject.kind === 'pull_request') {
      ref = `refs/pull/${job.work.subject.number}/head`;
    }
    const policyTime = yield* Clock.currentTimeMillis;

    // ! Fail closed: an unreadable ceiling is not an absent one, and
    // ! `recordGrant` will not overwrite it, so the row cannot heal on its own.
    if (job.grantUnreadable === true) {
      const reason = 'Recorded authorization for this job could not be read';
      yield* queue.fail(job.id, job.attempts, reason, undefined, 'rejected', {
        repository: job.work.repository,
        subjectNumber: job.work.subject.number,
        outcome: 'rejected',
        ...deliveryContext,
      });
      yield* Effect.logError('Refused queued work carrying an unreadable grant').pipe(
        Effect.annotateLogs({
          job: job.id,
          attempt: job.attempts,
          durationMs: policyTime - claimedAt,
        }),
      );
      return true;
    }

    const live = mintGrant(repositoryPolicy, job.work, policyTime);
    const grant = job.grant === undefined ? live : intersectGrant(job.grant, live);
    const refusal =
      job.work.followUp &&
      (!job.grant ||
        repositoryPolicy.execution !== 'automatic' ||
        !repositoryPolicy.trustedSenders.includes(job.work.sender.toLowerCase()))
        ? 'follow-up no longer authorized'
        : policyRefusal({
            repository: { ...repositoryPolicy, maxAttempts: grant.maxAttempts },
            attempts: job.attemptsSpent,
            readyAt: job.readyAt,
            approvalRequired: job.work.approvalRequired,
            maxJobAgeMs: policy.maxJobAgeMs,
            now: policyTime,
          });
    if (refusal !== undefined) {
      yield* queue.fail(job.id, job.attempts, refusal, undefined, 'failed', {
        repository: job.work.repository,
        subjectNumber: job.work.subject.number,
        outcome: 'failed',
        ...deliveryContext,
      });
      yield* Effect.logWarning('Dropped queued work denied by policy').pipe(
        Effect.annotateLogs({
          job: job.id,
          attempt: job.attempts,
          errorCode: refusal,
          durationMs: policyTime - claimedAt,
        }),
      );
      return true;
    }

    const required = responseRequirement(job.work);
    if (required && !grant.capabilities[required.capability]) {
      yield* Effect.logWarning('Job lacks the capability required for its response').pipe(
        Effect.annotateLogs({
          job: job.id,
          attempt: job.attempts,
          repository: job.work.repository,
          trigger: required.trigger,
          missingCapability: required.capability,
        }),
      );
    }

    // An agent holding no GitHub operation can neither do the work nor say so
    // on the thread. Denied before `recordGrant`: an empty ceiling once
    // written is never overwritten, and correcting the policy could not
    // release the row.
    if (grantedTools(grant.capabilities, job.work.continuation === true).length === 0) {
      const deniedAt = yield* Clock.currentTimeMillis;
      const reason = 'Repository policy leaves this job no capability to act with';
      yield* queue.fail(job.id, job.attempts, reason, undefined, 'rejected', {
        repository: job.work.repository,
        subjectNumber: job.work.subject.number,
        outcome: 'rejected',
        ...deliveryContext,
      });
      yield* Effect.logWarning('Denied queued work left without any capability').pipe(
        Effect.annotateLogs({
          job: job.id,
          attempt: job.attempts,
          durationMs: deniedAt - claimedAt,
        }),
      );
      return true;
    }

    if (job.grant === undefined) {
      yield* queue.recordGrant(job.id, job.attempts, job.workerId ?? queue.ownerId, live);
    } else {
      // A tightening that leaves the job *some* capability is the only one
      // nothing else reports: an empty one is refused above, and a ceiling
      // lowered past what the job has spent refuses through `policyRefusal`.
      // So the row carries it, for `job.show` to render after the fact.
      const narrowing = grantNarrowing(job.grant, live);
      if (narrowing !== undefined || job.narrowing !== undefined) {
        yield* queue.recordNarrowing(
          job.id,
          job.attempts,
          job.workerId ?? queue.ownerId,
          narrowing,
        );
      }
      if (narrowing !== undefined) {
        yield* Effect.logWarning('Running under a grant narrowed by current policy').pipe(
          Effect.annotateLogs({
            job: job.id,
            attempt: job.attempts,
            grantFingerprint: narrowing.grantFingerprint,
            policyFingerprint: narrowing.policyFingerprint,
            withheld: narrowing.withheld.join(','),
          }),
        );
      } else if (job.grant.fingerprint !== live.fingerprint) {
        yield* Effect.logWarning('Running under a grant older than current policy').pipe(
          Effect.annotateLogs({
            job: job.id,
            attempt: job.attempts,
            grantFingerprint: job.grant.fingerprint,
            policyFingerprint: live.fingerprint,
          }),
        );
      }
    }

    // Parking spends no attempt but restores none, so a question asked with
    // the budget already gone parks a row the next claim dead-letters on
    // sight: answered, and then refused. Finish now and say so instead.
    const attemptsLeft = job.attemptsSpent < Math.min(grant.maxAttempts, config.workerMaxAttempts);

    // ! Before the workspace is acquired, so a request the record could not
    // ! hold never reaches the agent at all. Truncated instructions read as
    // ! whole ones, and the cut part is precisely what nothing downstream can
    // ! weigh the absence of.
    if (job.work.trigger?.clipped === true) {
      const clippedAt = yield* Clock.currentTimeMillis;
      const reason = 'Request exceeded the recordable bound; refused to act on part of it';
      yield* queue.fail(job.id, job.attempts, reason, undefined, 'clipped', {
        repository: job.work.repository,
        subjectNumber: job.work.subject.number,
        outcome: 'clipped',
        ...deliveryContext,
      });
      yield* Effect.logWarning('Refused queued work recorded from a clipped request').pipe(
        Effect.annotateLogs({
          job: job.id,
          attempt: job.attempts,
          durationMs: clippedAt - claimedAt,
        }),
      );
      return true;
    }

    const scratch =
      repositoryPolicy.clone === 'denied' &&
      repositoryPolicy.execution === 'approval' &&
      repositoryPolicy.capabilities.scripts.length === 0 &&
      approvedConversation(job.work, grant);
    const checkout = ref === undefined ? {} : { ref };
    const retainWorkspace = yield* Ref.make(false);
    const keepArtifacts = (result: ExecutorResult) =>
      result.artifacts === undefined || result.artifacts.length === 0
        ? Effect.void
        : workspaces.collectArtifacts(job.id, result.artifacts).pipe(
            Effect.flatMap((artifacts) => queue.recordArtifacts(job.id, job.attempts, artifacts)),
            // Logged, never failed: the agent has run, and its outcome is
            // worth more than what it left behind. The session is kept
            // instead, so the paths the result names still exist somewhere.
            Effect.catch((cause) =>
              Effect.logWarning('Could not retain result artifacts').pipe(
                Effect.annotateLogs({
                  job: job.id,
                  attempt: job.attempts,
                  error: describeCause(Cause.fail(cause)),
                }),
                Effect.andThen(Ref.set(retainWorkspace, true)),
              ),
            ),
          );
    // ! The workspace is registered in this scope and deleted when it closes,
    // ! after the outcome below commits. Deleting a clone takes seconds, and a
    // ! kill inside them, before the commit, reruns an agent whose side
    // ! effects already landed.
    return yield* locks.withPermits(
      canonicalRepository(job.work.repository),
      1,
    )(
      Effect.scoped(
        Effect.gen(function* () {
          const execution = Effect.acquireRelease(
            workspaces.acquire(
              {
                id: job.id,
                repository: job.work.repository,
                ...(scratch ? { scratch: true as const } : checkout),
              },
              repositoryPolicy,
            ),
            (_workspace, exit) =>
              Ref.get(retainWorkspace).pipe(
                Effect.flatMap((retain) =>
                  workspaces.release(job.id, { retain: retain || Exit.isFailure(exit) }),
                ),
                Effect.catch((cause) =>
                  Effect.logError('Workspace cleanup failed').pipe(
                    Effect.annotateLogs({ job: job.id, error: cause.message }),
                  ),
                ),
              ),
          ).pipe(
            Effect.flatMap((workspace) =>
              executor.execute(
                job.work,
                workspace.path,
                grant.maxDurationMs,
                job.id,
                job.attempts,
                job.workerId,
                grant,
                scratch,
              ),
            ),
            // Quarantined for the post-mortem, not for a rerun: a retry
            // clones afresh, and this attempt is now the last one. The pool
            // is capped, so keeping every failure costs nothing the sweep
            // does not reclaim.
            Effect.tap((result) =>
              result.status === 'failed' ? Ref.set(retainWorkspace, true) : Effect.void,
            ),
            // Inside the race, so the lease is still renewed while it reads.
            Effect.tap(keepArtifacts),
            Effect.mapError((cause) =>
              cause instanceof ExecutorError
                ? cause
                : new ExecutorError({
                    message:
                      cause instanceof WorkspaceError
                        ? cause.message
                        : 'Could not prepare or clean up the isolated workspace',
                    // A refused credential never heals and every retry pays another
                    // clone; only transient workspace failures are worth an attempt.
                    retryable: cause instanceof WorkspaceError ? cause.retryable !== false : true,
                    ...(cause instanceof WorkspaceError && cause.retryAfterMs !== undefined
                      ? { retryAfterMs: cause.retryAfterMs }
                      : {}),
                    cause,
                  }),
            ),
          );
          const result = yield* Effect.result(Effect.raceFirst(execution, keepLease));
          // Git classifies a refused credential from stderr prose; latch the
          // daemon-wide breaker here so nothing claims while it is dead.
          if (
            result._tag === 'Failure' &&
            result.failure.cause instanceof WorkspaceError &&
            result.failure.cause.code === 'WORKSPACE_CREDENTIAL_REJECTED'
          ) {
            yield* health.suspend;
          }
          // A failed execution's session is the post-mortem: the finalizer sees
          // the outcome write's exit, which succeeds here.
          if (result._tag === 'Failure') yield* Ref.set(retainWorkspace, true);
          if (result._tag === 'Success') {
            const finishedAt = yield* Clock.currentTimeMillis;
            if (result.success.status === 'completed') {
              yield* queue.complete(job.id, job.attempts, JSON.stringify(result.success), {
                repository: job.work.repository,
                subjectNumber: job.work.subject.number,
                outcome: 'completed',
                note: result.success.summary,
                ...deliveryContext,
              });
              yield* Effect.logInfo('Completed queued work').pipe(
                Effect.annotateLogs({
                  job: job.id,
                  attempt: job.attempts,
                  status: result.success.status,
                  durationMs: finishedAt - claimedAt,
                }),
              );
              return true;
            }
            // ! Parked only where the agent actually published its question: the
            // ! daemon sends nothing, so an unpublished one would sit invisible on
            // ! the thread and swallow the next trusted reply as its answer —
            // ! resuming this job on input meant as new work.
            const askedAt =
              result.success.status === 'needs_input'
                ? yield* queue.lastCommentAt(job.id, job.work.subject.number, claimedAt)
                : undefined;
            if (result.success.status === 'needs_input' && attemptsLeft && askedAt !== undefined) {
              const answerers = answerersFor(
                job.work.sender,
                repositoryPolicy.trustedSenders,
                config.expectedLogin,
              );
              const questionId = yield* queue.park({
                jobId: job.id,
                attemptNumber: job.attempts,
                repository: job.work.repository,
                subjectNumber: job.work.subject.number,
                question: result.success.summary,
                answerers,
                askedAt,
                expiresAt: finishedAt + policy.answerExpiryMs,
              });
              if (questionId !== undefined) {
                yield* Effect.logInfo('Parked queued work pending an answer').pipe(
                  Effect.annotateLogs({
                    job: job.id,
                    attempt: job.attempts,
                    status: result.success.status,
                    durationMs: finishedAt - claimedAt,
                    answerers: answerers.join(','),
                  }),
                );
                return true;
              }
              yield* Effect.logInfo('Refused to park behind another question on the subject').pipe(
                Effect.annotateLogs({ job: job.id, attempt: job.attempts }),
              );
            }
            // ! Every status the agent returns is terminal, `failed` included. A
            // ! retry is earned by an observed cause — an exit code, a signature in
            // ! stderr, a refused credential — and those all arrive on the failure
            // ! branch below with `retryable` computed from evidence. `failed` here
            // ! is only the agent's opinion of a run whose input the next attempt
            // ! would reproduce byte for byte, and scheduling one costs the thread
            // ! its signal: `queue.fail` withholds the outbox row until an attempt
            // ! is final, so a mislabelled capability denial leaves the
            // ! acknowledgement unresolved for the whole budget.
            //
            // A `needs_input` reaching here was never published, has no attempt
            // left to answer it with, or would share its subject with a question
            // already waiting. Either way nothing is waiting on it.
            const outcome =
              result.success.status === 'needs_input' ? 'rejected' : result.success.status;
            yield* queue.fail(job.id, job.attempts, result.success.summary, undefined, outcome, {
              repository: job.work.repository,
              subjectNumber: job.work.subject.number,
              outcome,
              note: result.success.summary,
              ...deliveryContext,
            });
            // `summary` is parsed out of Codex stdout and stays in the database:
            // logging it would echo whatever the repository made the agent say.
            yield* Effect.logWarning('Queued work did not complete').pipe(
              Effect.annotateLogs({
                job: job.id,
                attempt: job.attempts,
                status: result.success.status,
                durationMs: finishedAt - claimedAt,
              }),
            );
            return true;
          }

          const retry = result.failure.retryable && job.attemptsSpent < config.workerMaxAttempts;
          const now = yield* Clock.currentTimeMillis;
          const retryAt = retry
            ? now +
              (result.failure.retryAfterMs ??
                config.workerRetryBaseMs * 2 ** Math.max(0, job.attemptsSpent - 1))
            : undefined;
          yield* queue.fail(job.id, job.attempts, result.failure.message, retryAt, 'failed', {
            repository: job.work.repository,
            subjectNumber: job.work.subject.number,
            outcome: 'failed',
            ...deliveryContext,
          });
          yield* Effect.logWarning(retry ? 'Queued work will retry' : 'Queued work failed').pipe(
            Effect.annotateLogs({
              job: job.id,
              attempt: job.attempts,
              error: result.failure.message,
              errorCode: result.failure.retryable ? 'EXECUTOR_RETRYABLE' : 'EXECUTOR_FAILED',
              ...(result.failure.cause instanceof WorkspaceError &&
              result.failure.cause.code === 'WORKSPACE_CLONE_DENIED'
                ? {
                    repository: job.work.repository,
                    trigger: reasonOf(job.work),
                    missingCapability: 'clone',
                  }
                : {}),
              durationMs: now - claimedAt,
              ...(retryAt === undefined ? {} : { retryAt }),
            }),
          );
          return true;
        }),
      ),
    );
  });

  const run = Effect.forever(
    runOnce.pipe(
      Effect.flatMap((worked) => (worked ? Effect.void : Effect.sleep(config.workerPollMs))),
      Effect.catch((error) =>
        Effect.logError('Worker loop failed', error).pipe(
          Effect.andThen(Effect.sleep(config.workerPollMs)),
        ),
      ),
    ),
  );

  return { runOnce, run };
});
export class Worker extends Context.Service<Worker, Effect.Success<typeof makeWorker>>()('Worker') {
  static readonly layer = Layer.effect(Worker, makeWorker);
}

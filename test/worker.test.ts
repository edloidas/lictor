import { describe, expect, it, spyOn } from 'bun:test';
import { Effect, Fiber, Layer, Logger, type LogLevel, Redacted, References } from 'effect';
import { TestClock } from 'effect/testing';
import { LictorConfig, stateDirOf } from '../src/config.ts';
import { ControlPlane } from '../src/control/control-plane.ts';
import { AgentExecutor, ExecutorError } from '../src/executor/agent-executor.ts';
import { CredentialHealth } from '../src/github/credential-health.ts';
import type { Grant } from '../src/github/grant.ts';
import { type Capabilities, Policy, type RepositoryPolicy } from '../src/policy.ts';
import { QueueError, WorkQueue } from '../src/queue/work-queue.ts';
import type { WorkItem } from '../src/work-item.ts';
import { Worker } from '../src/worker.ts';
import { RepositoryWorkspace, WorkspaceError } from '../src/workspace/repository-workspace.ts';

const work: WorkItem = {
  deliveryId: 'delivery-1',
  interactionId: 'interaction-1',
  repository: 'edloidas/lictor',
  sender: 'edloidas',
  targets: ['adiutriel'],
  reasons: ['assigned'],
  subject: {
    kind: 'issue',
    number: 17,
    title: 'Run the worker',
    url: 'https://github.com/edloidas/lictor/issues/17',
  },
};

const prWork: WorkItem = {
  ...work,
  deliveryId: 'delivery-2',
  interactionId: 'interaction-2',
  subject: {
    kind: 'pull_request',
    number: 42,
    title: 'Run the worker on a pull request',
    url: 'https://github.com/edloidas/lictor/pull/42',
  },
};

/** The harness policy below denies this repository and accepts every other. */
const deniedWork: WorkItem = {
  ...work,
  deliveryId: 'delivery-3',
  interactionId: 'interaction-3',
  repository: 'edloidas/denied',
};

const approvedWork: WorkItem = {
  ...work,
  deliveryId: 'delivery-4',
  interactionId: 'interaction-4',
  approvalRequired: false,
};

type LogLine = {
  readonly level: LogLevel.LogLevel;
  readonly message: string;
  readonly annotations: Record<string, unknown>;
};

const capture = (lines: LogLine[]) =>
  Logger.layer([
    Logger.make<unknown, void>(({ fiber, logLevel, message }) => {
      lines.push({
        level: logLevel,
        message: String(message),
        annotations: fiber.getRef(References.CurrentLogAnnotations),
      });
    }),
  ]);

const annotationsOf = (lines: readonly LogLine[], message: string) =>
  lines.find((line) => line.message === message)?.annotations;

const config = (maxAttempts = 3) =>
  LictorConfig.of({
    githubToken: Redacted.make('test-token'),
    expectedLogin: 'adiutriel',
    trustedSenders: ['edloidas'],
    autoAcceptInviters: [],
    databasePath: ':memory:',
    stateDir: stateDirOf(':memory:'),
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
    workerMaxAttempts: maxAttempts,
    workerRetryBaseMs: 100,
    notificationPollMs: 60_000,
  });

/** Varies one clause of the worker's policy gate without a second harness. */
type PolicyOverrides = {
  readonly maxJobAgeMs?: number;
  readonly repository?: Partial<RepositoryPolicy>;
};

/**
 * The agent publishing its question before returning it, which is what the
 * prompt requires and the only thing that makes a parked question visible.
 *
 * Driven through a captured runtime because the executor stub runs inside the
 * worker's own fiber, where the test has no other way to reach the queue.
 */
const publishing = (queue: typeof WorkQueue.Service, jobId: number) =>
  Effect.map(
    Effect.context<never>(),
    (runtime) => () =>
      Effect.runSyncWith(runtime)(
        Effect.ignore(
          queue.recordAudit({
            jobId,
            repository: 'edloidas/lictor',
            capability: 'create_comment',
            input: JSON.stringify({ number: 17, body: 'which branch?' }),
            outcome: 'ok',
          }),
        ),
      ),
  );

const run = <A, E>(
  effect: Effect.Effect<A, E, Worker | WorkQueue | CredentialHealth | ControlPlane>,
  execute: (typeof AgentExecutor.Service)['execute'],
  maxAttempts = 3,
  enabled = true,
  createWorkspace?: (typeof RepositoryWorkspace.Service)['acquire'],
  policyOverrides: PolicyOverrides = {},
  workspace: Partial<Pick<typeof RepositoryWorkspace.Service, 'release' | 'collectArtifacts'>> = {},
) => {
  const ConfigLive = Layer.succeed(LictorConfig, config(maxAttempts));
  const QueueLive = WorkQueue.layer.pipe(Layer.provide(ConfigLive));
  const ExecutorLive = Layer.succeed(AgentExecutor, AgentExecutor.of({ enabled, execute }));
  const PolicyLive = Layer.succeed(
    Policy,
    Policy.of({
      completedRetentionDays: 30,
      failedRetentionDays: 90,
      maxQueueDepth: 1000,
      maxJobAgeMs: policyOverrides.maxJobAgeMs ?? 86_400_000,
      livenessMs: 24 * 60 * 60 * 1000,
      approvalExpiryMs: 72 * 60 * 60 * 1000,
      answerExpiryMs: 72 * 60 * 60 * 1000,
      forRepository: (repository) => ({
        repository,
        accepted: true,
        execution: repository === deniedWork.repository ? 'denied' : 'automatic',
        clone: 'denied',
        maxAttempts: 3,
        maxDurationMs: 30 * 60 * 1000,
        trustedSenders: ['edloidas'],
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
          scripts: [],
        },
        ...policyOverrides.repository,
      }),
    }),
  );
  const WorkspaceLive = Layer.succeed(
    RepositoryWorkspace,
    RepositoryWorkspace.of({
      acquire: createWorkspace ?? (() => Effect.succeed({ path: '/tmp/lictor-job' })),
      release: workspace.release ?? (() => Effect.void),
      sweep: () => Effect.void,
      collectArtifacts: workspace.collectArtifacts ?? (() => Effect.succeed([])),
    }),
  );
  const HealthLive = CredentialHealth.layer;
  const WorkerLive = Worker.layer.pipe(
    Layer.provide(
      Layer.mergeAll(ConfigLive, QueueLive, ExecutorLive, PolicyLive, WorkspaceLive, HealthLive),
    ),
  );
  // The operator's side of the same queue, so a test can approve a job and then
  // run it under a policy edited in between.
  const PlaneLive = ControlPlane.layer.pipe(
    Layer.provide(Layer.mergeAll(ConfigLive, QueueLive, PolicyLive, HealthLive)),
  );

  return Effect.runPromise(
    Effect.scoped(
      effect.pipe(
        // Health merged outside too, so the test body and the worker share
        // one latch instance — suspending in the test must be visible to the
        // loop under test.
        Effect.provide(Layer.mergeAll(QueueLive, WorkerLive, HealthLive, PlaneLive)),
        Effect.provide(ConfigLive),
      ),
    ),
  );
};

const readAndComment: Capabilities = {
  read: true,
  comment: true,
  issues: false,
  branches: false,
  pullRequests: false,
  review: false,
  merge: false,
  forcePush: false,
  deleteBranches: false,
  scripts: [],
};

const readOnly: Capabilities = { ...readAndComment, comment: false };

describe('Worker.runOnce grants', () => {
  /**
   * Runs `attempts` claims over one job, recording the grant each one carried.
   * Each attempt ends `failed` so an operator `retry` can re-queue the same row —
   * the only way one job reaches the worker more than once.
   */
  const grantsOver = (attempts: number, policyOverrides: PolicyOverrides = {}) => {
    const seen: (Grant | undefined)[] = [];
    return run(
      Effect.gen(function* () {
        const queue = yield* WorkQueue;
        const { jobId } = yield* queue.enqueue(work);
        const worker = yield* Worker;
        for (let index = 0; index < attempts; index += 1) {
          yield* worker.runOnce;
          if (index + 1 < attempts) yield* queue.retry(jobId, 0);
        }
        return { seen, stored: (yield* queue.job(jobId))?.grant };
      }),
      (_work, _dir, _timeout, _job, _attempt, _worker, grant) => {
        seen.push(grant);
        return Effect.succeed({ status: 'failed', summary: 'nope' });
      },
      5,
      true,
      undefined,
      policyOverrides,
    );
  };

  /**
   * Runs two claims over one job, swapping the repository's capabilities in
   * between. `forRepository` spreads the override object per call, so mutating
   * it stands in for the policy file being edited across a daemon restart.
   */
  const acrossPolicyChange = (before: Capabilities, after: Capabilities) => {
    const seen: (Grant | undefined)[] = [];
    const repository: { capabilities: Capabilities } = { capabilities: before };
    return run(
      Effect.gen(function* () {
        const queue = yield* WorkQueue;
        const { jobId } = yield* queue.enqueue(work);
        const worker = yield* Worker;
        yield* worker.runOnce;
        repository.capabilities = after;
        yield* queue.retry(jobId, 0);
        yield* worker.runOnce;
        return { seen, stored: (yield* queue.job(jobId))?.grant };
      }),
      (_work, _dir, _timeout, _job, _attempt, _worker, grant) => {
        seen.push(grant);
        return Effect.succeed({ status: 'failed', summary: 'nope' });
      },
      5,
      true,
      undefined,
      { repository },
    );
  };

  // The tightening half: the stored grant handed over unchanged would advertise
  // a tool the broker now denies.
  it('hands the executor a grant narrowed by a policy tightened since the mint', async () => {
    const result = await acrossPolicyChange(readAndComment, readOnly);

    expect(result.seen[0]?.capabilities.comment).toBe(true);
    expect(result.seen[1]?.capabilities.comment).toBe(false);
    // The record still says what was authorized; only what may run now narrowed.
    expect(result.stored?.capabilities.comment).toBe(true);
  });

  it('does not let a policy widened since the mint raise what the executor gets', async () => {
    const result = await acrossPolicyChange(readOnly, readAndComment);

    expect(result.seen[0]?.capabilities.comment).toBe(false);
    expect(result.seen[1]?.capabilities.comment).toBe(false);
    expect(result.stored?.capabilities.comment).toBe(false);
  });

  // The grant records budgets, so it has to bound them.
  it('runs under the recorded duration budget when policy has since raised it', async () => {
    const timeouts: number[] = [];
    const repository: { maxDurationMs: number } = { maxDurationMs: 60_000 };
    await run(
      Effect.gen(function* () {
        const queue = yield* WorkQueue;
        const { jobId } = yield* queue.enqueue(work);
        const worker = yield* Worker;
        yield* worker.runOnce;
        repository.maxDurationMs = 600_000;
        yield* queue.retry(jobId, 0);
        yield* worker.runOnce;
      }),
      (_work, _dir, timeoutMs) => {
        timeouts.push(timeoutMs ?? -1);
        return Effect.succeed({ status: 'failed', summary: 'nope' });
      },
      5,
      true,
      undefined,
      { repository },
    );

    expect(timeouts).toEqual([60_000, 60_000]);
  });

  // Running the agent would spend a Codex run to reach a refusal the daemon
  // already knows.
  it('denies a job a tightening left with no capability at all', async () => {
    let ran = false;
    const result = await run(
      Effect.gen(function* () {
        const queue = yield* WorkQueue;
        const { jobId } = yield* queue.enqueue(work);
        yield* (yield* Worker).runOnce;
        return { job: yield* queue.job(jobId), messages: yield* queue.outboxFor(jobId) };
      }),
      () => {
        ran = true;
        return Effect.succeed({ status: 'completed', summary: 'done' });
      },
      5,
      true,
      undefined,
      { repository: { capabilities: { ...readOnly, read: false } } },
    );

    expect(ran).toBe(false);
    expect(result.job?.outcome).toBe('rejected');
    // The reason is the daemon's, and `note` carries `ExecutorResult.summary`
    // and nothing else — here there was no agent run to summarise.
    expect(result.messages[0]?.note).toBeUndefined();
    // Nothing recorded: `recordGrant` never overwrites, so an empty grant stored
    // here could never be released by correcting the policy.
    expect(result.job?.grant).toBeUndefined();
  });

  // The recovery path the gate must not destroy.
  it('runs a denied job once the policy that left it nothing is corrected', async () => {
    let ran = false;
    const repository: { capabilities: Capabilities } = {
      capabilities: { ...readOnly, read: false },
    };
    const result = await run(
      Effect.gen(function* () {
        const queue = yield* WorkQueue;
        const { jobId } = yield* queue.enqueue(work);
        const worker = yield* Worker;
        yield* worker.runOnce;
        repository.capabilities = readAndComment;
        yield* queue.retry(jobId, 0);
        yield* worker.runOnce;
        return yield* queue.job(jobId);
      }),
      () => {
        ran = true;
        return Effect.succeed({ status: 'completed', summary: 'done' });
      },
      5,
      true,
      undefined,
      { repository },
    );

    expect(ran).toBe(true);
    expect(result?.outcome).toBe('completed');
    expect(result?.grant?.capabilities.comment).toBe(true);
  });

  // ! Fail closed. A recorded ceiling nobody can read is not an absent one, and
  // ! running on live policy instead widens every such row silently — which is
  // ! what a rollback past a future grant version would do to all of them.
  it('refuses a job whose recorded grant cannot be read rather than running it', async () => {
    let ran = false;
    const result = await run(
      Effect.gen(function* () {
        const queue = yield* WorkQueue;
        const { jobId } = yield* queue.enqueue(work);
        const claimed = yield* queue.claim;
        yield* queue.recordGrant(jobId, claimed?.attempts ?? 1, claimed?.workerId ?? '', {
          version: 1,
          nonsense: true,
        } as unknown as Grant);
        yield* queue.fail(jobId, claimed?.attempts ?? 1, 'reset', undefined, 'failed', {
          repository: work.repository,
          subjectNumber: work.subject.number,
          outcome: 'failed',
        });
        yield* queue.retry(jobId, 0);
        yield* (yield* Worker).runOnce;
        return { job: yield* queue.job(jobId), messages: yield* queue.outboxFor(jobId) };
      }),
      () => {
        ran = true;
        return Effect.succeed({ status: 'completed', summary: 'done' });
      },
      5,
    );

    expect(ran).toBe(false);
    expect(result.job?.outcome).toBe('rejected');
    expect(result.messages.at(-1)?.note).toBeUndefined();
  });

  // ! The window the approval-time mint closes, end to end. Minting at the first
  // ! claim instead recorded whatever policy a restart in between had loaded, and
  // ! labelled it `approved` — a scope the operator was never shown and may never
  // ! have released.
  it('keeps the approved scope across a policy edited before the first claim', async () => {
    const seen: (Grant | undefined)[] = [];
    const repository: { capabilities: Capabilities; execution: 'approval' } = {
      capabilities: readAndComment,
      execution: 'approval',
    };
    const result = await run(
      Effect.gen(function* () {
        const queue = yield* WorkQueue;
        const plane = yield* ControlPlane;
        const { jobId } = yield* queue.enqueue({ ...work, approvalRequired: true });
        yield* plane.execute({ command: 'job.approve', args: [String(jobId)] });
        // Stands in for the restart: policy is read once at layer construction,
        // so an edit only reaches a running daemon through one.
        repository.capabilities = readOnly;
        yield* (yield* Worker).runOnce;
        return yield* queue.job(jobId);
      }),
      (_work, _dir, _timeout, _job, _attempt, _worker, grant) => {
        seen.push(grant);
        return Effect.succeed({ status: 'failed', summary: 'nope' });
      },
      5,
      true,
      undefined,
      { repository },
    );

    // What the operator released, not what the daemon loaded afterwards.
    expect(result?.grant?.decision).toBe('approved');
    expect(result?.grant?.capabilities.comment).toBe(true);
    // The tightening still bites on what actually ran, and now says so.
    expect(seen[0]?.capabilities.comment).toBe(false);
    expect(result?.narrowing?.withheld).toEqual(['comment']);
  });

  // ! The partial tightening is the silent one. An empty ceiling is refused with
  // ! a reason, and a ceiling lowered past what the job has spent refuses through
  // ! `policyRefusal` — but revoking one capability of several just runs the job
  // ! narrower, and before this the row said nothing about it.
  it('records what a tightening withheld, and clears it once policy is corrected', async () => {
    const repository: { capabilities: Capabilities } = { capabilities: readAndComment };
    const result = await run(
      Effect.gen(function* () {
        const queue = yield* WorkQueue;
        const { jobId } = yield* queue.enqueue(work);
        const worker = yield* Worker;
        yield* worker.runOnce;
        const minted = yield* queue.job(jobId);
        repository.capabilities = readOnly;
        yield* queue.retry(jobId, 0);
        yield* worker.runOnce;
        const narrowed = yield* queue.job(jobId);
        // The record is only worth writing if the operator can read it back.
        const shown = yield* (yield* ControlPlane).execute({
          command: 'job.show',
          args: [String(jobId)],
        });
        repository.capabilities = readAndComment;
        yield* queue.retry(jobId, 0);
        yield* worker.runOnce;
        return { minted, narrowed, shown, restored: yield* queue.job(jobId) };
      }),
      () => Effect.succeed({ status: 'failed', summary: 'nope' }),
      5,
      true,
      undefined,
      { repository },
    );

    expect(result.minted?.narrowing).toBeUndefined();
    expect(result.narrowed?.narrowing?.withheld).toEqual(['comment']);
    expect(result.narrowed?.narrowing?.grantFingerprint).toBe(result.minted?.grant?.fingerprint);
    expect(result.narrowed?.narrowing?.policyFingerprint).not.toBe(
      result.narrowed?.narrowing?.grantFingerprint,
    );
    // The authorization itself never moves — only the record of what was taken.
    expect(result.narrowed?.grant?.capabilities.comment).toBe(true);
    // Beside the grant `job.show` already displays, which is the whole point.
    expect(result.shown).toMatchObject({
      grant: { capabilities: { comment: true } },
      narrowing: { withheld: ['comment'] },
    });
    // A stale record would say the job ran narrower than it did.
    expect(result.restored?.narrowing).toBeUndefined();
  });

  // A budget lowered under a running job is the same defect wearing a different
  // field, and just as invisible.
  it('records a budget current policy lowered, not only a capability it withheld', async () => {
    const repository: { maxDurationMs: number } = { maxDurationMs: 600_000 };
    const result = await run(
      Effect.gen(function* () {
        const queue = yield* WorkQueue;
        const { jobId } = yield* queue.enqueue(work);
        const worker = yield* Worker;
        yield* worker.runOnce;
        repository.maxDurationMs = 60_000;
        yield* queue.retry(jobId, 0);
        yield* worker.runOnce;
        return yield* queue.job(jobId);
      }),
      () => Effect.succeed({ status: 'failed', summary: 'nope' }),
      5,
      true,
      undefined,
      { repository },
    );

    expect(result?.narrowing?.withheld).toEqual([]);
    expect(result?.narrowing?.maxDurationMs).toBe(60_000);
    expect(result?.grant?.maxDurationMs).toBe(600_000);
  });

  // The gate reads the grant's ceiling, so a policy that raised `maxAttempts`
  // after the mint cannot buy this job the attempt its record does not hold.
  it('bounds the attempt gate by the recorded ceiling when policy has since raised it', async () => {
    let executions = 0;
    const repository: { maxAttempts: number } = { maxAttempts: 1 };
    const result = await run(
      Effect.gen(function* () {
        const queue = yield* WorkQueue;
        const { jobId } = yield* queue.enqueue(work);
        const worker = yield* Worker;
        yield* worker.runOnce;
        repository.maxAttempts = 5;
        yield* TestClock.adjust('150 millis');
        yield* worker.runOnce;
        return yield* queue.job(jobId);
      }).pipe(Effect.provide(TestClock.layer())),
      () => {
        executions += 1;
        return Effect.fail(new ExecutorError({ message: 'temporary', retryable: true }));
      },
      5,
      true,
      undefined,
      { repository },
    );

    expect(executions).toBe(1);
    expect(result?.lastError).toBe('POLICY_ATTEMPTS_EXHAUSTED');
  });

  // ! An unreadable ceiling outranks every policy gate: the row's own
  // ! authorization is the thing that cannot be adjudicated, so refusing it as
  // ! a policy denial would name a cause an operator can correct and leave the
  // ! corruption unreported.
  it('refuses an unreadable grant ahead of a policy gate that is also closed', async () => {
    const result = await run(
      Effect.gen(function* () {
        const queue = yield* WorkQueue;
        const { jobId } = yield* queue.enqueue(work);
        const claimed = yield* queue.claim;
        yield* queue.recordGrant(jobId, claimed?.attempts ?? 1, claimed?.workerId ?? '', {
          version: 1,
          nonsense: true,
        } as unknown as Grant);
        yield* queue.fail(jobId, claimed?.attempts ?? 1, 'reset', undefined, 'failed', {
          repository: work.repository,
          subjectNumber: work.subject.number,
          outcome: 'failed',
        });
        yield* queue.retry(jobId, 0);
        yield* (yield* Worker).runOnce;
        return yield* queue.job(jobId);
      }),
      () => Effect.succeed({ status: 'completed', summary: 'done' }),
      5,
      true,
      undefined,
      { repository: { execution: 'denied' } },
    );

    expect(result?.outcome).toBe('rejected');
    expect(result?.lastError).toBe('Recorded authorization for this job could not be read');
  });

  it('records what the job was admitted under on the first claim', async () => {
    const result = await grantsOver(1, { repository: { capabilities: readAndComment } });

    expect(result.seen[0]?.decision).toBe('automatic');
    expect(result.seen[0]?.capabilities.comment).toBe(true);
    expect(result.seen[0]?.capabilities.merge).toBe(false);
    expect(result.stored?.fingerprint).toBe(result.seen[0]?.fingerprint);
  });

  // ! Once per job, not per attempt: re-minting on an operator `retry` would take
  // ! whatever policy says by then — a widening arriving through "run it again".
  it('reuses the stored grant across an operator retry instead of minting again', async () => {
    const result = await grantsOver(3);

    expect(result.seen).toHaveLength(3);
    expect(result.seen[1]?.mintedAt).toBe(result.seen[0]?.mintedAt as number);
    expect(result.seen[2]?.mintedAt).toBe(result.seen[0]?.mintedAt as number);
    expect(result.stored?.mintedAt).toBe(result.seen[0]?.mintedAt as number);
  });
});

describe('Worker.run', () => {
  it('renews a long job past its first lease and stops executing when another worker takes over', async () => {
    let interrupted = false;
    await run(
      Effect.gen(function* () {
        const queue = yield* WorkQueue;
        const { jobId } = yield* queue.enqueue(work);
        const worker = yield* Worker;
        const loop = yield* Effect.forkChild(worker.run);
        yield* TestClock.adjust(0);
        const first = (yield* queue.job(jobId))?.leaseExpiresAt;
        if (first === undefined) throw new Error('Expected a running job');
        yield* TestClock.setTime(first + 1);
        expect(yield* queue.recoverStale(first + 1)).toBe(0);
        expect(yield* queue.claimFor('other')).toBeUndefined();
        expect(interrupted).toBe(false);

        const renewed = (yield* queue.job(jobId))?.leaseExpiresAt;
        if (renewed === undefined) throw new Error('Expected a renewed lease');
        expect(yield* queue.recoverStale(renewed + 1)).toBe(1);
        yield* queue.claimFor('other');
        yield* TestClock.adjust('1 second');
        expect(interrupted).toBe(true);
        expect(yield* queue.job(jobId)).toMatchObject({
          status: 'running',
          attempts: 2,
          workerId: 'other',
        });
        expect(yield* queue.outboxFor(jobId)).toEqual([]);
        yield* Fiber.interrupt(loop);
      }).pipe(Effect.provide(TestClock.layer())),
      () =>
        Effect.onInterrupt(Effect.never, () =>
          Effect.sync(() => {
            interrupted = true;
          }),
        ),
    );
  });

  it('stops renewing the active lease when interrupted', async () => {
    await run(
      Effect.gen(function* () {
        const queue = yield* WorkQueue;
        const { jobId } = yield* queue.enqueue(work);
        const worker = yield* Worker;
        const loop = yield* Effect.forkChild(worker.run);
        yield* TestClock.adjust('2 seconds');
        const lease = (yield* queue.job(jobId))?.leaseExpiresAt;
        if (lease === undefined) throw new Error('Expected a running job');
        yield* Fiber.interrupt(loop);
        yield* TestClock.adjust('2 seconds');
        expect(yield* queue.recoverStale(lease + 1)).toBe(1);
        expect(yield* queue.outboxFor(jobId)).toEqual([]);
      }).pipe(Effect.provide(TestClock.layer())),
      () => Effect.never,
    );
  });

  it('waits a poll interval after a failed claim and an empty poll, then stops on interruption', async () => {
    const interval = config().workerPollMs;
    await run(
      Effect.gen(function* () {
        const queue = yield* WorkQueue;
        const { jobId } = yield* queue.enqueue(work);
        const worker = yield* Worker;
        const claim = queue.claimFor;
        using polls = spyOn(queue, 'claimFor')
          .mockImplementationOnce(() =>
            Effect.fail(new QueueError({ operation: 'claim', cause: 'test' })),
          )
          .mockImplementationOnce(claim)
          .mockImplementationOnce(claim)
          .mockImplementationOnce(claim)
          // Bound the loop even if a regression removes the idle delay.
          .mockImplementation(() => Effect.never);
        const loop = yield* Effect.forkChild(worker.run);
        yield* TestClock.adjust(interval - 1);
        expect(polls).toHaveBeenCalledTimes(1);
        yield* TestClock.adjust(1);
        expect(yield* queue.job(jobId)).toMatchObject({ status: 'completed', attempts: 1 });
        yield* TestClock.adjust(interval - 1);
        expect(polls).toHaveBeenCalledTimes(3);
        yield* TestClock.adjust(1);
        expect(polls).toHaveBeenCalledTimes(4);
        yield* Fiber.interrupt(loop);
        yield* TestClock.adjust(interval * 2);
        expect(polls).toHaveBeenCalledTimes(4);
      }).pipe(Effect.provide(TestClock.layer())),
      () => Effect.succeed({ status: 'completed', summary: 'done' }),
    );
  });
});

describe('Worker.runOnce', () => {
  it('completes a queued job after successful execution', async () => {
    const result = await run(
      Effect.gen(function* () {
        const queue = yield* WorkQueue;
        yield* queue.enqueue(work);
        const worker = yield* Worker;
        const worked = yield* worker.runOnce;
        return { worked, counts: yield* queue.counts };
      }),
      () => Effect.succeed({ status: 'completed', summary: 'done' }),
    );

    expect(result.worked).toBe(true);
    expect(result.counts.completed).toBe(1);
  });

  it("owes the thread the agent's own words on a completion", async () => {
    const result = await run(
      Effect.gen(function* () {
        const queue = yield* WorkQueue;
        const { jobId } = yield* queue.enqueue(work);
        const worker = yield* Worker;
        yield* worker.runOnce;
        return yield* queue.outboxFor(jobId);
      }),
      () => Effect.succeed({ status: 'completed', summary: 'Opened the pull request.' }),
    );

    expect(result).toHaveLength(1);
    expect(result[0]).toMatchObject({
      outcome: 'completed',
      note: 'Opened the pull request.',
      subjectNumber: 17,
    });
  });

  it('owes the thread nothing for a question the agent published itself', async () => {
    let publish: () => void = () => undefined;
    const result = await run(
      Effect.gen(function* () {
        const queue = yield* WorkQueue;
        const { jobId } = yield* queue.enqueue(work);
        publish = yield* publishing(queue, jobId);
        const worker = yield* Worker;
        yield* worker.runOnce;
        return { job: yield* queue.job(jobId), messages: yield* queue.outboxFor(jobId) };
      }),
      () => {
        publish();
        return Effect.succeed({ status: 'needs_input', summary: 'which branch?' });
      },
      3,
    );

    // Parked, and silent: the agent's own comment is the question.
    expect(result.job?.status).toBe('pending');
    expect(result.job?.questionId).toBeString();
    expect(result.messages).toEqual([]);
  });

  it('refuses to park a question the agent never published', async () => {
    // A parked job consumes the next trusted reply on its thread as the answer.
    // Arming that for a question nobody was shown swallows unrelated work, so
    // an unpublished question is terminal instead.
    const result = await run(
      Effect.gen(function* () {
        const queue = yield* WorkQueue;
        const { jobId } = yield* queue.enqueue(work);
        const worker = yield* Worker;
        yield* worker.runOnce;
        return { job: yield* queue.job(jobId), messages: yield* queue.outboxFor(jobId) };
      }),
      () => Effect.succeed({ status: 'needs_input', summary: 'which branch?' }),
      3,
    );

    expect(result.job?.status).toBe('failed');
    expect(result.job?.questionId).toBeUndefined();
    expect(result.messages.map((message) => message.outcome)).toEqual(['rejected']);
  });

  it('owes the thread an outcome with no note when the executor itself failed', async () => {
    // The message the worker holds here is Codex's own stderr diagnosis, or
    // git's — whatever the repository made it say. It stays a diagnostic and
    // never becomes the outcome's `note`.
    const result = await run(
      Effect.gen(function* () {
        const queue = yield* WorkQueue;
        const { jobId } = yield* queue.enqueue(work);
        const worker = yield* Worker;
        yield* worker.runOnce;
        return yield* queue.outboxFor(jobId);
      }),
      () =>
        Effect.fail(new ExecutorError({ message: 'Codex exited with status 1', retryable: false })),
    );

    expect(result).toHaveLength(1);
    expect(result[0]?.outcome).toBe('failed');
    expect(result[0]?.note).toBeUndefined();
  });

  it('owes the thread nothing while a failure is still going to retry', async () => {
    const result = await run(
      Effect.gen(function* () {
        const queue = yield* WorkQueue;
        const { jobId } = yield* queue.enqueue(work);
        const worker = yield* Worker;
        yield* worker.runOnce;
        return { job: yield* queue.job(jobId), messages: yield* queue.outboxFor(jobId) };
      }),
      () => Effect.fail(new ExecutorError({ message: 'Codex died', retryable: true })),
      3,
    );

    expect(result.job?.status).toBe('retry');
    expect(result.messages).toHaveLength(0);
  });

  it('answers the thread at once when the agent itself reports a failure', async () => {
    // The defect: a capability the policy withholds came back as `failed`, and
    // the retry that bought cost the thread every word of the explanation for
    // the whole attempt budget — three identical runs of byte-identical input.
    const result = await run(
      Effect.gen(function* () {
        const queue = yield* WorkQueue;
        const { jobId } = yield* queue.enqueue(work);
        const worker = yield* Worker;
        yield* worker.runOnce;
        return { job: yield* queue.job(jobId), messages: yield* queue.outboxFor(jobId) };
      }),
      () => Effect.succeed({ status: 'failed', summary: 'issue creation is not granted here' }),
      3,
    );

    // `fail` derives the status from `retryAt`, so `failed` rather than `retry`
    // is what says no further attempt was scheduled.
    expect(result.job?.status).toBe('failed');
    expect(result.messages).toHaveLength(1);
    expect(result.messages[0]).toMatchObject({
      outcome: 'failed',
      note: 'issue creation is not granted here',
    });
  });

  it('owes the thread an outcome when policy refuses the job, without the code', async () => {
    const result = await run(
      Effect.gen(function* () {
        const queue = yield* WorkQueue;
        const { jobId } = yield* queue.enqueue(deniedWork);
        const worker = yield* Worker;
        yield* worker.runOnce;
        return { job: yield* queue.job(jobId), messages: yield* queue.outboxFor(jobId) };
      }),
      () => Effect.succeed({ status: 'completed', summary: 'never runs' }),
    );

    expect(result.job?.lastError).toBe('POLICY_EXECUTION_DENIED');
    expect(result.messages).toHaveLength(1);
    expect(result.messages[0]).toMatchObject({
      outcome: 'failed',
      repository: deniedWork.repository,
    });
    expect(result.messages[0]?.note).toBeUndefined();
  });

  it('does not record a refusal as a completion', async () => {
    // The defect: `rejected` fell past the failure branch into `queue.complete`
    // and logged "Completed queued work", so an agent that declined the request
    // was stored as having done it — and pruned on the completed window.
    const result = await run(
      Effect.gen(function* () {
        const queue = yield* WorkQueue;
        const { jobId } = yield* queue.enqueue(work);
        const worker = yield* Worker;
        yield* worker.runOnce;
        return { counts: yield* queue.counts, job: yield* queue.job(jobId) };
      }),
      () => Effect.succeed({ status: 'rejected', summary: 'I will not do this' }),
    );

    expect(result.counts.completed).toBe(0);
    expect(result.job?.status).toBe('failed');
    expect(result.job?.outcome).toBe('rejected');
  });

  it('parks a question instead of finishing it, and does not re-ask unprompted', async () => {
    let publish: () => void = () => undefined;
    const result = await run(
      Effect.gen(function* () {
        const queue = yield* WorkQueue;
        // Mixed case, and a sender outside the trusted list: the answer policy
        // is the union of the two, normalized, and a fixture where they agree
        // cannot tell that from either half alone.
        const { jobId } = yield* queue.enqueue({ ...work, sender: 'Stranger' });
        publish = yield* publishing(queue, jobId);
        const worker = yield* Worker;
        yield* worker.runOnce;
        return {
          secondRun: yield* worker.runOnce,
          job: yield* queue.job(jobId),
          counts: yield* queue.counts,
        };
      }),
      () => {
        publish();
        return Effect.succeed({ status: 'needs_input', summary: 'which branch?' });
      },
      3,
      true,
      undefined,
      // `Adiutriel` is the daemon's own login: trusted to send, never an
      // answerer, or she answers her own questions and runs forever.
      { repository: { trustedSenders: ['edloidas', 'friend', 'Adiutriel'] } },
    );

    expect(result.job?.status).toBe('pending');
    expect(result.job?.outcome).toBeUndefined();
    expect(result.job?.questionId).toBeString();
    // The turn that asked, plus the senders this repository trusts. Only a
    // fixture where those two differ can tell a union from either half of it.
    expect(result.job?.questionAnswerers).toEqual(['stranger', 'edloidas', 'friend']);
    // The asking attempt is spent; waiting itself costs nothing further, and
    // the claim must not pick the row up again while it is unanswered.
    expect(result.job?.attempts).toBe(1);
    expect(result.counts.failed).toBe(0);
    expect(result.secondRun).toBe(false);
  });

  it('finishes rather than parks a question it would have no attempt left to act on', async () => {
    // Parking spends no attempt and restores none, so asking on the last one
    // parks a row the next claim dead-letters. The thread would read: I need an
    // answer — answered — this did not finish.
    let publish: () => void = () => undefined;
    const result = await run(
      Effect.gen(function* () {
        const queue = yield* WorkQueue;
        const { jobId } = yield* queue.enqueue(work);
        publish = yield* publishing(queue, jobId);
        yield* (yield* Worker).runOnce;
        return { job: yield* queue.job(jobId), messages: yield* queue.outboxFor(jobId) };
      }),
      () => {
        publish();
        return Effect.succeed({ status: 'needs_input', summary: 'which branch?' });
      },
      1,
    );

    expect(result.job?.questionId).toBeUndefined();
    expect(result.job?.status).toBe('failed');
    // `rejected`, not `needs_input`: nothing is waiting on it, and the thread
    // is told so by the same reaction every other refusal gets.
    expect(result.job?.outcome).toBe('rejected');
    expect(result.messages.map((message) => message.outcome)).toEqual(['rejected']);
  });

  it('finishes rather than parks a second question on a subject already waiting on one', async () => {
    // A reply names no question, so with two parked on one subject every answer
    // resumes whichever the lookup returns, and the other can never be answered.
    let publish: () => void = () => undefined;
    const result = await run(
      Effect.gen(function* () {
        const queue = yield* WorkQueue;
        const worker = yield* Worker;
        const first = yield* queue.enqueue(work);
        publish = yield* publishing(queue, first.jobId);
        yield* worker.runOnce;
        const second = yield* queue.enqueue({
          ...work,
          deliveryId: 'delivery-2',
          interactionId: 'interaction-2',
          repository: 'EDLOIDAS/Lictor',
        });
        publish = yield* publishing(queue, second.jobId);
        yield* worker.runOnce;
        return {
          first: yield* queue.job(first.jobId),
          second: yield* queue.job(second.jobId),
          messages: yield* queue.outboxFor(second.jobId),
          waiting: yield* queue.pendingQuestion('edloidas/lictor', 'issue', 17),
          // Published, so the refusal is what finished it, not the unpublished branch.
          secondAsked: yield* queue.lastCommentAt(second.jobId, 17, 0),
        };
      }),
      () => {
        publish();
        return Effect.succeed({ status: 'needs_input', summary: 'which branch?' });
      },
      3,
    );

    expect(result.secondAsked).toBeNumber();
    expect(result.first?.status).toBe('pending');
    expect(result.waiting?.jobId).toBe(result.first?.id);
    expect(result.waiting?.questionId).toBe(result.first?.questionId);
    expect(result.second?.questionId).toBeUndefined();
    expect(result.second?.status).toBe('failed');
    expect(result.second?.outcome).toBe('rejected');
    expect(result.messages.map((message) => message.outcome)).toEqual(['rejected']);
  });

  it('leaves the job untouched when the park is fenced out', async () => {
    // A park that loses its fence must write nothing. `question_id` is what the
    // claim skips on and what an answer is matched against, so a half-applied
    // park would hold a job nobody can resume.
    const result = await run(
      Effect.gen(function* () {
        const queue = yield* WorkQueue;
        const { jobId } = yield* queue.enqueue(work);
        const before = yield* queue.job(jobId);
        const parked = yield* Effect.result(
          queue.park({
            jobId,
            attemptNumber: 7,
            repository: work.repository,
            subjectNumber: work.subject.number,
            question: 'which branch?',
            answerers: ['edloidas'],
            askedAt: Date.now(),
            expiresAt: 1_000_000,
          }),
        );
        return { parked, before, job: yield* queue.job(jobId) };
      }),
      () => Effect.succeed({ status: 'completed', summary: 'done' }),
    );

    expect(result.parked._tag).toBe('Failure');
    expect(result.job?.questionId).toBeUndefined();
    expect(result.job?.questionAnswerers).toBeUndefined();
    // Nothing moved: the same row the fence found, not one partly rewritten.
    expect(result.job?.status).toBe(result.before?.status);
    expect(result.job?.holdExpiresAt).toBe(result.before?.holdExpiresAt);
  });

  it('runs a job approved after the runnable age limit instead of refusing it', async () => {
    // The job is older than `maxJobAgeMs`, but it spent that time held for
    // approval — the gate bounds runnable work, so the wait must not count.
    // Before `ready_at` the gate read `created_at` and refused this on the
    // first claim after approval, into a status `approve` rejects.
    const executed: string[] = [];
    const result = await run(
      Effect.gen(function* () {
        const queue = yield* WorkQueue;
        const { jobId } = yield* queue.enqueue(
          { ...work, approvalRequired: true },
          10_000,
          7 * 86_400_000,
        );
        // Twice the age limit below, so `created_at` alone condemns the job.
        yield* TestClock.adjust('48 hours');
        yield* queue.approve(jobId);
        const worker = yield* Worker;
        const worked = yield* worker.runOnce;
        return { worked, job: yield* queue.job(jobId) };
      }).pipe(Effect.provide(TestClock.layer())),
      (item) => {
        executed.push(item.deliveryId);
        return Effect.succeed({ status: 'completed', summary: 'done' });
      },
      3,
      true,
      undefined,
      { maxJobAgeMs: 24 * 60 * 60 * 1000 },
    );

    expect(executed).toEqual([work.deliveryId]);
    expect(result.job?.status).toBe('completed');
    expect(result.job?.lastError).toBeUndefined();
  });

  it('schedules retryable failures without immediately reclaiming them', async () => {
    const result = await run(
      Effect.gen(function* () {
        const queue = yield* WorkQueue;
        yield* queue.enqueue(work);
        const worker = yield* Worker;
        yield* worker.runOnce;
        return { secondRun: yield* worker.runOnce, counts: yield* queue.counts };
      }),
      () => Effect.fail(new ExecutorError({ message: 'temporary', retryable: true })),
    );

    expect(result.secondRun).toBe(false);
    expect(result.counts.retry).toBe(1);
  });

  it('marks a failure final when the attempt limit is reached', async () => {
    const counts = await run(
      Effect.gen(function* () {
        const queue = yield* WorkQueue;
        yield* queue.enqueue(work);
        const worker = yield* Worker;
        yield* worker.runOnce;
        return yield* queue.counts;
      }),
      () => Effect.fail(new ExecutorError({ message: 'temporary', retryable: true })),
      1,
    );

    expect(counts.failed).toBe(1);
    expect(counts.retry).toBe(0);
  });

  // The whole point of the daemon-wide latch: while the credential is dead,
  // claims stop *before* an attempt is spent, so queued work survives a token
  // rotation instead of draining into failures.
  it('stops claiming while the credential is rejected', async () => {
    const result = await run(
      Effect.gen(function* () {
        const queue = yield* WorkQueue;
        const health = yield* CredentialHealth;
        const worker = yield* Worker;
        yield* queue.enqueue(work);
        yield* health.suspend;
        const worked = yield* worker.runOnce;
        return { worked, counts: yield* queue.counts };
      }),
      () => Effect.die('must not execute'),
    );

    expect(result.worked).toBe(false);
    expect(result.counts.pending).toBe(1);
  });

  it('latches the breaker when git reports a refused credential', async () => {
    const result = await run(
      Effect.gen(function* () {
        const queue = yield* WorkQueue;
        const health = yield* CredentialHealth;
        const worker = yield* Worker;
        yield* queue.enqueue(work);
        const first = yield* worker.runOnce;
        const latched = yield* health.isRejected;
        // No second claim: the retained job must not spend another attempt.
        const second = yield* worker.runOnce;
        return { first, latched, second, counts: yield* queue.counts };
      }),
      () => Effect.die('must not execute'),
      3,
      true,
      () =>
        Effect.fail(
          new WorkspaceError({
            code: 'WORKSPACE_CREDENTIAL_REJECTED',
            message: 'GitHub rejected the daemon credential',
            retryAfterMs: 300_000,
          }),
        ),
    );

    expect(result.first).toBe(true);
    expect(result.latched).toBe(true);
    expect(result.second).toBe(false);
    expect(result.counts.retry).toBe(1);
  });

  it('leaves queued work pending while execution is disabled', async () => {
    const result = await run(
      Effect.gen(function* () {
        const queue = yield* WorkQueue;
        yield* queue.enqueue(work);
        const worker = yield* Worker;
        return { worked: yield* worker.runOnce, counts: yield* queue.counts };
      }),
      () => Effect.die('must not execute'),
      3,
      false,
    );

    expect(result.worked).toBe(false);
    expect(result.counts.pending).toBe(1);
  });

  // Each case closes exactly one gate, so the stored code — not the count — says which fired.
  const dropped = (item: WorkItem, policyOverrides: PolicyOverrides, beforeClaim = Effect.void) =>
    run(
      Effect.gen(function* () {
        const queue = yield* WorkQueue;
        const { jobId } = yield* queue.enqueue(item);
        yield* beforeClaim;
        const worker = yield* Worker;
        const worked = yield* worker.runOnce;
        return { worked, counts: yield* queue.counts, job: yield* queue.job(jobId) };
      }).pipe(Effect.provide(TestClock.layer())),
      () => Effect.die('the executor must not run'),
      3,
      true,
      undefined,
      policyOverrides,
    );

  it('drops a claimed job whose repository policy does not accept it', async () => {
    const result = await dropped(work, { repository: { accepted: false } });

    expect(result.worked).toBe(true);
    expect(result.counts.failed).toBe(1);
    expect(result.counts.completed).toBe(0);
    expect(result.job?.lastError).toBe('POLICY_REPOSITORY_NOT_ACCEPTED');
  });

  it('drops a claimed job whose repository policy denies execution', async () => {
    const result = await dropped(deniedWork, {});

    expect(result.worked).toBe(true);
    expect(result.counts.failed).toBe(1);
    expect(result.job?.lastError).toBe('POLICY_EXECUTION_DENIED');
  });

  it('drops a claimed job still awaiting approval under approval execution', async () => {
    const result = await dropped(work, { repository: { execution: 'approval' } });

    expect(result.worked).toBe(true);
    expect(result.counts.failed).toBe(1);
    expect(result.job?.lastError).toBe('POLICY_APPROVAL_REQUIRED');
  });

  // The other half of the same clause: without `approvalRequired !== false` this
  // job would drop too.
  it('runs an approval-execution job whose approval was already granted', async () => {
    const counts = await run(
      Effect.gen(function* () {
        const queue = yield* WorkQueue;
        yield* queue.enqueue(approvedWork);
        const worker = yield* Worker;
        yield* worker.runOnce;
        return yield* queue.counts;
      }),
      () => Effect.succeed({ status: 'completed', summary: 'done' }),
      3,
      true,
      undefined,
      { repository: { execution: 'approval' } },
    );

    expect(counts.completed).toBe(1);
    expect(counts.failed).toBe(0);
  });

  it('drops a claimed job that sat in the queue past the maximum job age', async () => {
    const result = await dropped(work, { maxJobAgeMs: 10 }, TestClock.adjust('30 millis'));

    expect(result.worked).toBe(true);
    expect(result.counts.failed).toBe(1);
    expect(result.job?.lastError).toBe('POLICY_JOB_TOO_OLD');
  });

  // The repository limit sits below the daemon-wide one, so `claimFor` still hands
  // out attempt 2 — it dead-letters only past `workerMaxAttempts`.
  it('drops a claimed job past the repository attempt limit', async () => {
    let executions = 0;
    const result = await run(
      Effect.gen(function* () {
        const queue = yield* WorkQueue;
        const { jobId } = yield* queue.enqueue(work);
        const worker = yield* Worker;
        yield* worker.runOnce;
        yield* TestClock.adjust('150 millis');
        const second = yield* worker.runOnce;
        return { second, counts: yield* queue.counts, job: yield* queue.job(jobId) };
      }).pipe(Effect.provide(TestClock.layer())),
      () => {
        executions += 1;
        return Effect.fail(new ExecutorError({ message: 'temporary', retryable: true }));
      },
      3,
      true,
      undefined,
      { repository: { maxAttempts: 1 } },
    );

    expect(result.second).toBe(true);
    expect(executions).toBe(1);
    expect(result.counts.failed).toBe(1);
    expect(result.counts.retry).toBe(0);
    expect(result.job?.lastError).toBe('POLICY_ATTEMPTS_EXHAUSTED');
  });

  // Attempt 3 is past both limits by number. The policy gate and the retry
  // decision read what the operator retry left spent, not the attempt's number.
  it('runs and retries an exhausted job again under the budget an operator retry opened', async () => {
    let executions = 0;
    const result = await run(
      Effect.gen(function* () {
        const queue = yield* WorkQueue;
        const { jobId } = yield* queue.enqueue(work);
        const worker = yield* Worker;
        yield* worker.runOnce;
        yield* TestClock.adjust('150 millis');
        yield* worker.runOnce;
        const exhausted = (yield* queue.job(jobId))?.status;
        yield* queue.retry(jobId);
        yield* worker.runOnce;
        return { exhausted, job: yield* queue.job(jobId) };
      }).pipe(Effect.provide(TestClock.layer())),
      () => {
        executions += 1;
        return Effect.fail(new ExecutorError({ message: 'temporary', retryable: true }));
      },
      2,
      true,
      undefined,
      { repository: { maxAttempts: 2 } },
    );

    expect(result.exhausted).toBe('failed');
    expect(executions).toBe(3);
    expect(result.job).toMatchObject({
      status: 'retry',
      attempts: 3,
      attemptsSpent: 1,
      lastError: 'temporary',
    });
  });

  // Access is a fact about the repository, not the daemon, and repeating the
  // attempt cannot change it — unlike a refused credential, which an operator
  // rotates. So this one stays terminal and the credential one does not.
  it('does not retry a workspace failure that can never succeed', async () => {
    const result = await run(
      Effect.gen(function* () {
        const queue = yield* WorkQueue;
        yield* queue.enqueue(work);
        const worker = yield* Worker;
        yield* worker.runOnce;
        return { counts: yield* queue.counts, reclaimed: yield* queue.claim };
      }),
      () => Effect.die('the executor must not run'),
      3,
      true,
      () =>
        new WorkspaceError({
          code: 'WORKSPACE_ACCESS_DENIED',
          message: 'The daemon account cannot write to this repository',
          retryable: false,
        }),
    );

    expect(result.counts.failed).toBe(1);
    expect(result.reclaimed).toBeUndefined();
  });

  // GitHub publishes when the bucket refills. Guessing with exponential
  // backoff either wastes the wait or retries into the same wall. Both halves
  // are load-bearing: `retry` proves the job is still scheduled rather than
  // abandoned, and the unavailability after 250ms proves it was scheduled from
  // the hint and not from the 100ms configured base. Either one alone is also
  // satisfied by a permanently failed job.
  it('schedules a throttled workspace failure from the wait GitHub asked for', async () => {
    const result = await run(
      Effect.gen(function* () {
        const queue = yield* WorkQueue;
        yield* queue.enqueue(work);
        const worker = yield* Worker;
        yield* worker.runOnce;
        yield* TestClock.adjust('250 millis');
        return { reclaimed: yield* queue.claim, counts: yield* queue.counts };
      }).pipe(Effect.provide(TestClock.layer())),
      () => Effect.die('the executor must not run'),
      3,
      true,
      () =>
        new WorkspaceError({
          code: 'WORKSPACE_RATE_LIMITED',
          message: 'GitHub throttled the repository operation',
          retryAfterMs: 60_000,
        }),
    );

    expect(result.counts.retry).toBe(1);
    expect(result.reclaimed).toBeUndefined();
  });

  it('reclaims an ordinary retryable failure once the short backoff elapses', async () => {
    const reclaimed = await run(
      Effect.gen(function* () {
        const queue = yield* WorkQueue;
        yield* queue.enqueue(work);
        const worker = yield* Worker;
        yield* worker.runOnce;
        yield* TestClock.adjust('250 millis');
        return yield* queue.claim;
      }).pipe(Effect.provide(TestClock.layer())),
      () => Effect.die('the executor must not run'),
      3,
      true,
      () =>
        new WorkspaceError({
          code: 'WORKSPACE_FETCH_FAILED',
          message: 'Could not refresh repository state',
        }),
    );

    expect(reclaimed?.work.deliveryId).toBe(work.deliveryId);
  });

  // A pull-request job must clone at its head, not the default branch —
  // reviewing a PR requires reviewing its tree. `refs/pull/<n>/head` resolves
  // from the base repository, so it works for fork PRs too.
  it('clones a pull-request job at refs/pull/<n>/head', async () => {
    const acquireCalls: Parameters<(typeof RepositoryWorkspace.Service)['acquire']>[0][] = [];
    await run(
      Effect.gen(function* () {
        const queue = yield* WorkQueue;
        yield* queue.enqueue(prWork);
        const worker = yield* Worker;
        return yield* worker.runOnce;
      }),
      () => Effect.succeed({ status: 'completed', summary: 'done' }),
      3,
      true,
      (request) => {
        acquireCalls.push(request);
        return Effect.succeed({ path: '/tmp/lictor-job' });
      },
    );

    expect(acquireCalls.length).toBe(1);
    expect(acquireCalls[0]?.ref).toBe('refs/pull/42/head');
  });

  it('passes no ref for an issue job', async () => {
    const acquireCalls: Parameters<(typeof RepositoryWorkspace.Service)['acquire']>[0][] = [];
    await run(
      Effect.gen(function* () {
        const queue = yield* WorkQueue;
        yield* queue.enqueue(work);
        const worker = yield* Worker;
        return yield* worker.runOnce;
      }),
      () => Effect.succeed({ status: 'completed', summary: 'done' }),
      3,
      true,
      (request) => {
        acquireCalls.push(request);
        return Effect.succeed({ path: '/tmp/lictor-job' });
      },
    );

    expect(acquireCalls.length).toBe(1);
    expect(acquireCalls[0]?.ref).toBeUndefined();
  });

  // A branch a previous interaction created wins over the PR head: continuing
  // her own work beats re-reading a head that may have moved.
  it('clones at the branch a prior interaction on this subject created', async () => {
    const acquireCalls: Parameters<(typeof RepositoryWorkspace.Service)['acquire']>[0][] = [];
    await run(
      Effect.gen(function* () {
        const queue = yield* WorkQueue;
        yield* queue.enqueue(prWork);
        yield* queue.recordSubjectBranch({
          repository: prWork.repository,
          subjectKind: 'pull_request',
          subjectNumber: 42,
          branch: 'lictor-issue-42',
        });
        const worker = yield* Worker;
        return yield* worker.runOnce;
      }),
      () => Effect.succeed({ status: 'completed', summary: 'done' }),
      3,
      true,
      (request) => {
        acquireCalls.push(request);
        return Effect.succeed({ path: '/tmp/lictor-job' });
      },
    );

    expect(acquireCalls[0]?.ref).toBe('refs/heads/lictor-issue-42');
  });
});

describe('Worker.runOnce without a clone', () => {
  const mentioned: WorkItem = { ...prWork, reasons: ['mentioned'], approvalRequired: false };
  const continuation: WorkItem = { ...mentioned, reasons: ['continued'], continuation: true };
  const approval = { execution: 'approval' as const, capabilities: readAndComment };
  const cases: readonly [
    string,
    WorkItem,
    Partial<RepositoryPolicy>,
    boolean,
    ('mentioned' | 'assigned')?,
  ][] = [
    ['PR mention', mentioned, approval, true],
    ['continued mention', continuation, approval, true, 'mentioned'],
    ['continued assignment', continuation, approval, false, 'assigned'],
    ['missing origin', continuation, approval, false],
    ['PR assignment', { ...mentioned, reasons: ['mentioned', 'assigned'] }, approval, false],
    ['review', { ...mentioned, reasons: ['review_requested'] }, approval, false],
    ['approved then automatic', mentioned, { capabilities: readAndComment }, false],
    [
      'scripts granted',
      mentioned,
      { ...approval, capabilities: { ...readAndComment, scripts: ['build'] } },
      false,
    ],
    [
      'automatic mention',
      { ...work, reasons: ['mentioned'] },
      { capabilities: readAndComment },
      false,
    ],
    [
      'broader grant',
      mentioned,
      { ...approval, capabilities: { ...readAndComment, branches: true } },
      false,
    ],
    ['clone permitted', mentioned, { ...approval, clone: 'allowed' }, false],
  ];
  for (const [label, item, repository, scratch, origin] of cases) {
    it(`chooses the workspace for ${label}`, async () => {
      const calls: Parameters<(typeof RepositoryWorkspace.Service)['acquire']>[0][] = [];
      await run(
        Effect.gen(function* () {
          const queue = yield* WorkQueue;
          if (origin)
            yield* queue.markLive({
              repository: item.repository,
              subjectKind: item.subject.kind,
              subjectNumber: item.subject.number,
              expiresAt: Date.now() + 60000,
              origin: { reason: origin, source: { kind: 'issue_comment', id: 1 }, jobId: 1 },
            });
          yield* queue.enqueue(item);
          yield* (yield* Worker).runOnce;
        }),
        () => Effect.succeed({ status: 'completed', summary: 'done' }),
        3,
        true,
        (request) => {
          calls.push(request);
          return Effect.succeed({ path: '/tmp/lictor-job' });
        },
        { repository },
      );
      expect(calls).toHaveLength(1);
      expect(calls[0]?.scratch === true).toBe(scratch);
      if (scratch) expect(calls[0]?.ref).toBeUndefined();
    });
  }

  it('identifies checkout-dependent work in the local failure log', async () => {
    const logs: LogLine[] = [];
    await run(
      Effect.gen(function* () {
        yield* (yield* WorkQueue).enqueue(approvedWork);
        yield* (yield* Worker).runOnce;
      }).pipe(Effect.provide(capture(logs))),
      () => Effect.die('checkout required'),
      3,
      true,
      () =>
        new WorkspaceError({
          code: 'WORKSPACE_CLONE_DENIED',
          message: 'clone denied',
          retryable: false,
        }),
      { repository: approval },
    );
    expect(annotationsOf(logs, 'Queued work failed')).toMatchObject({
      repository: work.repository,
      trigger: 'assigned',
      missingCapability: 'clone',
    });
  });
});

describe('Worker.runOnce observability', () => {
  const warning = 'Job lacks the capability required for its response';
  const review: WorkItem = { ...prWork, reasons: ['mentioned', 'assigned', 'review_requested'] };
  const allowed = { ...readAndComment, review: true, pullRequests: true };
  const observe = (
    execute: (typeof AgentExecutor.Service)['execute'],
    items: readonly WorkItem[] = [work],
    policy: PolicyOverrides = {},
  ) => {
    const logs: LogLine[] = [];
    return run(
      Effect.gen(function* () {
        const queue = yield* WorkQueue;
        const worker = yield* Worker;
        for (const item of items) yield* queue.enqueue(item);
        for (const _ of items) yield* worker.runOnce;
        return { logs, counts: yield* queue.counts };
      }).pipe(Effect.provide(capture(logs))),
      execute,
      3,
      true,
      undefined,
      policy,
    );
  };

  it('warns locally about the selected response without changing execution', async () => {
    const { logs, counts } = await observe(
      () => Effect.succeed({ status: 'completed', summary: 'done' }),
      [{ ...work, reasons: ['mentioned', 'assigned'] }, review],
    );

    expect(counts.completed).toBe(2);
    expect(logs.filter((line) => line.message === warning)).toMatchObject([
      {
        level: 'Warn',
        annotations: {
          job: 1,
          repository: work.repository,
          trigger: 'assigned',
          missingCapability: 'pullRequests',
        },
      },
      {
        level: 'Warn',
        annotations: {
          job: 2,
          repository: prWork.repository,
          trigger: 'review_requested',
          missingCapability: 'review',
        },
      },
    ]);
  });

  it('checks both the approved ceiling and current policy before warning', async () => {
    const logs: LogLine[] = [];
    const repository = { execution: 'approval' as const, capabilities: allowed };
    await run(
      Effect.gen(function* () {
        const queue = yield* WorkQueue;
        const plane = yield* ControlPlane;
        const worker = yield* Worker;
        for (const [item, before, after] of [
          [work, allowed, readAndComment],
          [review, readAndComment, allowed],
        ] as const) {
          repository.capabilities = before;
          const { jobId } = yield* queue.enqueue({ ...item, approvalRequired: true });
          yield* plane.execute({ command: 'job.approve', args: [String(jobId)] });
          repository.capabilities = after;
          yield* worker.runOnce;
        }
      }).pipe(Effect.provide(capture(logs))),
      () => Effect.succeed({ status: 'completed', summary: 'done' }),
      3,
      true,
      undefined,
      { repository },
    );
    expect(
      logs
        .filter((line) => line.message === warning)
        .map((line) => line.annotations.missingCapability),
    ).toEqual(['pullRequests', 'review']);
  });

  it.each([
    ['pullRequests', work],
    ['review', review],
  ] as const)('stays quiet when %s permits the selected response', async (capability, item) => {
    const { logs, counts } = await observe(
      () => Effect.succeed({ status: 'completed', summary: 'done' }),
      [item],
      { repository: { capabilities: { ...readAndComment, [capability]: true } } },
    );
    expect(counts.completed).toBe(1);
    expect(annotationsOf(logs, warning)).toBeUndefined();
  });

  it('does not infer requirements for a PR assignment, continuation or approved mention', async () => {
    const { logs, counts } = await observe(
      () => Effect.succeed({ status: 'completed', summary: 'done' }),
      [prWork, { ...work, continuation: true }, { ...approvedWork, reasons: ['mentioned'] }],
      { repository: { clone: 'denied', capabilities: readAndComment } },
    );
    expect(counts.completed).toBe(3);
    expect(annotationsOf(logs, warning)).toBeUndefined();
  });

  it('reports the status and the elapsed time of a completed job', async () => {
    const { logs } = await observe(
      () => Effect.sleep('30 millis').pipe(Effect.as({ status: 'completed', summary: 'done' })),
      [work, prWork],
    );

    const completed = logs.filter((line) => line.message === 'Completed queued work');
    // Two jobs, so the annotation has to carry the claimed id rather than a constant.
    expect(completed.map((line) => line.annotations.job)).toEqual([1, 2]);
    expect(completed[0]?.annotations.status).toBe('completed');
    expect(completed[0]?.annotations.attempt).toBe(1);
    // Measured, not defaulted: the executor was held for 30ms on the real clock.
    expect(completed[0]?.annotations.durationMs).toBeGreaterThanOrEqual(25);
  });

  it('reports a job parked on the question the agent asked', async () => {
    let publish: () => void = () => undefined;
    const logs: LogLine[] = [];
    await run(
      Effect.gen(function* () {
        const queue = yield* WorkQueue;
        const { jobId } = yield* queue.enqueue(work);
        publish = yield* publishing(queue, jobId);
        yield* (yield* Worker).runOnce;
      }).pipe(Effect.provide(capture(logs))),
      () => {
        publish();
        return Effect.succeed({ status: 'needs_input', summary: 'which branch?' });
      },
    );

    const annotations = annotationsOf(logs, 'Parked queued work pending an answer');
    expect(annotations?.status).toBe('needs_input');
    expect(annotations?.answerers).toBe('edloidas');
    // The question is agent prose parsed out of Codex stdout; it stays in the
    // database rather than going through the log.
    expect(JSON.stringify(annotations)).not.toContain('which branch?');
    expect(annotationsOf(logs, 'Queued work did not complete')).toBeUndefined();
  });

  it('schedules nothing further when the agent reports its own failure', async () => {
    const { logs } = await observe(() =>
      Effect.succeed({ status: 'failed', summary: 'could not push' }),
    );

    const annotations = annotationsOf(logs, 'Queued work did not complete');
    expect(annotations?.status).toBe('failed');
    // A retry is earned by an observed cause, and this one carries none: the
    // next attempt would re-run byte-identical input for a second opinion.
    expect(annotations?.retryAt).toBeUndefined();
  });

  it('keeps the agent-authored summary out of every log line', async () => {
    const { logs } = await observe(() =>
      Effect.succeed({ status: 'failed', summary: 'cat /etc/shadow said root:x:0' }),
    );

    expect(logs.length).toBeGreaterThan(0);
    expect(JSON.stringify(logs)).not.toContain('root:x:0');
  });

  it('reports the elapsed time when the executor itself fails', async () => {
    const { logs } = await observe(() =>
      Effect.sleep('30 millis').pipe(
        Effect.andThen(Effect.fail(new ExecutorError({ message: 'temporary', retryable: true }))),
      ),
    );

    const annotations = annotationsOf(logs, 'Queued work will retry');
    expect(annotations?.durationMs).toBeGreaterThanOrEqual(25);
    expect(annotations?.errorCode).toBe('EXECUTOR_RETRYABLE');
  });

  it('reports a permanent executor failure under its own message and code', async () => {
    const { logs } = await observe(() =>
      Effect.fail(new ExecutorError({ message: 'no write access', retryable: false })),
    );

    const annotations = annotationsOf(logs, 'Queued work failed');
    expect(annotations?.errorCode).toBe('EXECUTOR_FAILED');
    expect(annotations).not.toHaveProperty('retryAt');
  });

  it('reports a claimed job dropped before execution by repository policy', async () => {
    const { logs, counts } = await observe(
      () => Effect.die('the executor must not run'),
      [deniedWork],
    );

    const annotations = annotationsOf(logs, 'Dropped queued work denied by policy');
    expect(annotations?.errorCode).toBe('POLICY_EXECUTION_DENIED');
    expect(annotations?.durationMs).toBeTypeOf('number');
    // `toBeTypeOf` alone admits `NaN`, which is what a reversed subtraction of
    // the two timestamps would produce. The drop path has no sleep to make a
    // lower bound meaningful, but it cannot be negative either.
    expect(annotations?.durationMs as number).toBeGreaterThanOrEqual(0);
    // A dropped job is failed, never completed.
    expect(counts.failed).toBe(1);
    expect(counts.completed).toBe(0);
  });
});

describe('Worker.runOnce on a clipped request', () => {
  const trigger = {
    source: { kind: 'issue_comment', id: 200 },
    url: 'https://github.com/edloidas/lictor/issues/17#issuecomment-200',
    text: 'do the thing and then',
    clipped: true,
    poster: 'edloidas',
    revision: '2026-08-21T10:00:00Z',
    observedAt: 1_700_000_000_000,
  } as const;

  const clippedWork: WorkItem = { ...work, trigger };

  // The whole point of the guard: the agent is never handed part of a request
  // as though it were the whole one. `Effect.die` rather than a recorded flag —
  // a spy that is merely asserted-not-called still passes if the assertion is
  // the thing that breaks.
  it('refuses without ever running the agent', async () => {
    const result = await run(
      Effect.gen(function* () {
        const queue = yield* WorkQueue;
        const { jobId } = yield* queue.enqueue(clippedWork);
        const worker = yield* Worker;
        yield* worker.runOnce;
        return { job: yield* queue.job(jobId), messages: yield* queue.outboxFor(jobId) };
      }),
      () => Effect.die('the executor must not run on a clipped request'),
    );

    expect(result.messages).toHaveLength(1);
    expect(result.messages[0]?.outcome).toBe('clipped');
    // Terminal, not parked. The bound is a megabyte against a 64 KiB GitHub
    // body, so nothing reaches here that a restatement would fix — and a parked
    // job would consume the next reply on the thread as its answer.
    expect(result.job?.status).toBe('failed');
    expect(result.job?.questionId).toBeUndefined();
  });

  it('reacts on the trigger the acknowledgement went to', async () => {
    const result = await run(
      Effect.gen(function* () {
        const queue = yield* WorkQueue;
        const { jobId } = yield* queue.enqueue({
          ...clippedWork,
          context: { kind: 'issue_comment', id: 200 },
        });
        const worker = yield* Worker;
        yield* worker.runOnce;
        return yield* queue.outboxFor(jobId);
      }),
      () => Effect.die('the executor must not run on a clipped request'),
    );

    expect(result[0]?.context).toEqual({ kind: 'issue_comment', id: 200 });
  });

  // The reason is a diagnostic and stays in the row, where `job.show` reads it.
  it('keeps the refusal off the thread and in the record', async () => {
    const result = await run(
      Effect.gen(function* () {
        const queue = yield* WorkQueue;
        const { jobId } = yield* queue.enqueue(clippedWork);
        const worker = yield* Worker;
        yield* worker.runOnce;
        return { job: yield* queue.job(jobId), messages: yield* queue.outboxFor(jobId) };
      }),
      () => Effect.die('the executor must not run on a clipped request'),
    );

    expect(result.messages[0]?.note).toBeUndefined();
    expect(result.job?.lastError).toContain('recordable bound');
  });

  it('runs normally when the record fit', async () => {
    const whole: WorkItem = {
      ...clippedWork,
      trigger: { ...trigger, clipped: false },
    };
    const result = await run(
      Effect.gen(function* () {
        const queue = yield* WorkQueue;
        const { jobId } = yield* queue.enqueue(whole);
        const worker = yield* Worker;
        yield* worker.runOnce;
        return yield* queue.job(jobId);
      }),
      () => Effect.succeed({ status: 'completed', summary: 'done' }),
    );

    expect(result?.outcome).toBe('completed');
  });
});

describe('Worker.runOnce workspace lifetime', () => {
  type Release = { readonly retain: boolean; readonly completedAtRelease: number };

  /**
   * Runs one job, recording each release with how many jobs had already
   * completed at that moment — the evidence of whether the outcome committed
   * before the workspace went.
   */
  const lifetime = (
    execute: (typeof AgentExecutor.Service)['execute'],
    collectArtifacts: (typeof RepositoryWorkspace.Service)['collectArtifacts'] = () =>
      Effect.succeed([]),
    events: string[] = [],
  ) => {
    const releases: Release[] = [];
    let counts: (typeof WorkQueue.Service)['counts'] | undefined;
    return run(
      Effect.gen(function* () {
        const queue = yield* WorkQueue;
        counts = queue.counts;
        const { jobId } = yield* queue.enqueue(work);
        const worker = yield* Worker;
        yield* worker.runOnce;
        return {
          releases,
          artifacts: yield* queue.artifactsFor(jobId),
          counts: yield* queue.counts,
        };
      }),
      execute,
      3,
      true,
      undefined,
      {},
      {
        release: (_jobId, options) =>
          Effect.suspend(() => (counts ?? Effect.die('queue not ready')).pipe(Effect.orDie)).pipe(
            Effect.flatMap((current) =>
              Effect.sync(() => {
                events.push('release');
                releases.push({ retain: options.retain, completedAtRelease: current.completed });
              }),
            ),
          ),
        collectArtifacts,
      },
    );
  };

  it('deletes the workspace only after the outcome has committed', async () => {
    const result = await lifetime(() => Effect.succeed({ status: 'completed', summary: 'done' }));

    expect(result.releases).toEqual([{ retain: false, completedAtRelease: 1 }]);
  });

  it('keeps the workspace of an execution that failed', async () => {
    const result = await lifetime(() =>
      Effect.fail(new ExecutorError({ message: 'Codex exited with status 1', retryable: false })),
    );

    expect(result.releases).toEqual([{ retain: true, completedAtRelease: 0 }]);
  });

  it('keeps the workspace of a result the agent reported as failed', async () => {
    const result = await lifetime(() => Effect.succeed({ status: 'failed', summary: 'broke' }));

    expect(result.releases.map((release) => release.retain)).toEqual([true]);
  });

  it('retains the artifacts a completed result names, read before the release', async () => {
    const claimed: (readonly string[])[] = [];
    const events: string[] = [];
    const result = await lifetime(
      () =>
        Effect.succeed({ status: 'completed', summary: 'done', artifacts: ['report.md', '../x'] }),
      (_jobId, paths) =>
        Effect.sync(() => {
          events.push('collect');
          claimed.push(paths);
          return [
            { path: 'report.md', state: 'retained', content: new TextEncoder().encode('# ok') },
            { path: '../x', state: 'rejected', reason: 'invalid_path' },
          ] as const;
        }),
      events,
    );

    expect(claimed).toEqual([['report.md', '../x']]);
    expect(events).toEqual(['collect', 'release']);
    expect(result.artifacts.map(({ attempt, path, state }) => ({ attempt, path, state }))).toEqual([
      { attempt: 1, path: 'report.md', state: 'retained' },
      { attempt: 1, path: '../x', state: 'rejected' },
    ]);
    const retained = result.artifacts[0];
    expect(
      retained?.state === 'retained' ? new TextDecoder().decode(retained.content) : undefined,
    ).toBe('# ok');
  });

  it('completes the job and keeps its workspace when its artifacts cannot be recorded', async () => {
    const result = await lifetime(
      () => Effect.succeed({ status: 'completed', summary: 'done', artifacts: ['report.md'] }),
      // A NULL path fails the insert's constraint: a real QueueError from a
      // contrived row.
      () => Effect.succeed([{ path: null as never, state: 'rejected', reason: 'missing' }]),
    );

    expect(result.counts.completed).toBe(1);
    expect(result.artifacts).toEqual([]);
    expect(result.releases).toEqual([{ retain: true, completedAtRelease: 1 }]);
  });
});

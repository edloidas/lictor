import { FetchHttpClient } from '@effect/platform';
import { BunHttpServer, BunRuntime } from '@effect/platform-bun';
import { Cause, Clock, Effect, Layer } from 'effect';
import { LictorConfig, legacyStateConflict, port } from './config.ts';
import { AgentListener } from './control/agent-listener.ts';
import { ControlPlane, ControlServer } from './control/control-plane.ts';
import { credentialExpiryWatch, supervisedMaintenanceLoop } from './daemon-tick.ts';
import { DeliveryWorker } from './delivery-worker.ts';
import { describeCause, failureOperation } from './diagnostics.ts';
import { AgentExecutor } from './executor/agent-executor.ts';
import { ProcessRunner } from './executor/process-runner.ts';
import { CapabilityBroker } from './github/capability-broker.ts';
import { GitHubClient } from './github/client.ts';
import { GitHubCredential } from './github/credential.ts';
import { CredentialHealth } from './github/credential-health.ts';
import { GitHubIdentity } from './github/identity.ts';
import { NotificationPoller } from './notifications/poller.ts';
import { OutboxWorker } from './outbox-worker.ts';
import { Policy } from './policy.ts';
import { WorkQueue } from './queue/work-queue.ts';
import { scheduler } from './scheduler.ts';
import { Server } from './server.ts';
import { supervisor } from './supervision.ts';
import { Worker } from './worker.ts';
import { DiskStat, RepositoryWorkspace } from './workspace/repository-workspace.ts';

const ConfigLive = LictorConfig.Default;
const PolicyLive = Policy.DefaultWithoutDependencies.pipe(Layer.provide(ConfigLive));
const QueueLive = WorkQueue.DefaultWithoutDependencies.pipe(Layer.provide(ConfigLive));
const CredentialLive = GitHubCredential.DefaultWithoutDependencies.pipe(Layer.provide(ConfigLive));
const ClientLive = GitHubClient.DefaultWithoutDependencies.pipe(
  Layer.provide(Layer.merge(CredentialLive, FetchHttpClient.layer)),
);
const WorkspaceLive = RepositoryWorkspace.DefaultWithoutDependencies.pipe(
  Layer.provide(
    Layer.mergeAll(ConfigLive, ProcessRunner.Default, DiskStat.Default, CredentialLive, QueueLive),
  ),
);
const IdentityLive = GitHubIdentity.DefaultWithoutDependencies.pipe(
  Layer.provide(Layer.merge(ConfigLive, ClientLive)),
);
const BrokerLive = CapabilityBroker.DefaultWithoutDependencies.pipe(
  Layer.provide(
    Layer.mergeAll(ClientLive, IdentityLive, PolicyLive, QueueLive, CredentialHealth.Default),
  ),
);
const AgentListenerLive = AgentListener.DefaultWithoutDependencies.pipe(
  Layer.provide(Layer.merge(ConfigLive, BrokerLive)),
);
const ExecutorLive = AgentExecutor.DefaultWithoutDependencies.pipe(
  Layer.provide(Layer.mergeAll(ConfigLive, ProcessRunner.Default, AgentListenerLive, QueueLive)),
);
// The broker is reachable only from the agent's own listener. The operator plane
// does not depend on it, so no operator command can route into a capability.
const ControlLive = ControlPlane.DefaultWithoutDependencies.pipe(
  Layer.provide(
    Layer.mergeAll(ConfigLive, PolicyLive, QueueLive, CredentialHealth.Default, ClientLive),
  ),
);
const ControlServerLive = ControlServer.DefaultWithoutDependencies.pipe(
  Layer.provide(Layer.merge(ConfigLive, ControlLive)),
);
const WorkerLive = Worker.DefaultWithoutDependencies.pipe(
  Layer.provide(
    Layer.mergeAll(
      ConfigLive,
      PolicyLive,
      QueueLive,
      ExecutorLive,
      WorkspaceLive,
      CredentialHealth.Default,
    ),
  ),
);
const DeliveryWorkerLive = DeliveryWorker.DefaultWithoutDependencies.pipe(
  Layer.provide(Layer.mergeAll(ConfigLive, ClientLive, IdentityLive, PolicyLive, QueueLive)),
);
const OutboxWorkerLive = OutboxWorker.DefaultWithoutDependencies.pipe(
  Layer.provide(
    Layer.mergeAll(ConfigLive, QueueLive, ClientLive, PolicyLive, CredentialHealth.Default),
  ),
);
const PollerLive = NotificationPoller.DefaultWithoutDependencies.pipe(
  Layer.provide(
    Layer.mergeAll(ConfigLive, ClientLive, QueueLive, PolicyLive, CredentialHealth.Default),
  ),
);
const Services = Layer.mergeAll(
  ConfigLive,
  ClientLive,
  IdentityLive,
  PolicyLive,
  QueueLive,
  WorkspaceLive,
  CredentialHealth.Default,
  BrokerLive,
  ControlLive,
  ControlServerLive,
  WorkerLive,
  DeliveryWorkerLive,
  OutboxWorkerLive,
  PollerLive,
);
/**
 * Logs why the daemon is stopping and stops it.
 *
 * The cause is described, not rendered: rendering walks the nested chain, which
 * for a transport failure contains the outbound request — including the
 * `Authorization` header.
 */
const stop = (message: string, cause?: Cause.Cause<unknown>) =>
  Effect.logFatal(message).pipe(
    Effect.annotateLogs(
      cause === undefined
        ? {}
        : { reason: describeCause(cause), operation: failureOperation(cause) ?? 'unknown' },
    ),
    Effect.zipRight(Effect.sync(() => process.kill(process.pid, 'SIGTERM'))),
  );

const supervised = supervisor(stop);

const Application = Layer.merge(
  Server,
  Layer.scopedDiscard(
    Effect.gen(function* () {
      const identity = yield* GitHubIdentity;
      const queue = yield* WorkQueue;
      const policy = yield* Policy;
      const control = yield* ControlServer;
      yield* Effect.logInfo('Local control socket ready').pipe(
        Effect.annotateLogs({ path: control.path }),
      );
      const counts = yield* queue.counts;
      yield* Effect.logInfo('Work queue ready').pipe(Effect.annotateLogs(counts));
      const worker = yield* Worker;
      const deliveryWorker = yield* DeliveryWorker;
      const outboxWorker = yield* OutboxWorker;
      const poller = yield* NotificationPoller;
      const workspaces = yield* RepositoryWorkspace;
      /**
       * Collects sessions whose jobs are gone.
       *
       * Liveness resolves after the listing, exhaustively and uncapped:
       * under-reporting it deletes a session executing right now, while
       * over-reporting only delays a deletion by one pass. A failed sweep costs
       * disk; killing the loop costs everything — logged, never fatal.
       */
      const sweepSessions = workspaces.sweep(queue.liveJobIds).pipe(
        // Interrupt-only causes are shutdown reaching a sweep, treated as clean
        // like `supervised`. Described rather than `.message`d: `QueueError`
        // carries no message, and the authored operation name goes beside it.
        Effect.catchAllCause((cause) =>
          Cause.isInterruptedOnly(cause)
            ? Effect.void
            : Effect.logError('Session sweep failed').pipe(
                Effect.annotateLogs({
                  error: describeCause(cause),
                  operation: failureOperation(cause) ?? 'unknown',
                }),
              ),
        ),
      );
      // Collect crash-orphaned sessions now, not at the first hourly tick.
      yield* sweepSessions;
      // Forked, not awaited: the socket binds whether or not GitHub answers.
      // ! But every loop waits on `identity.verified`: the worker clones with the
      // ! token, and running before `GET /user` agrees on who owns it is the
      // ! exact misattribution the check exists to prevent.
      yield* Effect.forkScoped(
        identity.verified.pipe(
          Effect.tap((verified) =>
            Effect.logInfo('Authenticated as a GitHub account').pipe(
              Effect.annotateLogs({
                login: verified.login,
                expires:
                  verified.tokenExpiresAt === undefined
                    ? 'never'
                    : new Date(verified.tokenExpiresAt).toISOString(),
              }),
            ),
          ),
          // Qualification awaits this same verdict, so a delivery it cannot
          // qualify would be reclaimed and retried forever. Forked separately —
          // one `Effect.all` fail-fasts, letting a defect in either loop take
          // the other down with it.
          Effect.zipRight(
            Effect.all([
              Effect.forkScoped(supervised('worker', 'never', worker.run)),
              Effect.forkScoped(supervised('delivery worker', 'never', deliveryWorker.run)),
              // ! Behind the same gate as the rest: this loop reacts as the
              // ! account, and signalling before `GET /user` agrees on who owns
              // ! the token marks a stranger's thread.
              Effect.forkScoped(supervised('outbox worker', 'never', outboxWorker.run)),
              // ! The poller marks threads read — destructive and irreversible.
              // ! Doing that before `GET /user` agrees on the credential can
              // ! silently empty the wrong account's inbox.
              Effect.forkScoped(supervised('notification poller', 'never', poller.run)),
              Effect.forkScoped(supervised('task scheduler', 'never', scheduler)),
            ]),
          ),
          // Supervised like the loops: a credential that can never work is not
          // survivable, and a defect here would otherwise leave the daemon alive
          // but idle.
          (verification) => supervised('credential verification', 'once', verification),
        ),
      );
      yield* Effect.forkScoped(supervisedMaintenanceLoop(stop));
      // `CredentialHealth` is a latch, so the watch completes rather than loops.
      yield* Effect.forkScoped(
        supervised('credential expiry watch', 'once', credentialExpiryWatch),
      );
      yield* Effect.forkScoped(
        Effect.forever(
          Effect.gen(function* () {
            yield* Effect.sleep('1 hour');
            const now = yield* Clock.currentTimeMillis;
            // A failed pass costs one cadence; killing the loop leaks every later
            // orphan until restart. Logged, not supervised.
            yield* queue
              .maintenance(
                now - policy.completedRetentionDays * 86_400_000,
                now - policy.failedRetentionDays * 86_400_000,
                now,
                policy.approvalExpiryMs,
                now - (policy.historyDays ?? 30) * 86_400_000,
              )
              .pipe(
                // Interrupt-only means shutdown, as in `sweepSessions`; described
                // because `QueueError` has no message, operation name beside it.
                Effect.catchAllCause((cause) =>
                  Cause.isInterruptedOnly(cause)
                    ? Effect.void
                    : Effect.logError('Queue maintenance failed').pipe(
                        Effect.annotateLogs({
                          error: describeCause(cause),
                          operation: failureOperation(cause) ?? 'unknown',
                        }),
                      ),
                ),
              );
            yield* sweepSessions;
          }),
        ),
      );
    }),
  ),
).pipe(Layer.provide(Services));

const Main = Layer.unwrapEffect(
  Effect.map(port, (bound) => Layer.provide(Application, BunHttpServer.layer({ port: bound }))),
);

/**
 * Runs before anything opens a file, because `WorkQueue` creates the database it
 * cannot find and there is no second chance to notice the old one afterwards.
 */
const guardLegacyState = Effect.flatMap(LictorConfig, (config) => {
  const conflict = legacyStateConflict(config);
  return conflict === undefined
    ? Effect.void
    : Effect.logFatal(conflict).pipe(Effect.zipRight(Effect.fail(new Error(conflict))));
}).pipe(Effect.provide(ConfigLive));

BunRuntime.runMain(Effect.zipRight(guardLegacyState, Layer.launch(Main)));

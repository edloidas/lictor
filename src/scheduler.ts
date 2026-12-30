import { Clock, Effect } from 'effect';
import { GitHubClient } from './github/client.ts';
import { CredentialHealth } from './github/credential-health.ts';
import { Policy } from './policy.ts';
import { probe } from './queue/waits.ts';
import { WorkQueue } from './queue/work-queue.ts';

export const scheduleTick = Effect.gen(function* () {
  const q = yield* WorkQueue;
  const health = yield* CredentialHealth;
  const policy = yield* Policy;
  const github = yield* GitHubClient;
  const rows = yield* q.dueTasks(yield* Clock.currentTimeMillis);
  if (!q.autonomy || (yield* health.isRejected)) return;
  for (const row of rows) {
    yield* Effect.gen(function* () {
      if (row.event) {
        const job = yield* q.job(row.job);
        if (!job?.grant?.capabilities.read) return;
        const { work, path, matches } = yield* Effect.try(() => probe(row));
        const repo = policy.forRepository(work.repository.toLowerCase());
        if (
          !repo.accepted ||
          repo.execution !== 'automatic' ||
          !repo.capabilities.read ||
          !repo.trustedSenders.includes(work.sender.toLowerCase())
        )
          return;
        const response = yield* (yield* github.authenticated)
          .get(path)
          .pipe(Effect.timeout('10 seconds'));
        if (response.status !== 200) return;
        const data = yield* response.json.pipe(Effect.timeout('10 seconds'));
        if (!(yield* Effect.try(() => matches(data)))) return;
      }
      yield* q.fireTask(row, yield* Clock.currentTimeMillis);
    }).pipe(Effect.catchAll(() => Effect.logWarning('Task condition unavailable')));
  }
});
export const scheduler = Effect.forever(
  scheduleTick.pipe(
    Effect.catchAll(() => Effect.logWarning('Task scheduler unavailable')),
    Effect.zipRight(Effect.sleep('10 seconds')),
  ),
);

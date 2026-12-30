import { Clock, Effect, Schema } from 'effect';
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
  if (!q.autonomy || (yield* health.isRejected)) return;
  const rows = yield* q.dueTasks(yield* Clock.currentTimeMillis);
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
        const checks: unknown[] = [];
        for (let page = 1; ; page++) {
          if ((yield* Clock.currentTimeMillis) >= row.deadline) return;
          const response = yield* (yield* github.authenticated)
            .get(page === 1 ? path : `${path}&page=${page}`)
            .pipe(Effect.timeout('10 seconds'));
          if (response.status !== 200) return;
          const data = yield* response.json.pipe(Effect.timeout('10 seconds'));
          const more = response.headers.link?.includes('rel="next"');
          if (row.event?.startsWith('ci_')) {
            const decoded = yield* Schema.decodeUnknownEffect(
              Schema.Struct({
                total_count: Schema.Int.check(Schema.isGreaterThanOrEqualTo(0)),
                check_runs: Schema.Array(Schema.Unknown),
              }),
            )(data);
            checks.push(...decoded.check_runs);
            if (row.event === 'ci_failure' && (yield* Effect.try(() => matches(data)))) break;
            if (more) continue;
            if (!(yield* Effect.try(() => matches({ ...decoded, check_runs: checks })))) return;
            break;
          }
          if (yield* Effect.try(() => matches(data))) break;
          if (row.event !== 'reply' || !more) return;
        }
      }
      yield* q.fireTask(row, yield* Clock.currentTimeMillis);
    }).pipe(Effect.catch(() => Effect.logWarning('Task condition unavailable')));
  }
});
export const scheduler = Effect.forever(
  scheduleTick.pipe(
    Effect.catch(() => Effect.logWarning('Task scheduler unavailable')),
    Effect.andThen(Effect.sleep('10 seconds')),
  ),
);

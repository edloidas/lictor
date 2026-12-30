import { chmodSync, mkdirSync, statfsSync, unlinkSync } from 'node:fs';
import { dirname } from 'node:path';
import type { Socket } from 'bun';
import { Clock, Data, Effect, Schema } from 'effect';
import { LictorConfig } from '../config.ts';
import { GitHubClient } from '../github/client.ts';
import { CredentialHealth } from '../github/credential-health.ts';
import { grantedTools, mintGrant } from '../github/grant.ts';
import { Policy } from '../policy.ts';
import { HistoryFilter } from '../queue/history.ts';
import { type ArtifactRecord, type DeliveryFilter, WorkQueue } from '../queue/work-queue.ts';
import { operate } from './operator-actions.ts';

/** The reply is JSON: retained bytes go out as text where they decode, base64 where not. */
const showArtifact = (artifact: ArtifactRecord) => {
  if (artifact.state === 'rejected') return artifact;
  const { content, ...rest } = artifact;
  try {
    return {
      ...rest,
      bytes: content.byteLength,
      text: new TextDecoder('utf-8', { fatal: true, ignoreBOM: true }).decode(content),
    };
  } catch {
    return { ...rest, bytes: content.byteLength, base64: Buffer.from(content).toString('base64') };
  }
};

export class ControlError extends Data.TaggedError('ControlError')<{
  readonly code: string;
  readonly message: string;
  readonly cause?: unknown;
}> {}

export type ControlRequest = {
  readonly command: string;
  readonly args?: readonly string[];
};

/**
 * Where the answer was written, which is all the resumed agent is given —
 * bounded and `https` only, because it is published into the job payload and
 * read back as a link.
 */
const answerLocation = (value: string | undefined): Effect.Effect<string, ControlError> =>
  value?.startsWith('https://') && value.length <= 2048
    ? Effect.succeed(value)
    : Effect.fail(
        new ControlError({
          code: 'CONTROL_ANSWER_URL_INVALID',
          message: 'An https URL to the answer is required',
        }),
      );

/** Newest audit rows `job.show` returns; one tool call writes two. */
const JOB_AUDIT_LIMIT = 200;

/** `owner/repo` or `owner/repo#N`, the handle a thread on GitHub shows. */
const deliveryFilter = (
  value: string | undefined,
): Effect.Effect<DeliveryFilter | undefined, ControlError> => {
  if (value === undefined) return Effect.succeed(undefined);
  const match = /^([\w.-]+\/[\w.-]+)(?:#(\d+))?$/.exec(value);
  if (match?.[1] === undefined)
    return Effect.fail(
      new ControlError({
        code: 'CONTROL_DELIVERY_FILTER_INVALID',
        message: 'Filter by owner/repo or owner/repo#number',
      }),
    );
  return Effect.succeed({
    repository: match[1],
    ...(match[2] === undefined ? {} : { subjectNumber: Number(match[2]) }),
  });
};

const positiveId = (value: string | undefined): Effect.Effect<number, ControlError> => {
  const id = Number(value);
  return Number.isInteger(id) && id > 0
    ? Effect.succeed(id)
    : Effect.fail(
        new ControlError({
          code: 'CONTROL_JOB_ID_INVALID',
          message: 'A positive job id is required',
        }),
      );
};

export class ControlPlane extends Effect.Service<ControlPlane>()('ControlPlane', {
  effect: Effect.gen(function* () {
    const config = yield* LictorConfig;
    const policy = yield* Policy;
    const queue = yield* WorkQueue;
    const health = yield* CredentialHealth;
    const client = yield* Effect.serviceOption(GitHubClient);

    const mutate = (action: 'approve' | 'cancel' | 'retry', id: number) =>
      Effect.gen(function* () {
        const before = yield* queue.job(id);
        if (before === undefined)
          return yield* new ControlError({
            code: 'CONTROL_JOB_NOT_FOUND',
            message: `Job ${id} was not found`,
          });
        // The approval is the authorization decision, so the scope is minted
        // against policy as it stands now and recorded with it. Minting at the
        // first claim instead would record whatever policy a restart in between
        // loaded, labelled as the scope the operator released.
        //
        // Gated on the same state `mutateJob` approves from, not on the verb: an
        // `approve` the row will no-op is inert and audited as `no_change`, and
        // refusing it below would make it an error instead.
        const now = yield* Clock.currentTimeMillis;
        const authorized =
          action === 'approve' &&
          before.work.approvalRequired === true &&
          before.status === 'pending'
            ? mintGrant(
                policy.forRepository(before.work.repository),
                { ...before.work, approvalRequired: false },
                now,
              )
            : undefined;
        // ! An empty ceiling is never overwritten once written, so recording one
        // ! here would leave the row unrunnable and unreleasable by any policy
        // ! correction. Refuse the approval instead; the operator still holds it.
        if (
          authorized !== undefined &&
          grantedTools(authorized.capabilities, before.work.continuation === true).length === 0
        )
          return yield* new ControlError({
            code: 'CONTROL_APPROVAL_WITHOUT_CAPABILITY',
            message: `Repository policy leaves job ${id} no capability to act with`,
          });
        const changed = yield* {
          approve: () => queue.approve(id, authorized),
          // Retry re-parks a job still awaiting approval, so it needs the window
          // to date the new hold from.
          retry: () => queue.retry(id, policy.approvalExpiryMs),
          cancel: () => queue.cancel(id),
        }[action]();
        yield* queue.recordAudit({
          jobId: id,
          repository: before.work.repository,
          capability: `control.${action}`,
          input: '{}',
          outcome: changed ? 'ok' : 'no_change',
        });
        return { changed, jobId: id };
      });

    const visible = (repository: string, number: number) => {
      if (typeof repository !== 'string' || !Number.isSafeInteger(number)) return false;
      const rule = policy.forRepository(repository);
      return (
        rule.accepted &&
        rule.capabilities.read === true &&
        (config.sandboxSubjects?.includes(`${repository.toLowerCase()}#${number}`) ?? true)
      );
    };
    const execute = (
      request: ControlRequest,
    ): Effect.Effect<unknown, ControlError | import('../queue/work-queue.ts').QueueError> =>
      Effect.gen(function* () {
        const args = request.args ?? [];
        switch (request.command) {
          case 'operator.submit':
          case 'operator.resume':
          case 'operator.cancel':
          case 'operator.reply':
          case 'operator.notify':
          case 'operator.react':
            return yield* operate(
              request.command,
              args[0] ?? '',
              queue,
              policy,
              config.expectedLogin,
              visible,
              client._tag === 'Some' && !(yield* health.isRejected) ? client.value : undefined,
            ).pipe(
              Effect.mapError(
                (error) =>
                  new ControlError({
                    code: typeof error === 'string' ? error : 'OPERATOR_FAILED',
                    message: 'Operator action failed',
                  }),
              ),
            );
          case 'operator.status':
          case 'status': {
            const diagnostics = yield* queue.diagnostics;
            const diskAvailableBytes = yield* Effect.try({
              try: () =>
                Number(statfsSync(dirname(config.databasePath)).bavail) *
                Number(statfsSync(dirname(config.databasePath)).bsize),
              catch: (cause) =>
                new ControlError({
                  code: 'CONTROL_DISK_FAILED',
                  message: 'Could not inspect state disk',
                  cause,
                }),
            });
            return {
              ...diagnostics,
              executor: config.executor,
              diskAvailableBytes,
              credentialRejected: yield* health.isRejected,
            };
          }
          case 'operator.task':
          case 'operator.tasks': {
            const f = yield* Schema.decodeUnknown(
              Schema.parseJson(
                Schema.Struct({
                  id: Schema.optional(Schema.Number.pipe(Schema.int(), Schema.positive())),
                  after: Schema.optional(Schema.Number.pipe(Schema.int(), Schema.nonNegative())),
                  limit: Schema.optional(Schema.Number.pipe(Schema.int(), Schema.between(1, 10))),
                }),
              ),
            )(args[0], { onExcessProperty: 'error' }).pipe(
              Effect.mapError(
                () => new ControlError({ code: 'INVALID_PAGE', message: 'Invalid page' }),
              ),
            );
            if ((request.command === 'operator.task') !== (f.id !== undefined))
              return yield* new ControlError({ code: 'INVALID_TASK', message: 'Invalid task' });
            const page = yield* queue.taskPage(f.after ?? 0, f.limit ?? 10, f.id);
            const items = page.items.filter((i) => visible(i.repository, i.number));
            return { ...page, items, recent: items.length ? page.recent : undefined };
          }
          case 'operator.inbox':
          case 'operator.search':
          case 'operator.thread':
          case 'operator.activity':
          case 'history.search': {
            const filter = yield* Schema.decodeUnknown(Schema.parseJson(HistoryFilter))(
              args[0] ?? '{}',
              { onExcessProperty: 'error' },
            ).pipe(
              Effect.mapError(
                () =>
                  new ControlError({
                    code: 'CONTROL_HISTORY_INVALID',
                    message: 'Invalid history filter',
                  }),
              ),
            );
            if (request.command === 'history.search') return yield* queue.history(filter);
            if (
              (request.command === 'operator.thread' && (!filter.repository || !filter.number)) ||
              (request.command === 'operator.search' && !filter.query)
            )
              return yield* new ControlError({ code: 'INVALID_FILTER', message: 'Missing filter' });
            const { items, nextCursor } = yield* queue.history({
              ...filter,
              limit: Math.min(filter.limit ?? 10, 10),
            });
            return {
              nextCursor,
              items: items
                .filter((i) => visible(i.repository, i.number))
                .filter(
                  (i) =>
                    request.command !== 'operator.inbox' ||
                    i.sender.toLowerCase() !== config.expectedLogin,
                )
                .map(
                  ({
                    id,
                    repository,
                    number,
                    sender,
                    editor,
                    observedAt,
                    jobId,
                    text,
                    clipped,
                  }) => ({
                    id,
                    repository,
                    number,
                    sender,
                    editor,
                    observedAt,
                    jobId,
                    clipped: clipped || text.length > 4096,
                    text: text
                      .replace(
                        /(?:github_pat_|gh[pousr]_|sk-)[\w-]+|["']?(?:authorization|token|password|secret)["']?\s*[:=]\s*(?:(?:bearer|basic)\s+)?(?:"(?:\\.|[^"\\])*"|'[^']*'|\S+)/gi,
                        '[redacted]',
                      )
                      .slice(0, 4096),
                  }),
                ),
            };
          }
          case 'job.list':
            return yield* queue.listJobs(Number(args[0] ?? 100));
          case 'job.show': {
            const jobId = yield* positiveId(args[0]);
            // The outbox is where an outcome's `note` and a `blocked` delivery's
            // reason live. Nothing is published to the thread, so this is the
            // only place either can be read.
            //
            // ! `inspectJob`, never `queue.job`, and nothing here swallows a
            // ! failure. `queue.job` fails on a payload the schema no longer
            // ! accepts, and answering that with `undefined` reads exactly like
            // ! an id never issued; a swallowed database error reads the same.
            const attempts = yield* queue.attemptsFor(jobId);
            const audit = yield* queue.auditFor(jobId, JOB_AUDIT_LIMIT);
            const outbox = yield* queue.outboxFor(jobId);
            const operations = yield* queue.operationsFor(jobId);
            const artifacts = (yield* queue.artifactsFor(jobId)).map(showArtifact);
            const evidence = {
              attempts,
              audit: audit.entries,
              ...(audit.total > audit.entries.length ? { auditTotal: audit.total } : {}),
              outbox,
              operations,
              artifacts,
            };
            const found = yield* queue.inspectJob(jobId);
            if (found !== undefined) return { ...found, ...evidence };
            // The outbox outlives a pruned job, having no foreign key to it.
            return outbox.length === 0 &&
              operations.length === 0 &&
              artifacts.length === 0 &&
              audit.total === 0
              ? undefined
              : { id: jobId, pruned: true, ...evidence };
          }
          case 'delivery.list': {
            // Either order, either omitted: a limit is the only all-digit argument.
            const limit = args.find((arg) => /^\d+$/.test(arg));
            const filter = yield* deliveryFilter(args.find((arg) => arg !== limit));
            return yield* queue.listDeliveries(Number(limit ?? 100), filter);
          }
          case 'delivery.show': {
            const id = args[0];
            if (id === undefined || id === '')
              return yield* new ControlError({
                code: 'CONTROL_DELIVERY_ID_REQUIRED',
                message: 'A delivery id is required',
              });
            return yield* queue.inspectDelivery(id);
          }
          case 'job.approve':
            return yield* mutate('approve', yield* positiveId(args[0]));
          case 'job.retry':
            return yield* mutate('retry', yield* positiveId(args[0]));
          case 'job.cancel':
            return yield* mutate('cancel', yield* positiveId(args[0]));
          case 'job.answer': {
            const jobId = yield* positiveId(args[0]);
            const answerUrl = yield* answerLocation(args[1]);
            const parked = yield* queue.job(jobId);
            if (parked === undefined)
              return yield* new ControlError({
                code: 'CONTROL_JOB_NOT_FOUND',
                message: `Job ${jobId} was not found`,
              });
            if (parked.questionId === undefined)
              return yield* new ControlError({
                code: 'CONTROL_JOB_NOT_WAITING',
                message: `Job ${jobId} is not waiting on an answer`,
              });
            // The recorded answerers bind GitHub replies, not this socket. An
            // operator holding it already has `approve` and `cancel` on the same
            // row, so a list of logins here would lock them out of their own
            // lever without withholding anything they cannot already do.
            const changed = yield* queue.answerQuestion({
              jobId,
              questionId: parked.questionId,
              answerUrl,
            });
            yield* queue.recordAudit({
              jobId,
              repository: parked.work.repository,
              capability: 'control.answer',
              input: JSON.stringify({ answerUrl }),
              outcome: changed ? 'ok' : 'no_change',
            });
            return { changed, jobId };
          }
          case 'repository.list': {
            const jobs = yield* queue.listJobs(1000);
            const repositories = jobs.map((job) =>
              'work' in job ? job.work.repository : job.repository,
            );
            return [
              ...new Set(repositories.filter((repository) => repository !== undefined)),
            ].sort();
          }
          case 'repository.inspect': {
            const repository = args[0]?.toLowerCase();
            if (repository === undefined)
              return yield* new ControlError({
                code: 'CONTROL_REPOSITORY_REQUIRED',
                message: 'A repository is required',
              });
            return policy.forRepository(repository);
          }
          case 'policy.check': {
            const repository = args[0];
            if (repository === undefined)
              return yield* new ControlError({
                code: 'CONTROL_REPOSITORY_REQUIRED',
                message: 'A repository is required',
              });
            return policy.forRepository(repository);
          }
          case 'prune': {
            const now = yield* Clock.currentTimeMillis;
            return yield* queue.maintenance(
              now - policy.completedRetentionDays * 86_400_000,
              now - policy.failedRetentionDays * 86_400_000,
              now,
              policy.approvalExpiryMs,
              now - (policy.historyDays ?? 30) * 86_400_000,
            );
          }
          case 'backup': {
            const destination = args[0];
            if (destination === undefined) {
              return yield* new ControlError({
                code: 'CONTROL_BACKUP_PATH_REQUIRED',
                message: 'A backup destination is required',
              });
            }
            return yield* queue.backup(destination);
          }
          default:
            return yield* new ControlError({
              code: 'CONTROL_COMMAND_UNKNOWN',
              message: `Unknown command: ${request.command}`,
            });
        }
      });
    return { execute };
  }),
  dependencies: [LictorConfig.Default, Policy.Default, WorkQueue.Default, CredentialHealth.Default],
}) {}

type ControlSession = { buffer: string; pending?: Uint8Array | undefined };

/**
 * `socket.write` drops what the kernel buffer does not take, so a large reply
 * resumes on `drain`, and the socket ends only once all of it is sent.
 */
const flushReply = (socket: Socket<ControlSession>) => {
  const pending = socket.data.pending;
  if (pending === undefined) return;
  const written = socket.write(pending);
  if (written >= 0 && written < pending.byteLength) {
    socket.data.pending = pending.subarray(written);
    return;
  }
  socket.data.pending = undefined;
  socket.end();
};

export class ControlServer extends Effect.Service<ControlServer>()('ControlServer', {
  scoped: Effect.gen(function* () {
    const config = yield* LictorConfig;
    const control = yield* ControlPlane;
    yield* Effect.try({
      try: () => {
        mkdirSync(dirname(config.controlSocketPath), { recursive: true, mode: 0o700 });
        try {
          unlinkSync(config.controlSocketPath);
        } catch (cause) {
          if ((cause as NodeJS.ErrnoException).code !== 'ENOENT') throw cause;
        }
      },
      catch: (cause) =>
        new ControlError({
          code: 'CONTROL_SOCKET_PREPARE_FAILED',
          message: 'Could not prepare control socket',
          cause,
        }),
    });
    const server = yield* Effect.acquireRelease(
      Effect.try({
        try: () =>
          Bun.listen<ControlSession>({
            unix: config.controlSocketPath,
            socket: {
              open(socket) {
                socket.data = { buffer: '' };
              },
              drain: flushReply,
              data(socket, chunk) {
                socket.data.buffer += Buffer.from(chunk).toString('utf8');
                if (Buffer.byteLength(socket.data.buffer) > 256 * 1024) {
                  socket.end();
                  return;
                }
                const newline = socket.data.buffer.indexOf('\n');
                if (newline < 0) return;
                const source = socket.data.buffer.slice(0, newline);
                Effect.runFork(
                  Effect.try({
                    try: () => JSON.parse(source) as ControlRequest,
                    catch: (cause) =>
                      new ControlError({
                        code: 'CONTROL_REQUEST_INVALID',
                        message: 'Invalid control request',
                        cause,
                      }),
                  }).pipe(
                    Effect.flatMap(control.execute),
                    Effect.match({
                      onFailure: (error) => ({
                        ok: false,
                        error: {
                          code: error._tag === 'ControlError' ? error.code : 'CONTROL_QUEUE_FAILED',
                          message:
                            error._tag === 'ControlError'
                              ? error.message
                              : 'Queue operation failed',
                        },
                      }),
                      onSuccess: (result) => ({ ok: true, result }),
                    }),
                    Effect.tap((response) =>
                      Effect.sync(() => {
                        socket.data.pending = Buffer.from(`${JSON.stringify(response)}\n`);
                        flushReply(socket);
                      }),
                    ),
                  ),
                );
              },
            },
          }),
        catch: (cause) =>
          new ControlError({
            code: 'CONTROL_SOCKET_LISTEN_FAILED',
            message: 'Could not listen on control socket',
            cause,
          }),
      }),
      (listener) => Effect.sync(() => listener.stop(true)),
    );
    yield* Effect.sync(() => chmodSync(config.controlSocketPath, 0o600));
    return { path: config.controlSocketPath, server };
  }),
  dependencies: [LictorConfig.Default, ControlPlane.Default],
}) {}

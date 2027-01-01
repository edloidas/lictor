import { Database } from 'bun:sqlite';
import { describe, expect, it } from 'bun:test';
import { existsSync, mkdirSync, readdirSync, rmSync, writeFileSync } from 'node:fs';
import { dirname, join } from 'node:path';
import { Effect, Layer, Redacted, type Scope } from 'effect';
import { HttpClient, HttpClientRequest, HttpClientResponse } from 'effect/http';
import { LictorConfig } from '../src/config.ts';
import { AgentListener } from '../src/control/agent-listener.ts';
import { ControlPlane } from '../src/control/control-plane.ts';
import { AgentExecutor } from '../src/executor/agent-executor.ts';
import { ProcessRunner } from '../src/executor/process-runner.ts';
import { CapabilityBroker } from '../src/github/capability-broker.ts';
import { GitHubClient } from '../src/github/client.ts';
import { GitHubCredential, type GitHubCredentialError } from '../src/github/credential.ts';
import { CredentialHealth } from '../src/github/credential-health.ts';
import { mintGrant } from '../src/github/grant.ts';
import { GitHubIdentity } from '../src/github/identity.ts';
import { Policy, parsePolicy } from '../src/policy.ts';
import { WorkQueue } from '../src/queue/work-queue.ts';
import { scheduleTick } from '../src/scheduler.ts';
import type { WorkItem } from '../src/work-item.ts';
import { Worker } from '../src/worker.ts';
import { DiskStat, RepositoryWorkspace } from '../src/workspace/repository-workspace.ts';
import { socketDirectory } from './socket-directory.ts';

const work: WorkItem = {
  deliveryId: 'delivery-124',
  interactionId: 'interaction-124',
  repository: 'edloidas/lictor',
  sender: 'edloidas',
  targets: ['adiutriel'],
  reasons: ['assigned'],
  subject: {
    kind: 'issue',
    number: 13,
    title: 'Capability transport',
    url: 'https://github.com/edloidas/lictor/issues/13',
  },
};

const issueBody = { number: 13, title: 'Capability transport', state: 'open' };
const comment = {
  id: 33,
  body: 'answer',
  html_url: 'https://github.com/other/repo/issues/13#issuecomment-33',
  created_at: '2026-08-21T10:00:00Z',
};

const config = (stateDir: string) =>
  LictorConfig.of({
    githubToken: Redacted.make('test-token'),
    expectedLogin: 'adiutriel',
    trustedSenders: [],
    autoAcceptInviters: [],
    databasePath: join(stateDir, 'lictor.sqlite'),
    stateDir,
    policyPath: 'unused',
    controlSocketPath: join(stateDir, 'lictor.sock'),
    deliveryMaxBytes: 1024,
    executor: 'codex',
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

const send = (path: string, line: string) =>
  Effect.callback<string, Error>((resume) => {
    let output = '';
    Bun.connect({
      unix: path,
      socket: {
        open(socket) {
          socket.write(`${line}\n`);
        },
        data(_socket, data) {
          output += Buffer.from(data).toString('utf8');
        },
        close() {
          resume(Effect.succeed(output));
        },
        error(_socket, error) {
          resume(Effect.fail(error));
        },
      },
    }).catch((error) => resume(Effect.fail(error)));
  });

const toolsCall = {
  jsonrpc: '2.0',
  id: 7,
  method: 'tools/call',
  params: { name: 'get_issue', arguments: { number: 13 } },
};

const envelope = JSON.stringify({ mcp: toolsCall });

/** Real broker, listener and queue against a stub GitHub client. */
const session = <A, E>(
  body: (context: {
    readonly stateDir: string;
    readonly requests: readonly string[];
  }) => Effect.Effect<
    A,
    E,
    AgentListener | WorkQueue | Scope.Scope | Policy | GitHubClient | CredentialHealth
  >,
  autonomy = false,
  persistentDir?: string,
) => {
  const stateDir = persistentDir ?? socketDirectory();
  const requests: string[] = [];
  const ConfigLive = Layer.succeed(
    LictorConfig,
    LictorConfig.of({ ...config(stateDir), autonomousTokens: autonomy ? 100000 : 0 }),
  );
  const client = HttpClient.make((request) => {
    requests.push(request.url);
    if (request.method === 'POST' && request.url.endsWith('/issues/13/comments'))
      return Effect.succeed(
        HttpClientResponse.fromWeb(request, Response.json(comment, { status: 201 })),
      );
    if (persistentDir) {
      const last = request.url.includes('&page=2');
      const checks = request.url.includes('check-runs');
      const payload = checks
        ? {
            total_count: 101,
            check_runs: Array.from({ length: last ? 1 : 100 }, () => ({
              conclusion: last ? 'failure' : 'success',
            })),
          }
        : Array.from({ length: last ? 1 : 100 }, () => ({
            created_at: '2099-01-01T00:00:00Z',
            user: { login: last ? 'edloidas' : 'other' },
          }));
      return Effect.succeed(
        HttpClientResponse.fromWeb(
          request,
          Response.json(payload, {
            headers: last ? {} : { link: '<https://api.github.test/ignored>; rel="next"' },
          }),
        ),
      );
    }
    return Effect.succeed(
      HttpClientResponse.fromWeb(
        request,
        new Response(
          JSON.stringify(
            autonomy ? { ...issueBody, updated_at: '2099-01-01T00:00:00Z' } : issueBody,
          ),
          {
            status: 200,
            headers: { 'content-type': 'application/json' },
          },
        ),
      ),
    );
  });
  const GitHubLive = Layer.succeed(
    GitHubClient,
    GitHubClient.of({
      reconcileReaction: () => Effect.void,
      authenticated: Effect.succeed(
        client.pipe(
          HttpClient.mapRequestEffect(
            (request): Effect.Effect<HttpClientRequest.HttpClientRequest, GitHubCredentialError> =>
              Effect.succeed(HttpClientRequest.prependUrl(request, 'https://api.github.test')),
          ),
        ),
      ),
      addReaction: () => Effect.succeed(undefined),
    }),
  );
  const IdentityLive = Layer.succeed(
    GitHubIdentity,
    GitHubIdentity.of({
      verified: Effect.succeed({ login: 'adiutriel', tokenExpiresAt: undefined }),
    }),
  );
  const PolicyLive = Layer.effect(
    Policy,
    parsePolicy(
      '[defaults.capabilities]\nread = true\n[repositories]\nallow = ["edloidas/lictor"]',
      ['edloidas'],
    ).pipe(Effect.map(Policy.of)),
  );
  const QueueLive = WorkQueue.layer.pipe(Layer.provide(ConfigLive));
  const BrokerLive = CapabilityBroker.layer.pipe(
    Layer.provide(
      Layer.mergeAll(GitHubLive, IdentityLive, PolicyLive, QueueLive, CredentialHealth.layer),
    ),
  );
  const ListenerLive = AgentListener.layer.pipe(Layer.provide(Layer.merge(ConfigLive, BrokerLive)));
  return Effect.runPromise(
    Effect.scoped(
      body({ stateDir, requests }).pipe(
        Effect.provide(
          Layer.mergeAll(ListenerLive, QueueLive, PolicyLive, GitHubLive, CredentialHealth.layer),
        ),
      ),
    ),
  ).finally(() => {
    if (!persistentDir) rmSync(stateDir, { recursive: true, force: true });
  });
};

it.each(['temporary', 'worktree'] as const)(
  'runs an approved conversation without Git in %s mode',
  async (workspace) => {
    await session(({ stateDir, requests }) => {
      const runner = ProcessRunner.of({
        run: ({ command, cwd, env, input }) =>
          Effect.gen(function* () {
            expect(command[0]).toBe('codex');
            expect(command).toContain('--skip-git-repo-check');
            expect(command).toContain('project_root_markers=[]');
            expect(input).toContain('No repository checkout');
            expect(input).toContain('path relative to ./checkout');
            expect(readdirSync(cwd).sort()).toEqual(['checkout', 'home']);
            expect(readdirSync(join(cwd, 'checkout'))).toEqual([]);
            expect(env?.HOME).toBe(join(cwd, 'home'));
            expect(readdirSync(join(cwd, 'home'))).toEqual([]);
            expect(env?.GIT_CEILING_DIRECTORIES).toBe(dirname(cwd));
            const args = command.find((arg) => arg.startsWith('mcp_servers.lictor.args='));
            const [, socket] = JSON.parse(args?.slice(args.indexOf('=') + 1) ?? '[]');
            const call = (name: string) =>
              send(
                socket,
                JSON.stringify({
                  mcp: {
                    ...toolsCall,
                    params: { name, arguments: { number: 13, body: 'answer' } },
                  },
                }),
              ).pipe(
                Effect.orDie,
                Effect.map((line) => JSON.parse(line).result),
              );
            expect(JSON.parse((yield* call('get_issue')).result.content[0].text)).toEqual(
              issueBody,
            );
            expect(JSON.parse((yield* call('create_comment')).result.content[0].text)).toEqual(
              comment,
            );
            expect((yield* call('create_issue')).error.message).toBe('CAPABILITY_DENIED');
            writeFileSync(join(cwd, 'checkout', 'report.txt'), 'answer');
            writeFileSync(
              command[command.indexOf('-o') + 1] ?? '',
              JSON.stringify({
                status: 'completed',
                summary: 'answered',
                artifacts: ['report.txt'],
              }),
            );
            return {
              exitCode: 0,
              stdout: '',
              stderr: '',
              stdoutTruncated: false,
              stderrTruncated: false,
            };
          }),
      });
      const services = Layer.mergeAll(
        AgentExecutor.layer,
        RepositoryWorkspace.layer,
        ControlPlane.layer,
      );
      return Effect.gen(function* () {
        const queue = yield* WorkQueue;
        const worker = yield* Worker;
        const { jobId } = yield* queue.enqueue({
          ...work,
          repository: 'other/repo',
          reasons: ['mentioned'],
          approvalRequired: true,
        });
        expect(yield* worker.runOnce).toBe(false);
        yield* (yield* ControlPlane).execute({ command: 'job.approve', args: [String(jobId)] });
        const dir = join(stateDir, 'sessions', `job-${jobId}`);
        mkdirSync(dir, { recursive: true });
        writeFileSync(join(dir, 'stale'), '');
        expect(yield* worker.runOnce).toBe(true);
        const job = yield* queue.job(jobId);
        expect(job?.status, job?.lastError).toBe('completed');
        expect(requests).toEqual([
          'https://api.github.test/repos/other/repo/issues/13',
          'https://api.github.test/repos/other/repo/issues/13/comments',
        ]);
        expect(yield* queue.artifactsFor(jobId)).toMatchObject([
          { path: 'report.txt', state: 'retained' },
        ]);
        expect(existsSync(dir)).toBe(false);
        expect(existsSync(`${dir}.failed-1/stale`)).toBe(true);
      }).pipe(
        Effect.provide(Worker.layer),
        Effect.provide(services),
        Effect.provideService(
          LictorConfig,
          LictorConfig.of({
            ...config(stateDir),
            ...(workspace === 'worktree' ? { workspace } : {}),
          }),
        ),
        Effect.provideService(ProcessRunner, runner),
        Effect.provideService(
          GitHubCredential,
          GitHubCredential.of({
            token: Effect.die('unexpected token'),
            gitAuthHeader: Effect.die('unexpected Git credential'),
          }),
        ),
        Effect.provideService(
          DiskStat,
          DiskStat.of({ statfs: () => ({ bavail: 900 * 1024, bsize: 1024 }) }),
        ),
      );
    });
  },
);

const running = Effect.gen(function* () {
  const queue = yield* WorkQueue;
  const listener = yield* AgentListener;
  const enqueued = yield* queue.enqueue(work);
  const claimed = yield* queue.claim;
  if (!claimed) return yield* Effect.die('Expected a claimed job');
  const { path } = yield* listener.open(enqueued.jobId, claimed.attempts, claimed.workerId);
  return { jobId: enqueued.jobId, path };
});

describe('capability.mcp over the agent transport', () => {
  it('answers a tools/call for a running job with a live lease', async () => {
    const result = await session(({ requests }) =>
      Effect.gen(function* () {
        const queue = yield* WorkQueue;
        const { jobId, path } = yield* running;
        const answer = JSON.parse(yield* send(path, envelope)) as {
          readonly ok: boolean;
          readonly result: { readonly result?: { readonly content: { readonly text: string }[] } };
        };
        return { answer, requests: [...requests], audit: yield* queue.auditLog(jobId) };
      }),
    );

    expect(result.answer.ok).toBe(true);
    expect(result.answer.result).toMatchObject({ jsonrpc: '2.0', id: 7 });
    expect(JSON.parse(result.answer.result.result?.content[0]?.text ?? 'null')).toEqual(issueBody);
    expect(result.requests).toEqual(['https://api.github.test/repos/edloidas/lictor/issues/13']);
    expect(result.audit.map((row) => [row.capability, row.outcome])).toEqual([
      ['get_issue', 'started'],
      ['get_issue', 'ok'],
    ]);
  });

  it('refuses a tools/call once the job is no longer running', async () => {
    const result = await session(({ requests }) =>
      Effect.gen(function* () {
        const queue = yield* WorkQueue;
        const { jobId, path } = yield* running;
        yield* queue.cancel(jobId);
        return { answer: JSON.parse(yield* send(path, envelope)), requests: [...requests] };
      }),
    );

    expect(result.answer).toMatchObject({
      ok: true,
      result: { id: 7, error: { code: -32000, message: 'CAPABILITY_JOB_INACTIVE' } },
    });
    expect(result.requests).toEqual([]);
  });

  it('refuses a tools/call once the lease has expired', async () => {
    const result = await session(({ stateDir, requests }) =>
      Effect.gen(function* () {
        const { jobId, path } = yield* running;
        // Backdated rather than waited out: the lease is a fixed minute, and the
        // listener dispatches on the default runtime, where a test clock cannot reach.
        yield* Effect.sync(() => {
          const side = new Database(join(stateDir, 'lictor.sqlite'));
          side
            .query("UPDATE jobs SET lease_expires_at = ? WHERE id = ? AND status = 'running'")
            .run(Date.now() - 1, jobId);
          side.close();
        });
        return { answer: JSON.parse(yield* send(path, envelope)), requests: [...requests] };
      }),
    );

    expect(result.answer).toMatchObject({
      ok: true,
      result: { id: 7, error: { code: -32000, message: 'CAPABILITY_LEASE_EXPIRED' } },
    });
    expect(result.requests).toEqual([]);
  });
});

const bridge = join(import.meta.dir, '../src/github/mcp-client.ts');

const throughBridge = (path: string, lines: readonly string[]) =>
  Effect.gen(function* () {
    const child = yield* Effect.acquireRelease(
      Effect.sync(() =>
        Bun.spawn(['bun', bridge, path], { stdin: 'pipe', stdout: 'pipe', stderr: 'pipe' }),
      ),
      (spawned) => Effect.sync(() => spawned.kill()),
    );
    yield* Effect.sync(() => {
      for (const line of lines) child.stdin.write(`${line}\n`);
      child.stdin.end();
    });
    const stdout = yield* Effect.promise(() => new Response(child.stdout).text());
    const stderr = yield* Effect.promise(() => new Response(child.stderr).text());
    const exitCode = yield* Effect.promise(() => child.exited);
    return { lines: stdout.split('\n').filter((line) => line !== ''), stderr, exitCode };
  });

const notification = JSON.stringify({ jsonrpc: '2.0', method: 'notifications/initialized' });
it('routes follow_up through agent stdio, lease, scheduler and scoped queue', async () => {
  await session(
    ({ requests }) =>
      Effect.gen(function* () {
        const q = yield* WorkQueue;
        const { jobId, path } = yield* running;
        const repo = (yield* Policy).forRepository(work.repository);
        yield* q.recordGrant(jobId, 1, q.ownerId, mintGrant(repo, work, Date.now()));
        const call = (extra: object) =>
          JSON.stringify({
            ...toolsCall,
            params: {
              name: 'follow_up',
              arguments: { key: 'watch', purpose: 'inspect change', event: 'change', ...extra },
            },
          });
        const invoke = (extra: object) =>
          throughBridge(path, [call(extra)]).pipe(
            Effect.map((r) => JSON.parse(r.lines[0] ?? 'null')),
          );
        expect((yield* invoke({ repository: 'other/repo' })).error.message).toBe(
          'FOLLOW_UP_DENIED',
        );
        expect((yield* invoke({})).result.content[0].text).toBe('{"id":2}');
        yield* scheduleTick;
        expect(requests).toHaveLength(0);
        yield* q.recordUsage(
          jobId,
          1,
          '{"type":"turn.completed","usage":{"input_tokens":10,"output_tokens":5}}',
        );
        yield* q.complete(jobId, 1, 'done');
        expect((yield* invoke({})).error.message).toBe('FOLLOW_UP_DENIED');
        expect(yield* q.claim).toBeUndefined();
        yield* scheduleTick;
        expect(requests[0]).toContain('/repos/edloidas/lictor/issues/13');
        expect((yield* q.claim)?.work.followUp?.parent).toBe(jobId);
      }),
    true,
  );
});

it('reopens the scheduler and matches second-page replies and CI once', async () => {
  const dir = socketDirectory();
  try {
    await session(
      () =>
        Effect.gen(function* () {
          const q = yield* WorkQueue;
          const { jobId } = yield* running;
          const grant = mintGrant((yield* Policy).forRepository(work.repository), work, Date.now());
          yield* q.recordGrant(jobId, 1, q.ownerId, grant);
          for (const event of ['reply', 'ci_failure'])
            yield* q.followUp(jobId, 1, q.ownerId, grant, {
              key: event,
              event,
              purpose: 'check result',
              deadline: Date.now() + 30000,
              ...(event === 'reply' ? {} : { sha: 'a'.repeat(40) }),
            });
          yield* q.recordUsage(
            jobId,
            1,
            '{"type":"turn.completed","usage":{"input_tokens":10,"output_tokens":5}}',
          );
          yield* q.complete(jobId, 1, 'done');
          expect(yield* q.dueTasks(Date.now())).toHaveLength(2);
          expect(yield* q.dueTasks(Date.now())).toHaveLength(0);
        }),
      true,
      dir,
    );
    await session(
      ({ requests }) =>
        Effect.gen(function* () {
          yield* scheduleTick;
          expect(requests.filter((url) => url.includes('&page=2'))).toHaveLength(2);
          expect(requests).toHaveLength(4);
        }),
      true,
      dir,
    );
    await session(
      ({ requests }) =>
        Effect.gen(function* () {
          yield* scheduleTick;
          expect(requests).toHaveLength(0);
          const q = yield* WorkQueue;
          expect(yield* q.backlog).toBe(2);
          expect((yield* q.claim)?.work.followUp?.parentResult).toBe('done');
        }),
      true,
      dir,
    );
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
});
describe('mcp-client bridge', () => {
  it('forwards a tools/call from agent stdio and writes the broker reply back', async () => {
    const result = await session(({ requests }) =>
      Effect.gen(function* () {
        const { path } = yield* running;
        const bridged = yield* throughBridge(path, [JSON.stringify(toolsCall)]);
        return { ...bridged, requests: [...requests] };
      }),
    );

    expect(result.exitCode).toBe(0);
    expect(result.stderr).toBe('');
    expect(result.lines).toHaveLength(1);
    const reply = JSON.parse(result.lines[0] ?? 'null') as {
      readonly jsonrpc: string;
      readonly id: number;
      readonly result: { readonly content: { readonly text: string }[] };
    };
    expect(reply).toMatchObject({ jsonrpc: '2.0', id: 7 });
    // Unwrapped to the payload: a bridge that answers with the envelope's shape
    // but drops what the broker returned satisfies every assertion above.
    expect(JSON.parse(reply.result.content[0]?.text ?? 'null')).toEqual(issueBody);
    expect(result.requests).toEqual(['https://api.github.test/repos/edloidas/lictor/issues/13']);
  });

  // Silence is the oracle: the listener answers everything it accepts, so a
  // forwarded notification would come back as a line rather than as nothing.
  it('drops a notification instead of forwarding it', async () => {
    const result = await session(({ requests }) =>
      Effect.gen(function* () {
        const { path } = yield* running;
        const bridged = yield* throughBridge(path, [notification]);
        return { ...bridged, requests: [...requests] };
      }),
    );

    expect(result.exitCode).toBe(0);
    expect(result.stderr).toBe('');
    expect(result.lines).toEqual([]);
    expect(result.requests).toEqual([]);
  });
});

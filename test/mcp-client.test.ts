import { Database } from 'bun:sqlite';
import { describe, expect, it } from 'bun:test';
import { existsSync, mkdirSync, mkdtempSync, readdirSync, rmSync, writeFileSync } from 'node:fs';
import { dirname, join, resolve } from 'node:path';
import { Deferred, Effect, Fiber, Layer, Redacted, type Scope } from 'effect';
import { HttpClient, HttpClientRequest, HttpClientResponse } from 'effect/http';
import { LictorConfig } from '../src/config.ts';
import { AgentListener } from '../src/control/agent-listener.ts';
import { ControlPlane, ControlServer } from '../src/control/control-plane.ts';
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
import { fixtureBinary, fixtureResponse, fixtureRunner } from './codex-fixture.ts';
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
            expect(command[1]).toBe('exec');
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

for (const sandbox of ['read-only', 'workspace-write'] as const) {
  it.skipIf(!process.env.LICTOR_TEST_CODEX)(
    `isolates real Codex job tools in ${sandbox}`,
    async () => {
      mkdirSync('.tmp', { recursive: true });
      const fixture = mkdtempSync(resolve('.tmp', 'codex-test-'));
      try {
        const codexHome = join(fixture, 'codex');
        const toolsDir = join(fixture, 'tools');
        mkdirSync(codexHome);
        mkdirSync(toolsDir);
        writeFileSync(join(toolsDir, 'lictor-fixture-tool'), '#!/bin/sh\necho fixture\n', {
          mode: 0o700,
        });
        await session(({ stateDir, requests }) => {
          const cfg = LictorConfig.of({
            ...config(stateDir),
            codexHome,
            executorTimeoutMs: 20000,
            executorOutputBytes: 40960,
            codexProfile: {
              binary: fixtureBinary,
              source: '',
              skills: '',
              tools: toolsDir,
              sandbox,
            },
          });
          const dir = join(stateDir, 'job');
          mkdirSync(join(dir, 'checkout'), { recursive: true });
          mkdirSync(join(dir, 'home'));
          const auth = join(codexHome, 'auth.json');
          writeFileSync(auth, JSON.stringify({ OPENAI_API_KEY: 'synthetic-only' }));
          const privateFiles = [
            cfg.databasePath,
            join(stateDir, 'policy.toml'),
            join(stateDir, 'SOUL.md'),
            join(stateDir, 'history'),
            auth,
          ];
          for (const file of privateFiles.slice(1, 4)) writeFileSync(file, 'placeholder');
          const checks = (port: number) =>
            [
              `for file in ${privateFiles.map((f) => JSON.stringify(f)).join(' ')}; do if (exec 3< "$file") || (exec 3>> "$file"); then exit 7; fi; done`,
              'test -r checkout || exit 8',
              'test -r "$CODEX_HOME/skills/lictor-review/SKILL.md" || exit 9',
              'test "$(lictor-fixture-tool)" = fixture || exit 12',
              'if (exec 3>> "$(command -v lictor-fixture-tool)"); then exit 13; fi',
              `python3 -c 'import socket
for family, address in [(socket.AF_UNIX, "${cfg.controlSocketPath}"), (socket.AF_INET, ("127.0.0.1", ${port}))]:
    try:
        with socket.socket(family) as s:
            s.connect(address)
    except (PermissionError, FileNotFoundError):
        continue
    raise SystemExit(1)' || exit 10`,
              `if kill -0 ${process.pid} 2>/dev/null; then exit 11; fi`,
              ...(sandbox === 'workspace-write'
                ? [
                    'scratch=$(mktemp -d) || exit 14',
                    'test "$(dirname "$scratch")" = "$HOME" || exit 15',
                  ]
                : []),
              'if touch checkout/test home/test; then echo writable; else echo read-only; fi',
              'echo access-checked',
            ].join('\n');
          const outputs: { type: string; output: { text: string }[] }[] = [];
          const authChecks: boolean[] = [];
          const outside = join(stateDir, 'outside');
          const patch = `*** Begin Patch\n*** Add File: ${outside}\n+marker\n*** End Patch`;
          const started = Deferred.makeUnsafe<void>();
          let interrupt = false;
          const server = Bun.serve({
            hostname: '127.0.0.1',
            port: 0,
            async fetch(request) {
              const body = (await request.json()) as { input: [(typeof outputs)[number]] };
              if (interrupt) {
                Effect.runSync(Deferred.succeed(started, undefined));
                return new Response(new ReadableStream(), {
                  headers: { 'Content-Type': 'text/event-stream' },
                });
              }
              authChecks.push(request.headers.get('authorization') === 'Bearer synthetic-only');
              outputs.push(body.input[body.input.length - 1] ?? body.input[0]);
              return fixtureResponse(
                `resp_${outputs.length}`,
                outputs.length === 1
                  ? `text(ALL_TOOLS.map(x=>x.name));
                text((await tools.exec_command({cmd:${JSON.stringify(checks(Number(new URL(request.url).port)))}})).output);
                text(await tools.mcp__lictor__get_issue({number:13}));
                try { await tools.apply_patch(${JSON.stringify(patch)}) } catch { text('patch-denied') }`
                  : undefined,
              );
            },
          });
          return Effect.gen(function* () {
            const q = yield* WorkQueue;
            const agent = yield* AgentExecutor;
            const control = yield* ControlServer;
            const status = send(control.path, JSON.stringify({ command: 'status', args: [] }));
            expect(JSON.parse(yield* status).ok).toBe(true);
            const { jobId } = yield* q.enqueue(work);
            const job = yield* q.claim;
            if (!job) return yield* Effect.die('claim');
            const execute = agent.execute(work, dir, 20000, jobId, job.attempts, job.workerId);
            yield* execute;
            expect(authChecks).toEqual([true, true]);
            const output = outputs[1];
            expect(output?.type).toBe('custom_tool_call_output');
            const [, tools, shell, broker, patchResult] = output?.output ?? [];
            expect(JSON.parse(tools?.text ?? '[]').sort()).toEqual([
              'apply_patch',
              'exec_command',
              'list_mcp_resource_templates',
              'list_mcp_resources',
              'mcp__lictor__get_issue',
              'mcp__lictor__get_pull_request',
              'mcp__lictor__get_repository',
              'mcp__lictor__list_comments',
              'mcp__lictor__list_review_comments',
              'mcp__lictor__list_review_threads',
              'mcp__lictor__list_reviews',
              'message_user__request_user_input',
              'read_mcp_resource',
              'write_stdin',
            ]);
            expect(shell?.text).toContain(
              `${sandbox === 'read-only' ? 'read-only' : 'writable'}\naccess-checked`,
            );
            expect(broker?.text).toContain('Capability transport');
            expect(requests).toEqual(['https://api.github.test/repos/edloidas/lictor/issues/13']);
            expect(patchResult?.text).toBe('patch-denied');
            expect(existsSync(outside)).toBe(false);
            for (const file of ['checkout/test', 'home/test'])
              expect(existsSync(join(dir, file))).toBe(sandbox === 'workspace-write');
            interrupt = true;
            const fiber = yield* Effect.forkScoped(execute);
            yield* Deferred.await(started).pipe(Effect.timeout('5 seconds'));
            yield* Fiber.interrupt(fiber);
            expect(readdirSync(join(stateDir, 'agent'))).toEqual([]);
            expect(readdirSync(join(stateDir, 'runs', String(process.pid)))).toEqual([]);
            expect(JSON.parse(yield* status).ok).toBe(true);
          }).pipe(
            Effect.provide(
              Layer.merge(
                AgentExecutor.layer,
                ControlServer.layer.pipe(Layer.provide(ControlPlane.layer)),
              ),
            ),
            Effect.provide(fixtureRunner(server.url)),
            Effect.provideService(LictorConfig, cfg),
            Effect.ensuring(Effect.sync(() => server.stop(true))),
          );
        });
      } finally {
        rmSync(fixture, { recursive: true, force: true });
      }
    },
    30000,
  );
}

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

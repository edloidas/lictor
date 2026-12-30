import { existsSync } from 'node:fs';
import { homedir } from 'node:os';
import { dirname, isAbsolute, join, resolve } from 'node:path';
import { Config, ConfigProvider, Context, Effect, Layer } from 'effect';

const validate = <A>({
  message,
  validation,
}: {
  message: string;
  validation: (value: A) => boolean;
}) =>
  Config.flatMap((value: A) =>
    validation(value)
      ? Config.succeed(value)
      : Config.fail(new ConfigProvider.SourceError({ message })),
  );

const loginList = (name: string) =>
  Config.String(name).pipe(
    Config.withDefault(''),
    Config.map((value) => [
      ...new Set(
        value
          .split(',')
          .map((login) => login.trim().toLowerCase())
          .filter(Boolean),
      ),
    ]),
  );

/**
 * Where daemon state lives when nothing says otherwise.
 *
 * Outside any repository on purpose. Lictor serves many repositories, and one of
 * them may be lictor itself — a database inside the working directory would then
 * sit in a tree the agent is editing.
 */
const HOME = join(homedir(), '.lictor');

/**
 * Path config with a home-relative default.
 *
 * A leading `~/` expands, because `.env.example` prints home paths and an
 * operator who copies one writes exactly that — unexpanded it silently opens a
 * second, empty database. Leading `~/` only: no path is rewritten beyond what
 * the operator typed.
 */
/** Where state used to live: relative to wherever the daemon happened to run. */
const LEGACY_HOME = '.lictor';

/**
 * Refuses to start beside state the daemon used to own.
 *
 * The default moved out of the working directory, and nothing migrates. Starting
 * anyway is the worst outcome available: a fresh empty database opens, the old
 * policy is not read, and queued work is neither processed nor reported missing —
 * so the daemon looks healthy while doing none of what it did yesterday. Failing
 * with both paths named turns that into a one-line fix.
 *
 * Only when the operator set nothing: an explicit path is a decision already
 * made, and a legacy directory beside it is then just a directory.
 */
export const legacyStateConflict = (
  config: { readonly databasePath: string },
  /** Injectable so the suite can assert this without depending on the real home. */
  home = HOME,
  legacy = LEGACY_HOME,
): string | undefined => {
  // ! The database alone decides: its relocation is the silent one — the queue
  // ! creates the file it cannot find, so the daemon comes up healthy holding
  // ! zero work. A relocated policy path fails loudly on its own.
  if (config.databasePath !== join(home, 'lictor.sqlite')) return undefined;
  // File test, not directory: the documented upgrade path (`mkdir -p ~/.lictor`)
  // leaves an empty legacy directory behind, and that strands nothing.
  if (existsSync(config.databasePath)) return undefined;
  if (!existsSync(join(legacy, 'lictor.sqlite'))) return undefined;
  // "mkdir -p" first — the guard fires when the target may not exist yet — and
  // "point ... at" rather than "set ...": `~/.lictor/lictor.sqlite` expands to
  // exactly the default, so telling them to set it would be no help at all.
  return `Found a daemon database at ${join(legacy, 'lictor.sqlite')} and none at ${config.databasePath}. Move it (mkdir -p ${home} && mv ${legacy}/* ${home}/) or point LICTOR_DATABASE_PATH, LICTOR_POLICY_PATH, and LICTOR_SOCKET_PATH at ${legacy} to keep using it.`;
};

const expandHome = (value: string): string => {
  if (value === '~') return homedir();
  if (value.startsWith('~/')) return join(homedir(), value.slice(2));
  return value;
};

const statePath = (name: string, fallback: string) =>
  Config.String(name).pipe(Config.withDefault(join(HOME, fallback)), Config.map(expandHome));

/**
 * Everything beside the database follows it, so relocating the database relocates
 * all state. Deliberately not its own setting: a second knob could disagree.
 */
export const stateDirOf = (databasePath: string): string => dirname(resolve(databasePath));

const positiveInteger = (name: string, fallback: number, maximum: number) =>
  Config.Int(name).pipe(
    Config.withDefault(fallback),
    validate({
      message: `${name} must be between 1 and ${maximum}`,
      validation: (value) => value >= 1 && value <= maximum,
    }),
  );

export const sandboxSubjects = Config.String('LICTOR_SANDBOX_SUBJECTS').pipe(
  Config.map((value) =>
    [
      ...new Set(
        value
          .toLowerCase()
          .split(',')
          .map((s) => s.trim()),
      ),
    ].sort(),
  ),
  validate({
    message: 'Expected comma-separated owner/repository#number entries',
    validation: (entries) =>
      entries.every(
        (entry) =>
          /^[a-z0-9][a-z0-9_-]*\/(?!\.{1,2}#)[a-z0-9_.-]+#[1-9]\d*$/.test(entry) &&
          Number.isSafeInteger(Number(entry.split('#')[1])),
      ),
  }),
  Config.option,
);

const profilePath = (name: string) =>
  Config.String(name).pipe(
    Config.withDefault(''),
    Config.map(expandHome),
    validate({
      message: 'Expected an absolute path',
      validation: (value) => !value || isAbsolute(value),
    }),
  );

/**
 * Environment-backed configuration. Bun loads `.env` automatically, so nothing
 * here needs a dotenv shim — see `.env.example` for the expected keys.
 *
 * The token is `Redacted`, which keeps it out of logs and error traces even when
 * a service is printed whole.
 */
const makeLictorConfig = Effect.gen(function* () {
  const databasePath = yield* statePath('LICTOR_DATABASE_PATH', 'lictor.sqlite');
  const workspace = yield* Config.Literals(['temporary', 'worktree'], 'LICTOR_WORKSPACE').pipe(
    Config.withDefault('temporary' as const),
  );
  const subjects = yield* sandboxSubjects;
  const binary = yield* profilePath('LICTOR_CODEX_BINARY');
  const source = yield* profilePath('LICTOR_CODEX_SOURCE');
  const skills = yield* Config.String('LICTOR_CODEX_SKILLS').pipe(Config.withDefault(''));
  const sandbox = yield* Config.Literals(
    ['workspace-write', 'read-only'],
    'LICTOR_CODEX_SANDBOX',
  ).pipe(Config.withDefault('workspace-write' as const));
  const tools = yield* profilePath('LICTOR_CODEX_TOOLS');
  return {
    ...(workspace === 'worktree' ? { workspace } : {}),
    ...(subjects._tag === 'Some' ? { sandboxSubjects: subjects.value } : {}),
    ...(tools || sandbox === 'read-only' || binary || source || skills
      ? { codexProfile: { binary, source, skills, sandbox, tools } }
      : {}),
    /**
     * Personal access token for the account the daemon acts as.
     *
     * ! Deliberately not `GITHUB_TOKEN`: that name is exported by `gh`, GitHub
     * ! Actions, and direnv, and `.env` cannot override an exported variable —
     * ! a stray export would silently run the daemon as whoever owns it.
     */
    githubToken: yield* Config.Redacted('LICTOR_GITHUB_TOKEN'),
    /**
     * Login the token is expected to belong to. Asserted against `GET /user`
     * at startup, so a swapped or revoked token fails loudly instead of
     * acting as the wrong account.
     */
    expectedLogin: yield* Config.String('LICTOR_GITHUB_LOGIN').pipe(
      Config.map((login) => login.trim().toLowerCase()),
      validate({
        message: 'LICTOR_GITHUB_LOGIN must not be empty',
        validation: (login) => login.length > 0,
      }),
    ),
    /** GitHub users whose activity may create work. Empty trusts nobody. */
    trustedSenders: yield* loginList('GITHUB_TRUSTED_SENDERS'),
    /**
     * GitHub users whose repository invitations are accepted automatically.
     * Empty accepts nothing; nobody is ever declined.
     */
    autoAcceptInviters: yield* loginList('LICTOR_AUTO_ACCEPT_INVITERS'),
    /** Local SQLite file used for durable work. `stateDir` follows it. */
    databasePath,
    stateDir: stateDirOf(databasePath),
    policyPath: yield* statePath('LICTOR_POLICY_PATH', 'policy.toml'),
    controlSocketPath: yield* statePath('LICTOR_SOCKET_PATH', 'lictor.sock'),
    /**
     * Two bounds, deliberately one number: the largest delivery body the
     * poller may store, and the largest request text a job records.
     *
     * ! Lowering this to bound the inbox also shortens what a job may be
     * ! accepted on. A request over it is never shortened and run anyway: the
     * ! job asks the thread to restate it, or is refused outright where no
     * ! attempt remains to ask with. Set it below a length people actually
     * ! write and ordinary work stops instead of proceeding.
     */
    deliveryMaxBytes: yield* positiveInteger(
      'LICTOR_DELIVERY_MAX_BYTES',
      1024 * 1024,
      10 * 1024 * 1024,
    ),
    executor: yield* Config.Literals(['codex', 'disabled'], 'LICTOR_EXECUTOR').pipe(
      Config.withDefault('codex' as const),
    ),
    ...({
      autonomousTokens: yield* Config.Int('LICTOR_ROOT_TOKENS').pipe(
        validate({
          message: 'LICTOR_ROOT_TOKENS must be zero or at least 50000',
          validation: (n) => Number.isSafeInteger(n) && (n === 0 || n >= 50000),
        }),
        Config.withDefault(0),
      ),
    } as { autonomousTokens?: number }),
    codexModel: yield* Config.String('LICTOR_CODEX_MODEL').pipe(
      Config.withDefault('gpt-5.6-luna'),
      validate({
        message: 'Expected a model name',
        validation: (value) => !!value.trim() && !value.startsWith('-'),
      }),
    ),
    /**
     * Explicit `CODEX_HOME` for the executor. Empty falls back to a `codex`
     * directory beside the database — see `src/executor/agent-executor.ts`.
     */
    codexHome: yield* profilePath('LICTOR_CODEX_HOME'),
    agentWorkdir: yield* Config.String('LICTOR_AGENT_WORKDIR').pipe(
      Config.withDefault(process.cwd()),
    ),
    executorTimeoutMs: yield* positiveInteger(
      'LICTOR_EXECUTOR_TIMEOUT_MS',
      30 * 60 * 1000,
      24 * 60 * 60 * 1000,
    ),
    /**
     * Diagnostic budget: how much of the agent's stderr is captured for
     * classifying a failure. Not the result — that arrives in a file of its
     * own and answers to `executorResultBytes`.
     */
    executorOutputBytes: yield* positiveInteger(
      'LICTOR_EXECUTOR_OUTPUT_BYTES',
      256 * 1024,
      10 * 1024 * 1024,
    ),
    /**
     * Largest agent result the executor will decode. Lowering it refuses
     * results from runs whose side effects have already landed, and no
     * refusal is retried — a lower ceiling loses finished work.
     */
    executorResultBytes: yield* positiveInteger(
      'LICTOR_EXECUTOR_RESULT_BYTES',
      256 * 1024,
      10 * 1024 * 1024,
    ),
    /**
     * Ceiling on every git operation, network or local — including the
     * `checkout` that detaches onto a fetched ref, which materializes the
     * working-tree delta and can exceed any short budget on a cold cache.
     */
    gitTimeoutMs: yield* positiveInteger('LICTOR_GIT_TIMEOUT_MS', 180_000, 60 * 60 * 1000),
    workerPollMs: yield* positiveInteger('LICTOR_WORKER_POLL_MS', 1000, 60_000),
    workerMaxAttempts: yield* positiveInteger('LICTOR_WORKER_MAX_ATTEMPTS', 3, 100),
    workerRetryBaseMs: yield* positiveInteger(
      'LICTOR_WORKER_RETRY_BASE_MS',
      30_000,
      24 * 60 * 60 * 1000,
    ),
    /**
     * Floor for the gap between notification polls.
     *
     * ! Polling faster than GitHub's `X-Poll-Interval` says is what earns a
     * ! secondary rate limit; this only stops an absent or implausibly small
     * ! header from turning the loop into a spin.
     */
    notificationPollMs: yield* positiveInteger(
      'LICTOR_NOTIFICATION_POLL_MS',
      60_000,
      60 * 60 * 1000,
    ),
  };
});
// ! Treating an empty sandbox scope as absent would enable every subject.
const environment = ConfigProvider.layer(ConfigProvider.fromEnv({ preserveEmptyStrings: true }));

export class LictorConfig extends Context.Service<
  LictorConfig,
  Effect.Success<typeof makeLictorConfig>
>()('LictorConfig') {
  static readonly layer = Layer.effect(LictorConfig, makeLictorConfig).pipe(
    Layer.provide(environment),
  );

  static fromRecord(values: Record<string, string>) {
    const provider = ConfigProvider.fromEnvRecord(values, { preserveEmptyStrings: true });
    return Layer.effect(LictorConfig, makeLictorConfig).pipe(
      Layer.provide(ConfigProvider.layer(provider)),
    );
  }
}

/** Port to bind. Read outside the service so the server layer can build with it. */
export const port = Config.Int('PORT').pipe(Config.withDefault(3000), Effect.provide(environment));

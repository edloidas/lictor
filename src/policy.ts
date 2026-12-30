import { Context, Data, Effect, Layer, Schema } from 'effect';
import { LictorConfig } from './config.ts';

import { Guidance, Reactions } from './work-item.ts';

const Routing = Schema.Struct({
  mention: Schema.optionalKey(Schema.Boolean),
  assignment: Schema.optionalKey(Schema.Boolean),
  review: Schema.optionalKey(Schema.Boolean),
  reply: Schema.optionalKey(Schema.Boolean),
  guidance: Schema.optionalKey(Guidance),
  reactions: Schema.optionalKey(Reactions),
});
export type Routing = typeof Routing.Type;
const routingFields = {
  routing: Schema.optionalKey(Routing),
  bySender: Schema.optionalKey(
    Schema.Record(Schema.String.check(Schema.isPattern(/^[a-z0-9_-]+(?:\[bot\])?$/)), Routing),
  ),
};
const Execution = Schema.Literals(['automatic', 'approval', 'denied']);
const Clone = Schema.Literals(['allowed', 'denied']);
const Capabilities = Schema.Struct({
  read: Schema.optionalKey(Schema.Boolean),
  comment: Schema.optionalKey(Schema.Boolean),
  issues: Schema.optionalKey(Schema.Boolean),
  branches: Schema.optionalKey(Schema.Boolean),
  pullRequests: Schema.optionalKey(Schema.Boolean),
  review: Schema.optionalKey(Schema.Boolean),
  merge: Schema.optionalKey(Schema.Boolean),
  forcePush: Schema.optionalKey(Schema.Boolean),
  deleteBranches: Schema.optionalKey(Schema.Boolean),
  scripts: Schema.optionalKey(Schema.Array(Schema.String)),
});
const Costs = Schema.Struct({
  maxAttempts: Schema.optionalKey(Schema.Number),
  maxDurationMinutes: Schema.optionalKey(Schema.Number),
});
const RepositoryOverride = Schema.Struct({
  ...routingFields,
  execution: Schema.optionalKey(Execution),
  clone: Schema.optionalKey(Clone),
  capabilities: Schema.optionalKey(Capabilities),
  costs: Schema.optionalKey(Costs),
  /** Senders trusted for this repository alone, replacing every wider list. */
  senders: Schema.optionalKey(Schema.Array(Schema.String)),
});
const PolicyDocument = Schema.Struct({
  defaults: Schema.optionalKey(
    Schema.Struct({
      ...routingFields,
      execution: Schema.optionalKey(Execution),
      clone: Schema.optionalKey(Clone),
      capabilities: Schema.optionalKey(Capabilities),
      /** Replaces the environment list everywhere, owned repositories included. */
      senders: Schema.optionalKey(Schema.Array(Schema.String)),
    }),
  ),
  repositories: Schema.optionalKey(
    Schema.Struct({
      allow: Schema.optionalKey(Schema.Array(Schema.String)),
      deny: Schema.optionalKey(Schema.Array(Schema.String)),
      overrides: Schema.optionalKey(Schema.Record(Schema.String, RepositoryOverride)),
    }),
  ),
  retention: Schema.optionalKey(
    Schema.Struct({
      historyDays: Schema.optionalKey(Schema.Number),
      completedDays: Schema.optionalKey(Schema.Number),
      failedDays: Schema.optionalKey(Schema.Number),
    }),
  ),
  limits: Schema.optionalKey(
    Schema.Struct({
      maxQueueDepth: Schema.optionalKey(Schema.Number),
      maxJobAgeMinutes: Schema.optionalKey(Schema.Number),
      costs: Schema.optionalKey(Costs),
      /** How long a thread stays open to replies from trusted participants. */
      livenessHours: Schema.optionalKey(Schema.Number),
      /** How long a job waits for an operator's approval before expiring. */
      approvalExpiryHours: Schema.optionalKey(Schema.Number),
      /** How long a job waits for an answer to its question before expiring. */
      answerExpiryHours: Schema.optionalKey(Schema.Number),
    }),
  ),
});

type PolicyDocument = Schema.Schema.Type<typeof PolicyDocument>;
export type Capabilities = Required<Schema.Schema.Type<typeof Capabilities>>;

export type RepositoryPolicy = {
  readonly routingFor?: (sender: string) => Routing;
  readonly repository: string;
  readonly accepted: boolean;
  readonly execution: 'automatic' | 'approval' | 'denied';
  readonly clone: 'allowed' | 'denied';
  readonly capabilities: Capabilities;
  /** Senders whose activity may create work here, resolved for this repository. */
  readonly trustedSenders: readonly string[];
  readonly maxAttempts: number;
  readonly maxDurationMs: number;
};

export class PolicyError extends Data.TaggedError('PolicyError')<{
  readonly message: string;
  readonly cause?: unknown;
}> {}

const defaultCapabilities: Capabilities = {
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
};

// Clone path and per-repository lock key must normalize identically, or a name
// that validates takes a different lock partition than it clones under.
export const canonicalRepository = (repository: string): string => repository.trim().toLowerCase();

// Underscores are legal in owners: an EMU login is `shortname_enterprise`.
const ownerPattern = /^[a-z0-9](?:[a-z0-9_-]{0,37}[a-z0-9])?$/;
const namePattern = /^[a-z0-9_.-]{1,100}$/;

/**
 * Whether a name is safe to treat as one repository and to join into a path.
 *
 * The only check between a GitHub payload name and a `join`: the character
 * class permits `..`, so dot-only segments are rejected explicitly. A leading
 * dot stays legal (`owner/.github` is real) — nothing beside a clone may be
 * named like one.
 */
export const isSafeRepository = (repository: string): boolean => {
  const segments = canonicalRepository(repository).split('/');
  const [account, project] = segments;
  if (segments.length !== 2 || account === undefined || project === undefined) return false;
  if (project === '.' || project === '..') return false;
  return ownerPattern.test(account) && namePattern.test(project);
};

const validateExact = (repository: string): string => {
  const canonical = canonicalRepository(repository);
  if (!isSafeRepository(canonical)) {
    throw new PolicyError({ message: `Invalid repository name: ${repository}` });
  }
  return canonical;
};

const denyPattern = /^[a-z0-9_.*-]+\/[a-z0-9_.*-]+$/;

const validateDenyPattern = (pattern: string): string => {
  const canonical = canonicalRepository(pattern);
  if (!denyPattern.test(canonical) || canonical.split('/').includes('..')) {
    throw new PolicyError({ message: `Invalid repository pattern: ${pattern}` });
  }
  return canonical;
};

const patternMatches = (pattern: string, repository: string): boolean => {
  const escaped = canonicalRepository(pattern)
    .replace(/[.+?^${}()|[\]\\]/g, '\\$&')
    .replaceAll('**', '\u0000')
    .replaceAll('*', '[^/]*')
    .replaceAll('\u0000', '.*');
  return new RegExp(`^${escaped}$`).test(repository);
};

const positiveDays = (value: number | undefined, fallback: number, name: string): number => {
  const resolved = value ?? fallback;
  if (!Number.isInteger(resolved) || resolved < 1 || resolved > 3650) {
    throw new PolicyError({ message: `${name} must be an integer between 1 and 3650` });
  }
  return resolved;
};

const positiveLimit = (
  value: number | undefined,
  fallback: number,
  maximum: number,
  name: string,
) => {
  const resolved = value ?? fallback;
  if (!Number.isInteger(resolved) || resolved < 1 || resolved > maximum) {
    throw new PolicyError({ message: `${name} must be an integer between 1 and ${maximum}` });
  }
  return resolved;
};

export type AutomationPolicy = {
  readonly historyDays?: number;
  readonly completedRetentionDays: number;
  readonly failedRetentionDays: number;
  readonly maxQueueDepth: number;
  readonly maxJobAgeMs: number;
  /** How long a trusted trigger keeps its thread open to trusted replies. */
  readonly livenessMs: number;
  /**
   * How long a job may wait for an operator's approval. Separate from
   * `maxJobAgeMs`, which bounds work that is already runnable — a person is
   * slower than a queue, and waiting spends no execution attempt.
   *
   * Enforced by the maintenance sweep, not by `approve`, so it is the point
   * after which a hold *becomes* collectable rather than a hard cutoff on the
   * operator: an approval landing before the sweep still takes.
   */
  readonly approvalExpiryMs: number;
  /**
   * How long a job parked on its own question waits for an answer. Its own
   * window rather than `approvalExpiryMs`: an approver decides whether work may
   * start, an answerer unblocks work already under way, and the two are not
   * owed the same patience.
   *
   * Enforced by the maintenance sweep for the same reason, so an answer landing
   * before the sweep still resumes the job.
   */
  readonly answerExpiryMs: number;
  readonly forRepository: (repository: string) => RepositoryPolicy;
};

/** Stored as the job's last error and rendered verbatim by `job.show` and `job.list`. */
export type PolicyRefusal =
  | 'POLICY_REPOSITORY_NOT_ACCEPTED'
  | 'POLICY_EXECUTION_DENIED'
  | 'POLICY_APPROVAL_REQUIRED'
  | 'POLICY_ATTEMPTS_EXHAUSTED'
  | 'POLICY_JOB_TOO_OLD';

export type PolicyGate = {
  readonly repository: RepositoryPolicy;
  readonly attempts: number;
  /**
   * When the job last became runnable, not when it was created — held time
   * must not count against the age gate.
   */
  readonly readyAt: number;
  /** Only an explicit `false` — an approval already granted — opens that gate. */
  readonly approvalRequired: boolean | undefined;
  readonly maxJobAgeMs: number;
  readonly now: number;
};

/** The first gate closed against a job, or `undefined` when every gate is open. */
export const policyRefusal = (gate: PolicyGate): PolicyRefusal | undefined => {
  if (!gate.repository.accepted) return 'POLICY_REPOSITORY_NOT_ACCEPTED';
  if (gate.repository.execution === 'denied') return 'POLICY_EXECUTION_DENIED';
  if (gate.repository.execution === 'approval' && gate.approvalRequired !== false)
    return 'POLICY_APPROVAL_REQUIRED';
  if (gate.attempts > gate.repository.maxAttempts) return 'POLICY_ATTEMPTS_EXHAUSTED';
  if (gate.now - gate.readyAt > gate.maxJobAgeMs) return 'POLICY_JOB_TOO_OLD';
  return undefined;
};

const buildPolicy = (
  document: PolicyDocument,
  /** The environment list, applied as default to owned repositories only. */
  environmentSenders: readonly string[] = [],
): AutomationPolicy => {
  const defaults = document.defaults;
  const repositories = document.repositories;
  // ! Exact names only: an allow wildcard would arm every repository the
  // ! account is ever invited to. Deny keeps its patterns — there a wildcard
  // ! can only ever subtract.
  const allow = new Set((repositories?.allow ?? []).map(validateExact));
  const deny = (repositories?.deny ?? []).map(validateDenyPattern);
  const overrides = new Map<string, Schema.Schema.Type<typeof RepositoryOverride>>();
  const defaultCosts = document.limits?.costs;
  const defaultMaxAttempts = positiveLimit(defaultCosts?.maxAttempts, 3, 100, 'costs.maxAttempts');
  const defaultMaxDurationMinutes = positiveLimit(
    defaultCosts?.maxDurationMinutes,
    30,
    24 * 60,
    'costs.maxDurationMinutes',
  );
  for (const [repository, override] of Object.entries(repositories?.overrides ?? {})) {
    const canonical = validateExact(repository);
    if (overrides.has(canonical)) {
      throw new PolicyError({ message: `Duplicate repository override: ${repository}` });
    }
    positiveLimit(override.costs?.maxAttempts, defaultMaxAttempts, 100, 'costs.maxAttempts');
    positiveLimit(
      override.costs?.maxDurationMinutes,
      defaultMaxDurationMinutes,
      24 * 60,
      'costs.maxDurationMinutes',
    );
    overrides.set(canonical, override);
  }

  const forRepository = (input: string): RepositoryPolicy => {
    const repository = canonicalRepository(input);
    const denied = deny.some((pattern) => patternMatches(pattern, repository));
    const owned = allow.has(repository);
    const safe = isSafeRepository(repository);
    const override = overrides.get(repository);
    // ! Third-party tier: without an explicit override, a repository the operator
    // ! does not control caps at read+comment under approval execution — bounding
    // ! a stranger's prompt injection to one human-approved comment. Deny still
    // ! subtracts first.
    const thirdParty = !owned && override === undefined;
    const capabilities = thirdParty
      ? {
          ...defaultCapabilities,
          read: true,
          comment: true,
        }
      : {
          ...defaultCapabilities,
          ...defaults?.capabilities,
          ...override?.capabilities,
          scripts: override?.capabilities?.scripts ?? defaults?.capabilities?.scripts ?? [],
        };
    const trustedSenders =
      override?.senders ?? defaults?.senders ?? (owned ? environmentSenders : []);

    return {
      repository,
      // Ownership decides the tier, not admission: joining a repo (#29) arms
      // nothing a human does not approve.
      accepted: safe && !denied,
      execution: thirdParty
        ? 'approval'
        : (override?.execution ?? defaults?.execution ?? 'automatic'),
      clone: thirdParty ? 'denied' : (override?.clone ?? defaults?.clone ?? 'denied'),
      capabilities,
      trustedSenders,
      routingFor: (sender: string) => {
        const login = sender.trim().toLowerCase();
        return {
          ...defaults?.routing,
          ...defaults?.bySender?.[login],
          ...override?.routing,
          ...override?.bySender?.[login],
        };
      },
      maxAttempts: positiveLimit(
        override?.costs?.maxAttempts,
        defaultMaxAttempts,
        100,
        'costs.maxAttempts',
      ),
      maxDurationMs:
        positiveLimit(
          override?.costs?.maxDurationMinutes,
          defaultMaxDurationMinutes,
          24 * 60,
          'costs.maxDurationMinutes',
        ) * 60_000,
    };
  };

  return {
    historyDays: positiveDays(document.retention?.historyDays, 30, 'retention.historyDays'),
    completedRetentionDays: positiveDays(
      document.retention?.completedDays,
      30,
      'retention.completedDays',
    ),
    failedRetentionDays: positiveDays(document.retention?.failedDays, 90, 'retention.failedDays'),
    maxQueueDepth: positiveLimit(
      document.limits?.maxQueueDepth,
      10_000,
      1_000_000,
      'limits.maxQueueDepth',
    ),
    maxJobAgeMs:
      positiveLimit(
        document.limits?.maxJobAgeMinutes,
        24 * 60,
        30 * 24 * 60,
        'limits.maxJobAgeMinutes',
      ) * 60_000,
    livenessMs:
      positiveLimit(document.limits?.livenessHours, 24, 720, 'limits.livenessHours') * 3_600_000,
    approvalExpiryMs:
      positiveLimit(document.limits?.approvalExpiryHours, 72, 720, 'limits.approvalExpiryHours') *
      3_600_000,
    answerExpiryMs:
      positiveLimit(document.limits?.answerExpiryHours, 72, 720, 'limits.answerExpiryHours') *
      3_600_000,
    forRepository,
  };
};

export const parsePolicy = (
  source: string,
  /** The environment list, applied as default to owned repositories only. */
  environmentSenders: readonly string[] = [],
): Effect.Effect<AutomationPolicy, PolicyError> =>
  Effect.try({
    try: () => Bun.TOML.parse(source),
    catch: (cause) => new PolicyError({ message: 'Could not parse policy TOML', cause }),
  }).pipe(
    Effect.flatMap(Schema.decodeUnknownEffect(PolicyDocument, { onExcessProperty: 'error' })),
    Effect.flatMap((document) =>
      Effect.try({
        try: () => buildPolicy(document, environmentSenders),
        catch: (cause) =>
          cause instanceof PolicyError
            ? cause
            : new PolicyError({ message: 'Could not build policy', cause }),
      }),
    ),
    Effect.mapError((cause) =>
      cause._tag === 'PolicyError'
        ? cause
        : new PolicyError({ message: `Policy schema error: ${String(cause)}`, cause }),
    ),
  );

const loadPolicy = Effect.gen(function* () {
  const config = yield* LictorConfig;
  const source = yield* Effect.tryPromise({
    try: () => Bun.file(config.policyPath).text(),
    catch: (cause) =>
      new PolicyError({ message: `Could not read policy: ${config.policyPath}`, cause }),
  });
  return yield* parsePolicy(source, config.trustedSenders);
});
export class Policy extends Context.Service<Policy, Effect.Success<typeof loadPolicy>>()('Policy') {
  static readonly layer = Layer.effect(Policy, loadPolicy);
}

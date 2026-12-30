import { Database } from 'bun:sqlite';
import { randomUUID } from 'node:crypto';
import { chmodSync, existsSync, mkdirSync, statSync } from 'node:fs';
import { uptime } from 'node:os';
import { dirname } from 'node:path';
import { Clock, Data, Effect, Either, ParseResult, Schema } from 'effect';
import { bounded, exceeds } from '../bounded.ts';
import { LictorConfig } from '../config.ts';
import {
  type Grant,
  type GrantNarrowing,
  GrantNarrowingSchema,
  GrantSchema,
  type OperationClass,
} from '../github/grant.ts';
import { type IntakeDecision, IntakeDecisionSchema } from '../intake-decision.ts';
import { NotificationThread, subjectRef } from '../notifications/thread.ts';
import { processAlive } from '../process-liveness.ts';
import {
  type ContextRef,
  ContextRefSchema,
  Reactions,
  type WorkItem,
  WorkItemSchema,
} from '../work-item.ts';
import { installTasks, reserve, submit, tokens } from './autonomy.ts';
import { expire, type HistoryFilter, historySchema, remember, search } from './history.ts';
import { dueTasks, fire } from './waits.ts';

const WORKER_LEASE_MS = 60_000;
const DAEMON_LEASE_MS = 30_000;
/**
 * How long past a lapsed lease an owner is believed alive on its pid alone.
 *
 * The escape from pid reuse, and the reason a takeover cannot deadlock: a
 * crashed daemon's number can be handed to an unrelated process, which reads
 * as alive and would otherwise refuse every start forever. Past this the
 * lease decides again, as it did before liveness was consulted — so the floor
 * is the old behaviour, never worse. Sized well above the 10s heartbeat: an
 * owner this far behind has missed ~60 of them and is not serving work.
 */
const DAEMON_TAKEOVER_GRACE_MS = 10 * 60_000;
const DELIVERY_LEASE_MS = 60_000;
const OUTBOX_LEASE_MS = 60_000;
/**
 * Its own budget rather than `workerMaxAttempts`, which sizes an attempt that
 * clones a repository and runs an agent. A message is one POST, and exhausting
 * the budget is the one way a committed outcome stays unseen.
 */
const OUTBOX_MAX_ATTEMPTS = 10;

export type InboxStatus = 'pending' | 'processing' | 'completed' | 'failed';

/**
 * The producer that stored a delivery. One per transport; a consumer that
 * decodes stored bodies switches over this instead of assuming an envelope.
 * Grows when a second producer lands.
 *
 * ! `webhook` is gone rather than retained, so no decoder has to exist for a
 * ! transport with no producer. The v7 migration condemns the rows it left
 * ! behind — see `migrate` — because a `claimDelivery` returning a source
 * ! nothing can decode is a defect, not a failure.
 */
export type DeliverySource = 'notification';

export type ReceivedDelivery = {
  readonly id: string;
  readonly event: string;
  readonly body: string;
  readonly source: DeliverySource;
};

export type InboxDelivery = ReceivedDelivery & {
  readonly source: DeliverySource;
  readonly status: InboxStatus;
  readonly attempts: number;
};

export type JobStatus =
  | 'completed'
  | 'dead_letter'
  | 'failed'
  | 'interrupted'
  | 'pending'
  | 'retry'
  | 'running';

/**
 * Why a job stopped, kept apart from `status`, which says only what the
 * scheduler may still do with the row. The executor reports four of these and
 * the queue adds three; `failed` covers both an execution failure and one the
 * worker never got to.
 *
 * ! `rejected` is stored under `status = 'failed'`, and so is a `needs_input`
 * ! the queue could not park. Neither is a completion — an agent that refused
 * ! or asked a question did not do the work — and `failed` is also the only
 * ! terminal status `job.retry` accepts, so it is what leaves the operator a
 * ! lever. A question that *was* parked carries no outcome until it ends:
 * ! `unanswered` if its window closes, or whatever the resumed run reports.
 */
export type JobOutcome =
  | 'canceled'
  | 'clipped'
  | 'completed'
  | 'expired'
  | 'failed'
  | 'needs_input'
  | 'rejected'
  | 'unanswered';

export type OutboxStatus = 'pending' | 'sending' | 'delivered' | 'blocked' | 'failed' | 'canceled';

/**
 * The signal a terminal outcome owes its GitHub thread, handed to the write that
 * records the outcome so the two commit together.
 *
 * `note` is stored for the operator and never published; `context` is the
 * trigger the acknowledgement reaction was placed on, and the one the outcome
 * reconciles.
 */
export type OutcomeDelivery = {
  readonly repository: string;
  readonly subjectNumber: number;
  readonly outcome: JobOutcome;
  readonly note?: string;
  readonly context?: ContextRef;
};

export type OutboxMessage = {
  readonly reactions?: Reactions;
  readonly id: number;
  readonly messageId: string;
  readonly jobId: number;
  readonly attempt: number;
  readonly repository: string;
  readonly subjectNumber: number;
  readonly outcome: JobOutcome;
  readonly note?: string;
  readonly status: OutboxStatus;
  readonly attempts: number;
  readonly createdAt: number;
  /** When delivery may next be attempted; a backoff moves it forward. */
  readonly availableAt: number;
  readonly deliveredAt?: number;
  /**
   * The trigger the acknowledgement was placed on. Absent where the work had no
   * reactable context and on rows written before the column existed; delivery
   * falls back to the subject itself, which `subjectNumber` always names.
   */
  readonly context?: ContextRef;
  readonly lastError?: string;
};

/**
 * Statuses past which a job never runs again. Only `liveJobIds` reads this
 * list; `maintenance` inlines the same literals in its SQL. The values agree
 * today — keep them that way when editing either.
 */
const TERMINAL_JOB_STATUSES: readonly JobStatus[] = ['completed', 'failed', 'dead_letter'];

/**
 * Not held for an operator approval, with the malformed arms as the exception:
 * a payload carrying no `repository` or no `subject` is claimable despite its
 * hold, because dead-lettering it is the only way it ever finishes. Shared with
 * `claimFor` so the count that gates intake and the claim cannot disagree about
 * which rows are held.
 *
 * Goes in a `WHERE` and nowhere else. `json_type` raises on a malformed
 * payload, and what keeps it unreached is the `json_valid` arm resolving to
 * `0 = 0` first — which relies on SQLite short-circuiting `OR`, and it does
 * that in a predicate but not in a projected column.
 */
const UNHELD_JOBS_WHERE = `(
                   CASE WHEN json_valid(payload)
                     THEN COALESCE(json_extract(payload, '$.approvalRequired'), 0)
                     ELSE 0 END = 0
                   OR json_type(payload, '$.repository') IS NULL
                   OR json_type(payload, '$.subject') IS NULL
                 )`;

/**
 * Work the depth budget holds back: accepted, unfinished, and runnable. Shared
 * by the two counts that gate intake — `backlog`, which the poller reads before
 * it fetches, and `enqueue`'s own refusal a stage later — because they are one
 * rule and drift silently when written twice.
 *
 * ! Both exclusions keep a row the claim skips from deferring the sweep. A job
 * ! parked on its question deferred the sweep its own answer arrives through,
 * ! and the answer expiry then failed it as `unanswered` on a thread that had
 * ! answered; approval holds do that to every parked row at once. So no number
 * ! bounds either population — parked rows are bounded by what one worker can
 * ! park within `limits.answerExpiryHours`, held rows by
 * ! `limits.approvalExpiryHours` against the rate that arms them.
 */
const COUNTED_JOBS_WHERE = `NOT EXISTS(SELECT 1 FROM task_tree t JOIN jobs p ON p.id=t.parent WHERE t.job=jobs.id AND p.status IN ('pending','retry','running','interrupted')) AND status IN ('pending', 'retry', 'interrupted', 'running')
 AND NOT EXISTS(SELECT 1 FROM task_wait w WHERE w.job=jobs.id AND state='waiting')
                 AND question_id IS NULL AND ${UNHELD_JOBS_WHERE}`;

/**
 * A job waiting on a question the thread was shown. Shared by `pendingQuestion`,
 * which hands it to qualification, and `park`, which refuses a second one on
 * the same subject — a reply names no question, so two on one subject leave
 * every answer routed to whichever the lookup returns.
 */
const ASKED_QUESTION_WHERE = `j.status = 'pending' AND j.question_id IS NOT NULL
               AND j.question_asked_at IS NOT NULL AND json_valid(j.payload)`;

/** Fails a parked question as `unanswered`; binds `failed_at`, then `updated_at`. */
const UNANSWERED_SET = `status = 'failed', outcome = 'unanswered', failed_at = ?, updated_at = ?,
                 hold_expires_at = NULL, question_id = NULL, question_answerers = NULL,
                 question_asked_at = NULL, last_error = 'answer expired'`;

/**
 * `sent` is the intent alone. While its attempt runs the request may still be
 * in flight; after, it is exactly as unknown as `unresolved` — which is what an
 * answer that settles nothing records, a 5xx or a dropped connection.
 */
export type OperationState = 'sent' | 'landed' | 'refused' | 'unresolved';

export type OperationRecord = {
  readonly id: number;
  readonly attempt: number;
  readonly tool: string;
  readonly operationClass: Exclude<OperationClass, 'read'>;
  readonly input: string;
  readonly state: OperationState;
  readonly receipt?: unknown;
  readonly error?: string;
  readonly sentAt: number;
  readonly settledAt?: number;
  /** When an operator released the job past it; the claim no longer holds on it. */
  readonly releasedAt?: number;
};

export type ArtifactRefusal =
  | 'invalid_path'
  | 'symlink'
  | 'missing'
  | 'not_regular'
  | 'changed'
  | 'too_large'
  | 'over_budget'
  | 'unreadable';

/** A path the agent named, read out of its workspace before the workspace went. */
export type CollectedArtifact =
  | { readonly path: string; readonly state: 'retained'; readonly content: Uint8Array }
  | {
      readonly path: string;
      readonly state: 'rejected';
      readonly reason: ArtifactRefusal;
      readonly bytes?: number;
    };

export type ArtifactRecord = CollectedArtifact & { readonly attempt: number };

export type AttemptRecord = {
  readonly number: number;
  readonly status: 'running' | 'completed' | 'failed' | 'interrupted';
  readonly startedAt: number;
  readonly finishedAt?: number;
  readonly error?: string;
  readonly errorClipped?: true;
  /** The agent result a completed attempt stored, already bounded by the executor. */
  readonly result?: unknown;
};

export type AuditRecord = {
  readonly actor?: string;
  readonly capability: string;
  readonly input: unknown;
  readonly outcome: string;
  readonly createdAt: number;
};

/**
 * A delivery as intake left it. `quarantined` is read, not written: a row goes
 * `failed` on paths that finish no decision, so a failed row without one is
 * the delivery the attempt budget or a permanent error refused.
 */
export type DeliveryRecord = {
  readonly id: string;
  /** `webhook` on a row the v7 migration condemned rather than deleted. */
  readonly source: DeliverySource | 'webhook';
  readonly status: InboxStatus;
  readonly attempts: number;
  readonly receivedAt: number;
  readonly processedAt?: number;
  readonly lastError?: string;
  readonly decision?: IntakeDecision | { readonly decision: 'quarantined' };
  readonly decisionUnreadable?: true;
  readonly repository?: string;
  readonly subject?: { readonly kind: 'issue' | 'pull_request'; readonly number: number };
  readonly title?: string;
  readonly threadReason?: string;
};

export type DeliveryFilter = { readonly repository: string; readonly subjectNumber?: number };

const ATTEMPT_ERROR_MAX_BYTES = 4096;

/** Stored JSON is shown decoded and never cut: a cut inside a string parses as nothing. */
const jsonOrText = (stored: string): unknown => {
  try {
    return JSON.parse(stored) as unknown;
  } catch {
    return stored;
  }
};

/** An unsettled append no operator has released. Goes in a `WHERE` on `jobs`. */
const UNSETTLED_APPEND_WHERE = `EXISTS (
                   SELECT 1 FROM operations
                   WHERE operations.job_id = jobs.id AND operations.class = 'append'
                     AND operations.state IN ('sent', 'unresolved')
                     AND operations.released_at IS NULL
                 )`;

const UNSETTLED_HOLD_REASON = 'held: an earlier attempt left an append whose outcome is unknown';

export type QueuedJob = {
  readonly id: number;
  readonly work: WorkItem;
  readonly status: JobStatus;
  /**
   * The number of the latest execution: every lease-held write fences on it,
   * and an operator retry never reuses one. Budget checks read `attemptsSpent`.
   */
  readonly attempts: number;
  /** Executions since the operator last retried the job, which is what the budget caps. */
  readonly attemptsSpent: number;
  readonly workerId?: string;
  readonly leaseExpiresAt?: number;
  readonly createdAt: number;
  /**
   * When the job last became runnable, not when it was created. Time spent
   * held for approval doesn't count against the age gate; approving resets
   * this so a long-held job isn't immediately refused by it.
   */
  readonly readyAt: number;
  readonly outcome?: JobOutcome;
  readonly holdExpiresAt?: number;
  /**
   * The outbox `message_id` of a question this job is waiting on, and the only
   * thing that distinguishes a job parked for an answer from one that has
   * simply not run yet — both are `pending`. Set means the claim skips the row
   * and only an answer or the expiry sweep moves it.
   */
  readonly questionId?: string;
  /** Logins allowed to answer that question, fixed when it was asked. */
  readonly questionAnswerers?: readonly string[];
  /**
   * What the daemon authorized when it admitted this job. Absent on a row
   * written before grants were recorded, which falls back to live policy.
   */
  readonly grant?: Grant;
  /**
   * ! A grant is recorded and will not decode. Not the same as none recorded:
   * ! absent means no ceiling exists and live policy is the authority the job
   * ! already had; unreadable means a ceiling exists, and reading it as absent
   * ! would silently widen it — on every row a newer grant version wrote, if a
   * ! daemon is rolled back past one. The worker refuses such a row.
   */
  readonly grantUnreadable?: true;
  /**
   * What policy as it stands took from that grant on the attempt that ran last.
   * Absent where the tightening took nothing, and cleared by an attempt that a
   * corrected policy no longer narrows.
   */
  readonly narrowing?: GrantNarrowing;
};

export type QueueCounts = Readonly<Record<JobStatus, number>>;
export type JobDetails = QueuedJob & {
  readonly lastError?: string;
  readonly createdAt: number;
  readonly updatedAt: number;
};

/**
 * A row whose payload no longer satisfies `WorkItemSchema`: every column the
 * operator can read without it, plus the repository and subject wherever the
 * payload still names them.
 */
export type UndecodableJob = Omit<JobDetails, 'work'> & {
  readonly undecodable: true;
  readonly decodeError: string;
  readonly repository?: string;
  readonly subjectNumber?: number;
};

export type JobRecord = JobDetails | UndecodableJob;

/** Bounds the decode error an undecodable row reports, which echoes payload values. */
const DECODE_ERROR_MAX_BYTES = 2048;

export class QueueError extends Data.TaggedError('QueueError')<{
  readonly operation: string;
  readonly cause: unknown;
}> {}

type JobRow = {
  readonly id: number;
  readonly payload: string;
  readonly status: JobStatus;
  readonly attempts: number;
  readonly retryBase?: number | null;
  readonly createdAt: number;
  readonly readyAt?: number | null;
  readonly outcome?: JobOutcome | null;
  readonly holdExpiresAt?: number | null;
  readonly questionId?: string | null;
  readonly questionAnswerers?: string | null;
  readonly workerId?: string | null;
  readonly leaseExpiresAt?: number | null;
  readonly grant?: string | null;
  readonly narrowing?: string | null;
};

type DetailedJobRow = JobRow & {
  readonly lastError: string | null;
  readonly createdAt: number;
  readonly updatedAt: number;
};

type OutboxRow = {
  readonly reactions?: string | null;
  readonly id: number;
  readonly messageId: string;
  readonly jobId: number;
  readonly attempt: number;
  readonly repository: string;
  readonly subjectNumber: number;
  readonly outcome: JobOutcome;
  readonly note: string | null;
  readonly status: OutboxStatus;
  readonly attempts: number;
  readonly createdAt: number;
  readonly availableAt: number;
  readonly deliveredAt: number | null;
  readonly context: string | null;
  readonly lastError: string | null;
};

/**
 * Decoded, never trusted: a `JSON.parse` throw inside the outbox worker's
 * `Effect.gen` is a defect no recovery branch sees, so one unreadable row would
 * kill the loop. An undecodable context degrades to the subject instead.
 */
const decodeContext = (stored: string | null): ContextRef | undefined => {
  if (stored === null) return undefined;
  try {
    return Schema.decodeUnknownSync(ContextRefSchema)(JSON.parse(stored));
  } catch {
    return undefined;
  }
};

const decodeOutbox = (row: OutboxRow): OutboxMessage => {
  const context = decodeContext(row.context);
  const reactions = row.reactions
    ? Schema.decodeUnknownSync(Schema.parseJson(Reactions))(row.reactions)
    : undefined;
  return {
    id: row.id,
    ...(reactions ? { reactions } : {}),
    messageId: row.messageId,
    jobId: row.jobId,
    attempt: row.attempt,
    repository: row.repository,
    subjectNumber: row.subjectNumber,
    outcome: row.outcome,
    status: row.status,
    attempts: row.attempts,
    createdAt: row.createdAt,
    availableAt: row.availableAt,
    ...(row.note === null ? {} : { note: row.note }),
    ...(row.deliveredAt === null ? {} : { deliveredAt: row.deliveredAt }),
    ...(context === undefined ? {} : { context }),
    ...(row.lastError === null ? {} : { lastError: row.lastError }),
  };
};

/**
 * `QueueError.operation` for every delivery write fenced on `attempts`, the way
 * the job writes are fenced on `attemptNumber`. Status alone is not enough: the
 * sweep returns a reclaimed row to `pending` and the next claim increments it,
 * so a row a newer claim has taken is `processing` again.
 *
 * ! A failure carrying one of these means a newer claim owns the row. The
 * ! caller must abandon it — retrying writes over whoever holds it now.
 *
 * Named so the consumer matches on a value, not a copied string literal.
 */
export const CLAIM_FENCED_OPERATIONS = {
  finish: 'finish delivery',
  retry: 'retry delivery',
  renew: 'renew delivery lease',
} as const;

/** The same fencing, for the outbox rows the delivery of an outcome holds. */
export const OUTBOX_FENCED_OPERATIONS = {
  finish: 'finish outbox message',
  retry: 'retry outbox message',
} as const;

/**
 * Carried as the `cause` of the `QueueError` from an `enqueue` that found the
 * queue at `limit`.
 */
export class QueueFull extends Data.TaggedError('QueueFull')<{
  readonly limit: number;
}> {}

const migrate = (database: Database) => {
  database.exec('PRAGMA journal_mode = WAL');
  database.exec('PRAGMA foreign_keys = ON');
  const version = database.query('PRAGMA user_version').get() as { user_version: number };
  // ! Column presence, not the version stamp, decides whether migration runs:
  // ! a database can carry the current stamp while its tables lack the columns
  // ! (an equality guard once stamped v6 onto v2–v4 it never altered), and only
  // ! presence checks make that state heal.
  const deliveriesHaveSource = () =>
    (database.query('PRAGMA table_info(deliveries)').all() as { name: string }[]).some(
      (column) => column.name === 'source',
    );
  const hasTable = (name: string) =>
    database.query("SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = ?").get(name) !==
    null;
  const hasColumn = (table: string, column: string) =>
    (database.query(`PRAGMA table_info(${table})`).all() as { name: string }[]).some(
      (existing) => existing.name === column,
    );
  // Every v14 artifact checked, not a sample: one missing piece would fail on
  // every use — the v6 equality-guard failure, one version later. The
  // `installation_id` check is negative so a database predating its drop heals.
  if (
    version.user_version === 18 &&
    hasColumn('daemon_owner', 'pid') &&
    deliveriesHaveSource() &&
    hasColumn('deliveries', 'lease_expires_at') &&
    hasColumn('deliveries', 'decision') &&
    hasColumn('capability_audit', 'actor') &&
    !hasColumn('capability_audit', 'installation_id') &&
    hasColumn('jobs', 'outcome') &&
    hasColumn('jobs', 'ready_at') &&
    hasColumn('jobs', 'hold_expires_at') &&
    hasColumn('jobs', 'question_id') &&
    hasColumn('jobs', 'question_answerers') &&
    hasColumn('jobs', 'question_asked_at') &&
    hasColumn('jobs', 'grant') &&
    hasColumn('jobs', 'narrowing') &&
    hasColumn('jobs', 'retry_base') &&
    hasTable('notification_cursors') &&
    hasTable('poller_state') &&
    hasTable('subject_branches') &&
    hasTable('thread_liveness') &&
    hasTable('outbox') &&
    hasColumn('outbox', 'message_id') &&
    hasColumn('outbox', 'lease_expires_at') &&
    hasColumn('outbox', 'context') &&
    !hasColumn('outbox', 'comment_url') &&
    hasTable('agent_processes') &&
    hasTable('operations') &&
    hasTable('artifacts')
  )
    return;
  if (version.user_version > 18) {
    throw new Error(`Unsupported queue schema version ${version.user_version}`);
  }

  database.transaction(() => {
    if (version.user_version === 0)
      database.exec(`
      CREATE TABLE jobs (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        delivery_id TEXT NOT NULL UNIQUE,
        interaction_id TEXT NOT NULL UNIQUE,
        payload TEXT NOT NULL,
        status TEXT NOT NULL CHECK (status IN ('pending', 'running', 'retry', 'interrupted', 'completed', 'failed', 'dead_letter')),
        attempts INTEGER NOT NULL DEFAULT 0,
        available_at INTEGER NOT NULL,
        claimed_at INTEGER,
        completed_at INTEGER,
        failed_at INTEGER,
        retry_at INTEGER,
        interrupted_at INTEGER,
        last_error TEXT,
        created_at INTEGER NOT NULL,
        updated_at INTEGER NOT NULL,
        worker_id TEXT,
        lease_expires_at INTEGER
      );
      CREATE INDEX jobs_claimable ON jobs(status, available_at, id);
      CREATE TABLE attempts (
        id INTEGER PRIMARY KEY,
        job_id INTEGER NOT NULL REFERENCES jobs(id) ON DELETE CASCADE,
        number INTEGER NOT NULL,
        status TEXT NOT NULL CHECK (status IN ('running', 'completed', 'failed', 'interrupted')),
        started_at INTEGER NOT NULL,
        finished_at INTEGER,
        error TEXT,
        output TEXT,
        UNIQUE(job_id, number)
      );
    `);
    database.exec(`
      CREATE TABLE IF NOT EXISTS deliveries (
        id TEXT PRIMARY KEY,
        event TEXT NOT NULL,
        body TEXT NOT NULL,
        source TEXT NOT NULL DEFAULT 'webhook',
        status TEXT NOT NULL CHECK (status IN ('pending', 'processing', 'completed', 'failed')),
        attempts INTEGER NOT NULL DEFAULT 0,
        received_at INTEGER NOT NULL,
        claimed_at INTEGER,
        processed_at INTEGER,
        last_error TEXT,
        lease_expires_at INTEGER
      );
      CREATE INDEX IF NOT EXISTS deliveries_claimable ON deliveries(status, received_at);
    `);
    if (version.user_version > 0 && version.user_version < 3) {
      database.exec(`
        ALTER TABLE attempts RENAME TO attempts_v2;
        ALTER TABLE jobs RENAME TO jobs_v2;
        DROP INDEX IF EXISTS jobs_claimable;
        CREATE TABLE jobs (
          id INTEGER PRIMARY KEY AUTOINCREMENT,
          delivery_id TEXT NOT NULL UNIQUE,
          interaction_id TEXT NOT NULL UNIQUE,
          payload TEXT NOT NULL,
          status TEXT NOT NULL CHECK (status IN ('pending', 'running', 'retry', 'interrupted', 'completed', 'failed', 'dead_letter')),
          attempts INTEGER NOT NULL DEFAULT 0,
          available_at INTEGER NOT NULL,
          claimed_at INTEGER,
          completed_at INTEGER,
          failed_at INTEGER,
          retry_at INTEGER,
          interrupted_at INTEGER,
          last_error TEXT,
          created_at INTEGER NOT NULL,
          updated_at INTEGER NOT NULL,
          worker_id TEXT,
          lease_expires_at INTEGER
        );
        INSERT INTO jobs (id, delivery_id, interaction_id, payload, status, attempts, available_at,
          claimed_at, completed_at, failed_at, retry_at, interrupted_at, last_error, created_at, updated_at)
          SELECT id, delivery_id, interaction_id, payload, status, attempts, available_at,
          claimed_at, completed_at, failed_at, retry_at, interrupted_at, last_error, created_at, updated_at FROM jobs_v2;
        CREATE TABLE attempts (
          id INTEGER PRIMARY KEY,
          job_id INTEGER NOT NULL REFERENCES jobs(id) ON DELETE CASCADE,
          number INTEGER NOT NULL,
          status TEXT NOT NULL CHECK (status IN ('running', 'completed', 'failed', 'interrupted')),
          started_at INTEGER NOT NULL,
          finished_at INTEGER,
          error TEXT,
          output TEXT,
          UNIQUE(job_id, number)
        );
        INSERT INTO attempts SELECT * FROM attempts_v2;
        DROP TABLE attempts_v2;
        DROP TABLE jobs_v2;
        UPDATE attempts SET status = 'interrupted', finished_at = COALESCE(finished_at, started_at),
          error = COALESCE(error, 'migrated without a lease') WHERE status = 'running';
        UPDATE jobs SET status = 'interrupted', available_at = updated_at,
          interrupted_at = updated_at, last_error = 'migrated without a lease'
          WHERE status = 'running' AND lease_expires_at IS NULL;
      `);
    }
    // Column presence, not the stamp, for the same reason as the guard above:
    // `recordAudit` names this column, so an unrepaired table fails forever.
    if (hasTable('capability_audit') && !hasColumn('capability_audit', 'actor')) {
      database.exec('ALTER TABLE capability_audit ADD COLUMN actor TEXT');
    }
    // App-era vocabulary no code sets any more. The drop keeps the
    // `capability_audit_job` index and every row.
    if (hasTable('capability_audit') && hasColumn('capability_audit', 'installation_id')) {
      database.exec('ALTER TABLE capability_audit DROP COLUMN installation_id');
    }
    // Ordered after the CREATE TABLE IF NOT EXISTS above: a fresh table is
    // created complete; only one predating the column reaches this ALTER.
    if (!deliveriesHaveSource()) {
      database.exec("ALTER TABLE deliveries ADD COLUMN source TEXT NOT NULL DEFAULT 'webhook'");
    }
    if (!hasColumn('deliveries', 'lease_expires_at')) {
      database.exec('ALTER TABLE deliveries ADD COLUMN lease_expires_at INTEGER');
    }
    // Diagnostic, so the stamp stays at 18: an older daemon never writes it and
    // loses only the record of why a notification produced no job.
    if (!hasColumn('deliveries', 'decision')) {
      database.exec('ALTER TABLE deliveries ADD COLUMN decision TEXT');
    }
    // Added, not folded into the status CHECK: widening that constraint means
    // rebuilding `jobs`, and renaming it repoints the `attempts` foreign key at
    // the old table, so the rebuild drags a second table with it.
    if (!hasColumn('jobs', 'outcome')) {
      database.exec('ALTER TABLE jobs ADD COLUMN outcome TEXT');
      database.exec(
        `UPDATE jobs SET outcome = CASE
           WHEN status = 'completed' THEN 'completed'
           WHEN status IN ('failed', 'dead_letter') THEN 'failed'
           ELSE NULL END`,
      );
    }
    // Backfilled from `created_at`, which is what the age gate read before
    // this column existed.
    if (!hasColumn('jobs', 'ready_at')) {
      database.exec('ALTER TABLE jobs ADD COLUMN ready_at INTEGER');
      database.exec('UPDATE jobs SET ready_at = created_at WHERE ready_at IS NULL');
    }
    if (!hasColumn('jobs', 'hold_expires_at')) {
      database.exec('ALTER TABLE jobs ADD COLUMN hold_expires_at INTEGER');
    }
    // Left NULL on every existing row, which leaves each of them exactly where
    // it is. A row already terminal at `outcome = 'needs_input'` was asked
    // before a question had an identity anything could answer, so parking it
    // now would only produce waiting work with no way out.
    if (!hasColumn('jobs', 'question_id')) {
      database.exec('ALTER TABLE jobs ADD COLUMN question_id TEXT');
    }
    if (!hasColumn('jobs', 'question_answerers')) {
      database.exec('ALTER TABLE jobs ADD COLUMN question_answerers TEXT');
    }
    if (!hasColumn('jobs', 'grant')) {
      database.exec('ALTER TABLE jobs ADD COLUMN grant TEXT');
    }
    // Diagnostic, so the stamp stays at 15: an older daemon reading a row that
    // carries this column loses a record it never rendered, and refusing to
    // start would be the worse trade.
    if (!hasColumn('jobs', 'narrowing')) {
      database.exec('ALTER TABLE jobs ADD COLUMN narrowing TEXT');
    }
    // Stamped 18: an older daemon reads raw `attempts` as its budget and would
    // dead-letter a retried job on its first claim.
    if (!hasColumn('jobs', 'retry_base')) {
      database.exec('ALTER TABLE jobs ADD COLUMN retry_base INTEGER NOT NULL DEFAULT 0');
    }
    database.exec(`
      CREATE INDEX IF NOT EXISTS jobs_claimable ON jobs(status, available_at, id);
      CREATE TABLE IF NOT EXISTS daemon_owner (
        singleton INTEGER PRIMARY KEY CHECK (singleton = 1),
        owner_id TEXT NOT NULL,
        heartbeat_at INTEGER NOT NULL,
        expires_at INTEGER NOT NULL,
        pid INTEGER
      );
      CREATE TABLE IF NOT EXISTS capability_audit (
        id INTEGER PRIMARY KEY,
        job_id INTEGER NOT NULL,
        repository TEXT NOT NULL,
        actor TEXT,
        capability TEXT NOT NULL,
        input TEXT NOT NULL,
        outcome TEXT NOT NULL,
        created_at INTEGER NOT NULL
      );
      CREATE INDEX IF NOT EXISTS capability_audit_job ON capability_audit(job_id, id);
      -- Branch a job created for its subject, so a later interaction continues
      -- on that branch instead of restarting from the default one.
      CREATE TABLE IF NOT EXISTS subject_branches (
        repository TEXT NOT NULL,
        subject_kind TEXT NOT NULL,
        subject_number INTEGER NOT NULL,
        branch TEXT NOT NULL,
        created_at INTEGER NOT NULL,
        PRIMARY KEY (repository, subject_kind, subject_number)
      );
      CREATE TABLE IF NOT EXISTS notification_cursors (
        thread_id TEXT PRIMARY KEY,
        last_activity_at INTEGER NOT NULL,
        updated_at INTEGER NOT NULL
      );
      CREATE INDEX IF NOT EXISTS notification_cursors_stale ON notification_cursors(updated_at);
      CREATE TABLE IF NOT EXISTS poller_state (
        singleton INTEGER PRIMARY KEY CHECK (singleton = 1),
        last_modified TEXT
      );
      CREATE TABLE IF NOT EXISTS sandbox_pollers (
        scope TEXT PRIMARY KEY,
        last_modified TEXT NOT NULL
      );
      -- How long a subject stays open to replies from trusted participants.
      -- Armed when a trusted sender's interaction produces a job; expired rows
      -- are swept by maintenance.
      CREATE TABLE IF NOT EXISTS thread_liveness (
        repository TEXT NOT NULL,
        subject_kind TEXT NOT NULL,
        subject_number INTEGER NOT NULL,
        expires_at INTEGER NOT NULL,
        PRIMARY KEY (repository, subject_kind, subject_number)
      );
      -- One message per terminal job outcome, inserted in the transaction that
      -- writes the outcome. No foreign key: retention prunes jobs on their own
      -- clock, and a cascade would drop an obligation nobody has delivered yet.
      -- The row therefore carries everything delivery needs.
      CREATE TABLE IF NOT EXISTS outbox (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        message_id TEXT NOT NULL UNIQUE,
        job_id INTEGER NOT NULL,
        attempt INTEGER NOT NULL,
        repository TEXT NOT NULL,
        subject_number INTEGER NOT NULL,
        outcome TEXT NOT NULL,
        note TEXT,
        status TEXT NOT NULL CHECK (status IN ('pending', 'sending', 'delivered', 'blocked', 'failed', 'canceled')),
        attempts INTEGER NOT NULL DEFAULT 0,
        available_at INTEGER NOT NULL,
        lease_expires_at INTEGER,
        created_at INTEGER NOT NULL,
        updated_at INTEGER NOT NULL,
        delivered_at INTEGER,
        context TEXT,
        last_error TEXT
      );
      CREATE INDEX IF NOT EXISTS outbox_claimable ON outbox(status, available_at, id);
      -- Process groups of agents this daemon spawned, so an incarnation that
      -- replaced one which left no finalizer behind can still reach its
      -- children. Keyed by pgid: the runner knows nothing else about them.
      CREATE TABLE IF NOT EXISTS agent_processes (
        pgid INTEGER PRIMARY KEY CHECK (pgid > 1),
        owner_id TEXT NOT NULL,
        started_at INTEGER NOT NULL
      );
      -- Additive, so the stamp stays 18: an older daemon ignores the table and
      -- loses only the hold it drives.
      CREATE TABLE IF NOT EXISTS operations (
        id INTEGER PRIMARY KEY,
        job_id INTEGER NOT NULL,
        attempt INTEGER NOT NULL,
        tool TEXT NOT NULL,
        class TEXT NOT NULL CHECK (class IN ('content', 'state', 'append')),
        input TEXT NOT NULL,
        state TEXT NOT NULL CHECK (state IN ('sent', 'landed', 'refused', 'unresolved')),
        receipt TEXT,
        error TEXT,
        sent_at INTEGER NOT NULL,
        settled_at INTEGER,
        released_at INTEGER
      );
      CREATE INDEX IF NOT EXISTS operations_job ON operations(job_id, attempt, id);
      -- Additive like operations: an older daemon ignores it and retains nothing.
      CREATE TABLE IF NOT EXISTS artifacts (
        id INTEGER PRIMARY KEY,
        job_id INTEGER NOT NULL,
        attempt INTEGER NOT NULL,
        path TEXT NOT NULL,
        state TEXT NOT NULL CHECK (state IN ('retained', 'rejected')),
        reason TEXT,
        bytes INTEGER,
        content BLOB,
        created_at INTEGER NOT NULL
      );
      CREATE INDEX IF NOT EXISTS artifacts_job ON artifacts(job_id, attempt, id);
      PRAGMA user_version = 18;
    `);
    // Ordered after the CREATE TABLE above, like the `deliveries` and `jobs`
    // ALTERs: a fresh table is created complete, and only one predating the
    // column reaches this.
    if (!hasColumn('daemon_owner', 'pid')) {
      database.exec('ALTER TABLE daemon_owner ADD COLUMN pid INTEGER');
    }
    // Backfilled from the outbox row that used to publish the question, so one
    // parked by the previous daemon keeps the boundary it was asked on. The old
    // row's own gate comes across with it: `attempts > 0` and a status other
    // than `blocked` were what proved the question reached the thread.
    if (!hasColumn('jobs', 'question_asked_at')) {
      database.exec('ALTER TABLE jobs ADD COLUMN question_asked_at INTEGER');
      database.exec(
        `UPDATE jobs SET question_asked_at =
           (SELECT created_at FROM outbox
            WHERE outbox.message_id = jobs.question_id
              AND outbox.attempts > 0 AND outbox.status <> 'blocked')
         WHERE question_id IS NOT NULL AND question_asked_at IS NULL`,
      );
    }
    if (!hasColumn('outbox', 'context')) {
      database.exec('ALTER TABLE outbox ADD COLUMN context TEXT');
    }
    // The comment the outbox used to post is gone, and with it the only reader
    // of this column.
    if (hasColumn('outbox', 'comment_url')) {
      database.exec('ALTER TABLE outbox DROP COLUMN comment_url');
    }
    // ! Condemned, not drained: no decoder exists for webhook bodies anymore,
    // ! so leaving one claimable kills the delivery worker on a defect per cycle.
    database.exec(
      `UPDATE deliveries
       SET status = 'failed', processed_at = unixepoch('subsec') * 1000,
           last_error = 'webhook transport removed'
       WHERE source = 'webhook' AND status IN ('pending', 'processing')`,
    );
  })();
};

const openDatabase = (path: string) =>
  Effect.try({
    try: () => {
      if (path !== ':memory:') mkdirSync(dirname(path), { recursive: true, mode: 0o700 });
      const database = new Database(path, { create: true, strict: true });
      migrate(database);
      database.exec(historySchema);
      database.exec(`CREATE TABLE IF NOT EXISTS operator_actions(
        key TEXT PRIMARY KEY, digest TEXT NOT NULL, job INTEGER NOT NULL, action TEXT NOT NULL,
        created INTEGER NOT NULL, receipt TEXT)`);
      if (
        !database
          .query("SELECT 1 FROM pragma_table_info('thread_liveness') WHERE name='origin'")
          .get()
      )
        database.exec('ALTER TABLE thread_liveness ADD COLUMN origin TEXT');
      installTasks(database);
      if (path !== ':memory:') {
        chmodSync(path, 0o600);
        for (const suffix of ['-wal', '-shm']) {
          if (existsSync(`${path}${suffix}`)) chmodSync(`${path}${suffix}`, 0o600);
        }
      }
      return database;
    },
    catch: (cause) => new QueueError({ operation: 'open', cause }),
  });

const attempt = <A>(operation: string, body: () => A) =>
  Effect.try({
    try: body,
    catch: (cause) => new QueueError({ operation, cause }),
  });

/**
 * Never throws. A throw here would dead-letter the row as an undecodable
 * payload, which this column is not part of; an unreadable answer policy means
 * nobody may answer, so the question expires instead of being lost.
 */
const decodeAnswerers = (stored: string | null | undefined): readonly string[] => {
  if (stored == null) return [];
  try {
    const parsed: unknown = JSON.parse(stored);
    return Array.isArray(parsed) ? parsed.filter((login) => typeof login === 'string') : [];
  } catch {
    return [];
  }
};

/** Never throws, for the reason `decodeAnswerers` does not. */
const grantOf = (stored: string | null | undefined): { grant?: Grant; grantUnreadable?: true } => {
  if (stored == null) return {};
  try {
    return { grant: Schema.decodeUnknownSync(GrantSchema)(JSON.parse(stored)) };
  } catch {
    return { grantUnreadable: true };
  }
};

/** Never throws, for the reason `grantOf` does not — and it records less. */
const narrowingOf = (stored: string | null | undefined): { narrowing?: GrantNarrowing } => {
  if (stored == null) return {};
  try {
    return { narrowing: Schema.decodeUnknownSync(GrantNarrowingSchema)(JSON.parse(stored)) };
  } catch {
    return {};
  }
};

type DeliveryRow = {
  readonly id: string;
  readonly source: DeliveryRecord['source'];
  readonly status: InboxStatus;
  readonly attempts: number;
  readonly receivedAt: number;
  readonly processedAt: number | null;
  readonly lastError: string | null;
  readonly body: string;
  readonly decision: string | null;
};

type DeliverySubject = Pick<DeliveryRecord, 'repository' | 'subject' | 'title' | 'threadReason'>;

/** What the operator recognizes a delivery by. Never throws: a body that will not decode names nothing. */
const describeBySource: Record<DeliverySource, (body: string) => DeliverySubject> = {
  notification: (body) => {
    let parsed: unknown;
    try {
      parsed = JSON.parse(body);
    } catch {
      return {};
    }
    const thread = Schema.decodeUnknownEither(NotificationThread)(parsed);
    if (Either.isLeft(thread)) return {};
    const subject = subjectRef(thread.right);
    return {
      repository: thread.right.repository.full_name,
      ...(subject === undefined ? {} : { subject }),
      title: thread.right.subject.title,
      threadReason: thread.right.reason,
    };
  },
};

const DELIVERY_ERROR_MAX_BYTES = 2048;

const decisionOf = (row: DeliveryRow): Pick<DeliveryRecord, 'decision' | 'decisionUnreadable'> => {
  if (row.decision === null)
    return row.status === 'failed' ? { decision: { decision: 'quarantined' } } : {};
  const decoded = Schema.decodeUnknownEither(IntakeDecisionSchema)(jsonOrText(row.decision));
  return Either.isRight(decoded) ? { decision: decoded.right } : { decisionUnreadable: true };
};

const describe = (row: DeliveryRow): DeliverySubject =>
  row.source === 'webhook' ? {} : describeBySource[row.source](row.body);

const deliveryOf = (row: DeliveryRow): DeliveryRecord => ({
  id: row.id,
  source: row.source,
  status: row.status,
  attempts: row.attempts,
  receivedAt: row.receivedAt,
  ...(row.processedAt === null ? {} : { processedAt: row.processedAt }),
  ...(row.lastError === null
    ? {}
    : { lastError: bounded(row.lastError, DELIVERY_ERROR_MAX_BYTES) }),
  ...decisionOf(row),
  ...describe(row),
});

const withOrigin = (work: WorkItem): WorkItem =>
  work.continuation && !work.origin ? { ...work, origin: 'missing' } : work;
const decodeJob = (row: JobRow): QueuedJob => ({
  id: row.id,
  work: withOrigin(Schema.decodeUnknownSync(WorkItemSchema)(JSON.parse(row.payload))),
  ...columnsOf(row),
});

/** Never throws: a payload that will not decode becomes an `UndecodableJob`. */
const inspectRow = (row: DetailedJobRow): JobRecord => {
  const details = detailsOf(row);
  let parsed: unknown;
  try {
    parsed = JSON.parse(row.payload);
  } catch (cause) {
    return undecodableOf(row, details, undefined, String(cause));
  }
  const work = Schema.decodeUnknownEither(WorkItemSchema)(parsed);
  return Either.isRight(work)
    ? { id: row.id, work: withOrigin(work.right), ...columnsOf(row), ...details }
    : undecodableOf(row, details, parsed, decodeIssues(work.left));
};

/**
 * Path first. The tree formatter opens with the whole schema's type literal, so
 * a byte bound on it cuts off the failing path of anything nested.
 */
const decodeIssues = (error: ParseResult.ParseError): string =>
  ParseResult.ArrayFormatter.formatErrorSync(error)
    .map(
      (issue) => `${issue.path.length === 0 ? '(root)' : issue.path.join('.')}: ${issue.message}`,
    )
    .join('\n');

const detailsOf = (
  row: DetailedJobRow,
): Pick<JobDetails, 'lastError' | 'createdAt' | 'updatedAt'> => ({
  ...(row.lastError === null ? {} : { lastError: row.lastError }),
  createdAt: row.createdAt,
  updatedAt: row.updatedAt,
});

const undecodableOf = (
  row: DetailedJobRow,
  details: Pick<JobDetails, 'lastError' | 'createdAt' | 'updatedAt'>,
  parsed: unknown,
  error: string,
): UndecodableJob => {
  const payload =
    typeof parsed === 'object' && parsed !== null ? (parsed as Record<string, unknown>) : {};
  const subject =
    typeof payload.subject === 'object' && payload.subject !== null
      ? (payload.subject as Record<string, unknown>)
      : {};
  return {
    id: row.id,
    ...columnsOf(row),
    ...details,
    undecodable: true,
    decodeError: bounded(error, DECODE_ERROR_MAX_BYTES),
    ...(typeof payload.repository === 'string' ? { repository: payload.repository } : {}),
    ...(Number.isInteger(subject.number) ? { subjectNumber: subject.number as number } : {}),
  };
};

const columnsOf = (row: JobRow): Omit<QueuedJob, 'id' | 'work'> => ({
  status: row.status,
  attempts: row.attempts,
  attemptsSpent: row.attempts - (row.retryBase ?? 0),
  createdAt: row.createdAt,
  // The migration backfills every existing row, so this coalesce is a floor
  // for a row inserted without one, not a path the upgrade leaves behind.
  readyAt: row.readyAt ?? row.createdAt,
  ...(row.outcome == null ? {} : { outcome: row.outcome }),
  ...(row.holdExpiresAt == null ? {} : { holdExpiresAt: row.holdExpiresAt }),
  ...(row.questionId == null
    ? {}
    : {
        questionId: row.questionId,
        questionAnswerers: decodeAnswerers(row.questionAnswerers),
      }),
  ...(row.workerId == null ? {} : { workerId: row.workerId }),
  ...(row.leaseExpiresAt == null ? {} : { leaseExpiresAt: row.leaseExpiresAt }),
  ...grantOf(row.grant),
  ...narrowingOf(row.narrowing),
});

type OwnerRow = {
  readonly ownerId: string;
  readonly pid: number | null;
  readonly heartbeatAt: number;
  readonly expiresAt: number;
};

/**
 * Whether an owner whose lease has lapsed may be displaced.
 *
 * ! The lease answers "has it stopped reporting", and a suspended laptop or a
 * ! stalled event loop answers yes while the daemon is still running jobs.
 * ! Taking the database from one there is what deletes its live run
 * ! directories and fails a job whose side effects have already landed.
 */
const ownerIsGone = (owner: OwnerRow, now: number): boolean => {
  // ! Recorded before the column existed — and a live owner's row gains a null
  // ! pid the moment an upgraded daemon migrates the table, so this is not
  // ! proof of absence. Only the grace may settle it, or the one daemon still
  // ! running the old code is displaced mid-job during the upgrade.
  if (owner.pid === null) return now - owner.expiresAt > DAEMON_TAKEOVER_GRACE_MS;
  if (!processAlive(owner.pid)) return true;
  return now - owner.expiresAt > DAEMON_TAKEOVER_GRACE_MS;
};

/**
 * Whether an existing row denies this process the database.
 *
 * A row naming our own pid cannot belong to another live process — either this
 * process wrote it, or a dead daemon's number was reassigned here. That test
 * sits ahead of the lease rather than inside `ownerIsGone`: a `bun --watch`
 * reload keeps the pid and runs no finalizer, so behind the lease it refuses
 * against its own row.
 */
const ownerDeniesClaim = (owner: OwnerRow, now: number): boolean => {
  if (owner.pid === process.pid) return false;
  return owner.expiresAt >= now || !ownerIsGone(owner, now);
};

const ownershipRefusal = (owner: OwnerRow, now: number): string =>
  `Another Lictor daemon owns this database: ${owner.pid === null ? 'pid unrecorded' : `pid ${owner.pid}`}, last heartbeat ${Math.round((now - owner.heartbeatAt) / 1000)}s ago. Stop it, or point LICTOR_DATABASE_PATH at a different state directory.`;

/**
 * Takes the ownership row, or throws if the row moved under the read that
 * allowed it.
 *
 * Separate from that read so the mismatch is reachable at all: every row the
 * read admits satisfies this `WHERE` — its two arms are the read's two against
 * the same `now` — so only a write landing between the two makes the count
 * zero, which a caller can arrange here and cannot there.
 */
export const claimOwnerRow = (database: Database, ownerId: string, now: number): void => {
  const result = database
    .query(
      `INSERT INTO daemon_owner (singleton, owner_id, heartbeat_at, expires_at, pid)
       VALUES (1, ?, ?, ?, ?)
       ON CONFLICT(singleton) DO UPDATE SET owner_id = excluded.owner_id,
         heartbeat_at = excluded.heartbeat_at, expires_at = excluded.expires_at,
         pid = excluded.pid
       WHERE daemon_owner.expires_at < ? OR daemon_owner.pid = ?`,
    )
    .run(ownerId, now, now + DAEMON_LEASE_MS, process.pid, now, process.pid);
  // The predicate decides, not the read above: two starters that both find the
  // owner gone reach here, and only one matches a lapsed lease. The pid arm
  // does not widen that — two starters are two processes, so only one of them
  // can match its own number.
  if (result.changes !== 1) throw new Error('Another Lictor daemon claimed this database first');
};

/**
 * Sends one signal to a recorded process group, reporting whether anything
 * there could still receive it.
 *
 * ! A recorded number need not still name what it named when written — the row
 * ! exists precisely because its writer may vanish without clearing it. The
 * ! group rather than the pid narrows that to reuse within one boot, and the
 * ! refused numbers close what it cannot: negated, 0 is this daemon's own group
 * ! and 1 is every process this user owns, and our own pid is the group a
 * ! daemon under `setsid`, systemd, or a shell job leads — measured as a
 * ! startup killed by its own SIGTERM. `bootedAt` rules out the rest.
 */
const signalGroup = (pgid: number, signal: 'SIGTERM' | 'SIGKILL'): boolean => {
  if (!Number.isInteger(pgid) || pgid < 2 || pgid === process.pid) return false;
  try {
    process.kill(-pgid, signal);
    return true;
  } catch (cause) {
    return (cause as NodeJS.ErrnoException).code !== 'ESRCH';
  }
};

/**
 * When this machine booted, as a floor on which a record still means anything.
 *
 * ! A pgid does not survive a reboot: the numbers restart, so a pre-boot row
 * ! names whatever the kernel handed its number to next — often a service
 * ! leading a group of its own, which is just what a group-directed signal
 * ! reaches. Rows this old are deleted unsignalled.
 *
 * Read from the wall clock, not `Clock`: the question is when the kernel's
 * process table was last empty, which no logical clock knows.
 */
const bootedAt = (): number => Date.now() - uptime() * 1000;

export class WorkQueue extends Effect.Service<WorkQueue>()('WorkQueue', {
  scoped: Effect.gen(function* () {
    const config = yield* LictorConfig;
    const database = yield* Effect.acquireRelease(openDatabase(config.databasePath), (connection) =>
      Effect.sync(() => connection.close()),
    );
    const startupTime = yield* Clock.currentTimeMillis;
    const ownerId = randomUUID();
    const displaced = yield* attempt(
      'read daemon ownership',
      () =>
        database
          .query(
            `SELECT owner_id AS ownerId, pid, heartbeat_at AS heartbeatAt, expires_at AS expiresAt
             FROM daemon_owner WHERE singleton = 1`,
          )
          .get() as OwnerRow | null,
    );
    /**
     * Kills whatever agents a previous incarnation left running.
     *
     * Every row present at startup belongs to one: the claim above established
     * that no other daemon may hold this database, and this one has spawned
     * nothing yet.
     *
     * ! Strictly before those agents' jobs go back to the queue. Requeueing
     * ! first is not a smaller version of this fix but a worse bug — it hands
     * ! the work to a second agent sooner, while the first is likeliest to
     * ! still be alive and writing to the same subject.
     */
    const reapOrphanedAgents = Effect.gen(function* () {
      const orphans = yield* attempt(
        'read orphaned agent processes',
        () =>
          database
            .query('SELECT pgid, started_at AS startedAt FROM agent_processes WHERE owner_id != ?')
            .all(ownerId) as readonly { readonly pgid: number; readonly startedAt: number }[],
      );
      if (orphans.length === 0) return;
      const booted = bootedAt();
      const live = orphans.filter((orphan) => orphan.startedAt >= booted);
      const signalled = live.filter((orphan) => signalGroup(orphan.pgid, 'SIGTERM'));
      yield* Effect.logWarning('Reaping agents a previous daemon left behind').pipe(
        Effect.annotateLogs({
          groups: orphans.length,
          stale: orphans.length - live.length,
          reached: signalled.length,
        }),
      );
      if (signalled.length > 0) {
        yield* Effect.sleep('2 seconds');
        for (const orphan of signalled) signalGroup(orphan.pgid, 'SIGKILL');
      }
      yield* attempt('clear orphaned agent processes', () =>
        database.query('DELETE FROM agent_processes WHERE owner_id != ?').run(ownerId),
      );
    });
    yield* Effect.acquireRelease(
      Effect.gen(function* () {
        if (displaced !== null && ownerDeniesClaim(displaced, startupTime)) {
          // Logged as well as failed: `QueueError` carries no message, so a
          // described cause names the statement and never the daemon holding
          // the directory — the one thing the operator has to act on.
          yield* Effect.logFatal(ownershipRefusal(displaced, startupTime));
          return yield* new QueueError({
            operation: 'claim daemon ownership',
            cause: undefined,
          });
        }
        yield* attempt('claim daemon ownership', () =>
          claimOwnerRow(database, ownerId, startupTime),
        );
        yield* reapOrphanedAgents;
      }),
      () =>
        attempt('release daemon ownership', () => {
          const now = Date.now();
          database.transaction(() => {
            database
              .query(
                `UPDATE attempts SET status = 'interrupted', finished_at = ?, error = 'daemon stopped'
                 WHERE status = 'running' AND job_id IN
                   (SELECT id FROM jobs WHERE status = 'running' AND worker_id = ?)`,
              )
              .run(now, ownerId);
            database
              .query(
                `UPDATE jobs SET status = 'interrupted', available_at = ?, claimed_at = NULL,
                   worker_id = NULL, lease_expires_at = NULL, interrupted_at = ?,
                   last_error = 'daemon stopped', updated_at = ?
                 WHERE status = 'running' AND worker_id = ?`,
              )
              .run(now, now, now, ownerId);
            database.query('DELETE FROM agent_processes WHERE owner_id = ?').run(ownerId);
            database.query('DELETE FROM daemon_owner WHERE owner_id = ?').run(ownerId);
          })();
        }).pipe(Effect.orElseSucceed(() => undefined)),
    );
    /**
     * The lease is not the only thing that strands a `running` row: a reload
     * displaces an owner whose leases are all still live, and waiting them out
     * leaves the job to `recoverStale` a minute later. Matched by worker
     * instead, which `worker_id = NULL` makes inert when there was nothing to
     * displace.
     */
    const strandedJobs = "status = 'running' AND (lease_expires_at < ? OR worker_id = ?)";
    const startupRecovered = yield* attempt('recover startup jobs', () =>
      database.transaction(() => {
        database.run("UPDATE task_wait SET next_probe=0 WHERE state='waiting' AND next_probe>0");
        database
          .query(
            `UPDATE attempts SET status = 'interrupted', finished_at = ?, error = 'process restarted'
             WHERE status = 'running' AND job_id IN
               (SELECT id FROM jobs WHERE ${strandedJobs})`,
          )
          .run(startupTime, startupTime, displaced?.ownerId ?? null);
        return database
          .query(
            `UPDATE jobs
             SET status = 'interrupted', available_at = ?, claimed_at = NULL,
                 worker_id = NULL, lease_expires_at = NULL,
                 interrupted_at = ?, last_error = 'process restarted', updated_at = ?
             WHERE ${strandedJobs}`,
          )
          .run(startupTime, startupTime, startupTime, startupTime, displaced?.ownerId ?? null)
          .changes;
      })(),
    );
    if (Number(startupRecovered) > 0) {
      yield* Effect.logWarning('Recovered interrupted work').pipe(
        Effect.annotateLogs({ interrupted: Number(startupRecovered) }),
      );
    }

    yield* attempt('recover startup deliveries', () =>
      database
        .query(
          `UPDATE deliveries SET status = 'pending', claimed_at = NULL,
             lease_expires_at = NULL, last_error = 'process restarted'
           WHERE status = 'processing'`,
        )
        .run(),
    );

    /**
     * ! Runs inside the caller's transaction, after its fence has thrown or
     * ! passed, and stores raw fields nothing has to interpret. Anything that
     * ! can throw here throws in the transaction that finishes the job: the
     * ! outcome rolls back, the lease lapses, and the agent runs again — which
     * ! is what a durable outbox exists to prevent.
     */
    const insertOutbox = (
      delivery: OutcomeDelivery,
      jobId: number,
      attemptNumber: number,
      now: number,
    ) => {
      const messageId = randomUUID();
      database
        .query(
          `INSERT INTO outbox (message_id, job_id, attempt, repository, subject_number,
             outcome, note, context, status, available_at, created_at, updated_at)
           VALUES (?, ?, ?, ?, ?, ?, ?, ?, 'pending', ?, ?, ?)`,
        )
        .run(
          messageId,
          jobId,
          attemptNumber,
          delivery.repository,
          delivery.subjectNumber,
          delivery.outcome,
          delivery.note ?? null,
          delivery.context === undefined ? null : JSON.stringify(delivery.context),
          now,
          now,
          now,
        );
      return messageId;
    };

    /**
     * Outbox rows for outcomes written in bulk over `jobs`, where the message
     * has to come out of the stored payload. A payload that cannot supply a
     * repository and a subject number is skipped rather than inserted: there is
     * nowhere to post it, and the claim admits exactly such rows so it can
     * dead-letter them.
     */
    const insertOutboxFromJobs = (
      outcome: JobOutcome,
      where: string,
      parameters: readonly (string | number)[],
      now: number,
    ) =>
      database
        .query(
          `INSERT INTO outbox (message_id, job_id, attempt, repository, subject_number,
             outcome, context, status, available_at, created_at, updated_at)
           SELECT lower(hex(randomblob(16))), id, attempts,
                  json_extract(payload, '$.repository'),
                  json_extract(payload, '$.subject.number'),
                  ?, json_extract(payload, '$.context'), 'pending', ?, ?, ?
           FROM jobs
           WHERE (${where})
             AND json_valid(payload)
             AND json_type(payload, '$.repository') = 'text'
             AND json_type(payload, '$.subject.number') = 'integer'`,
        )
        .run(outcome, now, now, now, ...parameters);

    const receiveDelivery = (delivery: ReceivedDelivery) =>
      Effect.gen(function* () {
        if (new TextEncoder().encode(delivery.body).byteLength > config.deliveryMaxBytes) {
          return yield* new QueueError({
            operation: 'receive delivery',
            cause: new Error('Delivery body exceeds configured maximum'),
          });
        }
        const now = yield* Clock.currentTimeMillis;
        return yield* attempt('receive delivery', () => {
          // A redelivery is a fresh arrival GitHub still owns, so `attempts` resets:
          // keeping the count condemns the row on its next claim without running it,
          // and the thread was marked read at receipt — the notification is gone.
          // Safe only because the branch requires `failed`: no live claim holds an
          // attempt number the reset would move out from under.
          const result = database
            .query(
              `INSERT INTO deliveries (id, event, body, source, status, received_at)
               VALUES (?, ?, ?, ?, 'pending', ?)
              ON CONFLICT(id) DO UPDATE SET event = excluded.event, body = excluded.body,
                source = excluded.source, status = 'pending', attempts = 0, claimed_at = NULL,
                processed_at = NULL, last_error = NULL, decision = NULL
              WHERE deliveries.status = 'failed'`,
            )
            .run(delivery.id, delivery.event, delivery.body, delivery.source, now);
          return { inserted: result.changes === 1 } as const;
        });
      });

    const claimDelivery = Effect.gen(function* () {
      const now = yield* Clock.currentTimeMillis;
      const outcome = yield* attempt('claim delivery', () =>
        database
          .transaction(() => {
            const row = database
              .query(
                `SELECT id, event, body, source, status, attempts FROM deliveries
                 WHERE status = 'pending' ORDER BY received_at, id LIMIT 1`,
              )
              .get() as InboxDelivery | null;
            if (row === null) return undefined;
            const attempts = row.attempts + 1;
            // `retryDelivery` and `recoverStaleDeliveries` read the budget only after
            // an attempt is spent, so a row returned to `pending` above the ceiling
            // runs once more unless the claim refuses it first.
            if (attempts > config.workerMaxAttempts) {
              database
                .query(
                  `UPDATE deliveries SET status = 'failed', claimed_at = NULL,
                     lease_expires_at = NULL, processed_at = ?,
                     last_error = 'attempt limit exhausted'
                   WHERE id = ? AND status = 'pending'`,
                )
                .run(now, row.id);
              return { condemned: row } as const;
            }
            database
              .query(
                `UPDATE deliveries SET status = 'processing', attempts = ?, claimed_at = ?,
                   lease_expires_at = ?
                 WHERE id = ? AND status = 'pending'`,
              )
              .run(attempts, now, now + DELIVERY_LEASE_MS, row.id);
            return { ...row, status: 'processing' as const, attempts };
          })
          .immediate(),
      );
      if (outcome !== undefined && 'condemned' in outcome) {
        // The caller only sees an empty claim and a delivery has no dead-letter
        // count, so this log is the sole trace of the drop.
        yield* Effect.logError('Refused a delivery past its attempt budget').pipe(
          Effect.annotateLogs({
            delivery: outcome.condemned.id,
            event: outcome.condemned.event,
            attempts: outcome.condemned.attempts,
          }),
        );
        return undefined;
      }
      return outcome;
    });

    const finishDelivery = (
      id: string,
      attempts: number,
      status: 'completed' | 'failed',
      error?: string,
      decision?: IntakeDecision,
    ) =>
      Effect.gen(function* () {
        const now = yield* Clock.currentTimeMillis;
        yield* attempt(CLAIM_FENCED_OPERATIONS.finish, () => {
          const result = database
            .query(
              `UPDATE deliveries SET status = ?, processed_at = ?, last_error = ?,
                 lease_expires_at = NULL, decision = ?
               WHERE id = ? AND status = 'processing' AND attempts = ?`,
            )
            .run(
              status,
              now,
              error ?? null,
              decision === undefined ? null : JSON.stringify(decision),
              id,
              attempts,
            );
          if (result.changes !== 1) throw new Error(`Delivery ${id} attempt ${attempts} is stale`);
        });
      });

    const retryDelivery = (
      id: string,
      attempts: number,
      error: string,
      terminalAfterAttempts = true,
    ) =>
      attempt(CLAIM_FENCED_OPERATIONS.retry, () => {
        const result = database
          .query(
            `UPDATE deliveries SET
               status = CASE WHEN attempts >= ? THEN 'failed' ELSE 'pending' END,
               attempts = ?,
               claimed_at = NULL,
               lease_expires_at = NULL,
               processed_at = CASE WHEN attempts >= ? THEN unixepoch('subsec') * 1000 ELSE NULL END,
               last_error = ?
             WHERE id = ? AND status = 'processing' AND attempts = ?`,
          )
          .run(
            terminalAfterAttempts ? config.workerMaxAttempts : Number.MAX_SAFE_INTEGER,
            // ! Opting out of the budget refunds the attempt, so `attempts` counts only
            // ! what this delivery's own processing spent. Without it a dead credential
            // ! burns one per cycle and `claimDelivery` condemns the whole inbox.
            terminalAfterAttempts ? attempts : attempts - 1,
            terminalAfterAttempts ? config.workerMaxAttempts : Number.MAX_SAFE_INTEGER,
            error,
            id,
            attempts,
          );
        if (result.changes !== 1) throw new Error(`Delivery ${id} attempt ${attempts} is stale`);
      });

    const heartbeatDelivery = (id: string, attempts: number) =>
      Effect.gen(function* () {
        const now = yield* Clock.currentTimeMillis;
        yield* attempt(CLAIM_FENCED_OPERATIONS.renew, () => {
          const result = database
            .query(
              `UPDATE deliveries SET lease_expires_at = ?
               WHERE id = ? AND status = 'processing' AND attempts = ?
                 AND lease_expires_at > ?`,
            )
            .run(now + DELIVERY_LEASE_MS, id, attempts, now);
          if (result.changes !== 1) throw new Error(`Delivery ${id} attempt ${attempts} is stale`);
        });
      });

    /**
     * Returns a delivery whose worker died mid-processing, on the same tick as
     * `recoverStale` does for jobs. The attempt budget, not the expiry, is what
     * condemns a row, so the terminal branch mirrors `retryDelivery`.
     *
     * A `NULL` lease never matches this, which is what the startup reset is
     * still for: it covers rows claimed before the column existed.
     */
    const recoverStaleDeliveries = (olderThan: number) =>
      Effect.gen(function* () {
        const now = yield* Clock.currentTimeMillis;
        return yield* attempt(
          'recover stale deliveries',
          () =>
            database
              .query(
                `UPDATE deliveries SET
                 status = CASE WHEN attempts >= ? THEN 'failed' ELSE 'pending' END,
                 claimed_at = NULL,
                 lease_expires_at = NULL,
                 processed_at = CASE WHEN attempts >= ? THEN ? ELSE NULL END,
                 last_error = 'delivery lease expired'
               WHERE status = 'processing' AND lease_expires_at < ?`,
              )
              .run(config.workerMaxAttempts, config.workerMaxAttempts, now, olderThan).changes,
        );
      });

    const deliveryStatus = (id: string) =>
      attempt(
        'inspect delivery',
        () =>
          database.query('SELECT status FROM deliveries WHERE id = ?').get(id) as {
            readonly status: InboxStatus;
          } | null,
      ).pipe(Effect.map((row) => row?.status));

    const OUTBOX_COLUMNS = `id, message_id AS messageId, job_id AS jobId, attempt, repository,
        subject_number AS subjectNumber, outcome, note, status, attempts,
        created_at AS createdAt, available_at AS availableAt,
        delivered_at AS deliveredAt, context,
        last_error AS lastError`;

    const claimOutbox = Effect.gen(function* () {
      const now = yield* Clock.currentTimeMillis;
      return yield* attempt('claim outbox message', () =>
        database
          .transaction(() => {
            const row = database
              .query(
                `SELECT ${OUTBOX_COLUMNS},
                   (SELECT CASE WHEN json_valid(payload) THEN json_extract(payload,'$.reactions') END
                    FROM jobs WHERE jobs.id = outbox.job_id) AS reactions
                 FROM outbox
                 WHERE status = 'pending' AND available_at <= ?
                 ORDER BY available_at, id LIMIT 1`,
              )
              .get(now) as OutboxRow | null;
            if (row === null) return undefined;
            const attempts = row.attempts + 1;
            database
              .query(
                `UPDATE outbox SET status = 'sending', attempts = ?, lease_expires_at = ?,
                   updated_at = ?
                 WHERE id = ? AND status = 'pending'`,
              )
              .run(attempts, now + OUTBOX_LEASE_MS, now, row.id);
            return decodeOutbox({ ...row, status: 'sending', attempts });
          })
          .immediate(),
      );
    });

    const deliverOutbox = (id: number, attempts: number) =>
      Effect.gen(function* () {
        const now = yield* Clock.currentTimeMillis;
        yield* attempt(OUTBOX_FENCED_OPERATIONS.finish, () => {
          const result = database
            .query(
              `UPDATE outbox SET status = 'delivered', delivered_at = ?, updated_at = ?,
                 lease_expires_at = NULL, last_error = NULL
               WHERE id = ? AND status = 'sending' AND attempts = ?`,
            )
            .run(now, now, id, attempts);
          if (result.changes !== 1)
            throw new Error(`Outbox message ${id} attempt ${attempts} is stale`);
        });
      });

    /** Terminal without delivery: policy forbids the comment, or the budget ran out. */
    const finishOutbox = (
      id: number,
      attempts: number,
      status: 'blocked' | 'failed',
      error: string,
    ) =>
      Effect.gen(function* () {
        const now = yield* Clock.currentTimeMillis;
        yield* attempt(OUTBOX_FENCED_OPERATIONS.finish, () => {
          const result = database
            .query(
              `UPDATE outbox SET status = ?, updated_at = ?, lease_expires_at = NULL,
                 last_error = ?
               WHERE id = ? AND status = 'sending' AND attempts = ?`,
            )
            .run(status, now, error, id, attempts);
          if (result.changes !== 1)
            throw new Error(`Outbox message ${id} attempt ${attempts} is stale`);
        });
      });

    const retryOutbox = (
      id: number,
      attempts: number,
      error: string,
      availableAt: number,
      countsAttempt = true,
    ) =>
      Effect.gen(function* () {
        const now = yield* Clock.currentTimeMillis;
        yield* attempt(OUTBOX_FENCED_OPERATIONS.retry, () => {
          const result = database
            .query(
              `UPDATE outbox SET
                 status = CASE WHEN attempts >= ? THEN 'failed' ELSE 'pending' END,
                 attempts = ?, available_at = ?, lease_expires_at = NULL, updated_at = ?,
                 last_error = ?
               WHERE id = ? AND status = 'sending' AND attempts = ?`,
            )
            .run(
              // Refunding the attempt keeps a dead credential from spending the
              // whole budget while the daemon-wide breaker is latched.
              countsAttempt ? OUTBOX_MAX_ATTEMPTS : Number.MAX_SAFE_INTEGER,
              countsAttempt ? attempts : attempts - 1,
              availableAt,
              now,
              error,
              id,
              attempts,
            );
          if (result.changes !== 1)
            throw new Error(`Outbox message ${id} attempt ${attempts} is stale`);
        });
      });

    /**
     * ! Returned to `pending`, never failed outright: the request that lost its
     * ! lease may have reached GitHub. A resend converges rather than
     * ! duplicating, because the sender reconciles the whole reaction set.
     */
    const recoverStaleOutbox = (olderThan: number) =>
      Effect.gen(function* () {
        const now = yield* Clock.currentTimeMillis;
        return yield* attempt(
          'recover stale outbox messages',
          () =>
            database
              .query(
                `UPDATE outbox SET
                 status = CASE WHEN attempts >= ? THEN 'failed' ELSE 'pending' END,
                 lease_expires_at = NULL, available_at = ?, updated_at = ?,
                 last_error = 'sender interrupted'
               WHERE status = 'sending' AND lease_expires_at < ?`,
              )
              .run(OUTBOX_MAX_ATTEMPTS, now, now, olderThan).changes,
        );
      });

    /**
     * The row's state as it stands now, for a sender about to make a request it
     * cannot take back. The fenced write afterwards catches a lost claim, but
     * only once the reaction is already on the thread.
     *
     * ! Reports which case it is, never a bare boolean. `canceled` means the
     * ! operator replaced this outcome and it must never send; anything else
     * ! means another pass owns the row and still owes it. Collapsed into one
     * ! answer, a lease this sender keeps losing reads as an operator action
     * ! and the message quietly stops being delivered.
     */
    const outboxHeld = (id: number, attempts: number) =>
      attempt(
        'inspect outbox message',
        () =>
          (database.query('SELECT status, attempts FROM outbox WHERE id = ?').get(id) as {
            status: OutboxStatus;
            attempts: number;
          } | null) ?? undefined,
      ).pipe(
        Effect.map((row) => ({
          held: row?.status === 'sending' && row.attempts === attempts,
          superseded: row?.status === 'canceled',
          status: row?.status,
        })),
      );

    const outboxFor = (jobId: number) =>
      attempt('list outbox messages', () =>
        (
          database
            .query(`SELECT ${OUTBOX_COLUMNS} FROM outbox WHERE job_id = ? ORDER BY id`)
            .all(jobId) as OutboxRow[]
        ).map(decodeOutbox),
      );

    /**
     * Newest activity already turned into work for one notification thread.
     *
     * ! Not an optimisation. A notification says a thread changed, never which
     * ! comment changed it, so the qualifier scans comments newer than this to
     * ! find the one that mentioned her. Without it the only available anchor is
     * ! `latest_comment_url`, which points at the newest comment rather than the
     * ! triggering one — two comments inside one poll window would then be
     * ! attributed to the wrong author, and the sender check would run against a
     * ! sender who never mentioned anybody.
     */
    const notificationCursor = (threadId: string) =>
      attempt(
        'read notification cursor',
        () =>
          database
            .query(
              'SELECT last_activity_at AS lastActivityAt FROM notification_cursors WHERE thread_id = ?',
            )
            .get(threadId) as { readonly lastActivityAt: number } | null,
      ).pipe(Effect.map((row) => row?.lastActivityAt));

    const advanceNotificationCursor = (threadId: string, lastActivityAt: number) =>
      Effect.gen(function* () {
        const now = yield* Clock.currentTimeMillis;
        yield* attempt('advance notification cursor', () => {
          database
            .query(
              `INSERT INTO notification_cursors (thread_id, last_activity_at, updated_at)
               VALUES (?, ?, ?)
               ON CONFLICT(thread_id) DO UPDATE SET
                 last_activity_at = MAX(notification_cursors.last_activity_at, excluded.last_activity_at),
                 updated_at = excluded.updated_at`,
            )
            .run(threadId, lastActivityAt, now);
        });
      });

    /**
     * `Last-Modified` from the most recent successful poll.
     *
     * Replayed back as `If-Modified-Since`, whose 304 costs nothing against the
     * rate limit. Durable rather than in-memory so a restart does not re-read
     * the whole notification list against the budget.
     */
    const pollerCursor = attempt(
      'read poller cursor',
      () =>
        database
          .query('SELECT last_modified AS lastModified FROM poller_state WHERE singleton = 1')
          .get() as {
          readonly lastModified: string | null;
        } | null,
    ).pipe(Effect.map((row) => row?.lastModified ?? undefined));

    const setPollerCursor = (lastModified: string) =>
      attempt('write poller cursor', () => {
        database
          .query(
            `INSERT INTO poller_state (singleton, last_modified) VALUES (1, ?)
             ON CONFLICT(singleton) DO UPDATE SET last_modified = excluded.last_modified`,
          )
          .run(lastModified);
      });

    const rememberMessages = (
      repository: string,
      number: number,
      records: readonly import('../work-item.ts').TriggerRecord[],
      jobId?: number,
    ) =>
      attempt('remember messages', () =>
        database.transaction(() => remember(database, repository, number, records, jobId))(),
      );
    const history = (filter: typeof HistoryFilter.Type) =>
      attempt('search history', () => search(database, filter));
    const enqueue = (
      input: WorkItem,
      maxDepth = 10_000,
      approvalExpiryMs?: number,
      submission?: { key: string; digest: string },
    ) =>
      Effect.gen(function* () {
        const now = yield* Clock.currentTimeMillis;
        return yield* attempt(
          'enqueue',
          database.transaction(() => {
            let work = input;
            if (work.continuation) {
              const row = database
                .query(
                  'SELECT origin,expires_at AS expiry FROM thread_liveness WHERE repository=? AND subject_kind=? AND subject_number=?',
                )
                .get(work.repository.toLowerCase(), work.subject.kind, work.subject.number) as {
                origin: string | null;
                expiry: number;
              } | null;
              const origin = row?.origin ? JSON.parse(row.origin) : 'missing';
              work = { ...work, origin: row && row.expiry <= now ? 'expired' : origin };
            }
            // `fromThisDelivery`: a retry of the delivery that inserted the row on
            // an attempt that did not finish is the job's origin, not a duplicate.
            // Its own row is preferred when another job holds the interaction.
            const existing = database
              .query(
                `SELECT id, delivery_id AS deliveryId FROM jobs
               WHERE delivery_id = ? OR interaction_id = ?
               ORDER BY delivery_id = ? DESC, id LIMIT 1`,
              )
              .get(work.deliveryId, work.interactionId, work.deliveryId) as {
              id: number;
              deliveryId: string;
            } | null;
            if (existing !== null)
              return {
                jobId: existing.id,
                inserted: false,
                fromThisDelivery: existing.deliveryId === work.deliveryId,
              } as const;
            const active = database
              .query(`SELECT COUNT(*) AS count FROM jobs WHERE ${COUNTED_JOBS_WHERE}`)
              .get() as { count: number };
            if (active.count >= maxDepth) throw new QueueFull({ limit: maxDepth });
            const holdExpiresAt =
              work.approvalRequired === true && approvalExpiryMs !== undefined
                ? now + approvalExpiryMs
                : null;
            const result = database
              .query(
                `INSERT INTO jobs
                (delivery_id, interaction_id, payload, status, available_at, created_at, updated_at,
                 ready_at, hold_expires_at)
               VALUES (?, ?, ?, 'pending', ?, ?, ?, ?, ?)
               ON CONFLICT DO NOTHING`,
              )
              .run(
                work.deliveryId,
                work.interactionId,
                JSON.stringify(work),
                now,
                now,
                now,
                now,
                holdExpiresAt,
              );
            const row = database
              .query('SELECT id FROM jobs WHERE delivery_id = ? OR interaction_id = ?')
              .get(work.deliveryId, work.interactionId) as { id: number };
            if (submission) {
              // A competing action using the same key must roll back this job too.
              database
                .query("INSERT INTO operator_actions VALUES(?,?,?,'operator.submit',?,?)")
                .run(
                  submission.key,
                  submission.digest,
                  row.id,
                  now,
                  JSON.stringify({ jobId: row.id }),
                );
            }
            if (result.changes && work.trigger)
              remember(
                database,
                work.repository,
                work.subject.number,
                [work.trigger],
                row.id,
                work.origin,
              );
            return {
              jobId: row.id,
              inserted: result.changes === 1,
              fromThisDelivery: result.changes === 1,
            } as const;
          }),
        );
      });

    /** Without `approvalExpiryMs`, a hold this arms is dated from `ready_at`. */
    const claimFor = (workerId: string, approvalExpiryMs?: number) =>
      Effect.gen(function* () {
        const now = yield* Clock.currentTimeMillis;
        const held: number[] = [];
        const claimed = yield* attempt('claim', () =>
          database
            .transaction(() => {
              for (;;) {
                // ! An approval-required job is never claimable on age alone. It
                // ! used to be, and the claim then walked it into the worker's
                // ! policy gate, which failed it into a status `job.approve` will
                // ! not accept — so ageing out an unapproved job destroyed the
                // ! operator's ability to approve it. Expiry belongs to
                // ! `maintenance`, which finishes the row without claiming it.
                const row = database
                  .query(
                    `SELECT id, payload, status, attempts, retry_base AS retryBase, created_at AS createdAt,
                      ready_at AS readyAt, grant, narrowing
               FROM jobs
               WHERE status IN ('pending', 'retry', 'interrupted') AND available_at <= ?
                 AND question_id IS NULL
                 AND NOT EXISTS(SELECT 1 FROM task_wait w WHERE w.job=jobs.id AND state='waiting')
                 AND NOT EXISTS (SELECT 1 FROM task_tree t JOIN jobs p ON p.id=t.parent WHERE t.job=jobs.id AND p.status IN ('pending','retry','running','interrupted') AND t.expires>?)
                 AND NOT EXISTS (SELECT 1 FROM task_tree t JOIN task_tree sibling ON sibling.root=t.root JOIN jobs active ON active.id=sibling.job WHERE t.job=jobs.id AND active.status='running')
                 AND ${UNHELD_JOBS_WHERE}
               ORDER BY available_at, id
               LIMIT 1`,
                  )
                  .get(now, now) as JobRow | null;
                if (row === null) return undefined;

                const attemptNumber = row.attempts + 1;
                if (attemptNumber - (row.retryBase ?? 0) > config.workerMaxAttempts) {
                  insertOutboxFromJobs('failed', 'id = ?', [row.id], now);
                  database
                    .query(
                      `UPDATE jobs SET status = 'dead_letter', outcome = 'failed', failed_at = ?,
                     updated_at = ?, last_error = 'attempt limit exhausted' WHERE id = ?`,
                    )
                    .run(now, now, row.id);
                  return undefined;
                }
                let decoded: QueuedJob;
                try {
                  decoded = decodeJob({ ...row, status: 'running', attempts: attemptNumber });
                } catch {
                  // A payload that fails the schema may still carry a repository
                  // and a subject number, and that is all a message needs. The
                  // insert's own guards skip the rows where it does not.
                  insertOutboxFromJobs('failed', 'id = ?', [row.id], now);
                  database
                    .query(
                      `UPDATE jobs SET status = 'dead_letter', outcome = 'failed', failed_at = ?,
                     updated_at = ?, last_error = 'invalid stored payload' WHERE id = ?`,
                    )
                    .run(now, now, row.id);
                  return undefined;
                }
                // After the budget check, so an exhausted job dead-letters rather
                // than waits on an operator for a run it could never have.
                if (
                  database
                    .query(`SELECT 1 FROM jobs WHERE id = ? AND ${UNSETTLED_APPEND_WHERE}`)
                    .get(row.id) !== null
                ) {
                  database
                    .query(
                      `UPDATE jobs SET status = 'pending',
                       payload = json_set(payload, '$.approvalRequired', json('true')),
                       hold_expires_at = ?, last_error = ?, updated_at = ?
                     WHERE id = ?`,
                    )
                    .run(
                      approvalExpiryMs === undefined ? null : now + approvalExpiryMs,
                      UNSETTLED_HOLD_REASON,
                      now,
                      row.id,
                    );
                  held.push(row.id);
                  continue;
                }
                const follow = decoded.work.followUp;
                const prior = follow
                  ? database
                      .query<{ output: string }, [number]>(
                        "SELECT a.output FROM attempts a JOIN jobs p ON p.id=a.job_id AND p.attempts=a.number WHERE p.id=? AND p.outcome='completed' AND a.status='completed'",
                      )
                      .get(follow.parent)
                  : null;
                if (
                  (follow && !prior?.output) ||
                  !reserve(database, row.id, attemptNumber, now, config.autonomousTokens ?? 0)
                ) {
                  insertOutboxFromJobs('failed', 'id = ?', [row.id], now);
                  database.run(
                    "UPDATE jobs SET status='dead_letter', outcome='failed',failed_at=?, updated_at=?,last_error='root budget unavailable or expired' WHERE id=?",
                    [now, now, row.id],
                  );
                  continue;
                }
                database
                  .query(
                    `UPDATE jobs
               SET status = 'running', attempts = ?, claimed_at = ?, updated_at = ?,
                   worker_id = ?, lease_expires_at = ?
               WHERE id = ?`,
                  )
                  .run(attemptNumber, now, now, workerId, now + WORKER_LEASE_MS, row.id);
                database
                  .query(
                    `INSERT INTO attempts (job_id, number, status, started_at)
               VALUES (?, ?, 'running', ?)`,
                  )
                  .run(row.id, attemptNumber, now);

                return {
                  ...decoded,
                  ...(follow && prior
                    ? {
                        work: {
                          ...decoded.work,
                          followUp: { ...follow, parentResult: bounded(prior.output, 4096) },
                        },
                      }
                    : {}),
                  workerId,
                  leaseExpiresAt: now + WORKER_LEASE_MS,
                };
              }
            })
            .immediate(),
        );
        for (const jobId of held) {
          yield* Effect.logWarning(
            'Held queued work on an operation whose outcome is unknown',
          ).pipe(Effect.annotateLogs({ job: jobId }));
        }
        return claimed;
      });
    const claim = claimFor(ownerId);

    const heartbeat = (jobId: number, attemptNumber: number, workerId: string) =>
      Effect.gen(function* () {
        const now = yield* Clock.currentTimeMillis;
        yield* attempt('renew job lease', () => {
          const result = database
            .query(
              `UPDATE jobs SET lease_expires_at = ?, updated_at = ?
               WHERE id = ? AND status = 'running' AND attempts = ? AND worker_id = ?
                 AND lease_expires_at > ?`,
            )
            .run(now + WORKER_LEASE_MS, now, jobId, attemptNumber, workerId, now);
          if (result.changes !== 1)
            throw new Error(`Job ${jobId} attempt ${attemptNumber} is stale`);
        });
      });

    /**
     * ! `grant IS NULL` is what makes the mint once: a later attempt writing a
     * ! grant derived from policy edited since would replace the ceiling with
     * ! the widening it exists to block. A lost race is not an error — the row
     * ! already holds a grant, read back on the next claim.
     */
    const recordGrant = (
      jobId: number,
      attemptNumber: number,
      workerId: string,
      grant: Grant,
    ): Effect.Effect<boolean, QueueError> =>
      Effect.gen(function* () {
        const now = yield* Clock.currentTimeMillis;
        return yield* attempt(
          'record job grant',
          () =>
            database
              .query(
                `UPDATE jobs SET grant = ?, updated_at = ?
               WHERE id = ? AND status = 'running' AND attempts = ? AND worker_id = ?
                 AND grant IS NULL`,
              )
              .run(JSON.stringify(grant), now, jobId, attemptNumber, workerId).changes === 1,
        );
      });

    /**
     * What the running attempt lost to a tightening, or `undefined` to clear a
     * record a corrected policy has made false.
     *
     * Overwrites, where `recordGrant` refuses to: this describes the attempt in
     * flight rather than the authorization, and the authorization it is read
     * beside is the column that must not move.
     */
    const recordNarrowing = (
      jobId: number,
      attemptNumber: number,
      workerId: string,
      narrowing: GrantNarrowing | undefined,
    ): Effect.Effect<boolean, QueueError> =>
      Effect.gen(function* () {
        const now = yield* Clock.currentTimeMillis;
        return yield* attempt(
          'record job narrowing',
          () =>
            database
              .query(
                `UPDATE jobs SET narrowing = ?, updated_at = ?
               WHERE id = ? AND status = 'running' AND attempts = ? AND worker_id = ?`,
              )
              .run(
                narrowing === undefined ? null : JSON.stringify(narrowing),
                now,
                jobId,
                attemptNumber,
                workerId,
              ).changes === 1,
        );
      });

    /**
     * Records a spawned agent's process group against this owner.
     *
     * Written before the agent can outlive the incarnation that started it, and
     * read only by the next incarnation's takeover. A row that is never removed
     * costs a signal to a group that is already gone; one that is never written
     * costs an agent nothing can reach.
     */
    const registerAgentProcess = (pgid: number) =>
      Effect.gen(function* () {
        const now = yield* Clock.currentTimeMillis;
        yield* attempt('register agent process', () =>
          database
            .query(
              `INSERT INTO agent_processes (pgid, owner_id, started_at) VALUES (?, ?, ?)
               ON CONFLICT(pgid) DO UPDATE SET owner_id = excluded.owner_id,
                 started_at = excluded.started_at`,
            )
            .run(pgid, ownerId, now),
        );
      });

    const forgetAgentProcess = (pgid: number) =>
      attempt('forget agent process', () =>
        database.query('DELETE FROM agent_processes WHERE pgid = ?').run(pgid),
      );

    const heartbeatDaemon = Effect.gen(function* () {
      const now = yield* Clock.currentTimeMillis;
      yield* attempt('renew daemon ownership', () => {
        const result = database
          .query('UPDATE daemon_owner SET heartbeat_at = ?, expires_at = ? WHERE owner_id = ?')
          .run(now, now + DAEMON_LEASE_MS, ownerId);
        if (result.changes !== 1) throw new Error('Daemon ownership was lost');
      });
    });

    const complete = (
      jobId: number,
      attemptNumber: number,
      output: string,
      delivery?: OutcomeDelivery,
    ) =>
      Effect.gen(function* () {
        const now = yield* Clock.currentTimeMillis;
        yield* attempt('complete', () =>
          database.transaction(() => {
            const result = database
              .query(
                `UPDATE jobs SET status = 'completed', outcome = 'completed',
                   completed_at = ?, updated_at = ?
                 WHERE id = ? AND status = 'running' AND attempts = ?`,
              )
              .run(now, now, jobId, attemptNumber);
            if (result.changes !== 1) {
              throw new Error(`Job ${jobId} attempt ${attemptNumber} is stale`);
            }
            database
              .query(
                `UPDATE attempts SET status = 'completed', finished_at = ?, output = ?
                 WHERE job_id = ? AND number = ? AND status = 'running'`,
              )
              .run(now, output, jobId, attemptNumber);
            if (delivery !== undefined) insertOutbox(delivery, jobId, attemptNumber, now);
          })(),
        );
      });

    const fail = (
      jobId: number,
      attemptNumber: number,
      error: string,
      retryAt?: number,
      outcome: JobOutcome = 'failed',
      delivery?: OutcomeDelivery,
    ) =>
      Effect.gen(function* () {
        const now = yield* Clock.currentTimeMillis;
        const status: JobStatus = retryAt === undefined ? 'failed' : 'retry';
        yield* attempt('fail', () =>
          database.transaction(() => {
            database.run(
              'UPDATE token_usage SET tokens=0 WHERE job=? AND attempt=? AND launched=0 AND tokens IS NULL',
              [jobId, attemptNumber],
            );
            const result = database
              .query(
                `UPDATE jobs
                 SET status = ?, available_at = ?, claimed_at = NULL, last_error = ?,
                     failed_at = ?, retry_at = ?, updated_at = ?, outcome = ?
                 WHERE id = ? AND status = 'running' AND attempts = ?`,
              )
              .run(
                status,
                retryAt ?? now,
                error,
                retryAt === undefined ? now : null,
                retryAt ?? null,
                now,
                // A row going back to `retry` has not finished, so it carries no
                // outcome yet — the next attempt decides it.
                retryAt === undefined ? outcome : null,
                jobId,
                attemptNumber,
              );
            if (result.changes !== 1) {
              throw new Error(`Job ${jobId} attempt ${attemptNumber} is stale`);
            }
            database
              .query(
                `UPDATE attempts SET status = 'failed', finished_at = ?, error = ?
                 WHERE job_id = ? AND number = ? AND status = 'running'`,
              )
              .run(now, error, jobId, attemptNumber);
            // A row going back to `retry` has not finished, so it owes the
            // thread nothing yet — inserting here posts once per attempt.
            if (delivery !== undefined && retryAt === undefined)
              insertOutbox(delivery, jobId, attemptNumber, now);
          })(),
        );
      });

    /**
     * Parks a job on the question it asked instead of finishing it. The row
     * stays `pending`, the status the approval hold already uses; `question_id`
     * is the whole difference between a job waiting for an answer and one that
     * has simply not run yet, and it is what the claim skips on.
     *
     * ! The attempt that asked is spent and stays spent. Waiting costs no
     * ! further attempt, but the agent ran to produce the question — refunding
     * ! it would let one job ask without bound.
     *
     * `undefined`, parking nothing, when another job on the subject still
     * waits on a live question: the caller finishes this one instead.
     */
    const park = (input: {
      readonly jobId: number;
      readonly attemptNumber: number;
      readonly repository: string;
      readonly subjectNumber: number;
      /** The question, recorded for the operator. The agent published its own. */
      readonly question: string;
      /** Logins allowed to answer, fixed here rather than resolved on reply. */
      readonly answerers: readonly string[];
      /**
       * When the question became visible on the thread — the agent's comment,
       * not this write. It is the whole gate on answering: a question the
       * thread never saw must not consume the next trusted reply as its answer,
       * so nothing posted before this instant can answer it and a park without
       * one is refused.
       */
      readonly askedAt: number;
      readonly expiresAt: number;
    }) =>
      Effect.gen(function* () {
        const now = yield* Clock.currentTimeMillis;
        return yield* attempt('park', () =>
          database.transaction((): string | undefined => {
            const sameSubject = `SELECT j.id FROM jobs self, jobs j
                 WHERE self.id = ? AND json_valid(self.payload) AND j.id != self.id
                   AND ${ASKED_QUESTION_WHERE}
                   AND lower(json_extract(j.payload, '$.repository'))
                     = lower(json_extract(self.payload, '$.repository'))
                   AND json_extract(j.payload, '$.subject.kind')
                     = json_extract(self.payload, '$.subject.kind')
                   AND json_extract(j.payload, '$.subject.number')
                     = json_extract(self.payload, '$.subject.number')`;
            // An expired question the sweep has not reached is retired here, as
            // the sweep would, rather than left answerable beside this one.
            const expiredWhere = `id IN (${sameSubject} AND j.hold_expires_at < ?)`;
            insertOutboxFromJobs('unanswered', expiredWhere, [input.jobId, now], now);
            database
              .query(`UPDATE jobs SET ${UNANSWERED_SET} WHERE ${expiredWhere}`)
              .run(now, now, input.jobId, now);
            const contested = database.query(`${sameSubject} LIMIT 1`).get(input.jobId);
            if (contested != null) return undefined;
            // Minted here: the daemon sends nothing for a parked job, so no
            // message id exists for a resumed answer to name the question by.
            const questionId = randomUUID();
            const result = database
              .query(
                `UPDATE jobs
                 SET status = 'pending', outcome = NULL, question_id = ?, question_answerers = ?,
                     question_asked_at = ?, hold_expires_at = ?, available_at = ?,
                     claimed_at = NULL, worker_id = NULL,
                     lease_expires_at = NULL, retry_at = NULL, failed_at = NULL,
                     last_error = ?, updated_at = ?
                 WHERE id = ? AND status = 'running' AND attempts = ?`,
              )
              .run(
                questionId,
                JSON.stringify(input.answerers),
                input.askedAt,
                input.expiresAt,
                now,
                input.question,
                now,
                input.jobId,
                input.attemptNumber,
              );
            if (result.changes !== 1) {
              throw new Error(`Job ${input.jobId} attempt ${input.attemptNumber} is stale`);
            }
            database
              .query(
                `UPDATE attempts SET status = 'failed', finished_at = ?, error = ?
                 WHERE job_id = ? AND number = ? AND status = 'running'`,
              )
              .run(now, input.question, input.jobId, input.attemptNumber);
            return questionId;
          })(),
        );
      });

    /**
     * Resumes a parked job on an answer to the question it is waiting on.
     *
     * ! Fenced on `question_id`, which is what stops a redelivered answer
     * ! starting a second run: the first clears it and every later one matches
     * ! nothing. `ready_at` resets for the reason `approve` resets it — time
     * ! spent waiting on a person must not age the job out on its next claim.
     *
     * Only `answerUrl` enters the payload. Leaving `sender`, `reasons` and
     * `continuation` alone is what keeps an answer from widening the authority
     * of the turn that asked.
     */
    const answerQuestion = (input: {
      readonly history?: {
        repository: string;
        number: number;
        records: readonly import('../work-item.ts').TriggerRecord[];
      };
      readonly jobId: number;
      readonly questionId: string;
      readonly answerUrl: string;
    }) =>
      Effect.gen(function* () {
        const now = yield* Clock.currentTimeMillis;
        return yield* attempt('answer question', () =>
          database.transaction(() => {
            const changed =
              database
                .query(
                  `UPDATE jobs
                 SET question_id = NULL, question_answerers = NULL, question_asked_at = NULL,
                     hold_expires_at = NULL,
                     ready_at = ?, available_at = ?, last_error = NULL, updated_at = ?,
                     payload = json_set(payload, '$.answerUrl', ?)
                 WHERE id = ? AND status = 'pending' AND question_id = ? AND json_valid(payload)
                   AND (hold_expires_at IS NULL OR hold_expires_at >= ?)`,
                )
                .run(now, now, now, input.answerUrl, input.jobId, input.questionId, now).changes ===
              1;
            if (changed && input.history)
              remember(
                database,
                input.history.repository,
                input.history.number,
                input.history.records,
                input.jobId,
              );
            return changed;
          })(),
        );
      });

    /**
     * The question a subject is waiting on, if any. Read before qualification
     * so an answer is recognised in the pass that would otherwise advance the
     * notification cursor past it.
     *
     * ! Gated on the question having been *sent*, not on the daemon having
     * ! recorded it. Consuming a comment as an answer destroys it as work, so a
     * ! question nobody could have seen — never claimed, or refused by a
     * ! repository that withholds `comment` — must match nothing. A POST whose
     * ! response was lost did reach the thread, though, and keying on
     * ! `delivered_at` would hide it for a whole backoff and then stamp a time
     * ! after its answer, losing that answer for good. `created_at` is the park
     * ! instant, always at or before the post, so it can reject no real answer;
     * ! the reverse cost is one comment written before the first send.
     */
    const pendingQuestion = (
      repository: string,
      subjectKind: 'issue' | 'pull_request',
      subjectNumber: number,
    ) =>
      attempt('read pending question', () => {
        const row = database
          .query(
            `SELECT j.id AS jobId, j.question_id AS questionId,
               j.question_answerers AS answerers, j.question_asked_at AS askedAt,
               j.hold_expires_at AS expiresAt
             FROM jobs j
             WHERE ${ASKED_QUESTION_WHERE}
               AND lower(json_extract(j.payload, '$.repository')) = ?
               AND json_extract(j.payload, '$.subject.kind') = ?
               AND json_extract(j.payload, '$.subject.number') = ?
             ORDER BY j.id DESC LIMIT 1`,
          )
          .get(repository.toLowerCase(), subjectKind, subjectNumber) as
          | {
              readonly jobId: number;
              readonly questionId: string;
              readonly answerers: string | null;
              readonly askedAt: number;
              readonly expiresAt: number | null;
            }
          | null
          | undefined;
        return row == null
          ? undefined
          : {
              jobId: row.jobId,
              questionId: row.questionId,
              answerers: decodeAnswerers(row.answerers),
              askedAt: row.askedAt,
              ...(row.expiresAt == null ? {} : { expiresAt: row.expiresAt }),
            };
      });

    /**
     * Whether a live question is parked on this number, of either kind — issues
     * and pull requests share one. An expired one the sweep has not reached is
     * failed `unanswered` first, as `park` does: qualification would still take
     * an answer for it, while the prompt already offers `needs_input` again.
     */
    const questionWaitingOn = (repository: string, subjectNumber: number) =>
      Effect.gen(function* () {
        const now = yield* Clock.currentTimeMillis;
        return yield* attempt('check question waiting on a subject', () =>
          database.transaction(() => {
            const onSubject = `SELECT j.id FROM jobs j
               WHERE ${ASKED_QUESTION_WHERE}
                 AND lower(json_extract(j.payload, '$.repository')) = ?
                 AND json_extract(j.payload, '$.subject.number') = ?`;
            const subject = [repository.toLowerCase(), subjectNumber] as const;
            const expiredWhere = `id IN (${onSubject} AND j.hold_expires_at < ?)`;
            insertOutboxFromJobs('unanswered', expiredWhere, [...subject, now], now);
            database
              .query(`UPDATE jobs SET ${UNANSWERED_SET} WHERE ${expiredWhere}`)
              .run(now, now, ...subject, now);
            return database.query(`${onSubject} LIMIT 1`).get(...subject) != null;
          })(),
        );
      });

    /**
     * Answers already taken on this subject, by the comment each one was.
     *
     * ! Resuming and marking the delivery done are two writes, and a crash
     * ! between them replays the delivery. By then `question_id` is cleared, so
     * ! the comment no longer reads as an answer — it reads as an ordinary
     * ! mention with an identity no job has ever carried, and `enqueue` would
     * ! start a second job doing what the resumed one is already doing.
     */
    const answersTaken = (
      repository: string,
      subjectKind: 'issue' | 'pull_request',
      subjectNumber: number,
    ) =>
      attempt('read answers taken', () => {
        const rows = database
          .query(
            `SELECT DISTINCT json_extract(payload, '$.answerUrl') AS url FROM jobs
             WHERE json_valid(payload)
               AND json_type(payload, '$.answerUrl') = 'text'
               AND lower(json_extract(payload, '$.repository')) = ?
               AND json_extract(payload, '$.subject.kind') = ?
               AND json_extract(payload, '$.subject.number') = ?`,
          )
          .all(repository.toLowerCase(), subjectKind, subjectNumber) as readonly {
          readonly url: string;
        }[];
        return rows.map((row) => row.url);
      });

    const recoverStale = (olderThan: number) =>
      Effect.gen(function* () {
        const now = yield* Clock.currentTimeMillis;
        return yield* attempt('recover stale jobs', () =>
          database.transaction(() => {
            database
              .query(
                `UPDATE attempts SET status = 'interrupted', finished_at = ?, error = 'worker interrupted'
                 WHERE status = 'running' AND job_id IN
                   (SELECT id FROM jobs WHERE status = 'running' AND lease_expires_at < ?)`,
              )
              .run(now, olderThan);
            // Selected before the update, while the rows still match: past it
            // they are `dead_letter` and the predicate no longer finds them.
            insertOutboxFromJobs(
              'failed',
              "status = 'running' AND lease_expires_at < ? AND attempts - retry_base >= ?",
              [olderThan, config.workerMaxAttempts],
              now,
            );
            return database
              .query(
                `UPDATE jobs
                 SET status = CASE WHEN attempts - retry_base >= ? THEN 'dead_letter' ELSE 'interrupted' END,
                     outcome = CASE WHEN attempts - retry_base >= ? THEN 'failed' ELSE outcome END,
                     available_at = ?, claimed_at = NULL, worker_id = NULL, lease_expires_at = NULL,
                     interrupted_at = ?, failed_at = CASE WHEN attempts - retry_base >= ? THEN ? ELSE failed_at END,
                     last_error = 'worker interrupted', updated_at = ?
                 WHERE status = 'running' AND lease_expires_at < ?`,
              )
              .run(
                config.workerMaxAttempts,
                config.workerMaxAttempts,
                now,
                now,
                config.workerMaxAttempts,
                now,
                now,
                olderThan,
              ).changes;
          })(),
        );
      });

    const counts = attempt('count jobs', () => {
      const result: Record<JobStatus, number> = {
        pending: 0,
        running: 0,
        retry: 0,
        interrupted: 0,
        completed: 0,
        failed: 0,
        dead_letter: 0,
      };
      const rows = database
        .query('SELECT status, COUNT(*) AS count FROM jobs GROUP BY status')
        .all() as { status: JobStatus; count: number }[];
      for (const row of rows) result[row.status] = row.count;
      return result;
    });

    const maintenance = (
      completedBefore: number,
      failedBefore: number,
      heldBefore = Date.now(),
      approvalExpiryMs?: number,
      historyBefore = completedBefore,
    ) =>
      attempt('maintain queue', () => {
        const now = Date.now();
        // `expired` keeps this apart from a policy refusal and from an
        // execution failure — expiry is decided here, not by the claim (see
        // `claimFor`).
        //
        // A hold with no deadline of its own is due one window after it became
        // ready. That covers rows held before the column existed — which the
        // claim no longer ages out — and dates a re-parked retry from the retry
        // rather than from creation, which would expire it again immediately.
        //
        // `question_id IS NULL` separates this from the answer sweep below by
        // the column rather than by argument: both park a job at `pending`, and
        // both read `hold_expires_at` as their deadline.
        const expiredWhere = `status = 'pending'
               AND question_id IS NULL
               AND CASE WHEN json_valid(payload)
                     THEN COALESCE(json_extract(payload, '$.approvalRequired'), 0)
                     ELSE 0 END = 1
               AND COALESCE(hold_expires_at, ready_at + ?) < ?`;
        const expiryWindow = approvalExpiryMs ?? Number.MAX_SAFE_INTEGER;
        // ! Held work is the one outcome nobody acts on: the requester saw the
        // ! eyes reaction, the operator never approved, and expiry is where the
        // ! thread would go silent forever. The insert and the update share a
        // ! transaction the rest of this sweep does not need — past the update
        // ! the rows no longer match the predicate the insert selects on.
        const expired = database.transaction(() => {
          insertOutboxFromJobs('expired', expiredWhere, [expiryWindow, heldBefore], now);
          return database
            .query(
              `UPDATE jobs
             SET status = 'failed', outcome = 'expired', failed_at = ?, updated_at = ?,
                 hold_expires_at = NULL, last_error = 'approval expired'
             WHERE ${expiredWhere}`,
            )
            .run(now, now, expiryWindow, heldBefore).changes;
        })();
        // The same shape one step later in the lifecycle: a question nobody
        // answered. No window argument and no fallback, unlike the hold above:
        // `park` is the only writer of `question_id` and always stamps a
        // deadline with it, so there is no undated row here to date.
        const unansweredWhere = `status = 'pending'
               AND question_id IS NOT NULL
               AND hold_expires_at < ?`;
        // Its own outcome, not `expired`, because the thread renders it:
        // `expired` is worded for an approval that never came, and this row was
        // waiting on the person it is about to tell that.
        const unanswered = database.transaction(() => {
          insertOutboxFromJobs('unanswered', unansweredWhere, [heldBefore], now);
          return database
            .query(`UPDATE jobs SET ${UNANSWERED_SET} WHERE ${unansweredWhere}`)
            .run(now, now, heldBefore).changes;
        })();
        database
          .query(
            `DELETE FROM capability_audit WHERE job_id IN
             (SELECT id FROM jobs WHERE
               (status = 'completed' AND completed_at < ?) OR
               (status IN ('failed', 'dead_letter') AND failed_at < ?))`,
          )
          .run(completedBefore, failedBefore);
        // An interrupted attempt never reaches an outcome, so what it staged is
        // never shown; it goes now rather than with the job.
        database.exec(
          `DELETE FROM artifacts WHERE EXISTS (
             SELECT 1 FROM attempts
             WHERE attempts.job_id = artifacts.job_id AND attempts.number = artifacts.attempt
               AND attempts.status = 'interrupted')`,
        );
        database
          .query(
            `DELETE FROM artifacts WHERE job_id IN
             (SELECT id FROM jobs WHERE
               (status = 'completed' AND completed_at < ?) OR
               (status IN ('failed', 'dead_letter') AND failed_at < ?))`,
          )
          .run(completedBefore, failedBefore);
        database
          .query(
            `DELETE FROM operations WHERE job_id IN
             (SELECT id FROM jobs WHERE
               (status = 'completed' AND completed_at < ?) OR
               (status IN ('failed', 'dead_letter') AND failed_at < ?))`,
          )
          .run(completedBefore, failedBefore);
        const completed = database
          .query("DELETE FROM jobs WHERE status = 'completed' AND completed_at < ?")
          .run(completedBefore).changes;
        const failed = database
          .query("DELETE FROM jobs WHERE status IN ('failed', 'dead_letter') AND failed_at < ?")
          .run(failedBefore).changes;
        database.run(`DELETE FROM task_wait WHERE job NOT IN (SELECT id FROM jobs);
          DELETE FROM task_tree WHERE root NOT IN (SELECT root FROM task_tree JOIN jobs ON job=id);
          DELETE FROM token_usage WHERE root NOT IN (SELECT root FROM task_tree);
          DELETE FROM root_budget WHERE root NOT IN (SELECT root FROM task_tree);`);
        database
          .query(
            `DELETE FROM deliveries WHERE
             (status = 'completed' AND processed_at < ?) OR
             (status = 'failed' AND processed_at < ?)`,
          )
          .run(completedBefore, failedBefore);
        // Pruned on the failed window like the jobs they describe, and only once
        // terminal: an undelivered message is an obligation, not history.
        database
          .query(
            `DELETE FROM outbox
             WHERE status IN ('delivered', 'blocked', 'failed', 'canceled') AND updated_at < ?`,
          )
          .run(failedBefore);
        // Pruned on the failed window, the longer of the two: a cursor dropped
        // early makes the qualifier rescan and re-attribute an old comment as
        // fresh activity.
        database.query('DELETE FROM notification_cursors WHERE updated_at < ?').run(failedBefore);
        expire(database, historyBefore);
        database.query('DELETE FROM thread_liveness WHERE expires_at < ?').run(now);
        database.exec('PRAGMA wal_checkpoint(PASSIVE)');
        const sizeBytes =
          config.databasePath === ':memory:' ? 0 : statSync(config.databasePath).size;
        return {
          completed: Number(completed),
          failed: Number(failed),
          expired: Number(expired) + Number(unanswered),
          sizeBytes,
        };
      });

    const recordAudit = (entry: {
      readonly jobId: number;
      readonly repository: string;
      readonly actor?: string;
      readonly capability: string;
      readonly input: string;
      readonly outcome: string;
    }) =>
      Effect.gen(function* () {
        const now = yield* Clock.currentTimeMillis;
        yield* attempt('record capability audit', () => {
          database
            .query(
              `INSERT INTO capability_audit
                (job_id, repository, actor, capability, input, outcome, created_at)
               VALUES (?, ?, ?, ?, ?, ?, ?)`,
            )
            .run(
              entry.jobId,
              entry.repository,
              entry.actor ?? null,
              entry.capability,
              entry.input,
              entry.outcome,
              now,
            );
        });
      });

    /**
     * Arms one subject's live window: replies from trusted participants may
     * continue the work until it expires. Called when a trusted sender's
     * interaction produces a job; a later trusted trigger extends the window.
     */
    const markLive = (input: {
      readonly origin?: WorkItem['origin'];
      readonly repository: string;
      readonly subjectKind: 'issue' | 'pull_request';
      readonly subjectNumber: number;
      /** Epoch ms until which the thread accepts untrusted replies. */
      readonly expiresAt: number;
    }) =>
      Effect.gen(function* () {
        yield* attempt('arm thread liveness', () => {
          database
            .query(
              `INSERT INTO thread_liveness (repository, subject_kind, subject_number, expires_at, origin)
               VALUES (?, ?, ?, ?, ?)
               ON CONFLICT(repository, subject_kind, subject_number)
                 DO UPDATE SET expires_at = MAX(thread_liveness.expires_at,excluded.expires_at), origin=excluded.origin`,
            )
            .run(
              input.repository.toLowerCase(),
              input.subjectKind,
              input.subjectNumber,
              input.expiresAt,
              input.origin ? JSON.stringify(input.origin) : null,
            );
        });
      });

    const livenessFor = (
      repository: string,
      subjectKind: 'issue' | 'pull_request',
      subjectNumber: number,
    ) =>
      Effect.gen(function* () {
        const now = yield* Clock.currentTimeMillis;
        return yield* attempt('read thread liveness', () => {
          // bun:sqlite answers null, not undefined, for a missing row.
          const row = database
            .query(
              `SELECT expires_at AS expiresAt FROM thread_liveness
               WHERE repository = ? AND subject_kind = ? AND subject_number = ?`,
            )
            .get(repository.toLowerCase(), subjectKind, subjectNumber) as
            | { expiresAt: number }
            | null
            | undefined;
          return row != null && row.expiresAt > now;
        });
      });

    /**
     * Remembers the branch a job created for its subject. The broker records on
     * every successful `create_branch`; the worker reads it back as the clone
     * ref of the next interaction with the same subject, so a follow-up builds
     * on the branch the first one started rather than the default HEAD.
     */
    const recordSubjectBranch = (input: {
      readonly repository: string;
      readonly subjectKind: 'issue' | 'pull_request';
      readonly subjectNumber: number;
      readonly branch: string;
    }) =>
      Effect.gen(function* () {
        const now = yield* Clock.currentTimeMillis;
        yield* attempt('record subject branch', () => {
          database
            .query(
              `INSERT INTO subject_branches (repository, subject_kind, subject_number, branch, created_at)
               VALUES (?, ?, ?, ?, ?)
               ON CONFLICT(repository, subject_kind, subject_number)
                 DO UPDATE SET branch = excluded.branch, created_at = excluded.created_at`,
            )
            .run(
              input.repository.toLowerCase(),
              input.subjectKind,
              input.subjectNumber,
              input.branch,
              now,
            );
        });
      });

    const branchForSubject = (
      repository: string,
      subjectKind: 'issue' | 'pull_request',
      subjectNumber: number,
    ) =>
      attempt('look up subject branch', () => {
        const row = database
          .query(
            `SELECT branch FROM subject_branches
             WHERE repository = ? AND subject_kind = ? AND subject_number = ?`,
          )
          .get(repository.toLowerCase(), subjectKind, subjectNumber) as
          | { branch: string }
          | undefined;
        return row?.branch;
      });

    const auditLog = (jobId: number) =>
      attempt(
        'list capability audit',
        () =>
          database
            .query(
              `SELECT repository, actor, capability, input, outcome,
                 created_at AS createdAt FROM capability_audit WHERE job_id = ? ORDER BY id`,
            )
            .all(jobId) as readonly {
            readonly repository: string;
            readonly actor: string | null;
            readonly capability: string;
            readonly input: string;
            readonly outcome: string;
            readonly createdAt: number;
          }[],
      );

    /** The newest `limit` audit rows, oldest first, and how many exist. */
    const auditFor = (jobId: number, limit: number) =>
      attempt('inspect capability audit', () => {
        const { total } = database
          .query('SELECT COUNT(*) AS total FROM capability_audit WHERE job_id = ?')
          .get(jobId) as { total: number };
        const rows = database
          .query(
            `SELECT actor, capability, input, outcome, created_at AS createdAt
             FROM capability_audit WHERE job_id = ? ORDER BY id DESC LIMIT ?`,
          )
          .all(jobId, limit) as readonly {
          readonly actor: string | null;
          readonly capability: string;
          readonly input: string;
          readonly outcome: string;
          readonly createdAt: number;
        }[];
        const entries = [...rows].reverse().map(
          ({ actor, input, ...row }): AuditRecord => ({
            ...row,
            ...(actor === null ? {} : { actor }),
            input: jsonOrText(input),
          }),
        );
        return { total, entries };
      });

    const attemptsFor = (jobId: number) =>
      attempt('list attempts', () => {
        const rows = database
          .query(
            `SELECT number, status, started_at AS startedAt, finished_at AS finishedAt, error, output
             FROM attempts WHERE job_id = ? ORDER BY number`,
          )
          .all(jobId) as readonly {
          readonly number: number;
          readonly status: AttemptRecord['status'];
          readonly startedAt: number;
          readonly finishedAt: number | null;
          readonly error: string | null;
          readonly output: string | null;
        }[];
        return rows.map(
          ({ finishedAt, error, output, ...row }): AttemptRecord => ({
            ...row,
            ...(finishedAt === null ? {} : { finishedAt }),
            ...(error === null
              ? {}
              : {
                  error: bounded(error, ATTEMPT_ERROR_MAX_BYTES),
                  ...(exceeds(error, ATTEMPT_ERROR_MAX_BYTES)
                    ? { errorClipped: true as const }
                    : {}),
                }),
            ...(output === null ? {} : { result: jsonOrText(output) }),
          }),
        );
      });

    /**
     * When this attempt last published a comment of its own, if it did.
     *
     * The audit is the only record that the agent said anything, and the daemon
     * sends nothing itself — so this is what `park` takes its `askedAt` from.
     */
    const lastCommentAt = (jobId: number, subjectNumber: number, sinceMs: number) =>
      attempt('read last published comment', () => {
        const row = database
          .query(
            // Scoped to this attempt and this thread: the broker fences a call
            // to the job's repository but not to its subject, so a comment left
            // on a neighbouring issue would otherwise read as the question.
            `SELECT created_at AS createdAt FROM capability_audit
             WHERE job_id = ? AND capability = 'create_comment' AND outcome = 'ok'
               AND created_at >= ?
               AND json_valid(input) AND json_extract(input, '$.number') = ?
             ORDER BY id DESC LIMIT 1`,
          )
          .get(jobId, sinceMs, subjectNumber) as { readonly createdAt: number } | null | undefined;
        return row?.createdAt;
      });

    /** Fails the call when it cannot write: a mutation sent unrecorded is one the ledger never reports. */
    const recordIntent = (entry: {
      readonly jobId: number;
      readonly attemptNumber: number;
      readonly tool: string;
      readonly operationClass: Exclude<OperationClass, 'read'>;
      readonly input: string;
    }) =>
      Effect.gen(function* () {
        const now = yield* Clock.currentTimeMillis;
        return yield* attempt('record operation intent', () =>
          Number(
            database
              .query(
                `INSERT INTO operations (job_id, attempt, tool, class, input, state, sent_at)
                 VALUES (?, ?, ?, ?, ?, 'sent', ?)`,
              )
              .run(
                entry.jobId,
                entry.attemptNumber,
                entry.tool,
                entry.operationClass,
                entry.input,
                now,
              ).lastInsertRowid,
          ),
        );
      });

    const settleOperation = (
      operationId: number,
      settlement: {
        readonly state: Exclude<OperationState, 'sent'>;
        readonly receipt?: Readonly<Record<string, unknown>>;
        readonly error?: string;
      },
    ) =>
      Effect.gen(function* () {
        const now = yield* Clock.currentTimeMillis;
        yield* attempt('settle operation', () => {
          database
            .query(
              `UPDATE operations SET state = ?, receipt = ?, error = ?, settled_at = ?
               WHERE id = ? AND state = 'sent'`,
            )
            .run(
              settlement.state,
              settlement.receipt === undefined ? null : JSON.stringify(settlement.receipt),
              settlement.error ?? null,
              now,
              operationId,
            );
        });
      });

    const readOperations = (where: string, params: readonly (string | number)[]) =>
      (
        database
          .query(
            `SELECT id, attempt, tool, class AS operationClass, input, state, receipt, error,
               sent_at AS sentAt, settled_at AS settledAt, released_at AS releasedAt
             FROM operations WHERE ${where} ORDER BY id`,
          )
          .all(...params) as readonly (Omit<OperationRecord, 'receipt'> & {
          readonly receipt: string | null;
          readonly error: string | null;
          readonly settledAt: number | null;
          readonly releasedAt: number | null;
        })[]
      ).map(
        ({ receipt, error, settledAt, releasedAt, ...row }): OperationRecord => ({
          ...row,
          ...(receipt === null ? {} : { receipt: JSON.parse(receipt) as unknown }),
          ...(error === null ? {} : { error }),
          ...(settledAt === null ? {} : { settledAt }),
          ...(releasedAt === null ? {} : { releasedAt }),
        }),
      );

    const operationsFor = (jobId: number) =>
      attempt('list operations', () => readOperations('job_id = ?', [jobId]));

    /**
     * Its own transaction, ahead of the outcome: a megabyte insert that can fail
     * must not share the one that may not. Fenced like `complete`.
     */
    const recordArtifacts = (
      jobId: number,
      attemptNumber: number,
      artifacts: readonly CollectedArtifact[],
    ) =>
      Effect.gen(function* () {
        if (artifacts.length === 0) return;
        const now = yield* Clock.currentTimeMillis;
        yield* attempt('record artifacts', () =>
          database.transaction(() => {
            const running = database
              .query("SELECT 1 FROM jobs WHERE id = ? AND status = 'running' AND attempts = ?")
              .get(jobId, attemptNumber);
            if (running === null) throw new Error(`Job ${jobId} attempt ${attemptNumber} is stale`);
            const insert = database.query(
              `INSERT INTO artifacts (job_id, attempt, path, state, reason, bytes, content, created_at)
               VALUES (?, ?, ?, ?, ?, ?, ?, ?)`,
            );
            for (const artifact of artifacts) {
              if (artifact.state === 'retained') {
                insert.run(
                  jobId,
                  attemptNumber,
                  artifact.path,
                  'retained',
                  null,
                  artifact.content.byteLength,
                  artifact.content,
                  now,
                );
              } else {
                insert.run(
                  jobId,
                  attemptNumber,
                  artifact.path,
                  'rejected',
                  artifact.reason,
                  artifact.bytes ?? null,
                  null,
                  now,
                );
              }
            }
          })(),
        );
      });

    /**
     * Only attempts that reached an outcome: rows an attempt recorded before it
     * crashed or lost its lease belong to a run nothing else accounts for.
     */
    const artifactsFor = (jobId: number) =>
      attempt('list artifacts', () => {
        const rows = database
          .query(
            `SELECT artifacts.attempt, artifacts.path, artifacts.state, artifacts.reason,
               artifacts.bytes, artifacts.content
             FROM artifacts
             JOIN attempts ON attempts.job_id = artifacts.job_id
               AND attempts.number = artifacts.attempt
             WHERE artifacts.job_id = ? AND attempts.status IN ('completed', 'failed')
             ORDER BY artifacts.id`,
          )
          .all(jobId) as readonly {
          readonly attempt: number;
          readonly path: string;
          readonly state: 'retained' | 'rejected';
          readonly reason: ArtifactRefusal | null;
          readonly bytes: number | null;
          readonly content: Uint8Array | null;
        }[];
        return rows.map(
          (row): ArtifactRecord =>
            row.state === 'retained'
              ? {
                  attempt: row.attempt,
                  path: row.path,
                  state: 'retained',
                  content: row.content ?? new Uint8Array(),
                }
              : {
                  attempt: row.attempt,
                  path: row.path,
                  state: 'rejected',
                  reason: row.reason ?? 'unreadable',
                  ...(row.bytes === null ? {} : { bytes: row.bytes }),
                },
        );
      });

    const DELIVERY_COLUMNS = `id, source, status, attempts, received_at AS receivedAt,
      processed_at AS processedAt, last_error AS lastError, body, decision`;

    const listDeliveries = (limit = 100, filter?: DeliveryFilter) =>
      attempt('list deliveries', () => {
        // `json_valid` first: `json_extract` raises on a malformed body, and a
        // row the poller stored before a body bug must not fail the listing.
        const url = `CASE WHEN json_valid(body) THEN json_extract(body, '$.subject.url') END`;
        const conditions =
          filter === undefined
            ? []
            : [
                `source = 'notification' AND lower(CASE WHEN json_valid(body)
                   THEN json_extract(body, '$.repository.full_name') END) = lower(?)`,
                ...(filter.subjectNumber === undefined
                  ? []
                  : [`(${url} LIKE '%/issues/' || ? OR ${url} LIKE '%/pulls/' || ?)`]),
              ];
        const params =
          filter === undefined
            ? []
            : [
                filter.repository,
                ...(filter.subjectNumber === undefined
                  ? []
                  : [filter.subjectNumber, filter.subjectNumber]),
              ];
        const rows = database
          .query(
            `SELECT ${DELIVERY_COLUMNS} FROM deliveries
             ${conditions.length === 0 ? '' : `WHERE ${conditions.join(' AND ')}`}
             ORDER BY received_at DESC, id DESC LIMIT ?`,
          )
          .all(...params, Math.max(1, Math.min(1000, limit))) as readonly DeliveryRow[];
        return rows.map(deliveryOf);
      });

    const jobForDelivery = (deliveryId: string) =>
      attempt('find job for delivery', () => {
        const row = database.query('SELECT id FROM jobs WHERE delivery_id = ?').get(deliveryId) as {
          id: number;
        } | null;
        return row?.id;
      });

    const inspectDelivery = (id: string) =>
      attempt('inspect delivery', () => {
        const row = database
          .query(`SELECT ${DELIVERY_COLUMNS} FROM deliveries WHERE id = ?`)
          .get(id) as DeliveryRow | null;
        return row === null ? undefined : deliveryOf(row);
      });

    const priorOperations = (jobId: number, attemptNumber: number) =>
      attempt('list prior operations', () =>
        readOperations('job_id = ? AND attempt < ?', [jobId, attemptNumber]),
      );

    const listJobs = (limit = 100) =>
      attempt('list jobs', () => {
        const rows = database
          .query(
            `SELECT id, payload, status, attempts, retry_base AS retryBase, last_error AS lastError,
               grant, narrowing,
               created_at AS createdAt, updated_at AS updatedAt,
               ready_at AS readyAt, outcome, hold_expires_at AS holdExpiresAt,
               question_id AS questionId, question_answerers AS questionAnswerers
             FROM jobs ORDER BY id DESC LIMIT ?`,
          )
          .all(Math.max(1, Math.min(1000, limit))) as readonly DetailedJobRow[];
        return rows.map(inspectRow);
      });

    /**
     * Every non-terminal job id, unbounded.
     *
     * ! Ids only and no `LIMIT`, deliberately. The consumer treats absence as
     * ! dead, so a truncated page would name live sessions deletable —
     * ! over-reporting liveness merely delays a sweep by an hour, while
     * ! under-reporting deletes one mid-execution. The result stays small by
     * ! construction: terminal rows, however many, are never selected.
     */
    const liveJobIds = attempt('list live job ids', () => {
      const rows = database
        .query(
          `SELECT id FROM jobs WHERE status NOT IN (${TERMINAL_JOB_STATUSES.map(() => '?').join(', ')})`,
        )
        .all(...TERMINAL_JOB_STATUSES) as readonly { id: number }[];
      return new Set<number>(rows.map((row) => row.id));
    });

    const jobRow = (id: number) =>
      database
        .query(
          `SELECT id, payload, status, attempts, retry_base AS retryBase, last_error AS lastError,
             grant, narrowing,
             created_at AS createdAt, updated_at AS updatedAt,
             ready_at AS readyAt, outcome, hold_expires_at AS holdExpiresAt,
             question_id AS questionId, question_answerers AS questionAnswerers,
             worker_id AS workerId, lease_expires_at AS leaseExpiresAt
           FROM jobs WHERE id = ?`,
        )
        .get(id) as DetailedJobRow | null;

    /** Fails on a row whose payload will not decode, so nothing acts on one. */
    const job = (id: number) =>
      attempt('inspect job', () => {
        const row = jobRow(id);
        if (row === null) return undefined;
        return { ...decodeJob(row), ...detailsOf(row) } satisfies JobDetails;
      });

    /** For the operator: reports a row `job` fails on instead of failing. */
    const inspectJob = (id: number) =>
      attempt('inspect job', () => {
        const row = jobRow(id);
        return row === null ? undefined : inspectRow(row);
      });

    /** An operator has looked, so the claim no longer holds on these rows. */
    const releaseOperations = (jobId: number, now: number) =>
      database
        .query(
          `UPDATE operations SET released_at = ?
           WHERE job_id = ? AND released_at IS NULL AND state IN ('sent', 'unresolved')`,
        )
        .run(now, jobId);

    const mutateJob = (
      id: number,
      action: 'approve' | 'cancel' | 'retry',
      approvalExpiryMs?: number,
      grant?: Grant,
    ) =>
      Effect.gen(function* () {
        const now = yield* Clock.currentTimeMillis;
        return yield* attempt(`${action} job`, () =>
          database.transaction(() => {
            const row = database.query('SELECT payload, status FROM jobs WHERE id = ?').get(id) as {
              payload: string;
              status: JobStatus;
            } | null;
            if (row === null) return false;
            if (action === 'approve') {
              const payload = JSON.parse(row.payload) as WorkItem;
              if (payload.approvalRequired !== true || row.status !== 'pending') return false;
              // Resets `ready_at` so a long-held job isn't immediately refused
              // by the age gate once approved.
              //
              // ! `COALESCE` keeps the mint once, as `recordGrant`'s
              // ! `grant IS NULL` does: the approval is the authorization
              // ! decision and records the scope released here, but a ceiling
              // ! already on the row outranks it — and unlike `recordGrant`, a
              // ! lost race must still approve the job.
              const approved =
                database
                  .query(
                    `UPDATE jobs SET payload = ?, updated_at = ?, ready_at = ?,
                       available_at = ?, hold_expires_at = NULL, grant = COALESCE(grant, ?)
                     WHERE id = ? AND status = 'pending'`,
                  )
                  .run(
                    JSON.stringify({ ...payload, approvalRequired: false }),
                    now,
                    now,
                    now,
                    grant === undefined ? null : JSON.stringify(grant),
                    id,
                  ).changes === 1;
              if (approved) releaseOperations(id, now);
              return approved;
            }
            if (action === 'retry') {
              if (row.status !== 'failed' && row.status !== 'dead_letter') return false;
              if (
                database
                  .query("SELECT 1 FROM task_wait WHERE job=? AND state IN ('cancelled','expired')")
                  .get(id)
              )
                return false;
              database.run('UPDATE task_tree SET cancelled=0 WHERE job=?', [id]);
              // The retried job writes its own outcome. A message describing the
              // one it replaces must not post after it.
              database
                .query(
                  `UPDATE outbox SET status = 'canceled', updated_at = ?,
                     lease_expires_at = NULL, last_error = 'superseded by operator retry'
                   WHERE job_id = ? AND status IN ('pending', 'sending')`,
                )
                .run(now, id);
              // ! A job still carrying `approvalRequired` goes back to `pending`
              // ! with a fresh deadline, never to `retry`. The claim skips
              // ! approval-required rows, and `approve` and the expiry sweep
              // ! both read `pending` only — so a held job left in `retry` can
              // ! never run, be approved, or expire.
              const held = (JSON.parse(row.payload) as WorkItem).approvalRequired === true;
              const retried =
                database
                  .query(
                    `UPDATE jobs SET status = ?, retry_base = attempts, available_at = ?, failed_at = NULL,
                   retry_at = ?, last_error = NULL, updated_at = ?, ready_at = ?, outcome = NULL,
                   hold_expires_at = ?
                   WHERE id = ?`,
                  )
                  .run(
                    held ? 'pending' : 'retry',
                    now,
                    now,
                    now,
                    now,
                    held && approvalExpiryMs !== undefined ? now + approvalExpiryMs : null,
                    id,
                  ).changes === 1;
              if (retried) releaseOperations(id, now);
              return retried;
            }
            database.run(
              "UPDATE task_wait SET state='cancelled' WHERE series=(SELECT series FROM task_wait WHERE job=?) AND state='waiting'",
              [id],
            );
            database.run(
              "UPDATE task_tree SET cancelled=1 WHERE job IN (SELECT job FROM task_wait WHERE state='cancelled')",
            );
            database.run(
              'WITH RECURSIVE subtree(id) AS (SELECT ? UNION SELECT job FROM task_tree JOIN subtree ON parent=subtree.id) UPDATE task_tree SET cancelled=1 WHERE job IN subtree AND cancelled=0',
              [id],
            );
            const targets = database
              .query<{ id: number }, [number, number]>(
                "SELECT id FROM jobs WHERE (id=? OR id IN (SELECT job FROM task_tree WHERE cancelled=1 AND root=(SELECT root FROM task_tree WHERE job=?))) AND status IN ('pending','retry','interrupted','running')",
              )
              .all(id, id);
            for (const { id } of targets) {
              database.run(
                "UPDATE task_wait SET state='cancelled' WHERE job=? AND state='waiting'",
                [id],
              );
              // The thread saw the eyes reaction and would otherwise never hear
              // again. A `running` job is the sharper case: the agent may already
              // have pushed a branch, and its own terminal write loses the fence.
              insertOutboxFromJobs('canceled', 'id = ?', [id], now);
              database
                .query(
                  `UPDATE attempts SET status = 'interrupted', finished_at = ?, error = 'canceled by operator'
               WHERE job_id = ? AND status = 'running'`,
                )
                .run(now, id);
              database
                .query(
                  `UPDATE jobs SET status = 'failed', outcome = 'canceled', failed_at = ?,
                 worker_id = NULL, lease_expires_at = NULL, hold_expires_at = NULL,
                 question_id = NULL, question_answerers = NULL, question_asked_at = NULL,
                 last_error = 'canceled by operator', updated_at = ? WHERE id = ?`,
                )
                .run(now, now, id);
            }
            return targets.length > 0;
          })(),
        );
      });

    /**
     * Work already accepted and not yet finished: jobs the depth budget counts
     * (`COUNTED_JOBS_WHERE`) plus deliveries the worker has not drained.
     *
     * ! The poller checks this before storing anything, because the depth limit
     * ! itself lives in `enqueue` — which the poller never calls. By the time
     * ! `enqueue` refuses, the notification is already committed and the thread
     * ! already marked read, so GitHub has forgotten it and the overflow has
     * ! nowhere left to sit. Measured here instead, an over-depth sweep simply
     * ! leaves the threads unread and GitHub holds them until the queue drains.
     * !
     * ! This is the wider of the two counts by the deliveries term, and must
     * ! stay that way: `enqueue` refusing what the sweep admitted is the state
     * ! above.
     * !
     * ! A delivery being handed off to a job is counted twice for that moment.
     * ! Deliberate: erring toward a smaller sweep costs a poll interval, erring
     * ! the other way costs whatever the queue could not hold.
     *
     * `answerQuestion` and `approve` both return a row to this count without
     * consulting it, so a run of either can leave it briefly over the limit.
     * The sweep defers until the worker drains the excess, and a delivery
     * already admitted that then meets a full `enqueue` is refused, refunded,
     * and retried rather than dropped.
     */
    const backlog = attempt('measure backlog', () => {
      const jobs = database
        .query(`SELECT COUNT(*) AS count FROM jobs WHERE ${COUNTED_JOBS_WHERE}`)
        .get() as { count: number };
      const deliveries = database
        .query("SELECT COUNT(*) AS count FROM deliveries WHERE status IN ('pending', 'processing')")
        .get() as { count: number };
      return jobs.count + deliveries.count;
    });

    const diagnostics = Effect.gen(function* () {
      const jobCounts = yield* counts;
      return yield* attempt('queue diagnostics', () => {
        // Deliberately not `COUNTED_JOBS_WHERE`: this answers what the operator
        // is still waiting on, and a job parked for two days is the row they
        // most want to see. That count gates intake; this one only reports.
        const oldest = database
          .query(
            `SELECT MIN(created_at) AS createdAt FROM jobs
           WHERE status IN ('pending', 'retry', 'interrupted', 'running')`,
          )
          .get() as { createdAt: number | null };
        const daemon = database
          .query(
            'SELECT owner_id AS ownerId, heartbeat_at AS heartbeatAt FROM daemon_owner WHERE singleton = 1',
          )
          .get() as { ownerId: string; heartbeatAt: number } | null;
        return {
          counts: jobCounts,
          oldestJobAt: oldest.createdAt,
          workerHeartbeatAt: daemon?.heartbeatAt,
          databaseSizeBytes:
            config.databasePath === ':memory:' ? 0 : statSync(config.databasePath).size,
        };
      });
    });

    const backup = (destination: string) =>
      attempt('back up queue', () => {
        if (existsSync(destination)) throw new Error('Backup destination already exists');
        mkdirSync(dirname(destination), { recursive: true, mode: 0o700 });
        database.exec('PRAGMA wal_checkpoint(FULL)');
        database.query('VACUUM INTO ?').run(destination);
        chmodSync(destination, 0o600);
        return { path: destination, sizeBytes: statSync(destination).size };
      });

    return {
      recordUsage: (id: number, n: number, stdout: string) =>
        attempt('record usage', () =>
          database.run(
            'UPDATE token_usage SET tokens=? WHERE job=? AND attempt=? AND tokens IS NULL',
            [tokens(stdout), id, n],
          ),
        ),
      receiveDelivery,
      markLaunch: (id: number, n: number) =>
        attempt('mark launch', () => {
          if (
            database.run(
              'UPDATE token_usage SET launched=1 WHERE job=? AND attempt=? AND launched=0 AND tokens IS NULL',
              [id, n],
            ).changes !== 1
          )
            throw new Error('Missing launch reservation');
        }),
      autonomy: !!config.autonomousTokens,
      dueTasks: (now: number) =>
        attempt('due tasks', () => database.transaction(() => dueTasks(database, now)).immediate()),
      fireTask: (row: ReturnType<typeof dueTasks>[number], now: number) =>
        attempt('match task', () =>
          database.transaction(() => fire(database, row, now)).immediate(),
        ),
      followUp: (id: number, n: number, owner: string, grant: Grant, input: unknown) =>
        Effect.flatMap(Clock.currentTimeMillis, (now) =>
          attempt('follow up', () =>
            database
              .transaction(() => submit(database, id, n, owner, grant, input, now))
              .immediate(),
          ),
        ),
      claimDelivery,
      finishDelivery,
      retryDelivery,
      heartbeatDelivery,
      recoverStaleDeliveries,
      deliveryStatus,
      claimOutbox,
      deliverOutbox,
      finishOutbox,
      retryOutbox,
      recoverStaleOutbox,
      outboxHeld,
      outboxFor,
      notificationCursor,
      advanceNotificationCursor,
      sandboxCursor: (scope: string) =>
        attempt(
          'read sandbox cursor',
          () =>
            database
              .query<{ last_modified: string }, [string]>(
                'SELECT last_modified FROM sandbox_pollers WHERE scope = ?',
              )
              .get(scope)?.last_modified,
        ),
      setSandboxCursor: (scope: string, modified: string) =>
        attempt('write sandbox cursor', () => {
          database
            .query('INSERT OR REPLACE INTO sandbox_pollers (scope,last_modified) VALUES (?,?)')
            .run(scope, modified);
        }),
      pollerCursor,
      setPollerCursor,
      backlog,
      history,
      actionState: (key: string) =>
        attempt(
          'inspect operator action',
          () =>
            database.query('SELECT digest,receipt FROM operator_actions WHERE key=?').get(key) as {
              digest: string;
              receipt: string | null;
            } | null,
        ),
      releaseAction: (key: string, digest: string) =>
        attempt('release unsent action', () =>
          database
            .query('DELETE FROM operator_actions WHERE key=? AND digest=? AND receipt IS NULL')
            .run(key, digest),
        ),
      reserveAction: (key: string, digest: string, job: number, action: string, now: number) =>
        attempt(
          'reserve operator action',
          database.transaction(() => {
            const inserted = database
              .query('INSERT OR IGNORE INTO operator_actions VALUES(?,?,?,?,?,NULL)')
              .run(key, digest, job, action, now).changes;
            const row = database
              .query('SELECT digest,receipt,created FROM operator_actions WHERE key=?')
              .get(key) as { created: number; digest: string; receipt: string | null };
            return { ...row, inserted };
          }),
        ),
      settleAction: (key: string, receipt: string) =>
        attempt('settle operator action', () =>
          database
            .query('UPDATE operator_actions SET receipt=? WHERE key=? AND receipt IS NULL')
            .run(receipt, key),
        ),
      taskPage: (after: number, limit: number, id?: number) =>
        attempt('inspect tasks', () => {
          const items = database
            .query(`SELECT id,status,attempts,created_at AS createdAt,updated_at AS updatedAt,outcome,question_id AS questionId,
      CASE WHEN json_valid(payload) THEN json_extract(payload,'$.repository') END AS repository,
      CASE WHEN json_valid(payload) THEN json_extract(payload,'$.subject.number') END AS number
      FROM jobs WHERE id>? AND (? IS NULL OR id=?) ORDER BY id LIMIT ?`)
            .all(after, id ?? null, id ?? null, limit) as {
            id: number;
            repository: string;
            number: number;
          }[];
          const recent =
            id === undefined
              ? undefined
              : database
                  .query(
                    'SELECT number,status,started_at AS startedAt,finished_at AS finishedAt FROM attempts WHERE job_id=? ORDER BY number DESC LIMIT 20',
                  )
                  .all(id);
          return { items, nextCursor: items.at(-1)?.id ?? after, recent };
        }),
      rememberMessages,
      enqueue,
      claim,
      claimFor,
      recordGrant,
      recordNarrowing,
      heartbeat,
      heartbeatDaemon,
      registerAgentProcess,
      forgetAgentProcess,
      complete,
      fail,
      park,
      answerQuestion,
      pendingQuestion,
      questionWaitingOn,
      answersTaken,
      recoverStale,
      counts,
      maintenance,
      recordAudit,
      auditLog,
      auditFor,
      attemptsFor,
      lastCommentAt,
      recordIntent,
      settleOperation,
      operationsFor,
      priorOperations,
      recordArtifacts,
      artifactsFor,
      recordSubjectBranch,
      branchForSubject,
      markLive,
      livenessFor,
      listJobs,
      job,
      inspectJob,
      listDeliveries,
      inspectDelivery,
      jobForDelivery,
      liveJobIds,
      approve: (id: number, grant?: Grant) => mutateJob(id, 'approve', undefined, grant),
      retry: (id: number, approvalExpiryMs?: number) => mutateJob(id, 'retry', approvalExpiryMs),
      cancel: (id: number) => mutateJob(id, 'cancel'),
      diagnostics,
      backup,
      ownerId,
    };
  }),
  dependencies: [LictorConfig.Default],
}) {}

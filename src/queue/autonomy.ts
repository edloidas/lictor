import type { Database } from 'bun:sqlite';
import { Schema } from 'effect';
import type { Grant } from '../github/grant.ts';
import { WorkItemSchema } from '../work-item.ts';

export function installTasks(db: Database) {
  db.run(`CREATE TABLE IF NOT EXISTS task_tree(
 job INTEGER PRIMARY KEY, root INTEGER NOT NULL, parent INTEGER, depth INTEGER NOT NULL,
 expires INTEGER NOT NULL, cancelled INTEGER NOT NULL DEFAULT 0);
 CREATE INDEX IF NOT EXISTS task_root ON task_tree(root);
 CREATE TABLE IF NOT EXISTS root_budget(root INTEGER PRIMARY KEY,ceiling INTEGER NOT NULL);
 CREATE TABLE IF NOT EXISTS token_usage(
 root INTEGER NOT NULL, job INTEGER NOT NULL, attempt INTEGER NOT NULL,
 tokens INTEGER, PRIMARY KEY(job,attempt));
 CREATE TABLE IF NOT EXISTS task_wait(job INTEGER PRIMARY KEY,series INTEGER NOT NULL,due INTEGER NOT NULL,deadline INTEGER NOT NULL,period INTEGER,event TEXT,sha TEXT,state TEXT NOT NULL DEFAULT 'waiting');
 CREATE INDEX IF NOT EXISTS due_tasks ON task_wait(state,due);
 CREATE INDEX IF NOT EXISTS usage_root ON token_usage(root);`);
  if (!db.query("SELECT 1 FROM pragma_table_info('task_wait') WHERE name='next_probe'").get())
    db.run('ALTER TABLE task_wait ADD COLUMN next_probe INTEGER NOT NULL DEFAULT 0');
  if (!db.query("SELECT 1 FROM pragma_table_info('token_usage') WHERE name='launched'").get())
    db.run('ALTER TABLE token_usage ADD COLUMN launched INTEGER NOT NULL DEFAULT 1');
}

const usage = Schema.Struct({
  type: Schema.Literal('turn.completed'),
  usage: Schema.Struct({
    input_tokens: Schema.Int.check(Schema.isGreaterThanOrEqualTo(0)),
    output_tokens: Schema.Int.check(Schema.isGreaterThanOrEqualTo(0)),
  }),
});
export function tokens(output: string) {
  let total = 0;
  let received = false;
  let open = false;
  for (const line of output.trim().split('\n')) {
    const event = JSON.parse(line);
    if (event.type === 'turn.started') open = true;
    if (event.type === 'turn.failed') throw new Error('Unaccounted turn');
    if (event.type === 'turn.completed') {
      received = true;
      open = false;
      const { input_tokens, output_tokens } = Schema.decodeUnknownSync(usage)(event).usage;
      total += input_tokens + output_tokens;
    }
  }
  if (!received || open || !Number.isSafeInteger(total)) throw new Error('Missing usage');
  return total;
}

// A null receipt reserves the entire remaining allowance, including after a crash.
export function reserve(db: Database, job: number, attempt: number, now: number, limit: number) {
  const tree = db
    .query<{ root: number; expires: number; cancelled: number }, [number]>(
      'SELECT * FROM task_tree WHERE job=?',
    )
    .get(job);
  if (!limit) {
    if (!tree) return true;
    if (tree.root !== job || tree.cancelled) return false;
    // An unmetered retry must never reopen the tree under a later configuration.
    db.run('UPDATE root_budget SET ceiling=0 WHERE root=?', [job]);
    return true;
  }
  if (
    tree?.cancelled ||
    (tree && job !== tree.root && tree.expires <= now) ||
    (!tree && attempt !== 1)
  )
    return false;
  const root = tree?.root ?? job;
  db.run(
    'UPDATE token_usage SET tokens=0 WHERE job=? AND attempt<? AND launched=0 AND tokens IS NULL',
    [job, attempt],
  );
  if (!tree) db.run('INSERT INTO root_budget VALUES (?,?)', [root, limit]);
  const budget = db
    .query<{ ceiling: number }, [number]>('SELECT ceiling FROM root_budget WHERE root=?')
    .get(root);
  const allowance = 50000;
  if (!budget || Math.min(limit, budget.ceiling) < allowance) return false;
  if (
    tree &&
    job !== root &&
    !db
      .query(
        "SELECT 1 FROM task_tree t JOIN jobs p ON t.parent=p.id WHERE t.job=? AND p.outcome='completed'",
      )
      .get(job)
  )
    return false;
  if (!tree)
    db.run('INSERT INTO task_tree(job,root,depth,expires) VALUES(?,?,0,?)', [
      job,
      root,
      now + 86400000,
    ]);
  if (
    db
      .query(
        `SELECT 1 FROM token_usage WHERE root=? GROUP BY root HAVING count(*)>=12 OR count(tokens)<count(*) OR sum(tokens)>=?`,
      )
      .get(root, Math.min(limit, budget.ceiling) - allowance + 1)
  )
    return false;
  db.run('INSERT INTO token_usage(root,job,attempt,launched) VALUES(?,?,?,0)', [
    root,
    job,
    attempt,
  ]);
  return true;
}

export const followTool = {
  name: 'follow_up',
  description:
    'Continue the current authorized request after success. Inherits the recorded trigger and subject. Use a stable key across retries.',
  annotations: { readOnlyHint: false, destructiveHint: false, openWorldHint: false },
  inputSchema: {
    type: 'object',
    properties: {
      key: { type: 'string', maxLength: 64 },
      contextRefs: {
        type: 'array',
        items: { type: 'string', enum: ['subject', 'trigger', 'answer', 'parent_result'] },
        maxItems: 4,
      },
      at: { type: 'integer', description: 'Unix milliseconds. Missed intervals coalesce.' },
      everyMs: { type: 'integer', minimum: 60000 },
      deadline: {
        type: 'integer',
        description: 'Exclusive Unix milliseconds, within root lifetime',
      },
      event: { type: 'string', enum: ['merge', 'reply', 'change', 'ci_failure', 'ci_success'] },
      sha: { type: 'string', description: '40 hex commit for CI' },
      purpose: { type: 'string', maxLength: 1024 },
    },
    required: ['key', 'purpose'],
    additionalProperties: false,
  },
};
const request = Schema.Struct({
  contextRefs: Schema.optional(
    Schema.Array(Schema.Literals(['subject', 'trigger', 'answer', 'parent_result'])).check(
      Schema.isMaxLength(4),
    ),
  ),
  at: Schema.optional(Schema.Int.check(Schema.isGreaterThanOrEqualTo(0))),
  deadline: Schema.optional(Schema.Int.check(Schema.isGreaterThanOrEqualTo(0))),
  everyMs: Schema.optional(Schema.Int.check(Schema.isGreaterThanOrEqualTo(60000))),
  event: Schema.optional(Schema.Literals(['merge', 'reply', 'change', 'ci_failure', 'ci_success'])),
  sha: Schema.optional(Schema.String.check(Schema.isPattern(/^[a-f0-9]{40}$/))),
  key: Schema.String.check(Schema.isPattern(/^[a-zA-Z0-9_-]{1,64}$/)),
  purpose: Schema.String.check(Schema.isBetweenLength(1, 1024)),
});
export function submit(
  db: Database,
  parent: number,
  n: number,
  owner: string,
  grant: Grant,
  input: unknown,
  now: number,
) {
  const { key, purpose, contextRefs, at, everyMs, deadline, event, sha } = Schema.decodeUnknownSync(
    request,
    {
      onExcessProperty: 'error',
    },
  )(input);
  const row = db
    .query<
      { payload: string; root: number; depth: number; expires: number },
      [number, number, string, number, number]
    >(`SELECT payload,root,depth,expires FROM jobs JOIN task_tree ON job=id
WHERE id=? AND attempts=? AND worker_id=? AND lease_expires_at>? AND status='running' AND cancelled=0 AND expires>? AND depth<3 AND grant IS NOT NULL`)
    .get(parent, n, owner, now, now);
  if (!row) throw new Error('Inactive or too deep');
  if (event && !grant.capabilities.read) throw new Error('Event read denied');
  const work = Schema.decodeUnknownSync(WorkItemSchema)(JSON.parse(row.payload));
  if (
    contextRefs?.some(
      (r) => (r === 'answer' && !work.answerUrl) || (r === 'trigger' && !work.trigger),
    )
  )
    throw new Error('Missing context');
  const ref = `follow:${parent}:${key}`;
  const prior = db
    .query<{ id: number }, [string]>('SELECT id FROM jobs WHERE delivery_id=?')
    .get(ref);
  if (prior) return prior.id;
  if (
    db.query('SELECT 1 FROM task_tree WHERE root=? GROUP BY root HAVING count(*)>=12').get(row.root)
  )
    throw new Error('Tree full');
  const payload = {
    ...work,
    deliveryId: ref,
    interactionId: ref,
    followUp: { parent, key, purpose, contextRefs },
  };
  const id = Number(
    db.run(
      `INSERT INTO jobs(delivery_id,interaction_id,payload,status,available_at,created_at,updated_at,ready_at,grant)
VALUES(?,?,?,'pending',?,?,?,?,?)`,
      [ref, ref, JSON.stringify(payload), now, now, now, now, JSON.stringify(grant)],
    ).lastInsertRowid,
  );
  db.run('INSERT INTO task_tree(job,root,parent,depth,expires) VALUES(?,?,?,?,?)', [
    id,
    row.root,
    parent,
    row.depth + 1,
    row.expires,
  ]);
  if (at !== undefined || everyMs || event || deadline !== undefined) {
    const due = at ?? now;
    const end = deadline ?? row.expires;
    if (
      end <= Math.max(now, due) ||
      end > row.expires ||
      !!sha !== !!event?.startsWith('ci_') ||
      (event && everyMs) ||
      (event === 'merge' && work.subject.kind !== 'pull_request') ||
      (everyMs ?? 0) > 86400000
    )
      throw new Error('Invalid wait');
    db.run(
      'INSERT INTO task_wait(job,series,due,deadline,period,event,sha) VALUES(?,?,?,?,?,?,?)',
      [id, id, due, end, everyMs ?? null, event ?? null, sha ?? null],
    );
    db.run('UPDATE task_tree SET expires=? WHERE job=?', [end, id]);
  }
  return id;
}

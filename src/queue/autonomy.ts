import type { Database } from 'bun:sqlite';
import { Schema } from 'effect';

export function installTasks(db: Database) {
  db.run(`CREATE TABLE IF NOT EXISTS task_tree(
 job INTEGER PRIMARY KEY, root INTEGER NOT NULL, parent INTEGER, depth INTEGER NOT NULL,
 expires INTEGER NOT NULL, cancelled INTEGER NOT NULL DEFAULT 0);
 CREATE INDEX IF NOT EXISTS task_root ON task_tree(root);
 CREATE TABLE IF NOT EXISTS token_usage(
 root INTEGER NOT NULL, job INTEGER NOT NULL, attempt INTEGER NOT NULL,
 tokens INTEGER, PRIMARY KEY(job,attempt));
 CREATE INDEX IF NOT EXISTS usage_root ON token_usage(root);`);
}

const usage = Schema.Struct({
  type: Schema.Literal('turn.completed'),
  usage: Schema.Struct({
    input_tokens: Schema.NonNegativeInt,
    output_tokens: Schema.NonNegativeInt,
  }),
});
export function tokens(output: string) {
  let total = 0;
  for (const line of output.trim().split('\n')) {
    const event = JSON.parse(line);
    if (event.type === 'turn.completed') {
      const { input_tokens, output_tokens } = Schema.decodeUnknownSync(usage)(event).usage;
      total += input_tokens + output_tokens;
    }
  }
  if (!Number.isSafeInteger(total) || total <= 0) throw new Error('Missing usage');
  return total;
}

// A null receipt reserves the entire remaining allowance, including after a crash.
export function reserve(db: Database, job: number, attempt: number, now: number, limit: number) {
  const tree = db
    .query<{ root: number; expires: number; cancelled: number }, [number]>(
      'SELECT * FROM task_tree WHERE job=?',
    )
    .get(job);
  if (!tree && !limit) return true;
  if (!limit || tree?.cancelled || (tree && tree.expires <= now) || (!tree && attempt !== 1))
    return false;
  const root = tree?.root ?? job;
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
      .get(root, limit)
  )
    return false;
  db.run('INSERT INTO token_usage(root,job,attempt) VALUES(?,?,?)', [root, job, attempt]);
  return true;
}

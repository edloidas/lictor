import type { Database } from 'bun:sqlite';
import { Schema } from 'effect';
import { WorkItemSchema } from '../work-item.ts';

type Wait = {
  job: number;
  series: number;
  due: number;
  deadline: number;
  period: number | null;
  event: string | null;
  sha: string | null;
  payload: string;
  created_at: number;
  root: number;
};
export function dueTasks(db: Database, now: number) {
  db.run(`UPDATE task_wait SET state='expired' WHERE state='waiting' AND deadline<=?`, [now]);
  const rows = db
    .query<
      Wait,
      [number, number]
    >(`SELECT w.*,payload,created_at,root FROM task_wait w JOIN jobs ON id=w.job JOIN task_tree t ON t.job=w.job
WHERE state='waiting' AND due<=? AND next_probe<=? AND cancelled=0 AND status='pending' AND EXISTS(SELECT 1 FROM jobs p WHERE p.id=t.parent AND p.outcome='completed') ORDER BY due,w.job LIMIT 16`)
    .all(now, now);
  for (const row of rows)
    if (row.event)
      db.run('UPDATE task_wait SET next_probe=? WHERE job=?', [
        Math.min(now + 60000, row.deadline - 1),
        row.job,
      ]);
  return rows;
}

export function fire(db: Database, row: Wait, now: number) {
  if (
    !db.run(
      `UPDATE task_wait SET state='matched' WHERE job=? AND state='waiting' AND deadline>? AND EXISTS(SELECT 1 FROM task_tree WHERE job=? AND cancelled=0)`,
      [row.job, now, row.job],
    ).changes
  )
    return false;
  db.run('UPDATE jobs SET ready_at=?, available_at=? WHERE id=?', [now, now, row.job]);
  if (row.period) {
    const next = row.due + (1 + Math.floor((now - row.due) / row.period)) * row.period;
    if (
      next < row.deadline &&
      !db
        .query('SELECT 1 FROM task_tree WHERE root=? GROUP BY root HAVING count(*)>=12')
        .get(row.root)
    ) {
      const ref = `repeat:${row.series}:${next}`;
      const child = Number(
        db.run(
          `INSERT INTO jobs(delivery_id,interaction_id,payload,status,available_at,created_at,updated_at,ready_at,grant)
SELECT ?,?,json_set(payload,'$.deliveryId',?,'$.interactionId',?),'pending',?,?,?,?,grant FROM jobs WHERE id=?`,
          [ref, ref, ref, ref, next, now, now, next, row.job],
        ).lastInsertRowid,
      );
      db.run(
        'INSERT INTO task_tree(job,root,parent,depth,expires) SELECT ?,root,parent,depth,expires FROM task_tree WHERE job=?',
        [child, row.job],
      );
      db.run('INSERT INTO task_wait(job,series,due,deadline,period) VALUES(?,?,?,?,?)', [
        child,
        row.series,
        next,
        row.deadline,
        row.period,
      ]);
    }
  }
  return true;
}

export function probe(row: Wait) {
  const work = Schema.decodeUnknownSync(WorkItemSchema)(JSON.parse(row.payload));
  const base = `/repos/${work.repository}`;
  const issue = `${base}/issues/${work.subject.number}`;
  switch (row.event) {
    case 'merge':
      return {
        work,
        path: `${base}/pulls/${work.subject.number}`,
        matches: (v: unknown) =>
          Schema.decodeUnknownSync(Schema.Struct({ merged: Schema.Boolean }))(v).merged,
      };
    case 'reply':
      return {
        work,
        path: `${issue}/comments?since=${encodeURIComponent(new Date(row.created_at).toISOString())}&per_page=100`,
        matches: (v: unknown) =>
          Schema.decodeUnknownSync(
            Schema.Array(
              Schema.Struct({
                created_at: Schema.String,
                user: Schema.Struct({ login: Schema.String }),
              }),
            ),
          )(v).some(
            (c) =>
              Date.parse(c.created_at) > row.created_at &&
              c.user.login.toLowerCase() === work.sender.toLowerCase(),
          ),
      };
    case 'change':
      return {
        work,
        path: issue,
        matches: (v: unknown) =>
          Date.parse(
            Schema.decodeUnknownSync(Schema.Struct({ updated_at: Schema.String }))(v).updated_at,
          ) > row.created_at,
      };
    default:
      return {
        work,
        path: `${base}/commits/${row.sha}/check-runs?per_page=100`,
        matches: (v: unknown) => {
          const { total_count, check_runs } = Schema.decodeUnknownSync(
            Schema.Struct({
              total_count: Schema.Number,
              check_runs: Schema.Array(Schema.Struct({ conclusion: Schema.NullOr(Schema.String) })),
            }),
          )(v);
          return row.event === 'ci_failure'
            ? check_runs.some((c) => c.conclusion === 'failure')
            : total_count > 0 &&
                total_count === check_runs.length &&
                check_runs.every((c) => c.conclusion === 'success');
        },
      };
  }
}

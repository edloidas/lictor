import type { Database } from 'bun:sqlite';
import { Schema } from 'effect';
import type { TriggerRecord, WorkItem } from '../work-item.ts';

const natural = Schema.Int.check(Schema.isGreaterThanOrEqualTo(0));
export const HistoryFilter = Schema.Struct({
  repository: Schema.optional(Schema.String),
  number: Schema.optional(natural),
  sender: Schema.optional(Schema.String),
  since: Schema.optional(natural),
  until: Schema.optional(natural),
  query: Schema.optional(Schema.String),
  after: Schema.optional(natural),
  limit: Schema.optional(natural.check(Schema.isBetween({ minimum: 1, maximum: 100 }))),
});
export const historySchema = `
CREATE TABLE IF NOT EXISTS messages (
 id INTEGER PRIMARY KEY AUTOINCREMENT, repository TEXT NOT NULL, number INTEGER NOT NULL,
 source TEXT NOT NULL, revision TEXT NOT NULL, sender TEXT NOT NULL, editor TEXT,
 url TEXT NOT NULL, text TEXT NOT NULL, clipped INTEGER NOT NULL, observed INTEGER NOT NULL,
 job INTEGER, origin TEXT,
 UNIQUE(repository, number, source, revision, text)
);
CREATE INDEX IF NOT EXISTS messages_thread ON messages(repository,number,id);
CREATE INDEX IF NOT EXISTS messages_age ON messages(observed);
`;
export const remember = (
  db: Database,
  repository: string,
  number: number,
  records: readonly TriggerRecord[],
  job?: number,
  origin?: WorkItem['origin'],
) => {
  const insert =
    db.query(`INSERT INTO messages(repository,number,source,revision,sender,editor,url,text,clipped,observed,job,origin)
 VALUES(?,?,?,?,?,?,?,?,?,?,?,?)
 ON CONFLICT DO UPDATE SET job=excluded.job, origin=excluded.origin WHERE messages.job IS NULL AND excluded.job IS NOT NULL`);
  for (const r of records)
    insert.run(
      repository.toLowerCase(),
      number,
      JSON.stringify(r.source),
      r.revision,
      r.poster,
      r.editor ?? null,
      r.url,
      r.text,
      +r.clipped,
      r.observedAt,
      job ?? null,
      origin ? JSON.stringify(origin) : null,
    );
};
export const search = (db: Database, f: typeof HistoryFilter.Type) => {
  const where = ['id > ?'],
    params: (string | number)[] = [f.after ?? 0];
  for (const [condition, value] of [
    ['repository = ?', f.repository?.toLowerCase()],
    ['number = ?', f.number],
    ['? COLLATE NOCASE IN (sender,editor)', f.sender],
    ['observed >= ?', f.since],
    ['observed < ?', f.until],
    ['instr(lower(text),lower(?)) > 0', f.query],
  ] as const)
    if (value !== undefined) {
      where.push(condition);
      params.push(value);
    }
  const rows = db
    .query(
      `SELECT id,repository,number,source,revision,sender,editor,url,text,clipped,observed AS observedAt,job AS jobId,origin FROM messages WHERE ${where.join(' AND ')} ORDER BY id LIMIT ?`,
    )
    .all(...params, f.limit ?? 25) as {
    id: number;
    repository: string;
    number: number;
    revision: string;
    sender: string;
    editor: string | null;
    url: string;
    text: string;
    observedAt: number;
    jobId: number | null;
    source: string;
    origin: string | null;
    clipped: number;
  }[];
  const items = rows.map((r) => ({
    ...r,
    clipped: Boolean(r.clipped),
    source: JSON.parse(r.source),
    origin: r.origin ? JSON.parse(r.origin) : null,
  }));
  return { items, nextCursor: items.at(-1)?.id ?? f.after ?? 0 };
};
export const expire = (db: Database, before: number) =>
  db
    .query(`DELETE FROM messages WHERE observed < ? AND NOT EXISTS (
SELECT 1 FROM jobs WHERE status IN ('pending','running','retry','interrupted') AND (jobs.id=messages.job OR
CASE WHEN json_valid(payload) THEN lower(json_extract(payload,'$.repository'))=messages.repository AND json_extract(payload,'$.subject.number')=messages.number END))`)
    .run(before);

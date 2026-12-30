import { Database } from 'bun:sqlite';
import { expect, test } from 'bun:test';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { installTasks, reserve, tokens } from '../src/queue/autonomy.ts';

test('root reservations survive schema reopen and consume the final allowance once', () => {
  using db = new Database(':memory:');
  db.run(
    "CREATE TABLE jobs(id INTEGER PRIMARY KEY,outcome TEXT); INSERT INTO jobs VALUES(1,'completed')",
  );
  installTasks(db);
  expect(reserve(db, 1, 1, 0, 50009)).toBe(true);
  installTasks(db);
  db.run('INSERT INTO task_tree(job,root,parent,depth,expires) VALUES (2,1,1,1,100),(3,1,1,1,100)');
  expect(reserve(db, 2, 1, 1, 50009)).toBe(false);
  db.run('UPDATE token_usage SET tokens=9');
  expect(
    [2, 3].map((id) => db.transaction(() => reserve(db, id, 1, 2, 50009)).immediate()),
  ).toEqual([true, false]);
  db.run('UPDATE token_usage SET tokens=1 WHERE job=2');
  expect(reserve(db, 1, 2, 3, 50009)).toBe(false);
  expect(reserve(db, 1, 2, 3, 100000)).toBe(false);
  expect(reserve(db, 3, 1, 100, 100)).toBe(false);
  expect(reserve(db, 4, 2, 1, 50009)).toBe(false);
});
test('a concurrent writer cannot spend the reserved allowance after a restart', () => {
  const dir = mkdtempSync(join(tmpdir(), 'budget-'));
  try {
    const file = join(dir, 'db');
    {
      using db = new Database(file);
      db.run(
        "CREATE TABLE jobs(id INTEGER PRIMARY KEY,outcome TEXT); INSERT INTO jobs VALUES(1,'completed'); CREATE TABLE token_usage(root INTEGER,job INTEGER,attempt INTEGER,tokens INTEGER,PRIMARY KEY(job,attempt))",
      );
      installTasks(db);
      expect(reserve(db, 1, 1, 0, 50001)).toBe(true);
      db.run(
        'INSERT INTO task_tree(job,root,parent,depth,expires) VALUES (2,1,1,1,100),(3,1,1,1,100)',
      );
    }
    using a = new Database(file);
    using b = new Database(file);
    installTasks(a);
    b.run('PRAGMA busy_timeout=0');
    const sibling = b.transaction(() => reserve(b, 3, 1, 1, 50001));
    expect(sibling.immediate()).toBe(false);
    a.run('UPDATE token_usage SET tokens=1');
    a.transaction(() => {
      expect(reserve(a, 2, 1, 1, 50001)).toBe(true);
      expect(() => sibling.immediate()).toThrow(/locked|busy/i);
    }).immediate();
    expect(sibling.immediate()).toBe(false);
    a.run('UPDATE token_usage SET tokens=49999 WHERE job=2');
    expect(sibling.immediate()).toBe(false);
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
});
test('pre-launch recovery costs zero but a missing launched receipt blocks retries', () => {
  using db = new Database(':memory:');
  installTasks(db);
  expect(reserve(db, 1, 1, 0, 50000)).toBe(true);
  expect(reserve(db, 1, 2, 90000000, 50000)).toBe(true);
  db.run('UPDATE token_usage SET launched=1 WHERE attempt=2');
  expect(reserve(db, 1, 3, 90000001, 50000)).toBe(false);
  expect(reserve(db, 1, 3, 90000002, 0)).toBe(true);
  expect(reserve(db, 1, 4, 90000003, 50000)).toBe(false);
});
test('actual usage requires complete JSON receipts', () => {
  const receipt =
    '{"type":"turn.completed","usage":{"input_tokens":10,"cached_input_tokens":4,"output_tokens":5}}';
  expect(tokens([receipt, receipt].join('\n'))).toBe(30);
  expect(tokens('{"type":"turn.completed","usage":{"input_tokens":0,"output_tokens":0}}')).toBe(0);
  expect(() => tokens(`${receipt}\n{"type":"turn.started"}`)).toThrow();
  expect(() => tokens(`${receipt}\n{"type":"turn.failed"}`)).toThrow();
  expect(tokens('{"type":"turn.completed","usage":{"input_tokens":10,"output_tokens":5}}')).toBe(
    15,
  );
  expect(() => tokens('{}')).toThrow();
  expect(() => tokens('{"type":"turn.completed"}')).toThrow();
});

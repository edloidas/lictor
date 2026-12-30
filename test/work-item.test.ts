import { expect, test } from 'bun:test';
import { Schema } from 'effect';
import { WorkItemSchema } from '../src/work-item.ts';

const storedV3 = `{
  "deliveryId":"notification:123",
  "interactionId":"issue_comment:456",
  "repository":"owner/repo",
  "sender":"alice",
  "targets":["bot"],
  "reasons":["mentioned"],
  "subject":{"kind":"issue","number":7,"title":"Fix","url":"https://github.com/owner/repo/issues/7"},
  "approvalRequired":true,
  "reactions":{"acknowledge":"eyes","completed":"rocket","failed":"confused"},
  "guidance":"match-language",
  "context":{"kind":"issue_comment","id":456},
  "trigger":{
    "source":{"kind":"issue_comment","id":456},
    "url":"https://github.com/owner/repo/issues/7#issuecomment-456",
    "text":"@bot fix this","clipped":true,"poster":"alice",
    "revision":"2025-01-01T00:00:00Z","observedAt":1735689600000
  }
}`;

const decode = Schema.decodeUnknownSync(WorkItemSchema);

test('preserves the stored Effect 3 work payload including approval and clipping flags', () => {
  const payload: unknown = JSON.parse(storedV3);
  expect(payload).toStrictEqual(decode(payload));
});

test('still accepts older jobs without context or trigger and enforces the instruction bound', () => {
  const { context, trigger, ...legacy } = decode(JSON.parse(storedV3));
  expect(decode(legacy)).toStrictEqual(legacy);
  expect(() => decode({ ...legacy, operatorInstruction: 'a'.repeat(8193) })).toThrow();
});

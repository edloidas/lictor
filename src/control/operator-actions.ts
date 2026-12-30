import { createHash } from 'node:crypto';
import { HttpClientRequest } from '@effect/platform';
import { Clock, Effect, Schema } from 'effect';
import type { GitHubClient } from '../github/client.ts';
import type { Policy } from '../policy.ts';
import type { WorkQueue } from '../queue/work-queue.ts';

const positive = Schema.Number.pipe(Schema.int(), Schema.positive());
const body = Schema.String.pipe(Schema.minLength(1), Schema.maxLength(8192));
const target = {
  id: positive,
  number: positive,
  repository: Schema.String.pipe(Schema.pattern(/^[\w.-]+\/[\w.-]+$/)),
  account: Schema.String,
  key: Schema.String.pipe(Schema.pattern(/^[\w-]{8,100}$/)),
};
const Action = Schema.Union(
  Schema.Struct({ ...target, command: Schema.Literal('operator.reply', 'operator.submit'), body }),
  Schema.Struct({
    ...target,
    command: Schema.Literal('operator.notify'),
    recipient: Schema.String.pipe(Schema.pattern(/^[\w-]+$/)),
    body,
  }),
  Schema.Struct({
    ...target,
    command: Schema.Literal('operator.react'),
    content: Schema.Literal('+1', '-1', 'laugh', 'hooray', 'heart'),
  }),
  Schema.Struct({
    ...target,
    command: Schema.Literal('operator.resume'),
    questionId: Schema.String,
    answerUrl: Schema.String,
  }),
  Schema.Struct({ ...target, command: Schema.Literal('operator.cancel') }),
);
const receipt = Schema.Struct({ id: positive });
const comment = Schema.Struct({
  id: positive,
  body: Schema.String,
  user: Schema.Struct({ login: Schema.String }),
});
const refuse = Effect.fail('OPERATOR_DENIED');
export const operate = (
  command: string,
  raw: string,
  queue: WorkQueue,
  policy: Policy,
  account: string,
  visible: (repository: string, number: number) => boolean,
  github?: GitHubClient,
) =>
  Effect.gen(function* () {
    const fields = yield* Schema.decodeUnknown(
      Schema.parseJson(Schema.Record({ key: Schema.String, value: Schema.Unknown })),
    )(raw);
    const a = yield* Schema.decodeUnknown(Action)(
      { ...fields, command },
      { onExcessProperty: 'error' },
    );
    const job = yield* queue.job(a.id);
    if (
      !job ||
      !visible(a.repository, a.number) ||
      a.account !== account ||
      job.work.repository !== a.repository ||
      job.work.subject.number !== a.number ||
      !job.work.targets.some((t) => t.toLowerCase() === account)
    )
      return yield* refuse;
    const rule = policy.forRepository(a.repository);
    if (!rule.accepted || rule.execution === 'denied') return yield* refuse;
    const local =
      a.command === 'operator.cancel' ||
      a.command === 'operator.resume' ||
      a.command === 'operator.submit';
    if (
      a.command === 'operator.resume' &&
      (!a.answerUrl.startsWith(`${job.work.subject.url}#issuecomment-`) ||
        !/#issuecomment-\d+$/.test(a.answerUrl) ||
        a.answerUrl.length > 2048)
    )
      return yield* refuse;
    if (a.command === 'operator.notify' && !rule.trustedSenders.includes(a.recipient))
      return yield* refuse;
    if (
      !local &&
      (!github ||
        rule.execution !== 'automatic' ||
        !rule.capabilities.comment ||
        job.work.approvalRequired ||
        job.grantUnreadable ||
        job.grant?.capabilities.comment === false)
    )
      return yield* refuse;
    const now = yield* Clock.currentTimeMillis;
    const digest = createHash('sha256')
      .update(JSON.stringify(a, Object.keys(a).sort()))
      .digest('hex');
    const prior = yield* queue.reserveAction(a.key, digest, a.id, a.command, now);
    if (prior.digest !== digest) return yield* refuse;
    if (prior.receipt) return yield* Schema.decodeUnknown(Schema.parseJson())(prior.receipt);
    const finish = (result: object) =>
      queue.settleAction(a.key, JSON.stringify(result)).pipe(Effect.as(result));
    if (local && !prior.inserted) return yield* Effect.fail('OPERATOR_UNRESOLVED');
    if (a.command === 'operator.cancel')
      return yield* finish({ changed: yield* queue.cancel(a.id) });
    if (a.command === 'operator.resume') {
      if (job.questionId !== a.questionId) return yield* refuse;
      return yield* finish({
        changed: yield* queue.answerQuestion({
          jobId: a.id,
          questionId: a.questionId,
          answerUrl: a.answerUrl,
        }),
      });
    }
    if (a.command === 'operator.submit') {
      const ref = `operator-${digest}`;
      const subject = job.work.subject;
      const result = yield* queue.enqueue(
        {
          deliveryId: ref,
          interactionId: ref,
          repository: a.repository,
          subject,
          sender: account,
          targets: [account],
          reasons: ['mentioned'],
          ...(rule.execution === 'approval' ? { approvalRequired: true } : {}),
          trigger: {
            source: { kind: 'body', number: a.number },
            url: subject.url,
            text: a.body,
            poster: account,
            observedAt: now,
            revision: ref,
            clipped: false,
          },
        },
        policy.maxQueueDepth,
        policy.approvalExpiryMs,
      );
      return yield* finish({ jobId: result.jobId });
    }
    if (!github) return yield* refuse;
    const client = yield* github.authenticated;
    const path = `/repos/${a.repository}/issues/${a.number}`;
    const react = a.command === 'operator.react';
    const url = path + (react ? '/reactions' : '/comments');
    const marker = `<!-- lictor:${digest} -->`;
    const message =
      a.command === 'operator.react'
        ? undefined
        : `${a.command === 'operator.notify' ? `@${a.recipient} ` : ''}${a.body}`;
    const landed = (id: number) =>
      Effect.gen(function* () {
        if (message !== undefined)
          yield* queue.rememberMessages(
            a.repository,
            a.number,
            [
              {
                source: { kind: 'issue_comment', id },
                url: `${job.work.subject.url}#issuecomment-${id}`,
                poster: account,
                text: message,
                revision: digest,
                observedAt: now,
                clipped: false,
              },
            ],
            a.id,
          );
        return yield* finish({ id });
      });
    if (!prior.inserted && !react) {
      const response = yield* client.get(`${url}?per_page=100&sort=created&direction=desc`);
      if (response.status !== 200) return yield* refuse;
      const rows = yield* Schema.decodeUnknown(Schema.Array(comment))(yield* response.json);
      const found = rows.find(
        (c) => c.user.login.toLowerCase() === account && c.body.endsWith(marker),
      );
      if (!found) return yield* Effect.fail('OPERATOR_UNRESOLVED');
      return yield* landed(found.id);
    }
    if (!react && (yield* queue.questionWaitingOn(a.repository, a.number))) return yield* refuse;
    const payload = react ? { content: a.content } : { body: `${message}\n\n${marker}` };
    const response = yield* client.execute(
      HttpClientRequest.post(url).pipe(HttpClientRequest.bodyUnsafeJson(payload)),
    );
    if (response.status !== 201 && response.status !== 200)
      return yield* Effect.fail('OPERATOR_UNRESOLVED');
    return yield* landed((yield* Schema.decodeUnknown(receipt)(yield* response.json)).id);
  });

import { createHash } from 'node:crypto';
import { Clock, Effect, Schema } from 'effect';
import { HttpClientRequest } from 'effect/http';
import type { GitHubClient } from '../github/client.ts';
import type { Policy } from '../policy.ts';
import type { WorkQueue } from '../queue/work-queue.ts';

const positive = Schema.Int.check(Schema.isGreaterThan(0));
const body = Schema.String.check(Schema.isBetweenLength(1, 8192));
const target = {
  id: positive,
  number: positive,
  repository: Schema.String.check(Schema.isPattern(/^[\w.-]+\/[\w.-]+$/)),
  account: Schema.String,
  key: Schema.String.check(Schema.isPattern(/^[\w-]{8,100}$/)),
};
const Action = Schema.Union([
  Schema.Struct({ ...target, command: Schema.Literal('operator.reply'), body }),
  Schema.Struct({
    ...target,
    id: Schema.optional(positive),
    command: Schema.Literal('operator.submit'),
    body,
  }),
  Schema.Struct({
    ...target,
    command: Schema.Literal('operator.notify'),
    recipient: Schema.String.check(Schema.isPattern(/^[\w-]+$/)),
    body,
  }),
  Schema.Struct({
    ...target,
    command: Schema.Literal('operator.react'),
    content: Schema.Literals(['+1', '-1', 'laugh', 'hooray', 'heart']),
  }),
  Schema.Struct({
    ...target,
    command: Schema.Literal('operator.resume'),
    questionId: Schema.String,
    answerUrl: Schema.String,
  }),
  Schema.Struct({ ...target, command: Schema.Literal('operator.cancel') }),
]);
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
  queue: typeof WorkQueue.Service,
  policy: typeof Policy.Service,
  account: string,
  visible: (repository: string, number: number) => boolean,
  github?: typeof GitHubClient.Service,
) =>
  Effect.gen(function* () {
    const fields = yield* Schema.decodeUnknownEffect(
      Schema.fromJsonString(Schema.Record(Schema.String, Schema.Unknown)),
    )(raw);
    const a = yield* Schema.decodeUnknownEffect(Action)(
      { ...fields, command },
      { onExcessProperty: 'error' },
    );
    const job = a.id === undefined ? undefined : yield* queue.job(a.id);
    if (
      (a.id !== undefined && !job) ||
      !visible(a.repository, a.number) ||
      a.account !== account ||
      (job &&
        (job.work.repository.toLowerCase() !== a.repository.toLowerCase() ||
          job.work.subject.number !== a.number ||
          !job.work.targets.some((t) => t.toLowerCase() === account)))
    )
      return yield* refuse;
    const rule = policy.forRepository(a.repository);
    if (!rule.accepted || rule.execution === 'denied') return yield* refuse;
    const now = yield* Clock.currentTimeMillis;
    const digest = createHash('sha256')
      .update(
        JSON.stringify({ ...a, repository: a.repository.toLowerCase() }, Object.keys(a).sort()),
      )
      .digest('hex');
    const cached = yield* queue.actionState(a.key);
    if (cached && cached.digest !== digest) return yield* refuse;
    if (a.command === 'operator.submit') {
      const ref = `operator-${digest}`;
      if (cached?.receipt)
        return yield* Schema.decodeUnknownEffect(Schema.fromJsonString(Schema.Unknown))(
          cached.receipt,
        );
      if (!github || !a.body.trim()) return yield* refuse;
      const client = yield* github.authenticated;
      const path = `/repos/${a.repository}/issues/${a.number}`;
      const response = yield* client.get(path);
      if (response.status !== 200) return yield* refuse;
      const issue = yield* Schema.decodeUnknownEffect(
        Schema.Struct({
          number: positive,
          title: Schema.String,
          state: Schema.Literal('open'),
          html_url: Schema.String,
          pull_request: Schema.optional(Schema.Struct({ url: Schema.String })),
        }),
      )(yield* response.json);
      const pr = issue.pull_request;
      const url = `https://github.com/${a.repository}/${pr ? 'pull' : 'issues'}/${a.number}`;
      if (
        issue.number !== a.number ||
        issue.html_url.toLowerCase() !== url.toLowerCase() ||
        (pr &&
          pr.url.toLowerCase() !==
            `https://api.github.com/repos/${a.repository}/pulls/${a.number}`.toLowerCase())
      )
        return yield* refuse;
      const subject = {
        kind: pr ? ('pull_request' as const) : ('issue' as const),
        number: a.number,
        url: issue.html_url,
        title: issue.title,
      };
      if (job && job.work.subject.kind !== subject.kind) return yield* refuse;
      const result = yield* queue.enqueue(
        {
          deliveryId: ref,
          interactionId: ref,
          repository: issue.html_url.split('/').slice(3, 5).join('/'),
          subject,
          sender: account,
          targets: [account],
          reasons: ['mentioned'],
          ...(rule.execution === 'approval' ? { approvalRequired: true } : {}),
          operatorInstruction: a.body,
        },
        policy.maxQueueDepth,
        policy.approvalExpiryMs,
        { key: a.key, digest },
      );
      return { jobId: result.jobId };
    }

    if (!job) return yield* refuse;
    const local = a.command === 'operator.cancel' || a.command === 'operator.resume';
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

    if (
      (a.command === 'operator.reply' || a.command === 'operator.notify') &&
      /@[\w-]/.test(a.body)
    )
      return yield* refuse;
    if (cached?.receipt)
      return yield* Schema.decodeUnknownEffect(Schema.fromJsonString(Schema.Unknown))(
        cached.receipt,
      );
    const client =
      github && (!local || a.command === 'operator.resume')
        ? yield* github.authenticated
        : undefined;
    if (a.command === 'operator.resume') {
      if (!client || job.questionId !== a.questionId) return yield* refuse;
      const commentId = a.answerUrl.split('#issuecomment-')[1];
      if (!commentId || !/^\d+$/.test(commentId)) return yield* refuse;
      const response = yield* client.get(`/repos/${a.repository}/issues/comments/${commentId}`);
      if (response.status !== 200) return yield* refuse;
      const answer = yield* Schema.decodeUnknownEffect(
        Schema.Struct({ html_url: Schema.String, user: Schema.Struct({ login: Schema.String }) }),
      )(yield* response.json);
      const author = answer.user.login.toLowerCase();
      if (
        answer.html_url !== a.answerUrl ||
        !rule.trustedSenders.includes(author) ||
        !job.questionAnswerers?.includes(author)
      )
        return yield* refuse;
    }
    if (
      !cached &&
      (a.command === 'operator.reply' || a.command === 'operator.notify') &&
      (yield* queue.questionWaitingOn(a.repository, a.number))
    )
      return yield* refuse;
    const prior = yield* queue.reserveAction(a.key, digest, a.id, a.command, now);
    if (prior.digest !== digest) return yield* refuse;
    if (prior.receipt)
      return yield* Schema.decodeUnknownEffect(Schema.fromJsonString(Schema.Unknown))(
        prior.receipt,
      );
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
    if (!client) return yield* refuse;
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
      const since = encodeURIComponent(new Date(prior.created - 300000).toISOString());
      for (let page = 1; page <= 10; page++) {
        const response = yield* client.get(`${url}?per_page=100&page=${page}&since=${since}`);
        if (response.status !== 200) return yield* refuse;
        const rows = yield* Schema.decodeUnknownEffect(Schema.Array(comment))(yield* response.json);
        const found = rows.find(
          (c) => c.user.login.toLowerCase() === account && c.body.endsWith(marker),
        );
        if (found) return yield* landed(found.id);
        if (rows.length < 100) break;
      }
      return yield* Effect.fail('OPERATOR_UNRESOLVED');
    }
    if (!react && (yield* queue.questionWaitingOn(a.repository, a.number))) {
      yield* queue.releaseAction(a.key, digest);
      return yield* refuse;
    }
    const payload = react ? { content: a.content } : { body: `${message}\n\n${marker}` };
    const response = yield* client.execute(
      HttpClientRequest.post(url).pipe(HttpClientRequest.bodyJsonUnsafe(payload)),
    );
    if (
      response.status >= 400 &&
      response.status < 500 &&
      response.status !== 408 &&
      prior.inserted
    ) {
      yield* queue.releaseAction(a.key, digest);
      return yield* refuse;
    }
    if (response.status !== 201 && response.status !== 200)
      return yield* Effect.fail('OPERATOR_UNRESOLVED');
    return yield* landed((yield* Schema.decodeUnknownEffect(receipt)(yield* response.json)).id);
  });

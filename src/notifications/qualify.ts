import { Clock, Data, Effect, Schema } from 'effect';
import { HttpClientRequest } from 'effect/http';
import { bounded, exceeds } from '../bounded.ts';
import { GitHubClient, type GitHubHttpClient } from '../github/client.ts';
import type { IgnoreReason, IntakeNote } from '../intake-decision.ts';
import type { Routing } from '../policy.ts';
import type { ContextRef, TriggerRecord, WorkItem } from '../work-item.ts';
import {
  type NotificationThread,
  optionalNullable,
  subjectRef,
  UNMENTIONABLE_REASONS,
} from './thread.ts';

/**
 * Every failure this module produces carries this tag. In particular a schema
 * decode failure on a GitHub *response* is wrapped here, never surfaced as a
 * `Schema.SchemaError`: the delivery worker treats `SchemaError` as terminal,
 * and a truncated or changed response body is not a property of the delivery.
 */
export class NotificationError extends Data.TaggedError('NotificationError')<{
  readonly message: string;
  readonly cause?: unknown;
}> {}

export type QualificationPolicy = {
  readonly routingFor?: ((sender: string) => Routing) | undefined;
  /** The login the daemon authenticates as, confirmed by `GET /user`. */
  readonly selfLogin: string;
  readonly trustedSenders: readonly string[];
};

/** A question a job on this subject is parked on, and who may answer it. */
export type PendingQuestion = {
  readonly id: string;
  readonly answerers: readonly string[];
  /** Epoch ms the question was put to the thread; nothing older can answer it. */
  readonly askedAt: number;
};

export type QualifiedNotification = {
  readonly messages?: readonly TriggerRecord[];
  /** `undefined` when the thread did not become work. */
  readonly work: WorkItem | undefined;
  /** Eligible only when an earlier delivery already queued the primary trigger. */
  readonly laterReply?: WorkItem;
  /**
   * The reply that answers the parked question, when one arrived. The comment
   * it names is consumed: it never also appears as `work`, so answering cannot
   * resume the parked job and start a second one from the same words.
   */
  readonly answer?: { readonly questionId: string; readonly url: string; readonly author: string };
  /** Cursor value to store once this thread is processed, epoch ms. */
  readonly lastActivityAt: number;
  /** Set exactly when `work` is not: which exit refused the thread. */
  readonly ignored?: { readonly reason: IgnoreReason; readonly notes?: readonly IntakeNote[] };
};

type Candidate = {
  readonly at: number;
  readonly author: string | undefined;
  readonly ref: ContextRef;
  readonly url: string;
  readonly body: string | undefined;
  /** GraphQL's `lastEditedAt`, verbatim, once an edit has been attributed. */
  readonly editedAt?: string;
  /**
   * Who made that edit. Kept apart from `author` because an edit that elevates
   * leaves `author` on the original poster, losing the editor's login entirely.
   */
  readonly editor?: string;
  /**
   * ! Who posted it, fixed at construction and never rewritten. `author` is the
   * ! login the text is *trusted as*, which `attributed()` moves to the editor
   * ! on an edit that did not elevate — so it cannot also serve as the record of
   * ! who wrote it. Nothing that decides trust may read this field.
   */
  readonly poster: string | undefined;
  /**
   * The version this body was read at. Creation time until an edit is
   * attributed, never the REST `updated_at`, which moves on any activity at all
   * and so cannot say which text was seen.
   */
  readonly revision: string;
};

type Edit = {
  readonly editor: string | undefined;
  readonly lastEditedAt: string | undefined;
};

const PAGE_SIZE = 100;

const PAGE_CEILING = 10;

const User = Schema.Struct({ login: Schema.String });

const Subject = Schema.Struct({
  title: Schema.String,
  html_url: Schema.String,
  body: optionalNullable(Schema.String),
  user: optionalNullable(User),
  created_at: Schema.String,
  updated_at: Schema.String,
  // 'open' | 'closed'. A closed subject ends its thread's live window.
  state: optionalNullable(Schema.String),
});

/**
 * A submitted pull-request review, whose own body can carry the mention.
 *
 * A third comment species GitHub notifies on; `/pulls/{n}/comments` holds only
 * inline threads.
 */
const Review = Schema.Struct({
  id: Schema.Number,
  node_id: Schema.String,
  html_url: Schema.String,
  body: optionalNullable(Schema.String),
  user: optionalNullable(User),
  submitted_at: optionalNullable(Schema.String),
});

const Comment = Schema.Struct({
  id: Schema.Number,
  node_id: Schema.String,
  html_url: Schema.String,
  body: optionalNullable(Schema.String),
  user: optionalNullable(User),
  created_at: Schema.String,
  updated_at: Schema.String,
});

/**
 * One issue-timeline event — the only record of who assigned her or requested
 * her review: an assignment carries no comment whose author could be trusted.
 * A `review_requested` event naming a team says nothing about her, so the
 * requested reviewer is checked rather than trusted blindly.
 */
const TimelineEvent = Schema.Struct({
  id: Schema.Number,
  event: Schema.String,
  actor: optionalNullable(User),
  assigner: Schema.optional(Schema.NullOr(User)),
  assignee: optionalNullable(User),
  review_requester: optionalNullable(User),
  requested_reviewer: optionalNullable(User),
  created_at: Schema.String,
});

// All login comparison in this module is lowercase-trimmed.
const normalizeLogin = (login: string): string => login.trim().toLowerCase();

const parseDate = (value: string): number | undefined => {
  const ms = Date.parse(value);
  return Number.isNaN(ms) ? undefined : ms;
};

// A real HTML comment renders away; `<code>` and `<pre>` written as raw HTML
// display what they wrap. Both are matched on the rendered text rather than
// per callback, because a raw HTML block arrives as one chunk carrying its own
// markup, and an attribute may contain `>`. An unterminated one takes the rest
// of the body, which is the direction that loses a mention rather than invents
// one.
const HTML_COMMENT = /<!--[\s\S]*?(?:-->|$)/g;
const DISPLAYED_HTML = /<(code|pre)\b[\s\S]*?(?:<\/\1[ \t]*>|$)/gi;
const RAW_TAG = /<\/?[a-z][^>]*>/gi;
// ! `Bun.markdown` does not implement GFM's bare-URL autolink, so a pasted
// ! `https://host/@login` arrives as prose and reads as addressed. GitHub links
// ! no mention inside an autolink, and none is ever written in one.
const BARE_URL = /(?:https?:\/\/|www\.)\S+/gi;

/**
 * Reduces a body to the text GitHub would apply its mention linkifier to.
 *
 * GitHub renders first and linkifies the result, so every rule that depends on
 * what a delimiter *renders to* — an underscore consumed as emphasis, a
 * backslash consumed as an escape, a backtick run that never pairs — resolves
 * for free here and cannot be expressed on the raw Markdown at all.
 *
 * Code and code spans are dropped because GitHub links nothing inside them.
 * Quoted prose is dropped for a different reason, and it is lictor's rule
 * rather than GitHub's: GitHub's reply button quotes what it replies to and
 * does link a mention inside the quote, so without this a reader agreeing with
 * "@her do X" produces a second job attributed to whoever agreed.
 *
 * ! Every element becomes a boundary, whether its text is kept or dropped.
 * ! GitHub linkifies each text node separately, so a mention opening one is
 * ! addressed however the previous node ended — `a**b**@her` links. Join the
 * ! nodes instead and that `b` runs into the `@` and silently swallows it.
 */
const addressable = (body: string): string => {
  const drop = (): string => ' ';
  const keep = (children: string): string => ` ${children} `;
  const block = (children: string): string => `${children}\n`;

  const rendered = Bun.markdown.render(body, {
    code: drop,
    codespan: drop,
    // The quote's prose goes, but a `<code>` or `<pre>` tag it opened stays: an
    // unclosed one displays every line after the quote on GitHub too, and
    // dropping it here would leave that text looking addressed.
    blockquote: (children) => ` ${(children.match(RAW_TAG) ?? []).join(' ')} `,
    // A mention in link text is displayed, never linked: GitHub does not nest
    // one anchor inside another.
    link: drop,
    image: drop,
    strong: keep,
    emphasis: keep,
    strikethrough: keep,
    html: block,
    paragraph: block,
    heading: block,
    listItem: block,
    th: block,
    td: block,
    hr: block,
  });

  return rendered
    .replace(HTML_COMMENT, ' ')
    .replace(DISPLAYED_HTML, ' ')
    .replace(RAW_TAG, ' ')
    .replace(BARE_URL, ' ');
};

// Measured against `POST /markdown` rather than taken from the spec: GitHub
// opens a mention after anything but a word character or a backtick, and ends
// it before anything but a word character, `-`, `/`, or a backtick. `/` is the
// team-mention separator, and `@org/team` names no user.
const MENTION_OPENS_AFTER = '[^a-z0-9_`]';
const MENTION_CLOSES_BEFORE = '(?![a-z0-9_/`-])';

// ! Deliberately narrow, not to be loosened: matching a login that merely
// ! prefixes hers would put someone else's mention into her queue.
const mentionPattern = (login: string): RegExp => {
  const escaped = login.replace(/[.*+?^${}()|[\]\\]/g, '\\$&');
  return new RegExp(`(^|${MENTION_OPENS_AFTER})@${escaped}${MENTION_CLOSES_BEFORE}`, 'i');
};

const mentions = (body: string, login: string): Effect.Effect<boolean, NotificationError> =>
  // A throw inside `Effect.gen` is a defect that `Effect.catch` never sees, and a
  // trusted sender's prose is still prose nobody here wrote.
  Effect.try({
    try: () => mentionPattern(login).test(addressable(body)),
    catch: (cause) => new NotificationError({ message: 'Failed to render a body', cause }),
  });

// Generic over the client's error channel: the authenticated client can also
// fail resolving the credential, and a narrower type forces a cast at the only
// call site that has one.
type Authenticated<E> = GitHubHttpClient<E>;

const fetchResponse = <E>(
  client: Authenticated<E>,
  path: string,
  query: Record<string, string | undefined>,
) => {
  const params = new URLSearchParams();
  for (const [key, value] of Object.entries(query)) {
    if (value !== undefined) params.set(key, value);
  }
  const search = params.toString();
  const url = search === '' ? path : `${path}?${search}`;
  return client
    .execute(HttpClientRequest.get(url))
    .pipe(
      Effect.mapError(
        (cause) => new NotificationError({ message: `Could not reach GitHub for ${path}`, cause }),
      ),
    );
};

// An unparseable body wraps like every other enrichment failure: a truncated
// 200 is as transient as a request that never arrived, and letting its error
// escape would put it outside the retry budget.
const readJson = (
  response: { readonly json: Effect.Effect<unknown, unknown> },
  path: string,
): Effect.Effect<unknown, NotificationError> =>
  response.json.pipe(
    Effect.mapError(
      (cause) => new NotificationError({ message: `Could not read the body of ${path}`, cause }),
    ),
  );

const decodeJson = <A, I>(
  schema: Schema.Codec<A, I>,
  value: unknown,
  label: string,
): Effect.Effect<A, NotificationError> =>
  Effect.try({
    try: () => Schema.decodeUnknownSync(schema)(value),
    catch: (cause) =>
      new NotificationError({ message: `${label} response did not match its schema`, cause }),
  });

const fetchSubject = <E>(
  client: Authenticated<E>,
  repository: string,
  number: number,
): Effect.Effect<Schema.Schema.Type<typeof Subject>, NotificationError> =>
  Effect.gen(function* () {
    const path = `/repos/${repository}/issues/${number}`;
    const response = yield* fetchResponse(client, path, {});
    if (response.status < 200 || response.status >= 300) {
      return yield* new NotificationError({
        message: `GitHub returned status ${response.status} for ${path}`,
      });
    }
    return yield* Effect.flatMap(readJson(response, path), (json) =>
      decodeJson(Subject, json, path),
    );
  });

/**
 * Page number `Link: rel="last"` points at, when GitHub supplies one.
 *
 * The only way to read the endpoint newest-first — it takes no `direction`, so
 * the last page is the sole handle on the newest comments. Without it a
 * truncated scan holds the oldest half of the window, the wrong half when the
 * newest mentioning comment decides trust.
 */
const lastPage = (link: string | undefined): number | undefined => {
  if (link === undefined) return undefined;
  const match = /[?&]page=(\d+)[^>]*>;\s*rel="last"/.exec(link);
  if (match?.[1] === undefined) return undefined;
  const page = Number(match[1]);
  return Number.isSafeInteger(page) && page > 1 ? page : undefined;
};

const readPage = <A, I, E>(
  client: Authenticated<E>,
  path: string,
  element: Schema.Codec<A, I>,
  page: number,
  since: number | undefined,
) =>
  Effect.gen(function* () {
    const response = yield* fetchResponse(client, path, {
      per_page: String(PAGE_SIZE),
      page: String(page),
      ...(since === undefined ? {} : { since: new Date(since).toISOString() }),
    });
    if (response.status < 200 || response.status >= 300) {
      return yield* new NotificationError({
        message: `GitHub returned status ${response.status} for ${path}`,
      });
    }
    const items = yield* Effect.flatMap(readJson(response, path), (json) =>
      decodeJson(Schema.Array(element), json, path),
    );
    return { items, link: response.headers.link };
  });

/**
 * Every element of a paginated list in the window, newest pages first.
 *
 * Page 1 fixes the page count (`Link` is the only place it appears); from then
 * on the walk runs backwards, so exhausting the budget drops the oldest entries,
 * which makes truncation safe instead of failing the delivery. When the walk
 * never reaches page 2 those hundred entries are the oldest and are dropped.
 */
const fetchNewestFirst = <A, I, E>(
  client: Authenticated<E>,
  path: string,
  element: Schema.Codec<A, I>,
  since: number | undefined,
): Effect.Effect<readonly A[], NotificationError> =>
  Effect.gen(function* () {
    const first = yield* readPage(client, path, element, 1, since);
    const last = lastPage(first.link);
    if (last === undefined) return first.items;

    const stopAt = Math.max(2, last - (PAGE_CEILING - 1) + 1);
    const newer: A[] = [];
    for (let page = last; page >= stopAt; page -= 1) {
      const next = yield* readPage(client, path, element, page, since);
      newer.unshift(...next.items);
    }
    if (stopAt === 2) return [...first.items, ...newer];

    yield* Effect.logWarning(
      'Paginated window exceeded the page budget; the oldest entries were not examined',
    ).pipe(Effect.annotateLogs({ path, pages: last, budget: PAGE_CEILING }));
    return newer;
  });

const fetchComments = <E>(
  client: Authenticated<E>,
  path: string,
  since: number | undefined,
): Effect.Effect<readonly Schema.Schema.Type<typeof Comment>[], NotificationError> =>
  fetchNewestFirst(client, path, Comment, since);

// Paginated newest-first like the comment streams: the endpoint returns
// oldest-first, takes no `since`, and reading only page 1 hides the newest
// reviews past a hundred.
const fetchReviews = <E>(
  client: Authenticated<E>,
  repository: string,
  number: number,
): Effect.Effect<readonly Schema.Schema.Type<typeof Review>[], NotificationError> =>
  fetchNewestFirst(client, `/repos/${repository}/pulls/${number}/reviews`, Review, undefined);

/**
 * The newest in-window timeline event that put her on this thread.
 *
 * `assigned` matches when she is the assignee; `review_requested` when she is
 * the requested reviewer. Returns the newest event whose causer is a trusted
 * sender — trust first, newest second, exactly like the mention path — or
 * `undefined` when there is nothing worth acting on.
 */
const fetchTriggeringEvent = <E>(
  client: Authenticated<E>,
  repository: string,
  number: number,
  reason: 'assign' | 'review_requested',
  selfLogin: string,
  trusted: ReadonlySet<string>,
  since: number | undefined,
): Effect.Effect<
  { id: number; created_at: string; sender: string } | undefined,
  NotificationError
> =>
  Effect.gen(function* () {
    const wanted = reason === 'assign' ? 'assigned' : 'review_requested';
    const events = yield* fetchNewestFirst(
      client,
      `/repos/${repository}/issues/${number}/events`,
      TimelineEvent,
      undefined,
    );
    const inWindow = events.filter((event) => {
      if (event.event !== wanted) return false;
      const at = parseDate(event.created_at);
      if (at === undefined || (since !== undefined && at < since)) return false;
      return reason === 'assign'
        ? normalizeLogin(event.assignee?.login ?? '') === selfLogin
        : // A team request names no individual — skipped rather than guessed.
          normalizeLogin(event.requested_reviewer?.login ?? '') === selfLogin;
    });
    // Trust first, newest second: trusting the newest match lets an untrusted
    // assigner silence a trusted one with assign → unassign → assign.
    const eligible = inWindow.flatMap((event) => {
      // GitHub can report the assignee as actor. Use actor only when assigner is absent.
      const { assigner = event.actor } = event;
      const causer = reason === 'assign' ? assigner : event.review_requester;
      const sender = normalizeLogin(causer?.login ?? '');
      return sender !== '' && sender !== selfLogin && trusted.has(sender)
        ? [{ event, sender }]
        : [];
    });
    const chosen = eligible.at(-1);
    if (chosen === undefined) return undefined;
    // Authority withdrawn after the trigger cancels it — acting anyway spends
    // work nobody asked for. Compared by position, not timestamp: the timeline
    // is chronological while timestamps have only second granularity.
    const chosenIndex = events.indexOf(chosen.event);
    const rescinded = events.some((event, index) => {
      if (index <= chosenIndex) return false;
      return reason === 'assign'
        ? event.event === 'unassigned' && normalizeLogin(event.assignee?.login ?? '') === selfLogin
        : event.event === 'review_request_removed' &&
            normalizeLogin(event.requested_reviewer?.login ?? '') === selfLogin;
    });
    if (rescinded) return undefined;
    const transition = events.findLastIndex(
      ({ event }) => event === 'closed' || event === 'reopened',
    );
    if (events[transition]?.event === 'closed' || chosenIndex < transition) {
      yield* Effect.logInfo(
        'Trigger skipped: reassign or request review again after reopening.',
      ).pipe(Effect.annotateLogs({ repository, subject: number, reason }));
      return undefined;
    }
    const { id, created_at } = chosen.event;
    return { id, created_at, sender: chosen.sender };
  });

const EditNode = Schema.Struct({
  id: Schema.String,
  editor: optionalNullable(User),
  lastEditedAt: optionalNullable(Schema.String),
});

const EditsResponse = Schema.Struct({
  data: optionalNullable(
    Schema.Struct({
      nodes: optionalNullable(Schema.Array(Schema.NullOr(EditNode))),
      repository: optionalNullable(
        Schema.Struct({
          issueOrPullRequest: optionalNullable(EditNode),
        }),
      ),
    }),
  ),
  errors: optionalNullable(Schema.Array(Schema.Struct({ message: Schema.String }))),
});

const EDITS_QUERY =
  'query($ids:[ID!]!,$owner:String!,$name:String!,$number:Int!,$nodes:Boolean!,$subject:Boolean!){nodes(ids:$ids) @include(if:$nodes){id ... on IssueComment{editor{login} lastEditedAt} ... on PullRequestReviewComment{editor{login} lastEditedAt} ... on PullRequestReview{editor{login} lastEditedAt}} repository(owner:$owner,name:$name) @include(if:$subject){issueOrPullRequest(number:$number){... on Issue{id editor{login} lastEditedAt} ... on PullRequest{id editor{login} lastEditedAt}}}}';

const toEdit = (node: Schema.Schema.Type<typeof EditNode>): Edit => ({
  editor: node.editor?.login,
  lastEditedAt: node.lastEditedAt ?? undefined,
});

const isEdited = (created: string, updated: string): boolean =>
  Date.parse(created) !== Date.parse(updated);

type Edits = { readonly nodes: ReadonlyMap<string, Edit>; readonly subject: Edit | undefined };

// GitHub's ceiling on one `nodes(ids:)` lookup. Reviews are asked about
// unconditionally, so a first sweep of a busy pull request can exceed it.
const EDITS_PAGE_SIZE = 100;

/**
 * Who last edited each candidate that may have been edited, and when.
 *
 * REST names no editor, so GraphQL is the only source of that identity. One
 * request serves the whole thread: comments and reviews by node id, the subject
 * by number. A subject's `updated_at` moves on any activity, not only a body
 * edit, so it is asked about on nearly every thread; a comment only when its
 * timestamps disagree; a review always, since REST gives it no `updated_at`.
 */
const fetchEdits = <E>(
  client: Authenticated<E>,
  repository: string,
  number: number,
  nodeIds: readonly string[],
  subjectEdited: boolean,
): Effect.Effect<Edits, NotificationError> =>
  Effect.gen(function* () {
    const nodes = new Map<string, Edit>();
    if (nodeIds.length === 0 && !subjectEdited) return { nodes, subject: undefined };

    let subject: Edit | undefined;
    for (let start = 0; start === 0 || start < nodeIds.length; start += EDITS_PAGE_SIZE) {
      const page = yield* fetchEditsPage(
        client,
        repository,
        number,
        nodeIds.slice(start, start + EDITS_PAGE_SIZE),
        subjectEdited && start === 0,
      );
      for (const [id, edit] of page.nodes) nodes.set(id, edit);
      if (start === 0) subject = page.subject;
    }
    return { nodes, subject };
  });

const fetchEditsPage = <E>(
  client: Authenticated<E>,
  repository: string,
  number: number,
  nodeIds: readonly string[],
  subjectEdited: boolean,
): Effect.Effect<Edits, NotificationError> =>
  Effect.gen(function* () {
    const nodes = new Map<string, Edit>();
    const path = '/graphql';
    const [owner, name] = repository.split('/');
    const body = {
      query: EDITS_QUERY,
      variables: {
        ids: nodeIds,
        owner,
        name,
        number,
        nodes: nodeIds.length > 0,
        subject: subjectEdited,
      },
    };
    const response = yield* client
      .execute(HttpClientRequest.bodyJsonUnsafe(HttpClientRequest.post(path), body))
      .pipe(
        Effect.mapError(
          (cause) =>
            new NotificationError({ message: `Could not reach GitHub for ${path}`, cause }),
        ),
      );
    if (response.status < 200 || response.status >= 300) {
      return yield* new NotificationError({
        message: `GitHub returned status ${response.status} for ${path}`,
      });
    }
    const parsed = yield* Effect.flatMap(readJson(response, path), (json) =>
      decodeJson(EditsResponse, json, path),
    );
    // A 200 with no `data` is the GraphQL shape of a failed request. Partial
    // data beside `errors` is kept: a node GitHub could not resolve comes back
    // null and its candidate keeps its creation, which is the safe direction.
    if (parsed.data === undefined) {
      return yield* new NotificationError({
        message: `GitHub returned no data for ${path}`,
        cause: parsed.errors,
      });
    }
    for (const node of parsed.data.nodes ?? []) {
      if (node !== null) nodes.set(node.id, toEdit(node));
    }
    const subjectNode = parsed.data.repository?.issueOrPullRequest;
    return { nodes, subject: subjectNode === undefined ? undefined : toEdit(subjectNode) };
  });

/**
 * ! An edited text belongs to the less trusted of its author and its editor.
 * ! REST names no editor, so keying on `updated_at` alone would attribute a
 * ! stranger's edit to the original, possibly trusted, author; and a trusted
 * ! user tidying a stranger's comment did not write the instruction in it, so
 * ! a foreign edit never lifts a body above the trust it was posted with. With
 * ! no named editor the candidate keeps its creation: lost, not misattributed.
 */
const attributed = (
  candidate: Candidate,
  edit: Edit | undefined,
  trusted: ReadonlySet<string>,
): Candidate => {
  if (edit?.lastEditedAt === undefined) return candidate;
  const at = parseDate(edit.lastEditedAt);
  if (at === undefined) return candidate;
  // ! The revision follows the edit even where nobody can be named for it. REST
  // ! hands back the *edited* body either way, so leaving the stamp at creation
  // ! would file post-edit text under the version that preceded it — the one
  // ! pairing this record exists to make impossible. Trust is the separate
  // ! question below, and an unattributable edit still answers it at creation.
  const revised: Candidate = { ...candidate, revision: edit.lastEditedAt };
  if (edit.editor === undefined) return revised;
  const original = candidate.author;
  const elevates =
    trusted.has(normalizeLogin(edit.editor)) &&
    (original === undefined || !trusted.has(normalizeLogin(original)));
  return {
    ...revised,
    at,
    author: elevates ? original : edit.editor,
    editedAt: edit.lastEditedAt,
    editor: edit.editor,
  };
};

/**
 * The accepted request, frozen. Built from what qualification already read, so
 * nothing downstream has to fetch prose that may since have changed.
 */
const recordOf = (candidate: Candidate, maxBytes: number, observedAt: number): TriggerRecord => ({
  source: candidate.ref,
  url: candidate.url,
  text: bounded(candidate.body ?? '', maxBytes),
  clipped: exceeds(candidate.body ?? '', maxBytes),
  poster: candidate.poster ?? '',
  ...(candidate.editor === undefined ? {} : { editor: candidate.editor }),
  revision: candidate.revision,
  observedAt,
});

const commentCandidate = (
  comment: Schema.Schema.Type<typeof Comment>,
  kind: 'issue_comment' | 'review_comment',
  edit: Edit | undefined,
  trusted: ReadonlySet<string>,
): Candidate =>
  attributed(
    {
      at: Date.parse(comment.created_at),
      author: comment.user?.login,
      poster: comment.user?.login,
      revision: comment.created_at,
      ref: { kind, id: comment.id },
      url: comment.html_url,
      body: comment.body,
    },
    edit,
    trusted,
  );

/**
 * Order within one second, where GitHub's timestamps cannot separate candidates.
 * A total order, not a meaningful one: body candidates carry no id at all, and
 * issue/review-comment ids are disjoint sequences compared only so the winner
 * stays stable. Same-kind pairs do order correctly — the case this exists for.
 */
const rankOf = (candidate: Candidate): readonly [number, number] => {
  switch (candidate.ref.kind) {
    case 'body':
      return [0, 0];
    case 'issue_comment':
      return [1, candidate.ref.id];
    case 'review_comment':
      return [2, candidate.ref.id];
    case 'review':
      return [3, candidate.ref.id];
    case 'assigned':
      return [4, candidate.ref.id];
    case 'review_requested':
      return [5, candidate.ref.id];
  }
};

const outranks = (candidate: Candidate, best: Candidate): boolean => {
  const [kind, id] = rankOf(candidate);
  const [bestKind, bestId] = rankOf(best);
  return kind === bestKind ? id > bestId : kind > bestKind;
};

// IDs order comment creation within one stream, never edits or review submissions.
const replyAfter = (reply: Candidate, other: Candidate) =>
  reply.at > other.at ||
  (reply.at === other.at &&
    !reply.editedAt &&
    !other.editedAt &&
    (reply.ref.kind === 'issue_comment' || reply.ref.kind === 'review_comment') &&
    reply.ref.kind === other.ref.kind &&
    reply.ref.id > other.ref.id);

const ignoredFor = (reason: IgnoreReason, notes: readonly IntakeNote[]) =>
  notes.length === 0 ? { reason } : { reason, notes };

export const qualifyNotification = (input: {
  readonly deliveryId: string;
  readonly thread: NotificationThread;
  readonly policy: QualificationPolicy;
  /** Newest activity already turned into work for this thread, epoch ms. */
  readonly cursorMs: number | undefined;
  /**
   * Whether a trusted trigger has armed this thread's live window. While true,
   * replies from trusted participants continue the work.
   */
  readonly live?: boolean;
  /**
   * The question a job on this subject is waiting on. Present means one reply
   * in this window may be an answer rather than a trigger.
   */
  readonly question?: PendingQuestion;
  /**
   * Comment URLs already taken as answers on this subject. A replayed delivery
   * sees no pending question, so without these the comment that answered one
   * reads as an ordinary mention and starts a job of its own.
   */
  readonly answersTaken?: readonly string[];
  /**
   * Byte budget for the recorded trigger text. Shares the delivery's ceiling
   * rather than deriving one from GitHub's own body cap, which is undocumented
   * and stated in characters — this way nothing here depends on that number
   * being right, only on it being the smaller of the two.
   */
  readonly triggerMaxBytes: number;
}): Effect.Effect<QualifiedNotification, NotificationError, GitHubClient> =>
  Effect.scoped(
    Effect.gen(function* () {
      const lastActivityAt = Date.parse(input.thread.updated_at);

      // Checked first: every bound below derives from it, and an unreadable
      // `updated_at` leaves the comment scan with no anchor — a full history
      // scan and the delivery's whole attempt budget.
      if (Number.isNaN(lastActivityAt)) {
        yield* Effect.logWarning('Notification dropped: its activity time is unreadable').pipe(
          Effect.annotateLogs({ threadId: input.thread.id, updatedAt: input.thread.updated_at }),
        );
        return {
          work: undefined,
          lastActivityAt,
          ignored: { reason: 'activity_time_unreadable' as const },
        };
      }

      if (UNMENTIONABLE_REASONS.has(input.thread.reason)) {
        yield* Effect.logDebug('Notification skipped: machine traffic carries no mention').pipe(
          Effect.annotateLogs({ threadId: input.thread.id, reason: input.thread.reason }),
        );
        return { work: undefined, lastActivityAt, ignored: { reason: 'machine_traffic' as const } };
      }

      const ref = subjectRef(input.thread);
      if (ref === undefined) {
        yield* Effect.logDebug(
          'Notification skipped: the subject has no issue number to act on',
        ).pipe(Effect.annotateLogs({ threadId: input.thread.id, type: input.thread.subject.type }));
        return {
          work: undefined,
          lastActivityAt,
          ignored: { reason: 'no_subject_number' as const },
        };
      }

      // `undefined` allowed: with no cursor and no read mark the thread is new
      // to her, and newest-first walking makes an unbounded window drop the
      // oldest comments, not the triggering one.
      const since =
        input.cursorMs ??
        (input.thread.last_read_at === undefined
          ? undefined
          : parseDate(input.thread.last_read_at));

      const selfLogin = normalizeLogin(input.policy.selfLogin);
      const trusted = new Set(input.policy.trustedSenders.map(normalizeLogin));
      const allows = (sender: string, kind: 'mention' | 'assignment' | 'review' | 'reply') =>
        trusted.has(sender) && input.policy.routingFor?.(sender)[kind] !== false;

      const github = yield* GitHubClient;
      const client = yield* github.authenticated;
      const repository = input.thread.repository.full_name;

      // Serves pull requests too; its html_url points at the pull request.
      const subject = yield* fetchSubject(client, repository, ref.number);

      const conversationComments = yield* fetchComments(
        client,
        `/repos/${repository}/issues/${ref.number}/comments`,
        since,
      );

      let reviewComments: readonly Schema.Schema.Type<typeof Comment>[] = [];
      let reviews: readonly Schema.Schema.Type<typeof Review>[] = [];
      if (ref.kind === 'pull_request') {
        reviewComments = yield* fetchComments(
          client,
          `/repos/${repository}/pulls/${ref.number}/comments`,
          since,
        );
        // The endpoint takes no `since`; unwindowed, every old review would
        // re-trigger on each sweep and be asked about on each.
        reviews = (yield* fetchReviews(client, repository, ref.number)).filter(
          (review) =>
            since === undefined ||
            (review.submitted_at !== undefined && Date.parse(review.submitted_at) >= since),
        );
      }

      const edits = yield* fetchEdits(
        client,
        repository,
        ref.number,
        [...conversationComments, ...reviewComments]
          .filter((comment) => isEdited(comment.created_at, comment.updated_at))
          .map((comment) => comment.node_id)
          .concat(reviews.map((review) => review.node_id)),
        isEdited(subject.created_at, subject.updated_at),
      );

      // Held separately as well as ranked: an assignment carries no body of its
      // own, so the subject is the bounded context that defines that task.
      const subjectCandidate = attributed(
        {
          at: Date.parse(subject.created_at),
          author: subject.user?.login,
          poster: subject.user?.login,
          revision: subject.created_at,
          ref: { kind: 'body', number: ref.number },
          url: subject.html_url,
          body: subject.body,
        },
        edits.subject,
        trusted,
      );

      const candidates: Candidate[] = [
        ...conversationComments.map((comment) =>
          commentCandidate(comment, 'issue_comment', edits.nodes.get(comment.node_id), trusted),
        ),
        ...reviewComments.map((comment) =>
          commentCandidate(comment, 'review_comment', edits.nodes.get(comment.node_id), trusted),
        ),
        // Targeted at the pull request, not the review: GitHub has no reactions
        // endpoint for a review, while `contextUrl` still points at the review.
        ...reviews.map((review) =>
          attributed(
            {
              at: review.submitted_at === undefined ? Number.NaN : Date.parse(review.submitted_at),
              author: review.user?.login,
              poster: review.user?.login,
              revision: review.submitted_at ?? '',
              ref: { kind: 'review', id: review.id, number: ref.number },
              url: review.html_url,
              body: review.body,
            },
            edits.nodes.get(review.node_id),
            trusted,
          ),
        ),
        subjectCandidate,
      ];

      const windowed =
        since === undefined ? candidates : candidates.filter((candidate) => candidate.at >= since);

      const usable = windowed.flatMap((candidate) =>
        candidate.author === undefined || candidate.author === '' || Number.isNaN(candidate.at)
          ? []
          : [{ ...candidate, author: candidate.author }],
      );

      // Resolved before any trigger is: newest wins, as everywhere else here,
      // and only a reply posted after the question counts, from a login the
      // question recorded. A thread with no parked question skips all of it,
      // which is why an ordinary reply keeps behaving exactly as before.
      const question = input.question;
      const taken = new Set(input.answersTaken ?? []);
      const answers = (candidate: (typeof usable)[number]): boolean => {
        if (question === undefined) return false;
        // A subject body is not a reply: editing the description answers
        // nothing, and reading it as an answer would let one edit resume a job.
        if (candidate.ref.kind === 'body') return false;
        if (candidate.at <= question.askedAt) return false;
        const author = normalizeLogin(candidate.author);
        return (
          author !== selfLogin && allows(author, 'reply') && question.answerers.includes(author)
        );
      };
      const answering = usable.reduce<(typeof usable)[number] | undefined>(
        (best, candidate) =>
          answers(candidate) && (best === undefined || candidate.at > best.at) ? candidate : best,
        undefined,
      );
      const answer =
        question === undefined || answering === undefined
          ? undefined
          : {
              questionId: question.id,
              url: answering.url,
              author: normalizeLogin(answering.author),
            };
      // ! Every reply that answers is consumed, not just the newest one that
      // ! became the answer, and a reply consumed on an earlier pass stays
      // ! consumed. Left in the pool they qualify as triggers, so one answerer
      // ! writing twice would resume the parked job *and* start a second doing
      // ! the work the first is already mid-way through. The cost is that an
      // ! answerer who answers and then asks for something new in the same
      // ! window gets the second read as context by the resumed job rather
      // ! than as work of its own.
      // ! An answer is a comment; the body never is. `job.answer` takes any
      // ! https URL, so an operator pasting the subject's own would otherwise
      // ! retire that issue's description as a trigger for good.
      const alreadyAnswered = (candidate: (typeof usable)[number]): boolean =>
        candidate.ref.kind !== 'body' && taken.has(candidate.url);
      const open = usable.filter((candidate) => !answers(candidate) && !alreadyAnswered(candidate));
      // Carried by every return past this point: an answer stands whether or
      // not the same window also produced work.
      const observedAt = yield* Clock.currentTimeMillis;
      const answered = {
        messages: windowed.map((c) => recordOf(c, input.triggerMaxBytes, observedAt)),
        ...(answer === undefined ? {} : { answer }),
      };

      // The newest *trusted* mention triggers. Letting an untrusted one win and
      // then refusing hands every participant a mute button; self-activity is
      // excluded structurally, so a loop cannot be configured into existence.
      //
      // ! Trust is settled before the body is read, not after. Rendering is the
      // ! expensive half of qualification and `Bun.markdown` is superlinear on
      // ! unresolved link brackets, so deciding first is what keeps a stranger
      // ! from choosing how long this thread's single runtime is busy. Bounding
      // ! the cost instead would mean predicting the parser — an escaped or
      // ! code-spanned `]` closes a bracket for one counter and not the other.
      const addressed = open.filter((candidate) => {
        const author = normalizeLogin(candidate.author);
        return author !== selfLogin && trusted.has(author);
      });
      const eligible = yield* Effect.filter(addressed, (candidate) =>
        candidate.body === undefined ? Effect.succeed(false) : mentions(candidate.body, selfLogin),
      );
      const mentionTrigger = eligible
        .filter((candidate) => allows(normalizeLogin(candidate.author), 'mention'))
        .reduce<(typeof usable)[number] | undefined>(
          (best, candidate) =>
            best === undefined ||
            candidate.at > best.at ||
            (candidate.at === best.at && outranks(candidate, best))
              ? candidate
              : best,
          undefined,
        );

      // Assignments carry no comment, so their sender comes from the timeline;
      // fetched even when a mention matched, because an untrusted participant
      // must not mute a trusted assignment with one throwaway mention.
      const reason = input.thread.reason;
      const closed = subject.state === 'closed';
      const triggerReason =
        reason === 'assign' || reason === 'review_requested' ? reason : undefined;
      // A closed subject can take neither deliverable an assignment or a review
      // request calls for, and the timeline walk pages to `PAGE_CEILING`, so it
      // is not read at all. A mention is exempt: a closed thread can still owe
      // an answer to whatever its own comment asks.
      const notes: readonly IntakeNote[] =
        triggerReason !== undefined && closed ? ['subject_closed'] : [];
      if (triggerReason !== undefined && closed) {
        yield* Effect.logInfo(
          'Trigger skipped: the subject is closed. Reassign or request review again after reopening.',
        ).pipe(Effect.annotateLogs({ repository, subject: ref.number, reason: triggerReason }));
      }
      const assignedEvent =
        triggerReason !== undefined && !closed
          ? yield* fetchTriggeringEvent(
              client,
              repository,
              ref.number,
              triggerReason,
              selfLogin,
              new Set(
                [...trusted].filter((sender) =>
                  allows(sender, triggerReason === 'assign' ? 'assignment' : 'review'),
                ),
              ),
              since,
            )
          : undefined;

      const assignedAt =
        assignedEvent === undefined ? -1 : (parseDate(assignedEvent.created_at) ?? -1);
      const useAssigned = assignedEvent !== undefined && assignedAt >= (mentionTrigger?.at ?? -1);
      const afterPrimary = (reply: Candidate) =>
        useAssigned ? reply.at > assignedAt : !mentionTrigger || replyAfter(reply, mentionTrigger);

      // A parked question reserves ordinary replies. Disabled mentions must never fall back to replies.
      const live = input.live === true && !closed && question === undefined;
      const mentionsHere = new Set(eligible);
      const continuationTrigger = live
        ? open.reduce<(typeof usable)[number] | undefined>((best, candidate) => {
            if (candidate.ref.kind === 'body' || !afterPrimary(candidate)) return best;
            const sender = normalizeLogin(candidate.author);
            if (sender === selfLogin || !allows(sender, 'reply') || mentionsHere.has(candidate))
              return best;
            return best === undefined || replyAfter(candidate, best) ? candidate : best;
          }, undefined)
        : undefined;

      if (
        mentionTrigger === undefined &&
        assignedEvent === undefined &&
        continuationTrigger === undefined
      ) {
        // Names who tried, and decides nothing — so it reads the raw body
        // rather than rendering an untrusted one. It over-reports a mention
        // shown as code, which is the harmless way for a log line to be wrong.
        const attempted = mentionPattern(selfLogin);
        const untrustedSenders = [
          ...new Set(
            open.flatMap((candidate) =>
              !trusted.has(normalizeLogin(candidate.author)) &&
              candidate.body !== undefined &&
              attempted.test(candidate.body)
                ? [normalizeLogin(candidate.author)]
                : [],
            ),
          ),
        ].sort();

        if (untrustedSenders.length > 0) {
          yield* Effect.logInfo('Notification dropped: no trusted sender mentioned her').pipe(
            Effect.annotateLogs({ repository, senders: untrustedSenders.join(',') }),
          );
        } else {
          yield* Effect.logDebug(
            'Notification did not become work: no candidate mentions the target user',
          ).pipe(Effect.annotateLogs({ threadId: input.thread.id }));
        }
        return {
          work: undefined,
          ...answered,
          lastActivityAt,
          ignored: ignoredFor(
            untrustedSenders.length > 0 ? 'untrusted_sender' : 'no_trigger',
            notes,
          ),
        };
      }

      // ! A trusted trigger outranks any continuation whatever the timestamps:
      // ! a continuation's grant is minted from current policy and then narrowed,
      // ! so letting a stranger's later comment demote a trusted command strips it unearned.
      // ! Between trusted triggers, newest wins — the timeline event on ties.
      const common = {
        deliveryId: input.deliveryId,
        repository,
        targets: [selfLogin],
        subject: {
          kind: ref.kind,
          number: ref.number,
          title: subject.title,
          url: subject.html_url,
        },
      } as const;

      const commentWork = (triggering: (typeof usable)[number], continued: boolean): WorkItem => {
        const sender = normalizeLogin(triggering.author);
        const reason = continued ? 'continued' : 'mentioned';
        return {
          ...common,
          // Only attributed edits add a timestamp to the interaction identity.
          interactionId: JSON.stringify([
            repository,
            ref.kind,
            ref.number,
            reason,
            triggering.ref,
            sender,
            selfLogin,
            ...(triggering.editedAt === undefined ? [] : [triggering.editedAt]),
          ]),
          sender,
          reasons: [reason],
          ...(continued ? { continuation: true } : {}),
          contextUrl: triggering.url,
          context: triggering.ref,
          trigger: recordOf(triggering, input.triggerMaxBytes, observedAt),
        };
      };
      const reply = continuationTrigger && commentWork(continuationTrigger, true);
      const fallback = reply && (mentionTrigger || useAssigned) ? { laterReply: reply } : {};
      if (useAssigned && assignedEvent !== undefined) {
        const { sender } = assignedEvent;
        const contextKind = reason === 'assign' ? 'assigned' : 'review_requested';
        const context: ContextRef = {
          kind: contextKind,
          id: assignedEvent.id,
          number: ref.number,
        };
        const work: WorkItem = {
          ...common,
          interactionId: JSON.stringify([
            repository,
            ref.kind,
            ref.number,
            contextKind,
            assignedEvent.id,
            sender,
            selfLogin,
          ]),
          sender,
          reasons: [contextKind],
          contextUrl: subject.html_url,
          context,
          // The trusted event names the task; the subject body is what it is
          // about. Recording the event alone would leave nothing to act on.
          trigger: recordOf(
            { ...subjectCandidate, ref: context },
            input.triggerMaxBytes,
            observedAt,
          ),
        };
        return { work, ...fallback, ...answered, lastActivityAt };
      }

      const work = mentionTrigger ? commentWork(mentionTrigger, false) : reply;
      if (work === undefined)
        return {
          work: undefined,
          ...answered,
          lastActivityAt,
          ignored: ignoredFor('no_trigger', notes),
        };
      return { work, ...fallback, ...answered, lastActivityAt };
    }),
  ).pipe(
    Effect.mapError((cause) =>
      cause instanceof NotificationError
        ? cause
        : new NotificationError({ message: 'Could not fetch notification context', cause }),
    ),
  );

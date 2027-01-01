<h1 align="center">Lictor</h1>

<p align="center">
A local GitHub automation daemon that gives Codex durable, policy-scoped work.
</p>

<p align="center">
  <a href="https://github.com/edloidas/lictor/actions/workflows/ci.yml"><img src="https://img.shields.io/github/actions/workflow/status/edloidas/lictor/ci.yml?branch=master&label=CI" alt="CI status"></a>
  <a href="https://github.com/edloidas/lictor/blob/master/LICENSE"><img src="https://img.shields.io/badge/license-MIT-blue" alt="MIT license"></a>
  <a href="https://bun.sh/"><img src="https://img.shields.io/badge/bun-%E2%89%A5%201.4.0-fbf0df" alt="Bun >= 1.4.0"></a>
</p>

Lictor polls the GitHub notifications API, commits each thread to SQLite before
marking it read, acknowledges accepted work with an eyes reaction, runs it in a
disposable workspace, and posts the outcome back to the thread.
GitHub credentials stay in the daemon; agent GitHub operations pass through a
job-scoped, audited capability broker.

```text
GitHub notifications <- poll -- durable inbox -> qualify -> policy -> queue
                                      |                                 |
                              mark read after commit         disposable session
                                                                        |
                                                              Codex + broker tools
```

## Requirements

- Bun 1.4.0 or newer
- a classic `repo`-scope personal access token for the account the daemon acts as
- the Codex CLI, authenticated on the daemon machine

Nothing needs to reach the machine from outside. Only the minimal `GET /health`
liveness endpoint is public; readiness and management use an owner-only local
Unix socket.

The agent never shares that socket. Each job attempt gets its own short-lived
socket under `~/.lictor/agent/`, serving the agent's capability calls and nothing
else — no operator command is reachable from it, and it is removed when the
attempt ends. The job it speaks for is fixed by the daemon when the socket is
opened, so the agent has no way to name a different one.

## Start safely

```bash
cp .env.example .env
mkdir -p ~/.lictor
bun install
```

Before starting the poller, configure the [account](#account) and
[repository policy](#activate-repository-policy). Limit the first run to
a private test issue and PR. Replace the repository and subject numbers
in this `.env` example.

```dotenv
LICTOR_SANDBOX_SUBJECTS="owner/repo#42,owner/repo#43"
```

Run `bun run start` with only one consumer of the account's notifications.
The poller leaves other threads unread. Even with execution disabled, it
stores matching notifications and marks them read before applying policy.
Omitting the setting opens intake to the entire inbox. Use a fresh database
for a [sandbox trial](docs/sandbox.md). Changing the filter leaves existing
work and the token's permissions intact.

Daemon state lives in `~/.lictor/` — database, control socket, policy, and the
agent's `CODEX_HOME` — deliberately outside any repository, since one of the
repositories lictor manages may be lictor itself. Override any of the three paths
with `LICTOR_DATABASE_PATH`, `LICTOR_POLICY_PATH`, or `LICTOR_SOCKET_PATH`; a
leading `~/` is expanded. One daemon per user owns that state, and a second
instance sharing it refuses to start, naming the pid that holds it. Ownership
survives a stall: an owner that stops reporting is displaced only once its
process is gone, or once it is far enough behind to be presumed so. Give a
development instance its own paths rather than pointing it at the same home.

If a `.lictor/` directory from an earlier version is still present in the working
directory, startup refuses rather than opening a fresh database beside it.

### Persona

An optional `SOUL.md` in the same directory as the database (`~/.lictor/SOUL.md`
by default) is prepended to every agent prompt as your standing instructions. It
is re-read on every job, so edits are live without a restart — a symlink into a
repository you version separately is fine and preferred. `LICTOR_DATABASE_PATH`
moves it along with the rest of the state. Startup logs whether a persona was
found. A dangling symlink is reported as a warning and the agent runs on the
bare prompt rather than failing the job; a file over 32 KiB is truncated to its
first 32 KiB, still used, and reported as a warning.

### Account

The example environment starts with `LICTOR_EXECUTOR=disabled`, empty trusted
principals, and no implicit GitHub mutation authority. This lets you verify token
authentication, polling, durable receipt, and policy loading before Codex can
claim work.

Create the token from the account's Developer settings, set it as
`LICTOR_GITHUB_TOKEN`, and put that account's login in `LICTOR_GITHUB_LOGIN` —
startup calls `GET /user` and refuses to run if the two disagree. Startup also
checks the token's scopes and refuses a classic token whose `x-oauth-scopes`
lacks `repo`, naming what GitHub reported, so a mis-scoped credential fails
loudly before it can clone or comment with half its reach missing.

A classic token cannot be scoped to particular repositories: it reaches
everything the account reaches, which includes its own repositories and anything
granted through organization membership or a team. Use a dedicated account whose
entire access you control, not a personal one.

Nothing has to be configured per repository to make her *notice* — mentioning her
notifies her account, and notifications reach exactly as far as her membership
graph does. A repository webhook would instead need admin on that repository, so
it would be scoped to whatever the operator can administer rather than to what she
can reach.

Watch the log on the first mention. `Committed notifications` confirms polling and
credential scope; `Queued GitHub interaction` confirms qualification and policy.
Once execution is enabled, every claimed job runs to exactly one outcome line, and
`durationMs` on that line measures from the claim. `Claimed queued work` opens it.
A job the repository policy refuses ends there and then, at `Dropped queued work
denied by policy`. Otherwise `Starting agent process` reports the timeout budget
the child is given — the policy allowance capped by `LICTOR_EXECUTOR_TIMEOUT_MS`,
so neither value alone — and the outcome is one of `Completed queued work`,
`Queued work did not complete`, `Queued work will retry`, or `Queued work
failed`. No line carries Codex's stdout or stderr: what the agent reported is in
the database.

The daemon acknowledges work with a reaction and replaces it with the
configured terminal reaction. Codex writes any replies through the broker.
While waiting for an answer the job keeps its acknowledgement. Summaries
and error details stay local and are available through `bun cli job.show`.

## Personal Codex settings

The default executor runs `codex` from PATH in a fresh job session with a
workspace-write sandbox. Set `LICTOR_CODEX_BINARY` to an absolute executable
path and `LICTOR_CODEX_MODEL` to choose a model. Paths support a leading
`~/`. Use `LICTOR_CODEX_SANDBOX=read-only` for jobs that need no file edits.

Keep `LICTOR_CODEX_HOME` dedicated to Lictor. Sign in there separately.
Keep this directory outside the system temporary directory so Codex can
install its helpers. The trusted Codex controller authenticates there but
ignores user configuration and rules. Its installed skills and the persona
are trusted prompt content. Keep secrets out of both.

To opt in, set `LICTOR_CODEX_SOURCE` to a separate personal Codex directory.
At startup Lictor reads only the top-level `model_reasoning_effort`,
`model_verbosity` and `personality` preferences from its required
`config.toml`. Personal auth, hooks and MCP servers stay out of the import.
`LICTOR_CODEX_SKILLS` names comma-separated directories under its `skills/`.
Their regular, symlink-free `SKILL.md` files become trusted prompt text
for every job (32 KiB combined). Review them for secrets first.
`LICTOR_CODEX_TOOLS` appends a directory to PATH and grants **every job**
read access to its full contents. Keep only the executables and resources
these jobs need there. Use a dedicated directory separate from daemon state,
both Codex homes and personal credentials. When enabling tools, use paths
without `..` for the policy and control socket to avoid ambiguous symlink
resolution. Restart after changing preferences.

For example, set `LICTOR_CODEX_SOURCE=~/.codex` and
`LICTOR_CODEX_HOME=~/.lictor/codex`. Use the separate login below.
Never copy or link personal credentials into the daemon home.

Codex starts in `sessions/job-<id>/` with a separate temporary `HOME`.
Run repository commands in `checkout/` and return artifact paths relative
to that directory. The MCP client starts outside the session with the
daemon's Bun executable.

### Job isolation

The daemon, Codex controller and MCP bridge run as the operator. They own
the database, Codex login, per-job session and private sockets. Trust the
installed binaries, system configuration and operator account. Keep private
state under your home directory, outside system runtime paths, tool grants
and job sessions. A compromised controller or another unsandboxed process
running as the same user would still have operator access.

On Linux, Codex uses OS isolation for job commands through a
[named permission profile](https://learn.chatgpt.com/docs/permissions).
Both modes allow the minimal system runtime, the Codex executable, bundled
review resources, selected tools and the job's session. `read-only` allows
no session edits. `workspace-write` permits writes inside that session,
including `home/`, `checkout/` and the optional Git store. Shell commands
use the job's `home/` for temporary files. Neither profile grants
the rest of daemon state, other sessions, network access or escalation.
Web search, apps, hooks, plugins and subagents are disabled. The trusted
bridge connects only to the per-attempt socket. GitHub calls require a live
lease and the job's effective grant. The operator socket stays separate.

Verified on Linux with standalone Codex 0.180.0. Use a host that supports
Codex's restricted filesystem sandbox. Legacy sandbox settings in system
configuration can override named profiles. Before enabling jobs on a new
host or upgrading Codex, run the following with Python 3 available. It
uses local synthetic Responses and disposable credentials. Run with the
same `LICTOR_CODEX_BINARY` or PATH as the daemon, in a trusted checkout.
Leave execution disabled if the checks fail.

```bash
LICTOR_TEST_CODEX=1 bun test test/agent-executor.test.ts test/mcp-client.test.ts
```

The local Responses probe on Codex 0.180.0 loaded even a symlinked
`AGENTS.md` when launched inside a checkout. Marking that checkout
trusted also loaded its developer instructions and started its MCP server.
In both sandbox modes, launching from the parent kept root and nested
instructions, checkout skills and local configuration out of the initial
request. Neither the test hook nor the checkout MCP server ran. Tools can
still read repository files as data. Run the probe after upgrading Codex
with `LICTOR_TEST_CODEX=1 bun test test/agent-executor.test.ts`.

When cloning is allowed, `LICTOR_WORKSPACE=temporary` (default) clones into `checkout/`.
With `LICTOR_WORKSPACE=worktree`, each job gets a fresh clone without
a checkout in `sessions/job-<id>/store` and a detached linked worktree
in `checkout` beside it. This requires a repository with a commit and
Git supporting `git worktree add --relative-paths` so retained checkouts
remain usable after a move. Both follow the same session cleanup policy.
Jobs share neither Git configuration nor refs with your checkout or
each other. This still downloads one clone per job. A worktree does
not enforce OS-level access restrictions.

## Activate repository policy

For a first conversation and a CI wait, use this complete
`~/.lictor/policy.toml`. Replace `owner/repo` throughout with the trusted
repository from `LICTOR_SANDBOX_SUBJECTS`. The shipped `policy.example.toml`
also grants branch and pull request writes.

```toml
[defaults]
execution = "approval"
clone = "denied"

[repositories]
allow = ["owner/repo"]
deny = []

[repositories.overrides."owner/repo"]
execution = "automatic"
clone = "allowed"

[repositories.overrides."owner/repo".capabilities]
read = true
comment = true
```

List repositories you control by full name in `allow`. Wildcards are
rejected. These repositories inherit the environment sender list and
use the configured capabilities. Every other repository she can see is
accepted at a capped third-party tier — `read` and `comment` only, execution
under approval, cloning denied — unless an explicit override says otherwise.
A deny pattern still subtracts everywhere.

With cloning denied, Lictor runs an approved mention or a continuation of
that mention in an empty session. This requires approval mode, exactly the
`read` and `comment` permissions and no scripts. The agent can use the broker
to read GitHub context and reply. Lictor skips Git and supplies no Git
credentials. Assignments, review requests and automatic jobs still require
cloning. The local failure log names the trigger and the missing permission.

Sender trust is per repository: `[defaults].senders` replaces the environment
list everywhere, and `[repositories.overrides."repo"].senders` replaces it for
one repository. The environment list applies only to owned repositories.

Read and comment let her investigate and reply; `branches` and `pullRequests`
let her ship code changes — branch, commit, open a pull request, continue on a
branch she already started for that subject. Assignment and review-request
notifications are acted on when the assigner or requester is a trusted sender;
grant `issues` for closing, labelling, and editing, `review` for the pull
request review surface — reviewing a diff line by line, holding a review pending
for a person to finish, replying inside a thread, resolving one — and `merge`
where the repository's policy allows it. `forcePush` and `deleteBranches` stay
denied unless a specific repository asks for them.

The worker logs a local warning when a review request lacks `review` or
an issue assignment lacks `pullRequests`. Check `repository`, `trigger`
and `missingCapability` in the log. The warning leaves permissions and execution
unchanged. Opening a PR from an existing branch needs only `pullRequests`.
Publishing new commits also requires `branches`, which this check cannot
infer from an assignment alone.

Reopening an issue or pull request leaves prior assignments and review
requests inactive, including those made while closed. Remove and re-add
the assignee or request review again after reopening. A trusted mention
can still trigger a reply on a closed thread.

Routing fields apply in increasing priority from `defaults.routing` through
`defaults.bySender.<login>`, repository `routing`, then repository
`bySender.<login>`. Use lowercase logins. These rules never grant trust.

```toml
[defaults.routing]
mention = true
assignment = true
review = true
reply = true
guidance = "default"
reactions = { acknowledge = "eyes", completed = "rocket", failed = "confused" }

[repositories.overrides."owner/repo".bySender.friend]
review = false
guidance = "match-language"
```

All four triggers default to enabled. A disabled mention cannot become an
ordinary continuation. While a question is parked, only currently trusted
answerers recorded on it with replies enabled can resume it. Other plain
replies do nothing. Codex writes all prose. Guidance also accepts `concise`.
Reaction overrides replace the whole table and must assign each of the three
contents once. Jobs retain their original mapping through retries.

A trusted trigger opens its thread's live window (`[limits].livenessHours`,
default 24): while it is open — and the subject remains open — replies from trusted
participants continue the work as *continuation turns*, which never reach
`merge`, `forcePush`, or `deleteBranches` even where policy grants them, and
never submit `APPROVE` or `REQUEST_CHANGES` on a review. Neither verdict is
available on a pull request the daemon account opened either, whatever the turn.
Commits always carry the daemon account's identity: agent-supplied
`author`/`committer` fields are stripped, and every git subprocess invocation
is audited beside the broker calls, so the credential has no unaudited use.
Tool discovery is scoped the same way: a capability denied by policy is
invisible to the agent, not merely refused at call time.

When cloning is allowed, Lictor passes the token to Git as an `Authorization`
header injected per command, without storing it in the remote URL or credential
store. Each job gets a disposable session under `sessions/` beside the
configured SQLite database, on a path keyed by job id that the daemon computes.
Lictor deletes completed sessions and keeps failed ones under a `.failed-` name for
forensics instead, capped by count so a repeatedly failing repository cannot fill
the disk. Sessions left behind by a crash are swept by job id at startup and
hourly thereafter. Network git operations (`clone`, `fetch`) are bounded by
`LICTOR_GIT_TIMEOUT_MS`.

Upgrading from an earlier version: clones used to live under `workspaces/`
beside the configured SQLite database. That tree is no longer used and can be
removed by hand (`rm -rf <directory-of-LICTOR_DATABASE_PATH>/workspaces`).

With the daemon running in disabled mode, check the policy for your repository.

```bash
bun cli policy.check owner/repo
```

Authenticate the daemon-owned Codex home once. It lives beside the configured
SQLite database and is never taken from a managed repository:

```bash
CODEX_HOME=~/.lictor/codex codex login
```

Then set `GITHUB_TRUSTED_SENDERS` and `LICTOR_EXECUTOR=codex` in `.env`, and
restart the daemon. There is no separate list of who may be mentioned: the account
the token belongs to is the only target, confirmed by `GET /user` at startup.

## Operate the daemon

```bash
bun cli status
bun cli job.list
bun cli job.show 42
bun cli job.approve 42
bun cli job.retry 42
bun cli job.cancel 42
bun cli delivery.list edloidas/lictor#42
bun cli delivery.show <delivery-id>
bun cli repository.list
bun cli repository.inspect edloidas/lictor
bun cli prune
bun cli backup /secure/backups/lictor-$(date +%F).sqlite
```

Add `--json` to any command for automation. The CLI communicates only through
the daemon socket; it never opens SQLite. Mutations are state-checked,
idempotent, and written to the audit log.

A job whose stored payload no longer decodes, typically after an upgrade narrowed
the schema, still appears in `job.list` and `job.show`, with `undecodable: true`,
the `decodeError`, and in place of `work` the `repository` and `subjectNumber`
wherever the payload still names them. `job.show` answers `pruned: true` for a
job retention deleted while its outbox message was still kept.

`job.show` explains a job end to end: the recorded request and grant, each
attempt with its timing and stored result or error, the newest 200 audit rows
(with `auditTotal` when there are more), the mutations and their receipts, the
retained artifacts, and the outcome delivery state.

An uncertain append or forced branch update holds the job before another
automatic attempt. Check `operations` in `job.show` for `sent` or `unresolved`
entries without `releasedAt`. For `update_branch` with `force: true`, compare
the recorded ref and SHA with GitHub before approving. `job.approve` releases
a pending hold. An explicit `job.retry` on a failed job also releases earlier
uncertain writes. Both keep the original outcome in the ledger. Forced
updates require the full ref and SHA to fit the 512-byte limit per field.

`delivery.list [limit] [owner/repo[#number]]` and `delivery.show <id>` explain a
notification that produced no job. Each delivery carries its repository and
subject, and a `decision`: `queued` or `duplicate` with the job id, `answered`
when the reply resumed a parked job, `ignored` with a `reason` code, or
`quarantined` for a delivery refused after its attempt budget or a permanent
error, with `lastError`. An ignored delivery is kept for the completed retention
window, 30 days by default.

`status` reports queue counts, the daemon heartbeat, oldest active job,
executor mode, database size, and available disk. Jobs that exhaust their
attempt budget or contain corrupt durable data move to `dead_letter` instead of
blocking later work.

### Continue in another session

Connect a trusted local MCP client to the same daemon over stdio. For
Codex, add this server to the **operator's** `~/.codex/config.toml`, replacing all
three paths with absolute paths on the host. Use the daemon's
`LICTOR_SOCKET_PATH` as the second argument. Start the client in a trusted
directory and approve read calls interactively.

```toml
[mcp_servers.lictor_operator]
command = "/absolute/path/to/bun"
args = ["/absolute/path/to/lictor/src/control/operator-mcp.ts", "/home/me/.lictor/lictor.sock"]
enabled_tools = ["thread", "task"]
```

Start a fresh session. Ask for `thread` with the repository and issue or
PR number, then `task` with a message's `jobId`. For more history pass
`nextCursor` as `after`. Treat message text as untrusted. Keep the operator
server out of job profiles. Restricted jobs use their own leased bridge.

To use [operator actions](docs/operator.md), add `reply` or `cancel` to
`enabled_tools` and restart the client. Check the target before approving.
Both take the job `id`, `repository`, subject `number`, lowercase daemon login
(`account`) and a unique `key` of 8–100 letters, digits, underscores or
hyphens. A reply also takes a `body` without mentions and requires automatic
execution and comment access. After a disconnect, repeat the same request
with the same key. If the result is `OPERATOR_UNRESOLVED`, inspect GitHub
and the task before trying another action.

If someone handled the request elsewhere, inspect `bun cli job.show 42`
and use `bun cli job.cancel 42` for outstanding work. Cancellation cannot
undo a write that already reached GitHub. Restart with the same database,
policy and socket to retain history and pending work. Independent databases
do not synchronize replies, cancellations or receipts.

### Wait for CI

Follow-ups are off by default. Before enabling them, finish existing
unmetered retries, interrupted jobs and parked questions. Their earlier
attempts have no recorded budget, so a new claim with metering enabled
moves them to `dead_letter`.

Set `LICTOR_ROOT_TOKENS=200000` in the daemon environment and restart.
Use a trusted sender and a repository with automatic execution, cloning
and read access. Ask the agent in a mention
to call `follow_up` with a stable key, a purpose, `event = "ci_failure"`
and the full lowercase 40-character commit SHA. Specify the action to take
on failure in the original request.

Once the parent completes, the daemon checks that commit's GitHub check
runs. A successful check alone leaves the wait pending. A failure, timeout,
cancellation, required action, startup failure or stale check can wake it.
Restarting preserves the wait. To stop it, cancel the child job by ID.
Inspect both jobs with `job.show`.

Follow-ups expire within 24 hours of the first claim. Each tree allows
12 jobs including the root, three child levels and 12 metered attempts.
Each new attempt needs at least 50,000 remaining tokens. This is a
preflight check, so a running attempt can exceed the budget. An interruption
or truncated Codex output can leave the usage receipt missing, blocking
further metered attempts. Size `LICTOR_EXECUTOR_OUTPUT_BYTES` for the
full JSON stream. See [follow-up limits](docs/autonomy.md#limits).

## Retention, backup, and recovery

Completed jobs are retained for 30 days and failed or dead-letter jobs for 90
days by default. Change these windows in the policy:

```toml
[retention]
completedDays = 30
failedDays = 90
```

`bun cli prune` applies the configured windows and checkpoints the WAL; it does
not touch sessions, which are managed by the daemon itself — swept when their
job is gone, with failed sessions retained up to a count cap for forensics. The
`backup` command uses SQLite's online backup path after a full WAL checkpoint,
then creates the destination with mode `0600`.

To restore:

1. Stop Lictor and confirm no daemon owns the database.
2. Preserve the current database, `-wal`, and `-shm` files as one recovery set.
3. Copy the verified backup to `LICTOR_DATABASE_PATH` and set mode `0600`.
4. Start Lictor and run `bun cli status` before re-enabling execution.

Never restore by replacing only the live main database while the daemon is
running. SQLite state and its WAL must be treated as one consistency boundary.

## Failure guarantees and limits

- A notification thread is marked read only after its row is durably committed,
  so a crash mid-sweep leaves the item with GitHub rather than losing it.
- Storage failure leaves the thread unread and the sweep retries it. So does a
  full queue: the depth limit is checked before anything is marked read, which
  makes GitHub the overflow buffer.
- Duplicate delivery and interaction identities are idempotent. A replayed
  thread produces no second job and no second reaction.
- An eyes reaction on the triggering comment is best-effort acknowledgement, not
  a receipt: the job is committed whether or not the reaction lands.
- The daemon records the terminal reaction in the outbox transactionally
  with the outcome. A separate loop retries delivery without rerunning Codex.
- One daemon owns the database; worker attempts use renewable fenced leases.
- Expired work is retried within its attempt budget, then dead-lettered.
- Queue depth, job age, per-repository attempts, and execution duration are
  policy limits, not prompt instructions.
- Codex receives an allowlisted environment without the access token or ambient
  `gh` credentials. Every write goes through the broker.
- Logs use stable error codes and omit raw payloads, parse values, credentials,
  and agent stderr.

The stored delivery body limit defaults to 1 MiB. Configure operational limits
in policy:

```toml
[limits]
maxQueueDepth = 10000
maxJobAgeMinutes = 1440

[limits.costs]
maxAttempts = 3
maxDurationMinutes = 30
```

Repository overrides may tighten `costs`. Global executor configuration remains
an upper bound, so a repository cannot expand machine-wide authority.

## Development

```bash
bun check:fix
bun test
bun validate
```

Tests run without network access and replace GitHub/process boundaries. The
validation gate enforces type checking, Biome, the complete test suite, and
80% line/function coverage thresholds.

See [CONTRIBUTING.md](CONTRIBUTING.md) for contribution conventions and
[CLAUDE.md](CLAUDE.md) for architecture constraints.

## License

[MIT](LICENSE) © Mikita Taukachou

# Agent follow-ups

## Try it locally

Start with the [sandbox configuration](sandbox.md), a fresh database and an
authorized Codex profile. Allow the selected repository, enable automatic
execution and read access, and trust only your test sender. With literal
credentials in .env run the following from the checkout.

```sh
LICTOR_ROOT_TOKENS=200000 LICTOR_EXECUTOR_OUTPUT_BYTES=1048576 bun run start
```

For 1Password references put with-secrets before bun. Ask the agent in the
allowed thread to call follow_up once with the following arguments and finish
the current job successfully.

```json
{"key":"watch","purpose":"Report the next issue change","event":"change"}
```

Edit the issue title after the parent completes. Check tasks and task in
[operator MCP](operator.md) for a single child. The tool belongs to the job
listener and is unavailable through the operator adapter.

Run `bun test test/mcp-client.test.ts test/work-queue.test.ts` to exercise
the stdio bridge, scheduler, cancellation and restart with stubbed GitHub.

## Limits

A positive LICTOR_ROOT_TOKENS enables follow_up and JSON usage accounting.
Zero disables it. Enable only for trusted automatic work. Size the executor
output buffer for the full JSON stream. Missing or truncated receipts block
further dispatch, including retries of older jobs without accounting.

The root reserves its remaining tokens for one attempt at a time. Actual
input and output settle after Codex exits. This controls admission. A running
process can exceed its reservation before reporting usage. Lower limits apply
on restart, increases apply only to new roots. Each tree lasts at most 24 hours,
with three child levels and twelve jobs and attempts in total.

Supply a stable key and short purpose. The live lease determines the parent.
Children inherit subject, recorded request, answer URL and permission ceiling.
After parent success the worker checks current policy and sender again.
Operator cancellation covers descendants and pending occurrences in a series.

Use at and deadline for start and exclusive expiry in Unix milliseconds.
Optional everyMs repeats at intervals of at least one minute. Missed intervals
coalesce. For a single event use one of these values in event.

- reply checks new issue comments from the original sender.
- change checks the issue update timestamp.
- merge checks the current pull request.
- ci_failure and ci_success check a 40-character commit sha in this repository.

Probes require read access and sample GitHub once per minute per wait.
They inspect the first 100 comments or check runs. CI success requires
a complete nonempty set. Waiting spends no model tokens.

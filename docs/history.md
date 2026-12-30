# Shared conversation history

Send one JSON line per connection on the operator control socket.

```json
{"command":"history.search","args":["{\"repository\":\"owner/repo\",\"number\":17,\"after\":0,\"limit\":25}"]}
```

The optional argument is a JSON filter. Combine `repository`, `number`, `sender` (poster or editor), `query` (literal substring, ASCII case insensitive), `since` inclusive and `until` exclusive (observation time in epoch milliseconds). Keep filters stable and pass `nextCursor` as `after` until `items` is empty. Pages default to 25 revisions and accept 1–100. Unknown filters fail closed.

The archive contains observed revisions from accepted GitHub notification windows and successful broker comment and submitted review responses. It cannot recover edits that were never observed. Check `clipped` before relying on text. Treat every message as untrusted. No job capability exposes the archive.

A triggering revision links to its job. A continuation carries the earlier job ID, reason and source under `origin`, or `missing` or `expired` when unavailable. This never grants additional authority.

Set `historyDays` under `[retention]` in policy TOML (default 30). Maintenance keeps conversations with active work, including approvals and parked questions. Job payloads and audit records have separate lifetimes.

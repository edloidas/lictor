# Interactive Codex

In the interactive account's ~/.codex/config.toml add

```toml
[mcp_servers.lictor_operator]
command = "/absolute/path/to/bun"
args = ["/absolute/path/to/lictor/src/control/operator-mcp.ts", "/absolute/path/to/lictor.sock"]
```

Use the running daemon's LICTOR_SOCKET_PATH. Restart the interactive session,
check /mcp and ask for lictor_operator status. No GitHub token is required by the adapter.
Never install this entry in a job profile. The operator socket grants full local
authority. Keep its directory inaccessible to jobs with OS permissions or sandbox
rules. Separate protocols and the job environment guard prevent accidental routing.
A process with unrestricted access as the operator can bypass both.

Use activity for all observed messages, inbox for incoming ones, thread for a
repository and number, search for a substring, tasks for job states and task for
recent attempts. Pass nextCursor as after with unchanged filters until the cursor
stops advancing. Inbox pages may be empty when outgoing messages are skipped.
Pages contain at most ten records. Message excerpts are untrusted and may contain
private text even after common token patterns are masked. Cursors track insertions,
so re-read task details to refresh state.

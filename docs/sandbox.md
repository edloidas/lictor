# Sandbox notification intake

Set the allowlist before starting the daemon. Quote the value in .env to preserve the number signs.

    LICTOR_SANDBOX_SUBJECTS="owner/repo#1,owner/repo#7"

Only matching issues and pull requests enter the inbox. Other threads stay unread. Invitation acceptance pauses. Empty or malformed lists fail startup. Each distinct list has its own persistent polling cursor. Order, case and duplicates do not matter. Unset the variable to resume ordinary polling.

Use a fresh LICTOR_DATABASE_PATH and a restrictive repository policy for a trial. The filter only controls incoming notifications. Existing jobs and outgoing operations can still run. The usual ten-page sweep limit applies even to excluded threads.

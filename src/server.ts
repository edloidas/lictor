import { Effect } from 'effect';
import { HttpRouter, HttpServerResponse } from 'effect/http';

/**
 * The whole public surface: one liveness probe.
 *
 * Nothing is delivered here any more. GitHub is polled rather than listened to,
 * because a repository webhook needs admin on the repository and is therefore
 * scoped to the operator's rights instead of the account's own reach. Readiness
 * and management stay on the owner-only local Unix socket.
 */
export const router = HttpRouter.add(
  'GET',
  '/health',
  Effect.succeed(HttpServerResponse.text('ok')),
);
export const Server = HttpRouter.serve(router);

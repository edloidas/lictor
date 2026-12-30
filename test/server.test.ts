import { describe, expect, it } from 'bun:test';
import { BunHttpServer } from '@effect/platform-bun';
import { Effect, Layer, Logger } from 'effect';
import { HttpClient } from 'effect/http';
import { Server } from '../src/server.ts';

const TestServer = Server.pipe(
  Layer.provide(BunHttpServer.layerTest),
  Layer.provide(Logger.layer([])),
);

const serve = <A, E>(effect: Effect.Effect<A, E, HttpClient.HttpClient>) =>
  Effect.runPromise(
    Effect.scoped(Effect.provide(effect, Layer.merge(TestServer, BunHttpServer.layerTest))),
  );

describe('GET /health', () => {
  it('reports ok', async () => {
    const response = await serve(
      Effect.gen(function* () {
        const client = yield* HttpClient.HttpClient;
        return yield* client.get('/health');
      }),
    );

    expect(response.status).toBe(200);
  });
});

// The route GitHub used to deliver to is gone, not merely unused. Polling is
// the only transport, and a live inbound endpoint would be an unauthenticated
// path into the queue that nothing verifies any more.
describe('the retired webhook route', () => {
  it('is not served', async () => {
    const response = await serve(
      Effect.gen(function* () {
        const client = yield* HttpClient.HttpClient;
        return yield* client.post('/webhooks/github');
      }),
    );

    expect(response.status).toBe(404);
  });
});

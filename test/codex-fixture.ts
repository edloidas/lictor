import { homedir } from 'node:os';
import { join } from 'node:path';
import { Effect, Layer } from 'effect';
import { ProcessRunner } from '../src/executor/process-runner.ts';

const binary = process.env.LICTOR_CODEX_BINARY ?? '';
export const fixtureBinary = binary.startsWith('~/') ? join(homedir(), binary.slice(2)) : binary;

export const fixtureResponse = (id: string, command?: string) => {
  const item =
    command === undefined
      ? {
          id: 'msg_1',
          type: 'message',
          role: 'assistant',
          status: 'completed',
          content: [
            { type: 'output_text', text: '{"status":"completed","summary":"ok"}', annotations: [] },
          ],
        }
      : {
          type: 'custom_tool_call',
          namespace: 'functions',
          name: 'exec',
          id: 'ctc_1',
          call_id: 'call_1',
          status: 'completed',
          input: command,
        };
  const events = [
    { type: 'response.created', response: { id } },
    { type: 'response.output_item.done', output_index: 0, item },
    { type: 'response.completed', response: { id, status: 'completed', output: [item] } },
  ];
  return new Response(events.map((event) => `data: ${JSON.stringify(event)}\n\n`).join(''), {
    headers: { 'Content-Type': 'text/event-stream' },
  });
};

export const fixtureRunner = (server: URL) =>
  Layer.effect(
    ProcessRunner,
    Effect.map(ProcessRunner, (runner) =>
      ProcessRunner.of({
        run: (request) =>
          runner.run({
            ...request,
            command: [
              ...request.command.slice(0, -1),
              '-c',
              'model_provider="fixture"',
              '-c',
              `model_providers.fixture={name="fixture",base_url="${server}v1",wire_api="responses",requires_openai_auth=true}`,
              '-',
            ],
          }),
      }),
    ),
  ).pipe(Layer.provide(ProcessRunner.layer));

import { expect, test } from 'bun:test';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { tokens } from '../src/queue/autonomy.ts';

test.skipIf(!process.env.LICTOR_TEST_CODEX)(
  'Codex reports synthetic Responses usage once',
  async () => {
    const item = {
      id: 'msg_test',
      type: 'message',
      role: 'assistant',
      status: 'completed',
      content: [{ type: 'output_text', text: 'ok', annotations: [] }],
    };
    const events = [
      { type: 'response.created', response: { id: 'resp_test' } },
      { type: 'response.output_item.done', output_index: 0, item },
      {
        type: 'response.completed',
        response: {
          id: 'resp_test',
          status: 'completed',
          output: [item],
          usage: {
            input_tokens: 40,
            input_tokens_details: { cached_tokens: 10 },
            output_tokens: 8,
            output_tokens_details: { reasoning_tokens: 3 },
            total_tokens: 48,
          },
        },
      },
    ];
    const server = Bun.serve({
      hostname: '127.0.0.1',
      port: 0,
      fetch: () =>
        new Response(events.map((event) => 'data: ' + JSON.stringify(event) + '\n\n').join(''), {
          headers: { 'Content-Type': 'text/event-stream' },
        }),
    });
    const dir = mkdtempSync(join(tmpdir(), 'lictor-codex-'));
    try {
      const child = Bun.spawn(
        [
          'codex',
          'exec',
          '--ephemeral',
          '--json',
          '--color',
          'never',
          '--sandbox',
          'read-only',
          '--skip-git-repo-check',
          '--model',
          'gpt-5.4',
          '-c',
          'model_provider="fixture"',
          '-c',
          'model_providers.fixture={name="fixture",base_url="' +
            server.url +
            'v1",wire_api="responses"}',
          'Say ok',
        ],
        {
          cwd: dir,
          env: { PATH: process.env.PATH, HOME: dir, CODEX_HOME: dir },
          stderr: 'pipe',
          stdout: 'pipe',
          timeout: 12000,
        },
      );
      const [code, out, err] = await Promise.all([
        child.exited,
        new Response(child.stdout).text(),
        new Response(child.stderr).text(),
      ]);
      expect(code, err + out).toBe(0);
      expect(tokens(out)).toBe(48);
    } finally {
      server.stop(true);
      rmSync(dir, { recursive: true, force: true });
    }
  },
  15000,
);

import { describe, expect, test } from 'bun:test';
import { readdirSync, readFileSync } from 'node:fs';
import { join } from 'node:path';

const root = join(import.meta.dir, '..');

const sources = (dir: string): string[] =>
  readdirSync(join(root, dir), { recursive: true, encoding: 'utf8' })
    .filter((name) => name.endsWith('.ts'))
    .map((name) => join(dir, name));

describe('service wiring in tests', () => {
  test('only the production entry point installs the network client', () => {
    const wired = [...sources('src'), ...sources('test')].filter((file) => {
      if (file === join('test', 'service-wiring.test.ts')) return false;
      return /\bFetchHttpClient\b/.test(readFileSync(join(root, file), 'utf8'));
    });
    expect(wired).toEqual([join('src', 'main.ts')]);
  });

  test('tests never import the production entry point', () => {
    const imports = sources('test').filter((file) =>
      /['"][^'"]*\/src\/main(?:\.ts)?['"]/.test(readFileSync(join(root, file), 'utf8')),
    );
    expect(imports).toEqual([]);
  });
});

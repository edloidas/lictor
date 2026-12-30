import { accessSync, constants, readFileSync, realpathSync, statSync } from 'node:fs';
import { join } from 'node:path';
import { Effect } from 'effect';

const read = (path: string, limit: number) => {
  const stat = statSync(path);
  if (!stat.isFile() || stat.size > limit) throw new Error();
  return readFileSync(path, 'utf8');
};

export const loadProfile = (
  profile:
    | { source: string; skills: string; binary: string; tools: string; sandbox: string }
    | undefined,
  home: string,
) =>
  Effect.try({
    try: () => {
      const binary = profile?.binary || 'codex';
      if (profile?.binary) {
        accessSync(binary, constants.X_OK);
        if (!statSync(binary).isFile()) throw new Error();
      }
      const tools = profile?.tools;
      if (tools && (tools.includes(':') || !statSync(tools).isDirectory())) throw new Error();
      const args: string[] = [];
      const instructions: string[] = [];
      if (profile?.source) {
        const source = realpathSync(profile.source);
        if (source === realpathSync(home)) throw new Error();
        const settings = Bun.TOML.parse(read(join(source, 'config.toml'), 1024 * 1024)) as Record<
          string,
          unknown
        >;
        for (const key of ['model_reasoning_effort', 'model_verbosity', 'personality']) {
          const value = settings[key];
          if (typeof value === 'string' && /^[a-z_]{1,32}$/.test(value))
            args.push('-c', `${key}=${JSON.stringify(value)}`);
        }
        let remaining = 32768;
        if (profile.skills)
          for (const name of new Set(profile.skills.split(',').map((s) => s.trim()))) {
            if (!/^[a-zA-Z0-9_-]+$/.test(name)) throw new Error();
            const path = join(source, 'skills', name, 'SKILL.md');
            if (realpathSync(path) !== path) throw new Error();
            const content = read(path, remaining);
            remaining -= Buffer.byteLength(content);
            instructions.push(content);
          }
      } else if (profile?.skills) throw new Error();
      return {
        binary,
        args,
        tools,
        sandbox: profile?.sandbox ?? 'workspace-write',
        instructions: instructions.join('\n\n'),
      };
    },
    catch: () => new Error('Invalid Codex binary, tools, source, config.toml or trusted skills'),
  });

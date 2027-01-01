import { accessSync, constants, existsSync, readFileSync, realpathSync, statSync } from 'node:fs';
import { homedir } from 'node:os';
import { dirname, join, relative, resolve, sep } from 'node:path';
import { Effect } from 'effect';
import type { LictorConfig } from '../config.ts';
import { reviewSkillName } from './skills.ts';

const disabled = [
  'apps',
  'browser_use',
  'computer_use',
  'hooks',
  'image_generation',
  'plugins',
  'view_image',
  'multi_agent_v2',
  'skill_mcp_dependency_install',
  'workspace_dependencies',
  'shell_snapshot',
  'goals',
];

const contains = (root: string, child: string) => {
  const path = relative(root, child);
  return path !== '..' && !path.startsWith(`..${sep}`);
};

const overlaps = (a: string, b: string) => contains(a, b) || contains(b, a);

// The control socket can be created after profile loading. Resolve its existing parents.
const canonical = (path: string) => {
  if (path.split(sep).includes('..')) throw new Error();
  const absolute = resolve(path);
  let parent = absolute;
  while (!existsSync(parent)) {
    if (dirname(parent) === parent) throw new Error();
    parent = dirname(parent);
  }
  return join(realpathSync(parent), relative(parent, absolute));
};

// Legacy sandbox settings override default_permissions and restore broad filesystem reads.
const permissionArgs = (name: string, paths: readonly string[]) => {
  const reads = [...new Set(paths)].map((path) => `${JSON.stringify(path)}="read"`);
  const mode = name === 'workspace-write' ? 'write' : 'read';
  return [
    '--ignore-user-config',
    '--ignore-rules',
    '--strict-config',
    '--no-subagents',
    '--no-read-memories',
    '--web-search',
    'disabled',
    ...disabled.flatMap((feature) => ['--disable', feature]),
    '-c',
    'approval_policy="never"',
    '-c',
    `default_permissions="${name}"`,
    '-c',
    `permissions.${name}.network.enabled=false`,
    '-c',
    `permissions.${name}.filesystem={":minimal"="read",":workspace_roots"="${mode}",${reads.join(',')}}`,
  ];
};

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
  state: Pick<typeof LictorConfig.Service, 'stateDir' | 'policyPath' | 'controlSocketPath'>,
) =>
  Effect.try({
    try: () => {
      const binary = profile?.binary || Bun.which('codex');
      if (binary) {
        accessSync(binary, constants.X_OK);
        if (!statSync(binary).isFile()) throw new Error();
      }
      const source = profile?.source ? realpathSync(profile.source) : undefined;
      const login = realpathSync(home);
      if (source && overlaps(source, login)) throw new Error();
      const tools = profile?.tools ? realpathSync(profile.tools) : undefined;
      if (tools) {
        const protectedPaths = [state.stateDir, state.policyPath, state.controlSocketPath, login];
        if (source) protectedPaths.push(source);
        if (
          tools.includes(':') ||
          !statSync(tools).isDirectory() ||
          contains(tools, canonical(homedir())) ||
          protectedPaths.some((path) => overlaps(tools, canonical(path)))
        )
          throw new Error();
      }
      const args = permissionArgs(profile?.sandbox ?? 'workspace-write', [
        join(login, 'skills', reviewSkillName),
        ...(binary ? [realpathSync(binary)] : []),
        ...(tools ? [tools] : []),
      ]);
      const instructions: string[] = [];
      if (source && profile) {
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
        binary: binary ?? 'codex',
        args,
        tools,
        instructions: instructions.join('\n\n'),
      };
    },
    catch: () => new Error('Invalid Codex binary, tools, source, config.toml or trusted skills'),
  });

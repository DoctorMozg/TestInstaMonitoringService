import { spawnSync, type SpawnSyncReturns } from 'node:child_process';
import {
  cpSync,
  existsSync,
  mkdirSync,
  mkdtempSync,
  readFileSync,
  rmSync,
  unlinkSync,
  writeFileSync,
} from 'node:fs';
import { tmpdir } from 'node:os';
import { dirname, join } from 'node:path';
import { fileURLToPath } from 'node:url';
import { afterEach, beforeEach, describe, expect, it } from 'vitest';
import {
  checkImports,
  extractSpecifiers,
  formatViolation,
  type Violation,
} from '../../scripts/check-imports.ts';

const FIXTURE = fileURLToPath(new URL('fixtures/imports/clean', import.meta.url));
const SCRIPT = fileURLToPath(new URL('../../scripts/check-imports.ts', import.meta.url));

const ADR_0004 =
  'ADR-0004 Confirmation: "Import-direction script runs in `pnpm check:fast`, including the api transitive-closure rule and the `kysely` / `#db/types` containment rule; one seeded bypass per rule is a test of the script"';
const ADR_0006 =
  'ADR-0006 Confirmation: "Containment: a seeded `kysely` import outside `src/db` and `src/jobs/` fails the import script"';
const ADR_0008 = 'ADR-0008 row 8: "a seeded internal import from `clock/` fails the import script"';

let root = '';

// Each test gets its own copy of the clean tree, so a test that fails mid-seed cannot leak.
function useFixtureCopy(): void {
  beforeEach(() => {
    root = mkdtempSync(join(tmpdir(), 'check-imports-'));
    cpSync(FIXTURE, root, { recursive: true });
  });
  afterEach(() => {
    rmSync(root, { recursive: true, force: true });
  });
}

function write(rel: string, content: string): void {
  const abs = join(root, rel);
  mkdirSync(dirname(abs), { recursive: true });
  writeFileSync(abs, content);
}

function read(rel: string): string {
  return readFileSync(join(root, rel), 'utf8');
}

// Checks with the seed in place, then restores the file and checks the clean tree again.
function seed(rel: string, content: string): { violations: Violation[]; restored: Violation[] } {
  const abs = join(root, rel);
  const original = existsSync(abs) ? readFileSync(abs, 'utf8') : undefined;
  write(rel, content);
  const violations = checkImports(root);
  if (original === undefined) unlinkSync(abs);
  else writeFileSync(abs, original);
  return { violations, restored: checkImports(root) };
}

function runCli(args: string[], cwd?: string): SpawnSyncReturns<string> {
  return spawnSync(process.execPath, [SCRIPT, ...args], {
    encoding: 'utf8',
    ...(cwd === undefined ? {} : { cwd }),
  });
}

describe('extractSpecifiers (supports ' + ADR_0004 + ')', () => {
  const rows: ReadonlyArray<[string, string, string[]]> = [
    ['T1 static named import', "import { a } from './a.ts';", ['./a.ts']],
    ['T2 default + namespace, double quotes', 'import d, * as ns from "#db/x";', ['#db/x']],
    ['T3 side-effect import', "import '#shared/init';", ['#shared/init']],
    [
      'T4 import type and inline type',
      "import type { T } from '#db/types';\nimport { type U, v } from './v.ts';",
      ['#db/types', './v.ts'],
    ],
    [
      'T5 multi-line list with trailing comment containing a quote',
      "import {\n  a,\n  b, // it's here\n} from '#jobs/enqueue';",
      ['#jobs/enqueue'],
    ],
    [
      'T6 export-from forms; plain exports ignored',
      "export * from './a.ts';\nexport * as ns from './b.ts';\nexport { c } from './c.ts';\nexport type { D } from './d.ts';\nexport const x = 1;\nconst y = 2;\nexport { y };\nexport type E = { from: 'z' };",
      ['./a.ts', './b.ts', './c.ts', './d.ts'],
    ],
    [
      'T7 ASI: export list without semicolon before an import',
      "export { y }\nimport z from './z.ts'",
      ['./z.ts'],
    ],
    [
      'T8 line and block comments',
      "// import 'x';\n/* import { a } from 'y';\nexport * from 'w'; */",
      [],
    ],
    [
      'T9 import text inside strings with escapes',
      "const s = 'it\\'s import \"x\"';\nconst t = \"export * from 'y'\";\nimport './ok.ts';",
      ['./ok.ts'],
    ],
    [
      'T10 template text ignored, code in ${} scanned, nested template',
      "const a = `import 'x' ${\"import('y')\"} ${`n ${'z'}`}`;\nconst b = `${import('./lazy.ts')}`;",
      ['./lazy.ts'],
    ],
    [
      'T11 dynamic import with string literal and with attributes',
      "await import('#engine/step');\nimport('./data.json', { with: { type: 'json' } });",
      ['#engine/step', './data.json'],
    ],
    [
      'T12 dynamic import with template, variable or concatenation ignored',
      "import(`./${name}.ts`);\nimport(name);\nimport('./a' + ext);",
      [],
    ],
    ['T13 import.meta ignored', 'const u = import.meta.url;\nif (import.meta.main) {}', []],
    [
      'T14 member .import( and ?.import( ignored; import as object key',
      "loader.import('./x.ts');\nobj?.import('y');\nconst o = { import: 'x', export: 'y' };",
      [],
    ],
    ['T15 identifiers containing "import"', "const importer = 1;\nreimport('x');", []],
    [
      'T16 regex literal containing quotes and import text',
      "const re = /import '(x)'/;\nconst r2 = /[\"'`]/g;\nconst r3 = (() => { return /'/; })();\nimport './after.ts';",
      ['./after.ts'],
    ],
    [
      'T17 division is not a regex',
      "const half = total / 2; const q = \"'\"; import './z.ts';",
      ['./z.ts'],
    ],
    ['T18 `from` used as a binding name', "import { from } from './f.ts';", ['./f.ts']],
    [
      'T19 unterminated block comment at EOF does not throw',
      "import './a.ts';\n/* never closed",
      ['./a.ts'],
    ],
    [
      'T20 source order and duplicates kept',
      "import type { R } from '#a/r';\nimport { r } from '#a/r';",
      ['#a/r', '#a/r'],
    ],
    [
      'T21 string literal is a division operand',
      "const k = 'a' / 1;\nimport './b.ts';",
      ['./b.ts'],
    ],
    [
      'T22 template literal is a division operand',
      "const s = `x` / 2;\nconst t = import('./c.ts');",
      ['./c.ts'],
    ],
    [
      'T23 unterminated regex literal ends at the newline',
      "const r = /never closed\nimport './d.ts';",
      ['./d.ts'],
    ],
  ];

  it.each(rows)('%s', (_title, source, expected) => {
    expect(extractSpecifiers(source)).toEqual(expected);
  });
});

describe('formatViolation', () => {
  it('F1 renders <file>: <module> may not import <target> (<rule>)', () => {
    expect(
      formatViolation({
        file: 'src/waits/a.ts',
        module: 'waits',
        target: '#automations/rule',
        rule: 'matrix',
      }),
    ).toBe('src/waits/a.ts: waits may not import #automations/rule (matrix)');
  });
});

describe(`${ADR_0004}`, () => {
  useFixtureCopy();

  it('a clean fixture tree passes', () => {
    expect(checkImports(FIXTURE)).toEqual([]);
  });

  it('one seeded bypass per rule: matrix (waits imports automations)', () => {
    const r = seed(
      'src/waits/bypass.ts',
      "import { parseRule } from '#automations/rule';\nexport const x = parseRule;\n",
    );
    expect(r.violations).toEqual([
      { file: 'src/waits/bypass.ts', module: 'waits', target: '#automations/rule', rule: 'matrix' },
    ]);
    expect(r.restored).toEqual([]);
  });

  it.each(['#routing/router', '#engine/step'])(
    'one seeded bypass per rule: ingest never imports routing or engine (%s)',
    (spec) => {
      const r = seed('src/ingest/bypass.ts', `import { x } from '${spec}';\n`);
      expect(r.violations).toEqual([
        { file: 'src/ingest/bypass.ts', module: 'ingest', target: spec, rule: 'ingest-isolation' },
      ]);
      expect(r.restored).toEqual([]);
    },
  );

  it('one seeded bypass per rule: api transitive closure, two hops through a # alias', () => {
    const r = seed(
      'src/app/routes.ts',
      read('src/app/routes.ts') + "import type { Gateway } from '#platform/port/gateway';\n",
    );
    expect(r.violations).toEqual([
      {
        file: 'src/app/routes.ts',
        module: 'app',
        target: '#platform/port/gateway',
        rule: 'api-closure',
      },
    ]);
    expect(r.restored).toEqual([]);
  });

  it('api closure reports every forbidden file reached, once each, in BFS order', () => {
    const r = seed(
      'src/app/routes.ts',
      read('src/app/routes.ts') + "import { route } from '#routing/router';\n",
    );
    expect(r.violations).toEqual([
      { file: 'src/app/routes.ts', module: 'app', target: '#routing/router', rule: 'api-closure' },
      {
        file: 'src/routing/router.ts',
        module: 'routing',
        target: '#engine/step',
        rule: 'api-closure',
      },
      {
        file: 'src/engine/step.ts',
        module: 'engine',
        target: '#platform/port/gateway',
        rule: 'api-closure',
      },
    ]);
    expect(r.restored).toEqual([]);
  });

  it('api closure reports a forbidden file reached by two edges only once', () => {
    const r = seed(
      'src/app/routes.ts',
      read('src/app/routes.ts') +
        "import { route } from '#routing/router';\nimport { runStep } from '#engine/step';\n",
    );
    // routes.ts reaches src/engine/step.ts before router.ts does, so router -> engine is not reported.
    expect(r.violations).toEqual([
      { file: 'src/app/routes.ts', module: 'app', target: '#routing/router', rule: 'api-closure' },
      { file: 'src/app/routes.ts', module: 'app', target: '#engine/step', rule: 'api-closure' },
      {
        file: 'src/engine/step.ts',
        module: 'engine',
        target: '#platform/port/gateway',
        rule: 'api-closure',
      },
    ]);
    expect(r.restored).toEqual([]);
  });

  it('one seeded bypass per rule: #db/types outside src/db and src/jobs', () => {
    const r = seed('src/automations/bypass.ts', "import type { DB } from '#db/types';\n");
    expect(r.violations).toEqual([
      {
        file: 'src/automations/bypass.ts',
        module: 'automations',
        target: '#db/types',
        rule: 'kysely-containment',
      },
    ]);
    expect(r.restored).toEqual([]);
  });

  it('#db/types containment also applies to a relative path', () => {
    const r = seed('src/waits/bypass.ts', "import type { DB } from '../db/types.ts';\n");
    expect(r.violations).toEqual([
      {
        file: 'src/waits/bypass.ts',
        module: 'waits',
        target: '../db/types.ts',
        rule: 'kysely-containment',
      },
    ]);
    expect(r.restored).toEqual([]);
  });

  it("one seeded bypass per rule: dynamic import('...')", () => {
    const r = seed('src/jobs/bypass.ts', "export const load = () => import('#engine/step');\n");
    expect(r.violations).toEqual([
      { file: 'src/jobs/bypass.ts', module: 'jobs', target: '#engine/step', rule: 'matrix' },
    ]);
    expect(r.restored).toEqual([]);
  });

  it('one seeded bypass per rule: export ... from', () => {
    const r = seed('src/automations/bypass.ts', "export { route } from '#routing/router';\n");
    expect(r.violations).toEqual([
      {
        file: 'src/automations/bypass.ts',
        module: 'automations',
        target: '#routing/router',
        rule: 'matrix',
      },
    ]);
    expect(r.restored).toEqual([]);
  });

  it('an unresolvable # alias or missing relative file is reported, not skipped', () => {
    const r = seed(
      'src/waits/bypass.ts',
      "import '#nope/x';\nimport '#db/missing';\nimport './missing.ts';\n",
    );
    expect(r.violations).toEqual([
      { file: 'src/waits/bypass.ts', module: 'waits', target: '#nope/x', rule: 'unresolved' },
      { file: 'src/waits/bypass.ts', module: 'waits', target: '#db/missing', rule: 'unresolved' },
      { file: 'src/waits/bypass.ts', module: 'waits', target: './missing.ts', rule: 'unresolved' },
    ]);
    expect(r.restored).toEqual([]);
  });

  it.each(['src/foo/x.ts', 'src/x.ts', 'src/worker/x.ts'])(
    'a production file in an unknown module is reported (%s)',
    (path) => {
      const r = seed(path, 'export const x = 1;\n');
      expect(r.violations).toEqual([
        { file: path, module: '<unknown>', target: '*', rule: 'unknown-module' },
      ]);
      expect(r.restored).toEqual([]);
    },
  );

  it('an import into an unknown module is reported', () => {
    write('src/platform/x.ts', 'export const y = 1;\n');
    write('src/waits/bypass.ts', "import { y } from '#platform/x';\n");
    expect(checkImports(root)).toEqual([
      { file: 'src/platform/x.ts', module: '<unknown>', target: '*', rule: 'unknown-module' },
      {
        file: 'src/waits/bypass.ts',
        module: 'waits',
        target: '#platform/x',
        rule: 'unknown-module',
      },
    ]);
    unlinkSync(join(root, 'src/platform/x.ts'));
    unlinkSync(join(root, 'src/waits/bypass.ts'));
    expect(checkImports(root)).toEqual([]);
  });

  it('the same disallowed specifier imported twice is reported once', () => {
    const r = seed(
      'src/waits/bypass.ts',
      "import type { R } from '#automations/rule';\nimport { parseRule } from '#automations/rule';\n",
    );
    expect(r.violations).toEqual([
      { file: 'src/waits/bypass.ts', module: 'waits', target: '#automations/rule', rule: 'matrix' },
    ]);
    expect(r.restored).toEqual([]);
  });

  it('bare packages other than kysely are ignored', () => {
    write(
      'src/waits/bypass.ts',
      "import 'kysely-codegen';\nimport { z } from 'zod';\nimport { readFileSync } from 'node:fs';\n",
    );
    expect(checkImports(root)).toEqual([]);
  });

  it('*.test.ts files are skipped: tests may import anything', () => {
    write('src/waits/bypass.test.ts', "import '#automations/rule';\nimport 'kysely';\n");
    write('src/foo/x.test.ts', "import '#routing/router';\n");
    expect(checkImports(root)).toEqual([]);
  });

  it("aliases come from the scanned root's package.json imports map", () => {
    const pkg = read('package.json').replace(
      '"#shared/*": "./src/shared/*.ts"',
      '"#shared/*": "./src/shared/*.ts",\n    "#legacy/*": "./src/routing/*.ts"',
    );
    writeFileSync(join(root, 'package.json'), pkg);
    const r = seed('src/waits/bypass.ts', "import { route } from '#legacy/router';\n");
    expect(r.violations).toEqual([
      { file: 'src/waits/bypass.ts', module: 'waits', target: '#legacy/router', rule: 'matrix' },
    ]);
    expect(r.restored).toEqual([]);
  });

  it('a missing src/app/api.ts skips the closure rule', () => {
    unlinkSync(join(root, 'src/app/api.ts'));
    const r = seed(
      'src/app/routes.ts',
      read('src/app/routes.ts') + "import { route } from '#routing/router';\n",
    );
    expect(r.violations).toEqual([]);
    expect(r.restored).toEqual([]);
  });

  it('a root without src/ has no violations', () => {
    mkdirSync(join(root, 'empty'));
    expect(checkImports(join(root, 'empty'))).toEqual([]);
  });

  it('a root that is not a directory throws', () => {
    expect(() => checkImports(join(root, 'nope'))).toThrow(/root is not a directory: .*nope/);
  });

  it('a missing package.json throws, naming the path', () => {
    unlinkSync(join(root, 'package.json'));
    expect(() => checkImports(root)).toThrow(/package\.json not found/);
  });

  it('a conditional imports target throws, naming the key', () => {
    writeFileSync(join(root, 'package.json'), '{"imports":{"#db/*":{"node":"./src/db/*.ts"}}}');
    expect(() => checkImports(root)).toThrow(/imports\["#db\/\*"\] must be a string target/);
  });

  it('invalid package.json JSON throws, naming the path', () => {
    writeFileSync(join(root, 'package.json'), '{ nope');
    expect(() => checkImports(root)).toThrow(/invalid JSON in .*package\.json/);
  });

  it('an import that resolves outside src/ is reported, not skipped', () => {
    write('tests/support/helper.ts', 'export const h = 1;\n');
    const r = seed('src/waits/bypass.ts', "import { h } from '../../tests/support/helper.ts';\n");
    expect(r.violations).toEqual([
      {
        file: 'src/waits/bypass.ts',
        module: 'waits',
        target: '../../tests/support/helper.ts',
        rule: 'matrix',
      },
    ]);
    expect(r.restored).toEqual([]);
  });

  it('a file the lexer cannot finish scanning fails loudly instead of hiding later imports', () => {
    // `)` makes the lexer read the regex as division, so its backtick opens a template that runs to EOF.
    write('src/waits/bypass.ts', "foo()\n/`/.test(s);\nimport '#automations/rule';\n");
    expect(() => checkImports(root)).toThrow(
      /cannot scan src\/waits\/bypass\.ts: source ends inside a template literal or block comment/,
    );
  });

  it.each([
    ['src/waits/relay.mts', './relay.mts'],
    ['src/waits/relay.test.ts', './relay.test.ts'],
  ])('an import of an unscanned file under src/ is reported, not followed (%s)', (relay, spec) => {
    write(relay, "export { parseRule } from '#automations/rule';\n");
    const r = seed('src/waits/bypass.ts', `import { parseRule } from '${spec}';\n`);
    expect(r.violations).toEqual([
      { file: 'src/waits/bypass.ts', module: 'waits', target: spec, rule: 'matrix' },
    ]);
    // The relay is never scanned, so it stays in place without producing a violation of its own.
    expect(r.restored).toEqual([]);
  });

  it('a specifier written with string escapes is reported, not treated as a bare package', () => {
    // The file holds literal `\x2e` escapes, which Node decodes to `..` and would resolve.
    const r = seed(
      'src/waits/bypass.ts',
      "import { parseRule } from '\\x2e\\x2e/automations/rule.ts';\n",
    );
    expect(r.violations).toEqual([
      {
        file: 'src/waits/bypass.ts',
        module: 'waits',
        target: '\\x2e\\x2e/automations/rule.ts',
        rule: 'unresolved',
      },
    ]);
    expect(r.restored).toEqual([]);
  });
});

describe(`${ADR_0006}`, () => {
  useFixtureCopy();

  it(ADR_0006 + ' (also ADR-0004 one seeded bypass per rule: kysely containment)', () => {
    const r = seed('src/waits/bypass.ts', "import type { Kysely } from 'kysely';\n");
    expect(r.violations).toEqual([
      {
        file: 'src/waits/bypass.ts',
        module: 'waits',
        target: 'kysely',
        rule: 'kysely-containment',
      },
    ]);
    expect(r.restored).toEqual([]);
  });

  it('kysely subpaths are contained too', () => {
    const r = seed(
      'src/engine/bypass.ts',
      "import { jsonArrayFrom } from 'kysely/helpers/postgres';\n",
    );
    expect(r.violations).toEqual([
      {
        file: 'src/engine/bypass.ts',
        module: 'engine',
        target: 'kysely/helpers/postgres',
        rule: 'kysely-containment',
      },
    ]);
    expect(r.restored).toEqual([]);
  });
});

describe(`${ADR_0008}`, () => {
  useFixtureCopy();

  it(`${ADR_0008}`, () => {
    const r = seed('src/clock/bypass.ts', "import { newId } from '#shared/ids';\n");
    expect(r.violations).toEqual([
      { file: 'src/clock/bypass.ts', module: 'clock', target: '#shared/ids', rule: 'matrix' },
    ]);
    expect(r.restored).toEqual([]);
  });
});

describe(ADR_0004 + ': CLI', () => {
  useFixtureCopy();

  it('exits 0 and prints nothing on a clean tree', () => {
    const r = runCli(['--root', root]);
    expect(r.stdout).toBe('');
    expect(r.status).toBe(0);
  });

  it('prints one line per violation and exits 1', () => {
    write(
      'src/waits/bypass.ts',
      "import { parseRule } from '#automations/rule';\nexport const x = parseRule;\n",
    );
    const r = runCli(['--root', root]);
    expect(r.stdout).toBe('src/waits/bypass.ts: waits may not import #automations/rule (matrix)\n');
    expect(r.status).toBe(1);
  });

  it('running the script on the real repository exits 0', () => {
    // Run from an unrelated cwd: the default root must come from the script location.
    const r = runCli([], tmpdir());
    expect(r.stdout).toBe('');
    expect(r.status).toBe(0);
  });

  it('a configuration error exits non-zero with the reason on stderr', () => {
    unlinkSync(join(root, 'package.json'));
    const r = runCli(['--root', root]);
    expect(r.stderr).toContain('package.json not found');
    expect(r.status).not.toBe(0);
  });
});

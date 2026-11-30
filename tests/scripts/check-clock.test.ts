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
import { format, resolveConfig, type Options } from 'prettier';
import { afterEach, beforeEach, describe, expect, it } from 'vitest';
import { checkClock, formatViolation, type Violation } from '../../scripts/check-clock.ts';

const FIXTURE = fileURLToPath(new URL('fixtures/clock/clean', import.meta.url));
const SCRIPT = fileURLToPath(new URL('../../scripts/check-clock.ts', import.meta.url));

const ADR_0006_TIME =
  'ADR-0006 Confirmation: "Time rule: one seeded bypass per pattern fails the script, then is removed: each SQL function and `fn(\'now\')` form in `src/**`, `DEFAULT now()` and `DEFAULT current_timestamp` (including on `created_at`) in `migrations/*.sql`, `Date.now()`, bare `new Date()` and `performance.now()` outside `src/clock/`"';
const ADR_0006_PRETTIER =
  'ADR-0006 Time: "Prettier runs over the seed files before the script checks them, so formatting cannot hide a match"';

const prettierConfig = await resolveConfig(SCRIPT);
if (prettierConfig === null) throw new Error(`no Prettier config resolved for ${SCRIPT}`);
const PRETTIER_OPTIONS: Options = { ...prettierConfig, parser: 'typescript' };

const B = 'src/jobs/bypass.ts';
const I = 'src/ingest/bypass.ts';
const C = 'src/clock/bypass.ts';
const MIG = 'migrations/0002_bypass.sql';
const KY = "import { sql } from 'kysely';\n";
const EB = "import type { Eb } from './eb.ts';\n";
const CL = "import type { Clock } from '#clock/clock';\n";

let root = '';

// Each test gets its own copy of the clean tree, so a test that fails mid-seed cannot leak.
function useFixtureCopy(): void {
  beforeEach(() => {
    root = mkdtempSync(join(tmpdir(), 'check-clock-'));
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

function table(def: string): string {
  return `CREATE TABLE runs (\n  id uuid PRIMARY KEY,\n  created_at timestamptz NOT NULL DEFAULT ${def}\n);\n`;
}

type SeedResult = { raw: Violation[]; formatted: Violation[]; restored: Violation[] };

// Checks the seed as written and after Prettier, then restores the tree and checks it again.
// Prettier core has no SQL parser, so .sql seeds are only checked as written.
async function seed(rel: string, source: string): Promise<SeedResult> {
  const abs = join(root, rel);
  const original = existsSync(abs) ? read(rel) : undefined;
  write(rel, source);
  const raw = checkClock(root);
  write(rel, rel.endsWith('.ts') ? await format(source, PRETTIER_OPTIONS) : source);
  const formatted = checkClock(root);
  if (original === undefined) unlinkSync(abs);
  else writeFileSync(abs, original);
  return { raw, formatted, restored: checkClock(root) };
}

function runCli(args: string[], cwd?: string): SpawnSyncReturns<string> {
  return spawnSync(process.execPath, [SCRIPT, ...args], {
    encoding: 'utf8',
    ...(cwd === undefined ? {} : { cwd }),
  });
}

describe(`formatViolation (supports ${ADR_0006_TIME})`, () => {
  it('F1 prints file:line, the reason and the rule', () => {
    expect(formatViolation({ file: 'src/ingest/bypass.ts', line: 2, rule: 'date-now' })).toBe(
      'src/ingest/bypass.ts:2: bypasses the injected Clock (date-now)',
    );
  });
});

describe(`${ADR_0006_TIME}`, () => {
  useFixtureCopy();

  it('a clean fixture tree with Clock lookalikes and non-time defaults passes', () => {
    expect(checkClock(FIXTURE)).toEqual([]);
  });
});

const CLOCK_TERNARY_SOURCE = [
  "import type { Clock } from '#clock/clock';",
  'export class Lease {',
  '  readonly clock: Clock;',
  '  constructor(clock: Clock) {',
  '    this.clock = clock;',
  '  }',
  '  at(c: boolean): Date {',
  '    return c ? this.clock.now() : new Date(0);',
  '  }',
  '}',
  'export const pick = (c: boolean, clock: Clock) => (c ? clock.now() : clock?.now());',
  '',
].join('\n');

describe(`${ADR_0006_TIME}: SQL and fn('now') forms in src/** (${ADR_0006_PRETTIER})`, () => {
  useFixtureCopy();

  const rows: ReadonlyArray<[string, string, string, Violation[]]> = [
    [
      'S1 now()',
      B,
      KY + 'export const q = sql`select now()`;\n',
      [{ file: B, line: 2, rule: 'sql-now' }],
    ],
    [
      'S2 NOW ( ) upper case with whitespace',
      B,
      KY + 'export const q = sql`SELECT NOW ( )`;\n',
      [{ file: B, line: 2, rule: 'sql-now' }],
    ],
    [
      'S3 now()::date cast is not a declaration',
      B,
      KY + 'export const q = sql`select now()::date`;\n',
      [{ file: B, line: 2, rule: 'sql-now' }],
    ],
    [
      'S4 Current_Timestamp mixed case',
      B,
      KY + 'export const q = sql`select Current_Timestamp`;\n',
      [{ file: B, line: 2, rule: 'sql-current-timestamp' }],
    ],
    [
      'S5 CLOCK_TIMESTAMP()',
      B,
      KY + 'export const q = sql`select CLOCK_TIMESTAMP()`;\n',
      [{ file: B, line: 2, rule: 'sql-clock-timestamp' }],
    ],
    [
      'S6 statement_timestamp () with whitespace',
      B,
      KY + 'export const q = sql`select statement_timestamp ()`;\n',
      [{ file: B, line: 2, rule: 'sql-statement-timestamp' }],
    ],
    [
      'S7 Transaction_Timestamp()',
      B,
      KY + 'export const q = sql`select Transaction_Timestamp()`;\n',
      [{ file: B, line: 2, rule: 'sql-transaction-timestamp' }],
    ],
    [
      'S8 LOCALTIMESTAMP',
      B,
      KY + 'export const q = sql`select LOCALTIMESTAMP`;\n',
      [{ file: B, line: 2, rule: 'sql-localtimestamp' }],
    ],
    [
      "S9 'now':: single quotes",
      B,
      KY + "export const q = sql`select 'now'::timestamptz`;\n",
      [{ file: B, line: 2, rule: 'sql-now-literal' }],
    ],
    [
      'S10 "NOW" :: double quotes, upper case, whitespace',
      B,
      KY + 'export const q = sql`select "NOW" ::timestamptz`;\n',
      [{ file: B, line: 2, rule: 'sql-now-literal' }],
    ],
    [
      "S11 fn('now')",
      B,
      EB + "export const q = (eb: Eb) => eb.fn('now');\n",
      [{ file: B, line: 2, rule: 'kysely-fn-now' }],
    ],
    [
      // Prettier rewrites it to 'now'; the raw check covers the double quotes.
      'S12 fn("now") double quotes',
      B,
      EB + 'export const q = (eb: Eb) => eb.fn("now");\n',
      [{ file: B, line: 2, rule: 'kysely-fn-now' }],
    ],
    [
      'S13 fn<Date>( "now" ) type argument and whitespace',
      B,
      EB + 'export const q = (eb: Eb) => eb.fn<Date>( "now" );\n',
      [{ file: B, line: 2, rule: 'kysely-fn-now' }],
    ],
    [
      "S14 FN<Date>('Now', []) mixed case with arguments",
      B,
      EB + "export const q = (eb: Eb) => eb.FN<Date>('Now', []);\n",
      [{ file: B, line: 2, rule: 'kysely-fn-now' }],
    ],
    [
      "S15 fn<Record<string, Date>>('now') nested type argument",
      B,
      EB + "export const q = (eb: Eb) => eb.fn<Record<string, Date>>('now');\n",
      [{ file: B, line: 2, rule: 'kysely-fn-now' }],
    ],
    [
      // Already in Prettier's output form, so raw and formatted agree; the match starts at fn.
      'S16 fn split across lines by Prettier',
      B,
      "import type { Eb, LongTimestampTypeName } from './eb.ts';\nexport const startedAtExpression = (eb: Eb) =>\n  eb.fn<LongTimestampTypeName>('now', [eb.ref('runs.id')]);\n",
      [{ file: B, line: 3, rule: 'kysely-fn-now' }],
    ],
    [
      'S17 pg_catalog.now() schema-qualified',
      B,
      KY + 'export const q = sql`select pg_catalog.now()`;\n',
      [{ file: B, line: 2, rule: 'sql-now' }],
    ],
    [
      'S18 pg_catalog . now ( ) with whitespace',
      B,
      KY + 'export const q = sql`select pg_catalog . now ( )`;\n',
      [{ file: B, line: 2, rule: 'sql-now' }],
    ],
    [
      'S19 PG_CATALOG.NOW() upper case',
      B,
      KY + 'export const q = sql`SELECT PG_CATALOG.NOW()`;\n',
      [{ file: B, line: 2, rule: 'sql-now' }],
    ],
    [
      'S20 "pg_catalog"."now"() quoted identifiers',
      B,
      KY + 'export const q = sql`select "pg_catalog"."now"()`;\n',
      [{ file: B, line: 2, rule: 'sql-now' }],
    ],
    [
      "S21 fn('pg_catalog.now') schema-qualified",
      B,
      EB + "export const q = (eb: Eb) => eb.fn('pg_catalog.now');\n",
      [{ file: B, line: 2, rule: 'kysely-fn-now' }],
    ],
    [
      'S22 pg_catalog.clock_timestamp() schema-qualified',
      B,
      KY + 'export const q = sql`select pg_catalog.clock_timestamp()`;\n',
      [{ file: B, line: 2, rule: 'sql-clock-timestamp' }],
    ],
    [
      'S23 fn(`now`) backtick quotes',
      B,
      EB + 'export const q = (eb: Eb) => eb.fn(`now`);\n',
      [{ file: B, line: 2, rule: 'kysely-fn-now' }],
    ],
    [
      // Prettier wraps the arrow-body ternary in parens; both forms fail.
      'S24 now() in a ternary branch is a call, not a declaration',
      B,
      'export const pick = (c: boolean, now: () => Date) => c ? now() : 1;\n',
      [{ file: B, line: 1, rule: 'sql-now' }],
    ],
    [
      'S25 now() in a ternary inside a sql template',
      B,
      KY + 'export const q = (c: boolean) => sql`select ${c ? now() : 1}`;\n',
      [{ file: B, line: 2, rule: 'sql-now' }],
    ],
    [
      'S26 Clock reads in ternaries pass: this.clock.now(), clock.now(), clock?.now()',
      B,
      CLOCK_TERNARY_SOURCE,
      [],
    ],
    [
      'S27 pg_catalog.statement_timestamp() and pg_catalog.transaction_timestamp() schema-qualified',
      B,
      KY +
        'export const q = sql`select pg_catalog.statement_timestamp()`;\n' +
        'export const r = sql`select pg_catalog.transaction_timestamp()`;\n',
      [
        { file: B, line: 2, rule: 'sql-statement-timestamp' },
        { file: B, line: 3, rule: 'sql-transaction-timestamp' },
      ],
    ],
    [
      // Already in Prettier's output form: the condition is too long, so `? now()` keeps its own line.
      'S28 now() in a ternary branch split across lines by Prettier',
      B,
      "import type { Run } from './run.ts';\nexport function startedAt(run: Run, now: () => Date, fallback: Date): Date {\n  return run.isFirstAttemptOfThisAutomation && !run.resumedFromAWaitStepAfterTheUserReplied\n    ? now()\n    : fallback;\n}\n",
      [{ file: B, line: 4, rule: 'sql-now' }],
    ],
    [
      'S29 now() in the else branch of a ternary',
      B,
      'export const pick = (c: boolean, now: () => Date) => c ? 1 : now();\n',
      [{ file: B, line: 1, rule: 'sql-now' }],
    ],
    [
      // Prettier wraps the arrow-body ternary in parens; `await` sits between `?` and now().
      'S30 await now() in a ternary branch is a call',
      B,
      'export const pick = async (c: boolean, now: () => Promise<Date>) => c ? await now() : 1;\n',
      [{ file: B, line: 1, rule: 'sql-now' }],
    ],
    [
      'S31 case now(): in a switch is a call',
      B,
      'export function f(x: Date, now: () => Date): number {\n  switch (x) {\n    case now():\n      return 1;\n    default:\n      return 0;\n  }\n}\n',
      [{ file: B, line: 3, rule: 'sql-now' }],
    ],
    [
      'S32 !now() in a ternary branch is a call',
      B,
      'export const pick = (c: boolean, now: () => boolean) => c ? !now() : false;\n',
      [{ file: B, line: 1, rule: 'sql-now' }],
    ],
    [
      'S33 now() declarations with modifiers pass: get, static, async',
      B,
      'export class Live {\n  get now(): Date {\n    return new Date(0);\n  }\n  static now(): Date {\n    return new Date(0);\n  }\n}\nexport class Later {\n  async now(): Promise<Date> {\n    return new Date(0);\n  }\n}\n',
      [],
    ],
    [
      'S34 abstract now(): Date; in an abstract class passes',
      B,
      'export abstract class Source {\n  abstract now(): Date;\n}\n',
      [],
    ],
    [
      // Prettier keeps the one-line type literal, so `now` follows `;` in both forms.
      'S35 now(): Date in a single-line type literal passes',
      B,
      'export type Source = { id: string; now(): Date };\n',
      [],
    ],
    [
      // The `?` ending the comment must not make the next line's declaration look like a ternary.
      'S36 now(): Date under a comment ending with ? passes',
      B,
      'export interface Source {\n  // is the value cached?\n  now(): Date;\n}\n',
      [],
    ],
    [
      'S37 fn(\'"pg_catalog"."now"\') quoted identifiers',
      B,
      EB + 'export const q = (eb: Eb) => eb.fn(\'"pg_catalog"."now"\');\n',
      [{ file: B, line: 2, rule: 'kysely-fn-now' }],
    ],
  ];

  it.each(rows)('%s', async (_title, rel, source, expected) => {
    const r = await seed(rel, source);
    expect(r.raw).toEqual(expected);
    expect(r.formatted).toEqual(expected);
    expect(r.restored).toEqual([]);
  });
});

const J7_SOURCE = [
  "import type { Clock } from '#clock/clock';",
  'interface Source {',
  '  now(): Date;',
  '}',
  'export class Wrapped implements Source {',
  '  readonly #clock: Clock;',
  '  constructor(clock: Clock) {',
  '    this.#clock = clock;',
  '  }',
  '  now(): Date {',
  '    return this.#clock.now();',
  '  }',
  '}',
  'export const at = (clock: Clock) => [clock.now(), clock?.now()];',
  'export const later = { now() { return new Date(0); } };',
  '',
].join('\n');

describe(`${ADR_0006_TIME}: Date.now(), bare new Date() and performance.now() outside src/clock/ (${ADR_0006_PRETTIER})`, () => {
  useFixtureCopy();

  const rows: ReadonlyArray<[string, string, string, Violation[]]> = [
    [
      'J1 Date.now() fails',
      I,
      CL + 'export const t = Date.now();\n',
      [{ file: I, line: 2, rule: 'date-now' }],
    ],
    [
      'J2 bare new Date() fails',
      I,
      CL + 'export const d = new Date();\n',
      [{ file: I, line: 2, rule: 'new-date' }],
    ],
    [
      // Prettier adds the parens, so both checks fail.
      'J3 paren-less new Date fails',
      I,
      CL + 'export const d = new Date;\n',
      [{ file: I, line: 2, rule: 'new-date' }],
    ],
    [
      'J4 performance.now() fails',
      I,
      CL + 'export const t = performance.now();\n',
      [{ file: I, line: 2, rule: 'performance-now' }],
    ],
    [
      'J5 the same three inside src/clock/ pass',
      C,
      'export const a = Date.now();\nexport const b = new Date();\nexport const c = performance.now();\n',
      [],
    ],
    [
      'J6 new Date(x) with an argument passes',
      I,
      CL + 'export const at = (ms: number) => [new Date(ms), new Date( ms ), new Date(0)];\n',
      [],
    ],
    ['J7 Clock lookalikes pass: clock.now(), now(): Date and now() { }', I, J7_SOURCE, []],
    [
      'J8 comment policy: a banned spelling in a comment fails',
      I,
      '// Never call Date.now() here.\nexport const x = 1;\n',
      [{ file: I, line: 1, rule: 'date-now' }],
    ],
    [
      'J9 test files under src/ are in scope',
      'src/jobs/claim.test.ts',
      "import { it } from 'vitest';\nit('runs', () => Date.now());\n",
      [{ file: 'src/jobs/claim.test.ts', line: 2, rule: 'date-now' }],
    ],
    [
      'J10 tests/ is out of scope',
      'tests/support/uses-time.ts',
      KY + 'export const q = sql`select now()`;\nexport const t = Date.now();\n',
      [],
    ],
    [
      'J11 SQL rules still apply inside src/clock/',
      C,
      KY + 'export const q = sql`select now()`;\n',
      [{ file: C, line: 2, rule: 'sql-now' }],
    ],
    [
      'J12 scripts/ is out of scope',
      'scripts/uses-time.ts',
      KY + 'export const q = sql`select now()`;\nexport const t = Date.now();\n',
      [],
    ],
    [
      'J13 Date() without new fails',
      I,
      CL + 'export const s = Date();\n',
      [{ file: I, line: 2, rule: 'date-call' }],
    ],
    [
      'J14 Date(0) without new fails: it ignores the argument',
      I,
      CL + 'export const s = Date(0);\n',
      [{ file: I, line: 2, rule: 'date-call' }],
    ],
    [
      'J15 Date?.now() fails',
      I,
      CL + 'export const t = Date?.now();\n',
      [{ file: I, line: 2, rule: 'date-now' }],
    ],
    [
      'J16 performance?.now() fails',
      I,
      CL + 'export const t = performance?.now();\n',
      [{ file: I, line: 2, rule: 'performance-now' }],
    ],
    [
      'J17 process.hrtime() fails',
      I,
      CL + 'export const t = process.hrtime();\n',
      [{ file: I, line: 2, rule: 'process-hrtime' }],
    ],
    [
      'J18 process.hrtime.bigint() fails',
      I,
      CL + 'export const t = process.hrtime.bigint();\n',
      [{ file: I, line: 2, rule: 'process-hrtime' }],
    ],
    [
      'J19 Date(), Date?.now(), performance?.now() and process.hrtime inside src/clock/ pass',
      C,
      'export const a = Date();\nexport const b = Date?.now();\nexport const c = performance?.now();\nexport const d = process.hrtime.bigint();\n',
      [],
    ],
    [
      // Prettier collapses `new  Date (x)` to `new Date(x)`; both pass.
      'J20 Date lookalikes pass: assertDate(x), new Date(x) and a Date type',
      I,
      CL +
        'declare function assertDate(v: string): Date;\nexport const at = (x: string, d: Date) => [assertDate(x), new Date(x), new  Date (x), d];\n',
      [],
    ],
    [
      'J21 globalThis.Date() without new fails',
      I,
      CL + 'export const s = globalThis.Date();\n',
      [{ file: I, line: 2, rule: 'date-call' }],
    ],
    [
      'J22 new globalThis.Date(0) with an argument passes',
      I,
      CL + 'export const d = new globalThis.Date(0);\n',
      [],
    ],
  ];

  it.each(rows)('%s', async (_title, rel, source, expected) => {
    const r = await seed(rel, source);
    expect(r.raw).toEqual(expected);
    expect(r.formatted).toEqual(expected);
    expect(r.restored).toEqual([]);
  });
});

describe(`${ADR_0006_TIME}: DEFAULT time functions in migrations/*.sql`, () => {
  useFixtureCopy();

  it('M1 DEFAULT now() on created_at fails', async () => {
    const r = await seed(MIG, table('now()'));
    expect(r.raw).toEqual([{ file: MIG, line: 3, rule: 'migration-time-default' }]);
    expect(r.formatted).toEqual([{ file: MIG, line: 3, rule: 'migration-time-default' }]);
    expect(r.restored).toEqual([]);
  });

  it('M2 DEFAULT current_timestamp on created_at fails', async () => {
    const r = await seed(MIG, table('current_timestamp'));
    expect(r.raw).toEqual([{ file: MIG, line: 3, rule: 'migration-time-default' }]);
    expect(r.formatted).toEqual([{ file: MIG, line: 3, rule: 'migration-time-default' }]);
    expect(r.restored).toEqual([]);
  });

  const onLine3: Violation[] = [{ file: MIG, line: 3, rule: 'migration-time-default' }];
  const rows: ReadonlyArray<[string, string, Violation[]]> = [
    ['M3 DEFAULT clock_timestamp() fails', table('clock_timestamp()'), onLine3],
    ['M4 DEFAULT (NOW()) fails', table('(NOW())'), onLine3],
    ['M5 DEFAULT CURRENT_TIMESTAMP(3) fails', table('CURRENT_TIMESTAMP(3)'), onLine3],
    ['M6 DEFAULT statement_timestamp() fails', table('statement_timestamp()'), onLine3],
    ['M7 DEFAULT transaction_timestamp() fails', table('transaction_timestamp()'), onLine3],
    ['M8 DEFAULT localtimestamp fails', table('localtimestamp'), onLine3],
    ['M9 DEFAULT LOCALTIME fails', table('LOCALTIME'), onLine3],
    ['M10 DEFAULT current_date fails', table('current_date'), onLine3],
    ['M11 DEFAULT current_time fails', table('current_time'), onLine3],
    ['M12 DEFAULT timeofday() fails', table('timeofday()'), onLine3],
    ["M13 DEFAULT 'now'::timestamptz fails", table("'now'::timestamptz"), onLine3],
    ["M14 DEFAULT 'today' fails", table("'today'"), onLine3],
    [
      'M15 ALTER COLUMN SET DEFAULT now() fails',
      'ALTER TABLE runs ALTER COLUMN created_at SET DEFAULT now();\n',
      [{ file: MIG, line: 1, rule: 'migration-time-default' }],
    ],
    ['M16 a non-time DEFAULT passes', table("'2026-01-01'"), []],
    ["M17 DEFAULT date_trunc('day', now()) fails", table("date_trunc('day', now())"), onLine3],
    ['M18 DEFAULT coalesce(NULL, now()) fails', table('coalesce(NULL, now())'), onLine3],
    [
      "M19 DEFAULT timezone('utc', CURRENT_TIMESTAMP) fails",
      table("timezone('utc', CURRENT_TIMESTAMP)"),
      onLine3,
    ],
    [
      // The DEFAULT expression ends at the top-level comma, so the later CHECK is not part of it.
      'M20 now() in a later CHECK after a non-time DEFAULT passes',
      "CREATE TABLE runs (\n  id uuid PRIMARY KEY,\n  status text NOT NULL DEFAULT 'pending',\n  created_at timestamptz NOT NULL CHECK (created_at <= now())\n);\n",
      [],
    ],
    [
      'M21 now() in a later statement after a non-time DEFAULT passes',
      'CREATE TABLE runs (\n  id uuid PRIMARY KEY,\n  attempts int NOT NULL DEFAULT 0\n);\nUPDATE runs SET attempts = 1 WHERE created_at < now();\n',
      [],
    ],
  ];

  it.each(rows)('%s', async (_title, source, expected) => {
    const r = await seed(MIG, source);
    expect(r.raw).toEqual(expected);
    expect(r.formatted).toEqual(expected);
    expect(r.restored).toEqual([]);
  });
});

describe('checkClock edge cases', () => {
  useFixtureCopy();

  it('E1 a root that is not a directory throws with the root in the message', () => {
    const bad = join(root, 'missing');
    expect(() => checkClock(bad)).toThrow(`check-clock: root is not a directory: ${bad}`);
  });

  it('E2 an empty root string throws', () => {
    expect(() => checkClock('')).toThrow('check-clock: root is not a directory: ');
  });

  it('E3 a tree with neither src/ nor migrations/ has no violations', () => {
    rmSync(join(root, 'src'), { recursive: true });
    rmSync(join(root, 'migrations'), { recursive: true });
    expect(checkClock(root)).toEqual([]);
  });

  it('E4 violations are ordered by file, then line, with two hits in one file', () => {
    write(I, 'export const a = performance.now();\nexport const b = Date.now();\n');
    write(MIG, table('now()'));
    expect(checkClock(root)).toEqual([
      { file: MIG, line: 3, rule: 'migration-time-default' },
      { file: I, line: 1, rule: 'performance-now' },
      { file: I, line: 2, rule: 'date-now' },
    ]);
  });
});

describe(`${ADR_0006_TIME}: CLI`, () => {
  useFixtureCopy();

  it('C1 exits 0 and prints nothing on a clean tree', () => {
    const r = runCli(['--root', root]);
    expect(r.stdout).toBe('');
    expect(r.status).toBe(0);
  });

  it('C2 prints one line per violation and exits 1', () => {
    write(I, 'export const t = Date.now();\n');
    write(MIG, '-- seed\nCREATE TABLE t (at timestamptz DEFAULT now());\n');
    const r = runCli(['--root', root]);
    expect(r.stdout).toBe(
      'migrations/0002_bypass.sql:2: bypasses the injected Clock (migration-time-default)\n' +
        'src/ingest/bypass.ts:1: bypasses the injected Clock (date-now)\n',
    );
    expect(r.status).toBe(1);
  });

  it('C3 running the script on the real repository exits 0', () => {
    // Run from an unrelated cwd: the default root must come from the script location.
    const r = runCli([], tmpdir());
    expect(r.stdout).toBe('');
    expect(r.status).toBe(0);
  });

  it('C4 a root that is not a directory exits non-zero with the reason on stderr', () => {
    const r = runCli(['--root', join(root, 'missing')]);
    expect(r.stderr).toContain('check-clock: root is not a directory:');
    expect(r.status).not.toBe(0);
  });

  it('C5 --help prints usage that puts tests/ and scripts/ out of scope', () => {
    const r = runCli(['--help']);
    expect(r.stdout).toContain('Usage: node scripts/check-clock.ts [--root <dir>]');
    expect(r.stdout).toContain('tests/ and scripts/ are out of scope');
    expect(r.status).toBe(0);
  });
});

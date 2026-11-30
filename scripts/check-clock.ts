// Clock-bypass guard (ADR-0006 Time, ADR-0008 row 8), run by `pnpm check:clock`.
// Node built-ins only: a lexical scan needs no parser, and a parser package would be a new dependency.
import { readdirSync, readFileSync, statSync } from 'node:fs';
import { join, relative, resolve, sep } from 'node:path';
import { fileURLToPath } from 'node:url';
import { parseArgs } from 'node:util';

export type Violation = {
  file: string;
  line: number;
  rule:
    | 'sql-now'
    | 'sql-current-timestamp'
    | 'sql-clock-timestamp'
    | 'sql-statement-timestamp'
    | 'sql-transaction-timestamp'
    | 'sql-localtimestamp'
    | 'sql-now-literal'
    | 'kysely-fn-now'
    | 'date-now'
    | 'date-call'
    | 'new-date'
    | 'performance-now'
    | 'process-hrtime'
    | 'migration-time-default';
};

type Pattern = { rule: Violation['rule']; re: RegExp };

// Matches count in comments and strings too: blanking them needs a lexer, and a lexer slip fails open.
const SQL_PATTERNS: readonly Pattern[] = [
  // A preceding `.` is the Clock method or Date/performance; `now()` before `:` or `{` is left to
  // the declaration rule below.
  { rule: 'sql-now', re: /(?<![\w$]|\.\s*)now\s*\(\s*\)(?!\s*(?::(?!:)|\{))/gi },
  // The dot skip above must not exempt the schema-qualified built-in.
  { rule: 'sql-now', re: /(?<![\w$])"?pg_catalog"?\s*\.\s*"?now"?\s*\(/gi },
  // `now(): T` and `now() {` declare only where a member can start;
  // elsewhere (`? await`, `case`) they call.
  {
    rule: 'sql-now',
    re: /(?<![\w$]|\.\s*)(?<!(?:^|[{;,])\s*(?:(?:public|private|protected|static|async|abstract|override|readonly|declare|get|set)\s+)*#?)now\s*\(\s*\)(?=\s*(?::(?!:)|\{))/gim,
  },
  { rule: 'sql-current-timestamp', re: /(?<![\w$])current_timestamp(?![\w$])/gi },
  { rule: 'sql-clock-timestamp', re: /(?<![\w$])clock_timestamp\s*\(/gi },
  { rule: 'sql-statement-timestamp', re: /(?<![\w$])statement_timestamp\s*\(/gi },
  { rule: 'sql-transaction-timestamp', re: /(?<![\w$])transaction_timestamp\s*\(/gi },
  { rule: 'sql-localtimestamp', re: /(?<![\w$])localtimestamp(?![\w$])/gi },
  { rule: 'sql-now-literal', re: /['"]now['"]\s*::/gi },
  {
    rule: 'kysely-fn-now',
    re: /(?<![\w$])fn\s*(?:<[^()]*>)?\s*\(\s*[`'"]"?(?:pg_catalog"?\s*\.\s*"?)?now"?[`'"]\s*[,)]/gi,
  },
];
const HOST_TIME_PATTERNS: readonly Pattern[] = [
  { rule: 'date-now', re: /(?<![\w$])Date\s*\??\.\s*now(?![\w$])/g },
  // Date() without `new` returns the current time as a string, whatever its arguments. The `new`
  // skip looks past a receiver chain: `new globalThis.Date(x)` passes, `globalThis.Date()` fails.
  { rule: 'date-call', re: /(?<![\w$])(?<!new\s+(?:[\w$]+\s*\??\.\s*)*)Date\s*\(/g },
  // Paren-less `new Date` also has no argument.
  { rule: 'new-date', re: /(?<![\w$])new\s+Date(?![\w$])(?!\s*\(\s*[^\s)])/g },
  { rule: 'performance-now', re: /(?<![\w$])performance\s*\??\.\s*now(?![\w$])/g },
  // startStopwatch is the monotonic source; hrtime() and hrtime.bigint() both bypass it.
  { rule: 'process-hrtime', re: /(?<![\w$])process\s*\??\.\s*hrtime(?![\w$])/g },
];
const DEFAULT_KEYWORD = /(?<![\w$])default(?![\w$])/gi;
const CLOCK_READ =
  /(?<![\w$])(?:now\s*\(|(?:clock|statement|transaction)_timestamp\s*\(|timeofday\s*\(|current_(?:timestamp|date|time)(?![\w$])|localtime(?:stamp)?(?![\w$]))|'(?:now|today|tomorrow|yesterday)'/i;
const CLOCK_HOME = 'src/clock/';

function patternsFor(rel: string): readonly Pattern[] {
  if (rel.startsWith(CLOCK_HOME)) return SQL_PATTERNS;
  return [...SQL_PATTERNS, ...HOST_TIME_PATTERNS];
}

function lineAt(source: string, index: number): number {
  return source.slice(0, index).split('\n').length;
}

// A DEFAULT expression ends at a top-level `,` or `;`, or at the `)` that closes the column list.
function defaultExpressionEnd(source: string, from: number): number {
  let depth = 0;
  for (let i = from; i < source.length; i++) {
    const ch = source[i];
    if (ch === "'") {
      // An escaped `''` closes and reopens the literal, so it needs no special case.
      i = source.indexOf("'", i + 1);
      if (i === -1) return source.length;
    } else if (ch === '(') {
      depth++;
    } else if (ch === ')') {
      depth--;
      if (depth < 0) return i;
    } else if (depth === 0 && (ch === ',' || ch === ';')) {
      return i;
    }
  }
  return source.length;
}

function timeDefaultOffsets(source: string): number[] {
  return [...source.matchAll(DEFAULT_KEYWORD)]
    .filter((m) => {
      const start = m.index + m[0].length;
      return CLOCK_READ.test(source.slice(start, defaultExpressionEnd(source, start)));
    })
    .map((m) => m.index);
}

function scanSource(file: string, source: string): Violation[] {
  const hits: { index: number; rule: Violation['rule'] }[] = [];
  if (file.endsWith('.sql')) {
    for (const index of timeDefaultOffsets(source)) {
      hits.push({ index, rule: 'migration-time-default' });
    }
  } else {
    for (const { rule, re } of patternsFor(file)) {
      // matchAll clones the regex, so the shared `g` patterns carry no lastIndex between files.
      for (const m of source.matchAll(re)) hits.push({ index: m.index, rule });
    }
  }
  return hits
    .toSorted((a, b) => a.index - b.index)
    .map(({ index, rule }) => ({ file, line: lineAt(source, index), rule }));
}

function listFiles(absRoot: string, dir: string, recursive: boolean, ext: string): string[] {
  const absDir = join(absRoot, dir);
  if (statSync(absDir, { throwIfNoEntry: false })?.isDirectory() !== true) return [];
  return readdirSync(absDir, { recursive, encoding: 'utf8' })
    .filter((entry) => entry.endsWith(ext))
    .map((entry) => join(absDir, entry))
    .filter((abs) => statSync(abs).isFile())
    .map((abs) => relative(absRoot, abs).split(sep).join('/'));
}

export function checkClock(root: string): Violation[] {
  if (root === '' || statSync(root, { throwIfNoEntry: false })?.isDirectory() !== true) {
    throw new Error(`check-clock: root is not a directory: ${root}`);
  }
  const absRoot = resolve(root);
  const files = [
    ...listFiles(absRoot, 'src', true, '.ts'),
    ...listFiles(absRoot, 'migrations', false, '.sql'),
  ].toSorted();
  return files.flatMap((f) => scanSource(f, readFileSync(join(absRoot, f), 'utf8')));
}

export function formatViolation(v: Violation): string {
  return `${v.file}:${String(v.line)}: bypasses the injected Clock (${v.rule})`;
}

const USAGE = [
  'Usage: node scripts/check-clock.ts [--root <dir>]',
  '',
  'Fails on Clock bypasses (ADR-0006 Time). Scans src/**/*.ts (test files included) and',
  'migrations/*.sql; tests/ and scripts/ are out of scope.',
  '  src/**: SQL now() (pg_catalog.now() too), current_timestamp, clock_timestamp(),',
  "    statement_timestamp(), transaction_timestamp(), localtimestamp, 'now':: and Kysely",
  "    fn('now') in any quote style, any case; outside src/clock/: Date.now, Date(),",
  '    new Date with no argument, performance.now and process.hrtime.',
  '  migrations/*.sql: a DEFAULT whose expression reads the database clock.',
  'The check is lexical: it matches these spellings anywhere, comments and strings included.',
  'Prints <file>:<line>: ... per violation and exits 1 if there is any.',
].join('\n');

if (import.meta.main) {
  const { values } = parseArgs({
    options: { root: { type: 'string' }, help: { type: 'boolean', short: 'h' } },
  });
  if (values.help === true) {
    console.log(USAGE);
  } else {
    const root =
      values.root === undefined
        ? fileURLToPath(new URL('..', import.meta.url))
        : resolve(values.root);
    const violations = checkClock(root);
    for (const v of violations) console.log(formatViolation(v));
    if (violations.length > 0) process.exitCode = 1;
  }
}

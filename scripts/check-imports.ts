// Import-direction guard (ADR-0004, ADR-0006 containment, ADR-0008 row 8), run by `pnpm check:imports`.
// Node built-ins only: TS 7 ships no JS API and a lexer package would be a new dependency.
import { readdirSync, readFileSync, statSync } from 'node:fs';
import { dirname, join, relative, resolve, sep } from 'node:path';
import { fileURLToPath } from 'node:url';
import { parseArgs } from 'node:util';

export type Violation = {
  file: string;
  module: string;
  target: string;
  rule:
    | 'matrix'
    | 'ingest-isolation'
    | 'api-closure'
    | 'kysely-containment'
    | 'unresolved'
    | 'unknown-module';
};

const KNOWN_MODULES: ReadonlySet<string> = new Set([
  'app',
  'ingest',
  'management',
  'automations',
  'routing',
  'engine',
  'waits',
  'jobs',
  'worker/maintenance',
  'platform/port',
  'platform/instagram',
  'platform/fake',
  'db',
  'shared',
  'clock',
]);

// app may import every known module; the rows below list the other modules' internal targets.
const ALLOWED: ReadonlyMap<string, ReadonlySet<string>> = new Map<string, ReadonlySet<string>>([
  ['ingest', new Set(['jobs', 'db'])],
  ['management', new Set(['automations', 'jobs', 'db'])],
  ['automations', new Set(['db'])],
  ['routing', new Set(['automations', 'engine', 'waits', 'jobs', 'db'])],
  ['engine', new Set(['automations', 'platform/port', 'waits', 'jobs', 'db'])],
  ['waits', new Set(['jobs', 'db'])],
  ['jobs', new Set(['db'])],
  ['worker/maintenance', new Set(['platform/port', 'jobs', 'db'])],
  ['platform/port', new Set<string>()],
  ['platform/instagram', new Set(['platform/port'])],
  ['platform/fake', new Set(['platform/port'])],
  ['db', new Set<string>()],
  ['shared', new Set<string>()],
  ['clock', new Set<string>()],
]);

const API_ENTRY = 'src/app/api.ts';
const API_FORBIDDEN_PREFIXES = ['src/routing/', 'src/engine/', 'src/platform/'];
const KYSELY_HOME_PREFIXES = ['src/db/', 'src/jobs/'];
const DB_TYPES = 'src/db/types.ts';

function isAllowed(from: string, to: string): boolean {
  if (from === to || from === 'app') return true;
  // Every module except clock may also import clock and shared (ADR-0008 row 8).
  if (from !== 'clock' && (to === 'clock' || to === 'shared')) return true;
  return ALLOWED.get(from)?.has(to) === true;
}

function moduleOf(rel: string): string | undefined {
  if (!rel.startsWith('src/')) return undefined;
  const segments = rel.slice('src/'.length).split('/');
  const [first, second] = segments;
  let key: string | undefined;
  if ((first === 'platform' || first === 'worker') && segments.length >= 3) {
    key = `${first}/${second ?? ''}`;
  } else if (segments.length >= 2) {
    key = first;
  }
  return key !== undefined && KNOWN_MODULES.has(key) ? key : undefined;
}

function isKyselyHome(rel: string): boolean {
  return KYSELY_HOME_PREFIXES.some((prefix) => rel.startsWith(prefix));
}

function isScannedSource(path: string): boolean {
  return path.endsWith('.ts') && !path.endsWith('.test.ts');
}

type Token = { kind: 'id' | 'str' | 'tpl' | 'punct'; value: string };
// `complete` is false when the source ended inside a template, `${` or block comment.
type LexResult = { tokens: Token[]; complete: boolean };

// After these keywords a `/` starts a regex, even though they lex as identifiers.
const REGEX_KEYWORDS: ReadonlySet<string> = new Set([
  'return',
  'typeof',
  'case',
  'do',
  'else',
  'in',
  'of',
  'new',
  'delete',
  'void',
  'throw',
  'instanceof',
  'yield',
  'await',
]);

const IDENT = /[A-Za-z_$][\w$]*/y;
const NUMBER = /[0-9][\w.]*/y;
const WHITESPACE = /\s/;

function isOperand(token: Token | undefined): boolean {
  if (token === undefined) return false;
  switch (token.kind) {
    case 'id':
      return !REGEX_KEYWORDS.has(token.value);
    case 'str':
    case 'tpl':
      return true;
    case 'punct':
      return token.value === ')' || token.value === ']' || token.value === '}';
  }
}

function isPunct(token: Token | undefined, value: string): boolean {
  return token?.kind === 'punct' && token.value === value;
}

function isId(token: Token | undefined, value: string): boolean {
  return token?.kind === 'id' && token.value === value;
}

function opensReExport(token: Token | undefined): boolean {
  return isPunct(token, '{') || isPunct(token, '*');
}

// Just enough lexing to keep comments, strings, templates and regexes from looking like imports.
class Lexer {
  readonly #src: string;
  readonly #tokens: Token[] = [];
  // Brace depth at each open `${`, so the matching `}` resumes the enclosing template.
  readonly #templateDepths: number[] = [];
  #pos = 0;
  #braceDepth = 0;
  #unterminated = false;

  constructor(src: string) {
    this.#src = src;
  }

  tokenize(): LexResult {
    const src = this.#src;
    while (this.#pos < src.length) {
      const ch = src.charAt(this.#pos);
      const next = src.charAt(this.#pos + 1);
      if (WHITESPACE.test(ch)) {
        this.#pos++;
      } else if (ch === '/' && next === '/') {
        const end = src.indexOf('\n', this.#pos);
        this.#pos = end === -1 ? src.length : end;
      } else if (ch === '/' && next === '*') {
        const end = src.indexOf('*/', this.#pos + 2);
        if (end === -1) this.#unterminated = true;
        this.#pos = end === -1 ? src.length : end + 2;
      } else if (ch === '/') {
        if (isOperand(this.#tokens.at(-1))) {
          this.#push('punct', '/');
          this.#pos++;
        } else {
          this.#skipRegex();
        }
      } else if (ch === "'" || ch === '"') {
        this.#readString(ch);
      } else if (ch === '`') {
        this.#pos++;
        this.#readTemplate();
      } else if (ch === '{') {
        this.#braceDepth++;
        this.#push('punct', '{');
        this.#pos++;
      } else if (ch === '}') {
        this.#pos++;
        if (this.#templateDepths.at(-1) === this.#braceDepth) {
          this.#templateDepths.pop();
          this.#readTemplate();
        } else {
          this.#braceDepth--;
          this.#push('punct', '}');
        }
      } else {
        const word = this.#match(IDENT) ?? this.#match(NUMBER);
        if (word === undefined) {
          this.#push('punct', ch);
          this.#pos++;
        } else {
          this.#push('id', word);
          this.#pos += word.length;
        }
      }
    }
    return {
      tokens: this.#tokens,
      complete: !this.#unterminated && this.#templateDepths.length === 0,
    };
  }

  #push(kind: Token['kind'], value: string): void {
    this.#tokens.push({ kind, value });
  }

  #match(re: RegExp): string | undefined {
    re.lastIndex = this.#pos;
    return re.exec(this.#src)?.[0];
  }

  // An unterminated string ends at the newline, as it would in a real parser's error recovery.
  #readString(quote: string): void {
    const src = this.#src;
    const start = this.#pos + 1;
    let i = start;
    while (i < src.length) {
      const ch = src.charAt(i);
      if (ch === '\\') {
        i += 2;
      } else if (ch === quote) {
        this.#push('str', src.slice(start, i));
        this.#pos = i + 1;
        return;
      } else if (ch === '\n') {
        break;
      } else {
        i++;
      }
    }
    const end = Math.min(i, src.length);
    this.#push('str', src.slice(start, end));
    this.#pos = end;
  }

  #readTemplate(): void {
    const src = this.#src;
    while (this.#pos < src.length) {
      const ch = src.charAt(this.#pos);
      if (ch === '\\') {
        this.#pos += 2;
      } else if (ch === '`') {
        this.#pos++;
        this.#push('tpl', '');
        return;
      } else if (ch === '$' && src.charAt(this.#pos + 1) === '{') {
        this.#pos += 2;
        this.#push('punct', '${');
        this.#templateDepths.push(this.#braceDepth);
        return;
      } else {
        this.#pos++;
      }
    }
    this.#unterminated = true;
  }

  // A regex literal cannot span lines, so a misdetected regex never swallows the next line.
  #skipRegex(): void {
    const src = this.#src;
    let inClass = false;
    this.#pos++;
    while (this.#pos < src.length) {
      const ch = src.charAt(this.#pos);
      if (ch === '\n') return;
      if (ch === '\\') {
        this.#pos += src.charAt(this.#pos + 1) === '\n' ? 1 : 2;
        continue;
      }
      this.#pos++;
      if (ch === '[') inClass = true;
      else if (ch === ']') inClass = false;
      else if (ch === '/' && !inClass) return;
    }
  }
}

// Walks `import ... from 'x'` / `export ... from 'x'`; ASI-terminated statements stop at the next import/export.
function scanFrom(tokens: readonly Token[], start: number): string | undefined {
  let depth = 0;
  for (let k = start; k < tokens.length; k++) {
    const token = tokens[k];
    if (isPunct(token, '{')) {
      depth++;
    } else if (isPunct(token, '}')) {
      depth--;
      if (depth < 0) return undefined;
    } else if (depth === 0) {
      if (isPunct(token, ';') || isId(token, 'import') || isId(token, 'export')) return undefined;
      const next = tokens[k + 1];
      if (isId(token, 'from') && next?.kind === 'str') return next.value;
    }
  }
  return undefined;
}

function scanSpecifiers(source: string): { specifiers: string[]; complete: boolean } {
  const { tokens, complete } = new Lexer(source).tokenize();
  const specifiers: string[] = [];
  for (let i = 0; i < tokens.length; i++) {
    const token = tokens[i];
    const next = tokens[i + 1];
    let found: string | undefined;
    if (isId(token, 'import')) {
      if (isPunct(tokens[i - 1], '.') || isPunct(next, '.') || isPunct(next, ':')) continue;
      if (isPunct(next, '(')) {
        const arg = tokens[i + 2];
        const after = tokens[i + 3];
        if (arg?.kind === 'str' && (isPunct(after, ')') || isPunct(after, ','))) found = arg.value;
      } else if (next?.kind === 'str') {
        found = next.value;
      } else {
        found = scanFrom(tokens, i + 1);
      }
    } else if (isId(token, 'export')) {
      if (opensReExport(next) || (isId(next, 'type') && opensReExport(tokens[i + 2]))) {
        found = scanFrom(tokens, i + 1);
      }
    }
    if (found !== undefined) specifiers.push(found);
  }
  return { specifiers, complete };
}

export function extractSpecifiers(source: string): string[] {
  return scanSpecifiers(source).specifiers;
}

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}

function readImportsMap(root: string): ReadonlyMap<string, string> {
  const pkgPath = join(root, 'package.json');
  if (statSync(pkgPath, { throwIfNoEntry: false })?.isFile() !== true) {
    throw new Error(`check-imports: package.json not found: ${pkgPath}`);
  }
  const text = readFileSync(pkgPath, 'utf8');
  let parsed: unknown;
  try {
    parsed = JSON.parse(text);
  } catch (cause) {
    if (cause instanceof SyntaxError) {
      throw new Error(`check-imports: invalid JSON in ${pkgPath}`, { cause });
    }
    throw cause;
  }
  const notObject = new Error(`check-imports: ${pkgPath}: "imports" must be an object`);
  if (!isRecord(parsed)) throw notObject;
  const imports = parsed['imports'];
  if (imports === undefined) return new Map();
  if (!isRecord(imports)) throw notObject;
  const map = new Map<string, string>();
  for (const [key, target] of Object.entries(imports)) {
    if (typeof target !== 'string') {
      throw new Error(`check-imports: ${pkgPath}: imports["${key}"] must be a string target`);
    }
    map.set(key, target);
  }
  return map;
}

// Node's PACKAGE_IMPORTS_EXPORTS_RESOLVE for string targets: exact key, else best single-`*` pattern.
function resolveAlias(spec: string, map: ReadonlyMap<string, string>): string | undefined {
  const exact = map.get(spec);
  if (exact !== undefined && !spec.includes('*')) return exact;
  let best: { base: string; key: string; target: string } | undefined;
  for (const [key, target] of map) {
    const star = key.indexOf('*');
    if (star === -1 || key.indexOf('*', star + 1) !== -1) continue;
    const base = key.slice(0, star);
    const trailer = key.slice(star + 1);
    const matches =
      spec.startsWith(base) && spec !== base && spec.endsWith(trailer) && spec.length >= key.length;
    if (!matches) continue;
    const better =
      best === undefined ||
      base.length > best.base.length ||
      (base.length === best.base.length && key.length > best.key.length);
    if (better) best = { base, key, target };
  }
  if (best === undefined) return undefined;
  const trailerLength = best.key.length - best.base.length - 1;
  const middle = spec.slice(best.base.length, spec.length - trailerLength);
  return best.target.replaceAll('*', middle);
}

type Edge = { spec: string; targetRel: string };

class ImportChecker {
  readonly #root: string;
  readonly #aliases: ReadonlyMap<string, string>;
  readonly #violations: Violation[] = [];
  readonly #edges = new Map<string, Edge[]>();

  constructor(root: string, aliases: ReadonlyMap<string, string>) {
    this.#root = root;
    this.#aliases = aliases;
  }

  run(files: readonly string[]): Violation[] {
    for (const file of files) this.#checkFile(file);
    if (files.includes(API_ENTRY)) this.#checkApiClosure();
    return this.#violations;
  }

  #toRel(abs: string): string {
    return relative(this.#root, abs).split(sep).join('/');
  }

  #report(file: string, target: string, rule: Violation['rule']): void {
    this.#violations.push({ file, module: moduleOf(file) ?? '<unknown>', target, rule });
  }

  #checkFile(file: string): void {
    const abs = join(this.#root, file);
    const { specifiers, complete } = scanSpecifiers(readFileSync(abs, 'utf8'));
    // tsc runs first in check:fast, so ending in this state means the lexer misread a `/`.
    if (!complete) {
      throw new Error(
        `check-imports: cannot scan ${file}: source ends inside a template literal or block comment`,
      );
    }
    const fromModule = moduleOf(file);
    if (fromModule === undefined) this.#report(file, '*', 'unknown-module');
    const edges: Edge[] = [];
    this.#edges.set(file, edges);
    for (const spec of new Set(specifiers)) {
      // The lexer keeps raw string text, so an escaped specifier (`'\x2e\x2e/...'`) cannot be
      // classified; fail closed rather than let it pass as a bare package.
      if (spec.includes('\\')) {
        this.#report(file, spec, 'unresolved');
        continue;
      }
      const isBare = !spec.startsWith('.') && !spec.startsWith('/') && !spec.startsWith('#');
      if (isBare) {
        if ((spec === 'kysely' || spec.startsWith('kysely/')) && !isKyselyHome(file)) {
          this.#report(file, spec, 'kysely-containment');
        }
        continue;
      }
      const resolved = this.#resolve(abs, spec);
      if (resolved === undefined) {
        this.#report(file, spec, 'unresolved');
        continue;
      }
      const targetRel = this.#toRel(resolved);
      // Targets outside src/ or rejected by isScannedSource are never expanded, so a hop through one
      // would bypass the matrix and closure.
      if (!targetRel.startsWith('src/') || !isScannedSource(targetRel)) {
        this.#report(file, spec, 'matrix');
        continue;
      }
      edges.push({ spec, targetRel });
      if (targetRel === DB_TYPES && !isKyselyHome(file)) {
        this.#report(file, spec, 'kysely-containment');
      }
      if (fromModule === undefined) continue;
      const toModule = moduleOf(targetRel);
      if (toModule === undefined) {
        this.#report(file, spec, 'unknown-module');
      } else if (!isAllowed(fromModule, toModule)) {
        const isolated =
          fromModule === 'ingest' && (toModule === 'routing' || toModule === 'engine');
        this.#report(file, spec, isolated ? 'ingest-isolation' : 'matrix');
      }
    }
  }

  #resolve(importerAbs: string, spec: string): string | undefined {
    let candidate: string;
    if (spec.startsWith('#')) {
      const target = resolveAlias(spec, this.#aliases);
      if (target === undefined) return undefined;
      candidate = resolve(this.#root, target);
    } else {
      candidate = resolve(dirname(importerAbs), spec);
    }
    return statSync(candidate, { throwIfNoEntry: false })?.isFile() === true
      ? candidate
      : undefined;
  }

  // Each forbidden file is reported once, by the edge that first reaches it in BFS order.
  #checkApiClosure(): void {
    const seen = new Set([API_ENTRY]);
    const queue = [API_ENTRY];
    for (let head = 0; head < queue.length; head++) {
      const current = queue[head];
      if (current === undefined) break;
      for (const { spec, targetRel } of this.#edges.get(current) ?? []) {
        if (seen.has(targetRel)) continue;
        seen.add(targetRel);
        queue.push(targetRel);
        if (API_FORBIDDEN_PREFIXES.some((prefix) => targetRel.startsWith(prefix))) {
          this.#report(current, spec, 'api-closure');
        }
      }
    }
  }
}

export function checkImports(root: string): Violation[] {
  if (root === '' || statSync(root, { throwIfNoEntry: false })?.isDirectory() !== true) {
    throw new Error(`check-imports: root is not a directory: ${root}`);
  }
  const absRoot = resolve(root);
  const srcDir = join(absRoot, 'src');
  if (statSync(srcDir, { throwIfNoEntry: false })?.isDirectory() !== true) return [];
  const aliases = readImportsMap(absRoot);
  const files = readdirSync(srcDir, { recursive: true, encoding: 'utf8' })
    .filter(isScannedSource)
    .map((entry) => join(srcDir, entry))
    .filter((abs) => statSync(abs).isFile())
    .map((abs) => relative(absRoot, abs).split(sep).join('/'))
    .toSorted();
  return new ImportChecker(absRoot, aliases).run(files);
}

export function formatViolation(v: Violation): string {
  return `${v.file}: ${v.module} may not import ${v.target} (${v.rule})`;
}

if (import.meta.main) {
  const { values } = parseArgs({ options: { root: { type: 'string' } } });
  const root =
    values.root === undefined
      ? fileURLToPath(new URL('..', import.meta.url))
      : resolve(values.root);
  const violations = checkImports(root);
  for (const v of violations) console.log(formatViolation(v));
  if (violations.length > 0) process.exitCode = 1;
}

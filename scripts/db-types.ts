// Generates src/db/types.ts with kysely-codegen against a migrated throwaway Postgres (ADR-0006).
// `--check` regenerates into a temp file and exits 1 with a diff when the committed file is stale.
import { execFile } from 'node:child_process';
import { mkdtemp, readFile, rm } from 'node:fs/promises';
import { createRequire } from 'node:module';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { fileURLToPath } from 'node:url';
import { parseArgs, promisify } from 'node:util';
import { PostgreSqlContainer } from '@testcontainers/postgresql';
import pg from 'pg';
import { createDb, destroyDb } from '#db/connection';
import { migrateToLatest } from '#db/migrator';
import { PG_IMAGE } from '../tests/support/pg-image.ts';

// The CLI runs in a child process; kysely-codegen has no exports map, so the deep path resolves.
const CODEGEN_BIN = createRequire(import.meta.url).resolve('kysely-codegen/dist/cli/bin.js');
const TYPES_FILE = fileURLToPath(new URL('../src/db/types.ts', import.meta.url));
// Migration history tables are not app rows, so they stay out of the DB interface (ADR-0006).
const EXCLUDE = '{kysely_migration,kysely_migration_lock}';

const execFileAsync = promisify(execFile);

export async function generateTypes(url: string, outFile: string): Promise<void> {
  // A failed run rejects with an error naming the command, exit code and stderr.
  await execFileAsync(process.execPath, [
    CODEGEN_BIN,
    '--dialect',
    'postgres',
    '--url',
    url,
    '--out-file',
    outFile,
    '--exclude-pattern',
    EXCLUDE,
    '--log-level',
    'error',
  ]);
}

export async function checkTypes(url: string, committedFile: string): Promise<string | null> {
  const dir = await mkdtemp(join(tmpdir(), 'db-types-'));
  try {
    const generatedFile = join(dir, 'types.ts');
    await generateTypes(url, generatedFile);
    const diff = diffTypes(
      await readFile(committedFile, 'utf8'),
      await readFile(generatedFile, 'utf8'),
    );
    if (diff === null) return null;
    return `${committedFile} is out of date with migrations/; run \`pnpm db:types\` and commit it.\n${diff}`;
  } finally {
    await rm(dir, { recursive: true, force: true });
  }
}

// Trailing whitespace at EOF is ignored, like kysely-codegen's own --verify comparison.
export function diffTypes(committed: string, generated: string): string | null {
  const a = committed.trimEnd();
  const b = generated.trimEnd();
  if (a === b) return null;
  const aLines = a.split('\n');
  const bLines = b.split('\n');

  // Multiset diff: a line counts as unchanged while the other side still has an unmatched copy.
  const available = new Map<string, number>();
  for (const line of bLines) available.set(line, (available.get(line) ?? 0) + 1);
  const removed: string[] = [];
  for (const line of aLines) {
    const n = available.get(line) ?? 0;
    if (n > 0) available.set(line, n - 1);
    else removed.push(`- ${line}`);
  }
  const unmatched = new Map<string, number>();
  for (const line of aLines) unmatched.set(line, (unmatched.get(line) ?? 0) + 1);
  const added: string[] = [];
  for (const line of bLines) {
    const n = unmatched.get(line) ?? 0;
    if (n > 0) unmatched.set(line, n - 1);
    else added.push(`+ ${line}`);
  }

  if (removed.length === 0 && added.length === 0) return '(same lines in a different order)';
  return [...removed, ...added].join('\n');
}

if (import.meta.main) {
  const { values } = parseArgs({ options: { check: { type: 'boolean' } } });
  const container = await new PostgreSqlContainer(PG_IMAGE).start();
  const url = container.getConnectionUri();
  const db = createDb(new pg.Pool({ connectionString: url }));
  try {
    await migrateToLatest(db);
    if (values.check === true) {
      const diff = await checkTypes(url, TYPES_FILE);
      if (diff === null) {
        console.log('src/db/types.ts is up to date');
      } else {
        console.error(diff);
        process.exitCode = 1;
      }
    } else {
      await generateTypes(url, TYPES_FILE);
      console.log('wrote src/db/types.ts');
    }
  } finally {
    try {
      await destroyDb(db);
    } finally {
      await container.stop();
    }
  }
}

import { sql, type RawBuilder, type Selectable } from 'kysely';
import { sqlOf, type Tx } from './connection.ts';
import { DISABLED_MODES, type DisabledMode } from './enums.ts';
import type { Automations, AutomationVersions, Json } from './types.ts';

export type AutomationRecord = {
  id: string;
  accountId: string;
  name: string;
  currentVersionId: string;
  priority: number;
  createdAt: Date;
  disabledMode: DisabledMode | null;
};

export type AutomationVersionRecord = {
  id: string;
  automationId: string;
  version: number;
  definition: unknown;
  createdAt: Date;
};

function isDisabledMode(value: string): value is DisabledMode {
  return (DISABLED_MODES as readonly string[]).includes(value);
}

function toAutomation(row: Selectable<Automations>): AutomationRecord {
  const mode = row.disabled_mode;
  if (mode !== null && !isDisabledMode(mode)) {
    throw new Error(`automations.disabled_mode has unknown value: ${mode} (automation ${row.id})`);
  }
  return {
    id: row.id,
    accountId: row.account_id,
    name: row.name,
    currentVersionId: row.current_version_id,
    priority: row.priority,
    createdAt: row.created_at,
    disabledMode: mode,
  };
}

function toVersion(row: Selectable<AutomationVersions>): AutomationVersionRecord {
  return {
    id: row.id,
    automationId: row.automation_id,
    version: row.version,
    definition: row.definition,
    createdAt: row.created_at,
  };
}

// pg would send a JS array as a Postgres array literal, so the definition goes over as JSON text.
function jsonb(definition: unknown): RawBuilder<Json> {
  return sql<Json>`CAST(${JSON.stringify(definition)} AS jsonb)`;
}

export async function createAutomation(
  tx: Tx,
  p: {
    id: string;
    accountId: string;
    name: string;
    priority?: number;
    versionId: string;
    definition: unknown;
    now: Date;
  },
): Promise<{ automation: AutomationRecord; version: AutomationVersionRecord }> {
  const db = sqlOf(tx);
  // current_version_id points at a row inserted next; the FK is deferred to commit.
  const automation = await db
    .insertInto('automations')
    .values({
      id: p.id,
      account_id: p.accountId,
      name: p.name,
      current_version_id: p.versionId,
      created_at: p.now,
      ...(p.priority === undefined ? {} : { priority: p.priority }),
    })
    .returningAll()
    .executeTakeFirstOrThrow();
  const version = await db
    .insertInto('automation_versions')
    .values({
      id: p.versionId,
      automation_id: p.id,
      version: 1,
      definition: jsonb(p.definition),
      created_at: p.now,
    })
    .returningAll()
    .executeTakeFirstOrThrow();
  return { automation: toAutomation(automation), version: toVersion(version) };
}

export async function publishVersion(
  tx: Tx,
  p: { automationId: string; accountId: string; versionId: string; definition: unknown; now: Date },
): Promise<AutomationVersionRecord | null> {
  const db = sqlOf(tx);
  // The row lock serializes publishers; under READ COMMITTED the max() below then sees the winner's version.
  const locked = await db
    .selectFrom('automations')
    .select('id')
    .where('id', '=', p.automationId)
    .where('account_id', '=', p.accountId)
    .forUpdate()
    .executeTakeFirst();
  if (locked === undefined) return null;

  const { max } = await db
    .selectFrom('automation_versions')
    .select((eb) => eb.fn.max('version').as('max'))
    .where('automation_id', '=', p.automationId)
    .executeTakeFirstOrThrow();
  const version = await db
    .insertInto('automation_versions')
    .values({
      id: p.versionId,
      automation_id: p.automationId,
      version: (max ?? 0) + 1,
      definition: jsonb(p.definition),
      created_at: p.now,
    })
    .returningAll()
    .executeTakeFirstOrThrow();
  await db
    .updateTable('automations')
    .set({ current_version_id: p.versionId })
    .where('id', '=', p.automationId)
    .execute();
  return toVersion(version);
}

export async function getAutomation(
  tx: Tx,
  accountId: string,
  id: string,
): Promise<AutomationRecord | null> {
  const row = await sqlOf(tx)
    .selectFrom('automations')
    .selectAll()
    .where('id', '=', id)
    .where('account_id', '=', accountId)
    .executeTakeFirst();
  return row === undefined ? null : toAutomation(row);
}

// Not account-scoped: this is the run-creation read, and routing has already resolved the account.
export async function lockAutomationForShare(tx: Tx, id: string): Promise<AutomationRecord | null> {
  const row = await sqlOf(tx)
    .selectFrom('automations')
    .selectAll()
    .where('id', '=', id)
    .forShare()
    .executeTakeFirst();
  return row === undefined ? null : toAutomation(row);
}

export async function listEnabledWithDefinitions(
  tx: Tx,
  accountId: string,
): Promise<Array<AutomationRecord & { definition: unknown }>> {
  const rows = await sqlOf(tx)
    .selectFrom('automations as a')
    .innerJoin('automation_versions as v', 'v.id', 'a.current_version_id')
    .selectAll('a')
    .select('v.definition')
    .where('a.account_id', '=', accountId)
    .where('a.disabled_mode', 'is', null)
    .orderBy('a.created_at')
    .orderBy('a.id')
    .execute();
  return rows.map((row) => ({ ...toAutomation(row), definition: row.definition }));
}

export async function listAutomations(
  tx: Tx,
  accountId: string,
  page: { limit: number; after?: { createdAt: Date; id: string } },
): Promise<AutomationRecord[]> {
  const { limit, after } = page;
  if (!Number.isSafeInteger(limit) || limit < 1) {
    throw new RangeError(`listAutomations: limit must be a positive integer: ${String(limit)}`);
  }
  if (after !== undefined && Number.isNaN(after.createdAt.getTime())) {
    throw new RangeError(
      `listAutomations: after.createdAt must be a valid Date: ${String(after.createdAt)}`,
    );
  }
  let query = sqlOf(tx).selectFrom('automations').selectAll().where('account_id', '=', accountId);
  if (after !== undefined) {
    query = query.where((eb) =>
      eb(eb.refTuple('created_at', 'id'), '<', eb.tuple(after.createdAt, after.id)),
    );
  }
  const rows = await query
    .orderBy('created_at', 'desc')
    .orderBy('id', 'desc')
    .limit(limit)
    .execute();
  return rows.map(toAutomation);
}

export async function updateAutomation(
  tx: Tx,
  accountId: string,
  id: string,
  patch: { name?: string; priority?: number },
): Promise<AutomationRecord | null> {
  const set = {
    ...(patch.name === undefined ? {} : { name: patch.name }),
    ...(patch.priority === undefined ? {} : { priority: patch.priority }),
  };
  // An UPDATE needs at least one SET column, so an empty patch is a plain read.
  if (Object.keys(set).length === 0) return getAutomation(tx, accountId, id);
  const row = await sqlOf(tx)
    .updateTable('automations')
    .set(set)
    .where('id', '=', id)
    .where('account_id', '=', accountId)
    .returningAll()
    .executeTakeFirst();
  return row === undefined ? null : toAutomation(row);
}

export async function disableAutomation(
  tx: Tx,
  accountId: string,
  id: string,
  mode: DisabledMode,
): Promise<{ automation: AutomationRecord; versionIdsWithLiveRuns: string[] } | null> {
  const db = sqlOf(tx);
  // The UPDATE takes the row lock first, so no run creation (FOR SHARE) can slip in before the version list.
  const row = await db
    .updateTable('automations')
    .set({ disabled_mode: mode })
    .where('id', '=', id)
    .where('account_id', '=', accountId)
    .returningAll()
    .executeTakeFirst();
  if (row === undefined) return null;

  const versions = await db
    .selectFrom('automation_versions as v')
    .select('v.id')
    .where('v.automation_id', '=', id)
    .where((eb) =>
      eb.exists(
        eb
          .selectFrom('runs as r')
          .select(sql.lit(1).as('one'))
          .whereRef('r.automation_version_id', '=', 'v.id')
          .where('r.status', '=', 'active'),
      ),
    )
    .orderBy('v.version')
    .execute();
  return { automation: toAutomation(row), versionIdsWithLiveRuns: versions.map((v) => v.id) };
}

export async function enableAutomation(
  tx: Tx,
  accountId: string,
  id: string,
): Promise<AutomationRecord | null> {
  const row = await sqlOf(tx)
    .updateTable('automations')
    .set({ disabled_mode: null })
    .where('id', '=', id)
    .where('account_id', '=', accountId)
    .returningAll()
    .executeTakeFirst();
  return row === undefined ? null : toAutomation(row);
}

export async function listEnabledAutomationIds(tx: Tx, accountId: string): Promise<string[]> {
  const rows = await sqlOf(tx)
    .selectFrom('automations')
    .select('id')
    .where('account_id', '=', accountId)
    .where('disabled_mode', 'is', null)
    .orderBy('created_at')
    .orderBy('id')
    .execute();
  return rows.map((r) => r.id);
}

export async function listVersions(
  tx: Tx,
  accountId: string,
  automationId: string,
): Promise<AutomationVersionRecord[]> {
  const rows = await sqlOf(tx)
    .selectFrom('automation_versions as v')
    .innerJoin('automations as a', 'a.id', 'v.automation_id')
    .selectAll('v')
    .where('a.id', '=', automationId)
    .where('a.account_id', '=', accountId)
    .orderBy('v.version')
    .execute();
  return rows.map(toVersion);
}

export async function getVersion(
  tx: Tx,
  accountId: string,
  automationId: string,
  version: number,
): Promise<AutomationVersionRecord | null> {
  const row = await sqlOf(tx)
    .selectFrom('automation_versions as v')
    .innerJoin('automations as a', 'a.id', 'v.automation_id')
    .selectAll('v')
    .where('a.id', '=', automationId)
    .where('a.account_id', '=', accountId)
    .where('v.version', '=', version)
    .executeTakeFirst();
  return row === undefined ? null : toVersion(row);
}

// Not account-scoped: the engine follows a run's pinned version id.
export async function getVersionById(
  tx: Tx,
  versionId: string,
): Promise<AutomationVersionRecord | null> {
  const row = await sqlOf(tx)
    .selectFrom('automation_versions')
    .selectAll()
    .where('id', '=', versionId)
    .executeTakeFirst();
  return row === undefined ? null : toVersion(row);
}

export async function readRawStepType(
  tx: Tx,
  versionId: string,
  cursor: number,
): Promise<string | null> {
  // A negative jsonb array index counts from the end, so it would read the wrong step.
  if (!Number.isSafeInteger(cursor) || cursor < 0) {
    throw new RangeError(
      `readRawStepType: cursor must be a non-negative integer: ${String(cursor)}`,
    );
  }
  // Without ::int the bind is typed text and `->` does a key lookup that always yields null.
  const { rows } = await sql<{ type: string | null }>`
    SELECT definition -> 'steps' -> ${cursor}::int ->> 'type' AS type
    FROM automation_versions
    WHERE id = ${versionId}
  `.execute(sqlOf(tx));
  return rows[0]?.type ?? null;
}

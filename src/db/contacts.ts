import { sql } from 'kysely';
import { sqlOf, type Tx } from './connection.ts';
import type { Platform } from './enums.ts';
import type { UserKey } from './locks.ts';

export type InsertAliasResult =
  { inserted: true; aliasId: string } | { inserted: false; aliasId: string; storedIgsid: string };

export async function upsertInboundContact(
  tx: Tx,
  p: { id: string; key: UserKey; lastInboundAt: Date },
): Promise<void> {
  if (Number.isNaN(p.lastInboundAt.getTime())) {
    throw new RangeError(
      `upsertInboundContact: lastInboundAt must be a valid Date: ${String(p.lastInboundAt)}`,
    );
  }
  // An out-of-order DM must never move the 24 h guard's reference back; greatest() ignores NULL.
  await sqlOf(tx)
    .insertInto('contacts')
    .values({
      id: p.id,
      platform: p.key.platform,
      account_id: p.key.accountId,
      igsid: p.key.igsid,
      last_inbound_at: p.lastInboundAt,
    })
    .onConflict((oc) =>
      oc.columns(['platform', 'account_id', 'igsid']).doUpdateSet({
        last_inbound_at: sql<Date>`greatest(contacts.last_inbound_at, excluded.last_inbound_at)`,
      }),
    )
    .execute();
}

export async function getLastInboundAt(tx: Tx, key: UserKey): Promise<Date | null> {
  const row = await sqlOf(tx)
    .selectFrom('contacts')
    .select('last_inbound_at')
    .where('platform', '=', key.platform)
    .where('account_id', '=', key.accountId)
    .where('igsid', '=', key.igsid)
    .executeTakeFirst();
  return row?.last_inbound_at ?? null;
}

export async function resolveAlias(
  tx: Tx,
  p: { platform: Platform; accountId: string; commentAuthorId: string },
): Promise<string | null> {
  const row = await sqlOf(tx)
    .selectFrom('contact_aliases')
    .select('igsid')
    .where('platform', '=', p.platform)
    .where('account_id', '=', p.accountId)
    .where('comment_author_id', '=', p.commentAuthorId)
    .executeTakeFirst();
  return row?.igsid ?? null;
}

export async function insertAlias(
  tx: Tx,
  p: { id: string; platform: Platform; accountId: string; commentAuthorId: string; igsid: string },
): Promise<InsertAliasResult> {
  const db = sqlOf(tx);
  // DO NOTHING keeps the caller's transaction alive; under READ COMMITTED a concurrent
  // conflicting insert waits for the winner, so the SELECT below sees its committed row.
  const row = await db
    .insertInto('contact_aliases')
    .values({
      id: p.id,
      platform: p.platform,
      account_id: p.accountId,
      comment_author_id: p.commentAuthorId,
      igsid: p.igsid,
    })
    .onConflict((oc) => oc.columns(['platform', 'account_id', 'comment_author_id']).doNothing())
    .returning('id')
    .executeTakeFirst();
  if (row !== undefined) return { inserted: true, aliasId: row.id };

  const stored = await db
    .selectFrom('contact_aliases')
    .select(['id', 'igsid'])
    .where('platform', '=', p.platform)
    .where('account_id', '=', p.accountId)
    .where('comment_author_id', '=', p.commentAuthorId)
    .executeTakeFirstOrThrow();
  return { inserted: false, aliasId: stored.id, storedIgsid: stored.igsid };
}

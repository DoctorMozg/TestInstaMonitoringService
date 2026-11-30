import { sql, type Selectable } from 'kysely';
import { sqlOf, type Tx } from './connection.ts';
import { EVENT_KINDS, ROUTING_OUTCOMES, type EventKind, type RoutingOutcome } from './enums.ts';
import type { InboxEvents } from './types.ts';

export type InboxEventRecord = {
  id: string;
  platform: string;
  accountId: string | null;
  eventKind: EventKind;
  externalId: string;
  eventAt: Date;
  receivedAt: Date;
  senderId: string | null;
  payload: unknown;
  routingOutcome: RoutingOutcome | null;
  routedAt: Date | null;
  redactedAt: Date | null;
  decodeError: string | null;
};

// A literal, not a bind parameter: only a literal lets a generic plan use the partial reroute index.
const UNMATCHED = sql.lit('unmatched');

function isRoutingOutcome(value: string): value is RoutingOutcome {
  return (ROUTING_OUTCOMES as readonly string[]).includes(value);
}

function isEventKind(value: string): value is EventKind {
  return (EVENT_KINDS as readonly string[]).includes(value);
}

function assertDate(fn: string, field: string, d: Date): void {
  if (!(d instanceof Date) || Number.isNaN(d.getTime())) {
    throw new RangeError(`${fn}: ${field} must be a valid Date: ${String(d)}`);
  }
}

function toInboxEvent(row: Selectable<InboxEvents>): InboxEventRecord {
  const outcome = row.routing_outcome;
  if (outcome !== null && !isRoutingOutcome(outcome)) {
    throw new TypeError(
      `inbox_events.routing_outcome has unknown value: ${outcome} (event ${row.id})`,
    );
  }
  const kind = row.event_kind;
  if (!isEventKind(kind)) {
    throw new TypeError(`inbox_events.event_kind has unknown value: ${kind} (event ${row.id})`);
  }
  return {
    id: row.id,
    platform: row.platform,
    accountId: row.account_id,
    eventKind: kind,
    externalId: row.external_id,
    eventAt: row.event_at,
    receivedAt: row.received_at,
    senderId: row.sender_id,
    payload: row.payload,
    routingOutcome: outcome,
    routedAt: row.routed_at,
    redactedAt: row.redacted_at,
    decodeError: row.decode_error,
  };
}

export async function getInboxEvent(tx: Tx, id: string): Promise<InboxEventRecord | null> {
  const row = await sqlOf(tx)
    .selectFrom('inbox_events')
    .selectAll()
    .where('id', '=', id)
    .executeTakeFirst();
  return row === undefined ? null : toInboxEvent(row);
}

// routed_at, not routing_outcome, marks the event as routed, so a null outcome still sets it.
export async function markRouted(
  tx: Tx,
  p: { id: string; outcome: RoutingOutcome | null; now: Date },
): Promise<void> {
  if (p.outcome !== null && !isRoutingOutcome(p.outcome)) {
    throw new RangeError(`markRouted: unknown routing outcome: ${String(p.outcome)}`);
  }
  assertDate('markRouted', 'now', p.now);
  const result = await sqlOf(tx)
    .updateTable('inbox_events')
    .set({ routing_outcome: p.outcome, routed_at: p.now })
    .where('id', '=', p.id)
    .executeTakeFirst();
  // The router reads the event before routing it, so a missing row is a caller bug.
  if (result.numUpdatedRows === 0n) throw new Error(`markRouted: no inbox event with id ${p.id}`);
}

export async function listUnmatchedFromSender(
  tx: Tx,
  p: { platform: string; accountId: string; senderId: string; eventAtFrom: Date },
): Promise<InboxEventRecord[]> {
  assertDate('listUnmatchedFromSender', 'eventAtFrom', p.eventAtFrom);
  const rows = await sqlOf(tx)
    .selectFrom('inbox_events')
    .selectAll()
    .where('platform', '=', p.platform)
    .where('account_id', '=', p.accountId)
    .where('sender_id', '=', p.senderId)
    .where('event_at', '>=', p.eventAtFrom)
    .where('routing_outcome', '=', UNMATCHED)
    .orderBy('event_at')
    .orderBy('id')
    .execute();
  return rows.map(toInboxEvent);
}

export async function listInboxEvents(
  tx: Tx,
  p: {
    accountId: string;
    outcome?: RoutingOutcome;
    limit: number;
    after?: { receivedAt: Date; id: string };
  },
): Promise<InboxEventRecord[]> {
  const { outcome, limit, after } = p;
  if (!Number.isSafeInteger(limit) || limit < 1) {
    throw new RangeError(`listInboxEvents: limit must be a positive integer: ${String(limit)}`);
  }
  if (outcome !== undefined && !isRoutingOutcome(outcome)) {
    throw new RangeError(`listInboxEvents: unknown routing outcome: ${String(outcome)}`);
  }
  if (after !== undefined) assertDate('listInboxEvents', 'after.receivedAt', after.receivedAt);
  let query = sqlOf(tx)
    .selectFrom('inbox_events')
    .selectAll()
    .where('account_id', '=', p.accountId);
  if (outcome !== undefined) query = query.where('routing_outcome', '=', outcome);
  if (after !== undefined) {
    query = query.where((eb) =>
      eb(eb.refTuple('received_at', 'id'), '<', eb.tuple(after.receivedAt, after.id)),
    );
  }
  const rows = await query
    .orderBy('received_at', 'desc')
    .orderBy('id', 'desc')
    .limit(limit)
    .execute();
  return rows.map(toInboxEvent);
}

export async function listDecodeFallbackRows(
  tx: Tx,
  p: { receivedFrom?: Date; ids?: string[] },
): Promise<InboxEventRecord[]> {
  const { receivedFrom, ids } = p;
  if (receivedFrom !== undefined) {
    assertDate('listDecodeFallbackRows', 'receivedFrom', receivedFrom);
  }
  // Kysely renders an empty list as `in ()`, which Postgres rejects.
  if (ids?.length === 0) return [];
  let query = sqlOf(tx)
    .selectFrom('inbox_events')
    .selectAll()
    .where('decode_error', 'is not', null);
  if (receivedFrom !== undefined) query = query.where('received_at', '>=', receivedFrom);
  if (ids !== undefined) query = query.where('id', 'in', ids);
  const rows = await query.orderBy('received_at').orderBy('id').execute();
  return rows.map(toInboxEvent);
}

import { sql } from 'kysely';
import { sqlOf, type Tx } from '#db/connection';
import { EVENT_KINDS, PLATFORMS, type EventKind, type Platform } from '#db/enums';
import { KIND_SPECS } from './kinds.ts';

export type IngestEvent = {
  id: string;
  jobId: string;
  platform: Platform;
  accountId: string | null;
  eventKind: EventKind;
  externalId: string;
  eventAt: Date;
  receivedAt: Date;
  senderId: string | null;
  // The caller strips \u0000 first: Postgres jsonb rejects it.
  payload: unknown;
  decodeError: string | null;
};

type IngestRow = {
  id: string;
  platform: Platform;
  account_id: string | null;
  event_kind: EventKind;
  external_id: string;
  event_at: Date;
  received_at: Date;
  sender_id: string | null;
  payload: unknown;
  decode_error: string | null;
  job_id: string;
  job_envelope: { accountId?: string };
  ord: number;
};

const UUID = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;

// JSON.stringify turns an Invalid Date into null, which would only surface as a vague NOT NULL error.
function assertValidDate(field: string, id: string, label: string, value: unknown): void {
  if (!(value instanceof Date) || Number.isNaN(value.getTime())) {
    throw new RangeError(
      `ingest: invalid ${field} for event ${id} at ${label}: expected a valid Date`,
    );
  }
}

function assertUuid(field: string, value: string, label: string): void {
  if (!UUID.test(value)) {
    throw new RangeError(`ingest: invalid ${field} "${value}" at ${label}: expected a UUID`);
  }
}

// Postgres reads uuid text case-insensitively, so ids differing only in case collide.
function assertUnique(field: string, value: string, label: string, seen: Set<string>): void {
  const key = value.toLowerCase();
  if (seen.has(key)) throw new RangeError(`ingest: duplicate ${field} "${value}" at ${label}`);
  seen.add(key);
}

function toRow(
  e: IngestEvent,
  ord: number,
  seenIds: Set<string>,
  seenJobIds: Set<string>,
): IngestRow {
  const label = `events[${String(ord)}]`;
  assertUuid('id', e.id, label);
  assertUuid('jobId', e.jobId, label);
  assertUnique('id', e.id, label, seenIds);
  assertUnique('jobId', e.jobId, label, seenJobIds);
  const id = e.id;
  if (!(PLATFORMS as readonly string[]).includes(e.platform)) {
    throw new RangeError(
      `ingest: unknown platform "${String(e.platform)}" for event ${id} at ${label}`,
    );
  }
  if (!(EVENT_KINDS as readonly string[]).includes(e.eventKind)) {
    throw new RangeError(
      `ingest: unknown eventKind "${String(e.eventKind)}" for event ${id} at ${label}`,
    );
  }
  assertValidDate('eventAt', id, label, e.eventAt);
  assertValidDate('receivedAt', id, label, e.receivedAt);
  if (e.payload === undefined || e.payload === null) {
    throw new TypeError(
      `ingest: payload of event ${id} at ${label} is ${String(e.payload)}: expected a JSON value`,
    );
  }
  return {
    id,
    platform: e.platform,
    account_id: e.accountId,
    event_kind: e.eventKind,
    external_id: e.externalId,
    event_at: e.eventAt,
    received_at: e.receivedAt,
    sender_id: e.senderId,
    payload: e.payload,
    decode_error: e.decodeError,
    job_id: e.jobId,
    job_envelope: e.accountId === null ? {} : { accountId: e.accountId },
    ord,
  };
}

export async function ingest(
  tx: Tx,
  events: readonly IngestEvent[],
): Promise<{ inserted: number }> {
  if (events.length === 0) return { inserted: 0 };
  const seenIds = new Set<string>();
  const seenJobIds = new Set<string>();
  const rows = events.map((e, i) => toRow(e, i, seenIds, seenJobIds));
  const spec = KIND_SPECS.process_inbox;
  // dedupe_key and inboxEventId come from the stored uuid (ins.id) so they match inbox_events.id
  // exactly, whatever letter case the caller used.
  const { rows: out } = await sql<{ id: string }>`
    WITH src AS (
      SELECT * FROM jsonb_to_recordset(CAST(${JSON.stringify(rows)} AS jsonb)) AS t(
        id uuid, platform text, account_id text, event_kind text, external_id text,
        event_at timestamptz, received_at timestamptz, sender_id text, payload jsonb,
        decode_error text, job_id uuid, job_envelope jsonb, ord int
      )
    ),
    ins AS (
      INSERT INTO inbox_events
        (id, platform, account_id, event_kind, external_id, event_at, received_at, sender_id, payload, decode_error)
      SELECT id, platform, account_id, event_kind, external_id, event_at, received_at, sender_id, payload, decode_error
      FROM src
      -- Design premise U35: overlapping concurrent batches lock keys in one order; ord makes the first in-batch duplicate win.
      ORDER BY platform, external_id, ord
      ON CONFLICT (platform, external_id) DO NOTHING
      RETURNING id
    )
    INSERT INTO jobs
      (id, kind, payload, payload_v, account_id, priority, run_at, max_attempts, status, dedupe_key, created_at)
    SELECT src.job_id, 'process_inbox',
           jsonb_build_object('envelope', src.job_envelope, 'body', jsonb_build_object('inboxEventId', ins.id)),
           CAST(${spec.currentPayloadV} AS int), src.account_id, CAST(${spec.priority} AS int), src.received_at,
           CAST(${spec.maxAttempts} AS int), 'queued', 'inbox:' || CAST(ins.id AS text), src.received_at
    FROM ins JOIN src ON src.id = ins.id
    RETURNING id
  `.execute(sqlOf(tx));
  return { inserted: out.length };
}

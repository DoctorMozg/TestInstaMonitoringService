import type { Tx } from '#db/connection';
import type { PostCommit } from '#shared/post-commit';
import type { JobKind } from './kinds.ts';

// ADR-0001: stored as jobs.payload = { envelope, body }. payload_v versions body only; the envelope
// never changes shape, so onDead can still read it when the body is unreadable.

export type JobEnvelope = { runId?: string; waitId?: string; accountId?: string };

export type NewJob = {
  kind: JobKind;
  body: unknown;
  payloadV?: number;
  dedupeKey: string;
  accountId: string | null;
  runAt: Date;
  now: Date /* created_at */;
  envelope: JobEnvelope;
};

export type ClaimedJob = {
  id: string;
  kind: string;
  body: unknown;
  payloadV: number;
  envelope: JobEnvelope;
  accountId: string | null;
  attempts: number;
  maxAttempts: number;
  leaseToken: string;
  leaseUntil: Date;
  dedupeKey: string | null;
  firstReleasedAt: Date | null;
  runAt: Date;
  createdAt: Date;
};

export type JobLease = { id: string; leaseToken: string };

export type EnqueueResult = { status: 'enqueued'; id: string } | { status: 'already_enqueued' };

export type FencedResult = 'ok' | 'lease_lost';

export type DeadJobInfo = {
  id: string;
  kind: string;
  dedupeKey: string | null;
  envelope: JobEnvelope;
  accountId: string | null;
  lastError: string;
};

export type OnDeadHook = (tx: Tx, job: DeadJobInfo, now: Date, post: PostCommit) => Promise<void>;

export type DeadJobView = {
  id: string;
  kind: string;
  dedupeKey: string | null;
  accountId: string | null;
  attempts: number;
  lastError: string | null;
  createdAt: Date;
  finishedAt: Date | null;
};

export type QueueHealth = {
  oldestQueuedSecondsByPriority: Record<0 | 1 | 2 | 3, number>;
  pausedBacklog: number;
  oldestRunningSeconds: number;
  queuedPromptsByAccount: Array<{ accountId: string; count: number }>;
};

export type SubscriptionHealthEntry = { accountId: string; lastOkAt: Date | null };

import { Counter, Gauge, Histogram, Registry } from 'prom-client';

// collectDefaultMetrics is deliberately not called, so /metrics carries only the mapped names (ADR-0008 row 9).
export const registry = new Registry();

export const metrics = {
  webhookAcksTotal: new Counter({
    name: 'webhook_acks_total',
    help: 'Webhook requests answered, by HTTP status.',
    labelNames: ['status'] as const,
    registers: [registry],
  }),
  webhookAckSeconds: new Histogram({
    name: 'webhook_ack_seconds',
    help: 'Time from webhook receipt to acknowledgement, in seconds.',
    // p99 > 2 s alerts, so 2 is an edge; the top edge clears the roughly 3 s ack bound.
    buckets: [0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2, 3, 5],
    registers: [registry],
  }),
  dbUp: new Gauge({
    name: 'db_up',
    help: '1 when the sampler SELECT 1 succeeded, else 0.',
    registers: [registry],
  }),
  dbPingSeconds: new Gauge({
    name: 'db_ping_seconds',
    help: 'Duration of the sampler SELECT 1, in seconds.',
    registers: [registry],
  }),
  pgPoolWaiting: new Gauge({
    name: 'pg_pool_waiting',
    help: 'Clients waiting for a pg pool connection.',
    labelNames: ['pool'] as const,
    registers: [registry],
  }),
  accountStateChangesTotal: new Counter({
    name: 'account_state_changes_total',
    help: 'Account send_state transitions, by target state.',
    labelNames: ['to'] as const,
    registers: [registry],
  }),
  sendUnknownDeliveredTotal: new Counter({
    name: 'send_unknown_delivered_total',
    help: 'Sends with an unknown outcome treated as delivered.',
    labelNames: ['channel'] as const,
    registers: [registry],
  }),
  sendNoAccountTotal: new Counter({
    name: 'send_no_account_total',
    help: 'Sends attempted with no accounts row.',
    registers: [registry],
  }),
  prBacklogDrainSeconds: new Gauge({
    name: 'pr_backlog_drain_seconds',
    help: 'Estimated time to drain queued private replies, in seconds.',
    labelNames: ['account_id'] as const,
    registers: [registry],
  }),
  jobsDeadTotal: new Counter({
    name: 'jobs_dead_total',
    help: 'Jobs moved to dead, by kind and reason.',
    labelNames: ['kind', 'reason'] as const,
    registers: [registry],
  }),
  subscriptionLastOkTimestampSeconds: new Gauge({
    name: 'subscription_last_ok_timestamp_seconds',
    help: 'Unix time of the last successful subscription_check per active account.',
    labelNames: ['account_id'] as const,
    registers: [registry],
  }),
  appSendsPaused: new Gauge({
    name: 'app_sends_paused',
    help: '1 while the app-wide send pause is in effect.',
    registers: [registry],
  }),
  inboxDecodeErrorsTotal: new Counter({
    name: 'inbox_decode_errors_total',
    help: 'Webhook items that failed to decode.',
    registers: [registry],
  }),
  inboxNulStrippedTotal: new Counter({
    name: 'inbox_nul_stripped_total',
    help: 'Inbound items with NUL characters stripped at ingest.',
    registers: [registry],
  }),
  samplerLastRunTimestampSeconds: new Gauge({
    name: 'sampler_last_run_timestamp_seconds',
    help: 'Unix time of the last sampler pass on this worker.',
    registers: [registry],
  }),
  jobsOldestQueuedSeconds: new Gauge({
    name: 'jobs_oldest_queued_seconds',
    help: 'Age of the oldest queued job by priority, 0 when none.',
    labelNames: ['priority'] as const,
    registers: [registry],
  }),
  jobsPausedBacklog: new Gauge({
    name: 'jobs_paused_backlog',
    help: 'Queued jobs held back by a send pause.',
    registers: [registry],
  }),
  jobsOldestRunningSeconds: new Gauge({
    name: 'jobs_oldest_running_seconds',
    help: 'Age of the oldest running job, 0 when none.',
    registers: [registry],
  }),
  jobsClaimSeconds: new Histogram({
    name: 'jobs_claim_seconds',
    help: 'Duration of a job claim query, in seconds.',
    // p95 > 100 ms alerts, so 0.1 must be a bucket edge.
    buckets: [0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1],
    registers: [registry],
  }),
  waitsPromptUnsent1h: new Gauge({
    name: 'waits_prompt_unsent_1h',
    help: 'Waits whose prompt is still unsent after 1 h.',
    registers: [registry],
  }),
  waitUnboundTotal: new Counter({
    name: 'wait_unbound_total',
    help: 'Waits unbound, by cause.',
    labelNames: ['cause'] as const,
    registers: [registry],
  }),
  definitionReparseFailuresTotal: new Counter({
    name: 'definition_reparse_failures_total',
    help: 'Stored automation definitions that failed strict re-parse.',
    registers: [registry],
  }),
};

export const WAIT_UNBOUND_CAUSES = ['rebind_conflict', 'already_done'] as const;
export const WEBHOOK_ACK_STATUSES = ['200', '400', '401', '403', '413', '500', '503'] as const;

export function initMetricLabels(lists: {
  sendStates: readonly string[];
  channels: readonly string[];
  jobKinds: readonly string[];
  deadReasons: readonly string[];
}): void {
  const checked = [
    ['sendStates', lists.sendStates],
    ['channels', lists.channels],
    ['jobKinds', lists.jobKinds],
    ['deadReasons', lists.deadReasons],
  ] as const;
  for (const [key, values] of checked) {
    const i = values.indexOf('');
    if (i !== -1) {
      throw new RangeError(
        `initMetricLabels: ${key} has an empty label value at index ${String(i)}`,
      );
    }
  }

  // Incrementing by 0 creates the series without moving an existing count, so init is
  // idempotent and increase() sees the first real increment.
  for (const to of lists.sendStates) metrics.accountStateChangesTotal.inc({ to }, 0);
  for (const channel of lists.channels) metrics.sendUnknownDeliveredTotal.inc({ channel }, 0);
  for (const kind of lists.jobKinds) {
    for (const reason of lists.deadReasons) metrics.jobsDeadTotal.inc({ kind, reason }, 0);
  }
  for (const cause of WAIT_UNBOUND_CAUSES) metrics.waitUnboundTotal.inc({ cause }, 0);
  for (const status of WEBHOOK_ACK_STATUSES) metrics.webhookAcksTotal.inc({ status }, 0);
}

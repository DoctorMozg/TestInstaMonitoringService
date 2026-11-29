import { afterEach, describe, expect, it } from 'vitest';
import {
  initMetricLabels,
  metrics,
  registry,
  WAIT_UNBOUND_CAUSES,
  WEBHOOK_ACK_STATUSES,
} from './metrics.ts';

const ADR_0008_ROW_9 = 'ADR-0008 row 9: "`/metrics` lists the mapped names"';
const ADR_0008_ROW_9_ZERO =
  'ADR-0008 row 9: "Every alerted counter with finite labels is created at 0 for each label combination at startup"';
const ADR_0008_ROW_16 =
  'ADR-0008 row 16: "`inbox_decode_errors_total` has no labels, so prom-client exports it as 0 from start"';

const SAMPLE = {
  sendStates: ['active', 'paused_abuse', 'reauth_required', 'offboarded'],
  channels: ['public_reply', 'private_reply', 'dm'],
  jobKinds: [
    'process_inbox',
    'wait_timeout',
    'reroute_unmatched',
    'cancel_runs',
    'retention_sweep',
    'subscription_check',
    'execute_step',
    'send_prompt',
    'send_retry_prompt',
  ],
  deadReasons: ['unknown_payload_v', 'max_attempts'],
} as const;

// One table covers all 22 metrics, so the property, name and TYPE checks cannot drift apart.
const MAPPED: readonly (readonly [
  property: keyof typeof metrics,
  name: string,
  type: 'counter' | 'gauge' | 'histogram',
])[] = [
  ['webhookAcksTotal', 'webhook_acks_total', 'counter'],
  ['webhookAckSeconds', 'webhook_ack_seconds', 'histogram'],
  ['dbUp', 'db_up', 'gauge'],
  ['dbPingSeconds', 'db_ping_seconds', 'gauge'],
  ['pgPoolWaiting', 'pg_pool_waiting', 'gauge'],
  ['accountStateChangesTotal', 'account_state_changes_total', 'counter'],
  ['sendUnknownDeliveredTotal', 'send_unknown_delivered_total', 'counter'],
  ['sendNoAccountTotal', 'send_no_account_total', 'counter'],
  ['prBacklogDrainSeconds', 'pr_backlog_drain_seconds', 'gauge'],
  ['jobsDeadTotal', 'jobs_dead_total', 'counter'],
  ['subscriptionLastOkTimestampSeconds', 'subscription_last_ok_timestamp_seconds', 'gauge'],
  ['appSendsPaused', 'app_sends_paused', 'gauge'],
  ['inboxDecodeErrorsTotal', 'inbox_decode_errors_total', 'counter'],
  ['inboxNulStrippedTotal', 'inbox_nul_stripped_total', 'counter'],
  ['samplerLastRunTimestampSeconds', 'sampler_last_run_timestamp_seconds', 'gauge'],
  ['jobsOldestQueuedSeconds', 'jobs_oldest_queued_seconds', 'gauge'],
  ['jobsPausedBacklog', 'jobs_paused_backlog', 'gauge'],
  ['jobsOldestRunningSeconds', 'jobs_oldest_running_seconds', 'gauge'],
  ['jobsClaimSeconds', 'jobs_claim_seconds', 'histogram'],
  ['waitsPromptUnsent1h', 'waits_prompt_unsent_1h', 'gauge'],
  ['waitUnboundTotal', 'wait_unbound_total', 'counter'],
  ['definitionReparseFailuresTotal', 'definition_reparse_failures_total', 'counter'],
];

// Whole lines, so `db_up 1` cannot match `db_up 10` and `le="1"` cannot match `le="1.5"`.
const scrape = async (): Promise<string[]> => (await registry.metrics()).split('\n');

const series = (lines: readonly string[], name: string): string[] =>
  lines.filter((l) => l.startsWith(`${name}{`));

afterEach(() => {
  registry.resetMetrics();
});

describe(`${ADR_0008_ROW_9}: registry`, () => {
  it('lists every mapped name with its type', async () => {
    const lines = await scrape();
    for (const [, name, type] of MAPPED) expect(lines).toContain(`# TYPE ${name} ${type}`);
  });

  it('lists nothing beyond the mapped names', async () => {
    const lines = await scrape();
    expect(lines.filter((l) => l.startsWith('# TYPE ')).length).toBe(MAPPED.length);
  });

  it('has exactly the mapped properties', () => {
    expect(Object.keys(metrics).toSorted()).toEqual(MAPPED.map(([p]) => p).toSorted());
  });

  it('each property is registered under its mapped name', async () => {
    const names = await Promise.all(MAPPED.map(async ([p]) => (await metrics[p].get()).name));
    expect(names).toEqual(MAPPED.map(([, n]) => n));
  });

  it('exposes each mapped metric on the metrics object', async () => {
    metrics.webhookAcksTotal.inc({ status: '200' });
    metrics.jobsDeadTotal.inc({ kind: 'execute_step', reason: 'max_attempts' });
    metrics.dbUp.set(1);
    metrics.jobsClaimSeconds.observe(0.05);
    const lines = await scrape();
    expect(lines).toContain('webhook_acks_total{status="200"} 1');
    expect(lines).toContain('jobs_dead_total{kind="execute_step",reason="max_attempts"} 1');
    expect(lines).toContain('db_up 1');
    expect(lines).toContain('jobs_claim_seconds_count 1');
  });

  it('labeled gauges export their label names', async () => {
    metrics.pgPoolWaiting.set({ pool: 'main' }, 3);
    metrics.prBacklogDrainSeconds.set({ account_id: 'acc-1' }, 12);
    metrics.subscriptionLastOkTimestampSeconds.set({ account_id: 'acc-1' }, 1700000000);
    metrics.jobsOldestQueuedSeconds.set({ priority: 'high' }, 4);
    const lines = await scrape();
    expect(lines).toContain('pg_pool_waiting{pool="main"} 3');
    expect(lines).toContain('pr_backlog_drain_seconds{account_id="acc-1"} 12');
    expect(lines).toContain(
      'subscription_last_ok_timestamp_seconds{account_id="acc-1"} 1700000000',
    );
    expect(lines).toContain('jobs_oldest_queued_seconds{priority="high"} 4');
  });

  it('histogram buckets cover the alert thresholds', async () => {
    // Observe first: after resetMetrics a histogram exports no bucket lines at all.
    metrics.webhookAckSeconds.observe(1.5);
    metrics.jobsClaimSeconds.observe(0.075);
    const lines = await scrape();
    // Each pair shows the threshold is an edge: counted there, not at the edge below.
    expect(lines).toContain('webhook_ack_seconds_bucket{le="1"} 0');
    expect(lines).toContain('webhook_ack_seconds_bucket{le="2"} 1');
    expect(lines).toContain('webhook_ack_seconds_bucket{le="5"} 1');
    expect(lines).toContain('jobs_claim_seconds_bucket{le="0.05"} 0');
    expect(lines).toContain('jobs_claim_seconds_bucket{le="0.1"} 1');
  });
});

describe(`${ADR_0008_ROW_16}: unlabeled counters`, () => {
  it('inbox_decode_errors_total is 0 without init', async () => {
    const lines = await scrape();
    expect(lines).toContain('inbox_decode_errors_total 0');
  });
});

describe(`${ADR_0008_ROW_9_ZERO}: initMetricLabels`, () => {
  it('labeled counters have no series before init', async () => {
    const lines = await scrape();
    expect(series(lines, 'jobs_dead_total')).toEqual([]);
    expect(series(lines, 'webhook_acks_total')).toEqual([]);
  });

  it('creates a 0 series for every label combination', async () => {
    initMetricLabels(SAMPLE);
    const lines = await scrape();
    expect(series(lines, 'account_state_changes_total')).toEqual(
      SAMPLE.sendStates.map((to) => `account_state_changes_total{to="${to}"} 0`),
    );
    expect(series(lines, 'send_unknown_delivered_total')).toEqual(
      SAMPLE.channels.map((channel) => `send_unknown_delivered_total{channel="${channel}"} 0`),
    );
    expect(series(lines, 'wait_unbound_total')).toEqual([
      'wait_unbound_total{cause="rebind_conflict"} 0',
      'wait_unbound_total{cause="already_done"} 0',
    ]);
    const acks = series(lines, 'webhook_acks_total');
    expect(acks).toEqual(
      WEBHOOK_ACK_STATUSES.map((status) => `webhook_acks_total{status="${status}"} 0`),
    );
    expect(acks).toHaveLength(7);
    expect(acks).toContain('webhook_acks_total{status="413"} 0');
    const dead = series(lines, 'jobs_dead_total');
    expect(dead).toEqual(
      SAMPLE.jobKinds.flatMap((kind) =>
        SAMPLE.deadReasons.map((reason) => `jobs_dead_total{kind="${kind}",reason="${reason}"} 0`),
      ),
    );
    expect(dead).toHaveLength(18);
    expect(dead[0]).toBe('jobs_dead_total{kind="process_inbox",reason="unknown_payload_v"} 0');
  });

  it('is idempotent and keeps real counts', async () => {
    initMetricLabels(SAMPLE);
    metrics.jobsDeadTotal.inc({ kind: 'send_prompt', reason: 'max_attempts' });
    initMetricLabels(SAMPLE);
    const lines = await scrape();
    const dead = series(lines, 'jobs_dead_total');
    expect(dead).toHaveLength(18);
    expect(dead).toContain('jobs_dead_total{kind="send_prompt",reason="max_attempts"} 1');
    expect(series(lines, 'account_state_changes_total')).toHaveLength(4);
  });

  it('rejects an empty label value and creates nothing', async () => {
    const act = (): void => {
      initMetricLabels({ ...SAMPLE, channels: ['dm', ''] });
    };
    expect(act).toThrow(RangeError);
    expect(act).toThrow('initMetricLabels: channels has an empty label value at index 1');
    const lines = await scrape();
    expect(series(lines, 'account_state_changes_total')).toEqual([]);
    expect(series(lines, 'webhook_acks_total')).toEqual([]);
    expect(series(lines, 'jobs_dead_total')).toEqual([]);
  });

  it('exports the fixed cause and status lists', () => {
    expect(WAIT_UNBOUND_CAUSES).toEqual(['rebind_conflict', 'already_done']);
    expect(WEBHOOK_ACK_STATUSES).toEqual(['200', '400', '401', '403', '413', '500', '503']);
  });
});

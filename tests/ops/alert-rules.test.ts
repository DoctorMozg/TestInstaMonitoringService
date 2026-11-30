import { readFileSync } from 'node:fs';
import { fileURLToPath } from 'node:url';
import { afterEach, describe, expect, it } from 'vitest';
import { initMetricLabels, metrics, registry } from '#shared/metrics';
import { evaluate, ingestExposition, parseRules, runAlert } from './rule-eval.ts';
import type { AlertRule, AlertState, Labels, Series, SeriesStore } from './rule-eval.ts';

const ADR_0008_ROW_9_RULES =
  'ADR-0008 row 9: "Alert rules are a Prometheus rules file committed in the repo"';
const ADR_0008_ROW_9 =
  'ADR-0008 row 9: "a stopped sampler raises the staleness alert within about 4 min; with no worker scraped the absence alert fires; the first `paused_abuse` after a restart raises its alert"';
const ADR_0008_ROW_20 =
  'ADR-0008 row 20: "checks failing for 105 min, so the last success is over 1 h old for 45 min, raise the age alert; a `\'*\'` pause skips the check and suppresses the alert; an account with no retained success reports 0 and alerts"';
const ADR_0004_WEBHOOK_FLOOR =
  'ADR-0004: "webhook-rate drop (200s acked, counted in-process, not from `inbox_events`, so it still fires when Postgres is down)"';

const RULES = fileURLToPath(new URL('../../ops/prometheus/alerts.rules.yml', import.meta.url));
// Read inside each test, so a broken rules file fails the rule tests but not the evaluator self-checks.
const loadRules = (): AlertRule[] => parseRules(readFileSync(RULES, 'utf8'));

const rule = (name: string): AlertRule => {
  const found = loadRules().find((r) => r.alert === name);
  if (!found) throw new Error(`alert ${name} not found in ${RULES}`);
  return found;
};

// Rule evaluation interval pinned for the test; the production value is deploy config.
const STEP = 15;
// A multiple of 30, so sampler runs and scrapes share the grid.
const T0 = 1_800_000_000;
const WORKER: Labels = { job: 'worker', role: 'worker', instance: 'worker-1:9464' };
const WORKER_2: Labels = { job: 'worker', role: 'worker', instance: 'worker-2:9464' };

type Timeline = ReturnType<typeof runAlert>;

const sampled = (
  labels: Labels,
  from: number,
  to: number,
  value: (t: number) => number,
): Series => {
  const samples: Array<[number, number]> = [];
  for (let t = from; t <= to; t += STEP) samples.push([t, value(t)]);
  return { labels, samples };
};

const run = (name: string, store: SeriesStore, end: number): Timeline =>
  runAlert(rule(name), store, { start: T0, end, step: STEP });

const stateAt = (states: Timeline, t: number): AlertState => {
  const hit = states.find((s) => s.t === t);
  if (!hit) throw new Error(`no evaluation at t=${String(t)}`);
  return hit.state;
};

const firstFiring = (states: Timeline): number | undefined =>
  states.find((s) => s.state === 'firing')?.t;

const firedAt = (states: Timeline): number => {
  const t = firstFiring(states);
  if (t === undefined) throw new Error('alert never fired');
  return t;
};

const notInactive = (states: Timeline): Timeline => states.filter((s) => s.state !== 'inactive');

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

afterEach(() => {
  registry.resetMetrics();
});

describe('rule-eval', () => {
  it('reader rejects a line it cannot place, naming the line', () => {
    const text = [
      'groups:',
      '  - name: g',
      '    rules:',
      '      - alert: A',
      "        expr: 'up == 0'",
      '        for: 1m',
      '        labels: { severity: critical }',
    ].join('\n');
    expect(() => parseRules(text)).toThrow('alerts.rules.yml line 7: cannot place');
  });

  it('evaluator throws on an unknown shape, naming the expression', () => {
    expect(() => evaluate('rate(x[5m]) > 1', new Map(), T0)).toThrow('rate(x[5m]) > 1');
  });
});

// [alert, expr, for, severity, owner_adr] in file order.
const EXPECTED: ReadonlyArray<readonly [string, string, string, string, string]> = [
  [
    'WebhookRateBelowFloor',
    '(sum(rate(webhook_acks_total{status="200"}[5m])) or vector(0)) < 0.01',
    '15m',
    'warning',
    'ADR-0004',
  ],
  [
    'WebhookAckP99High',
    'histogram_quantile(0.99, sum by (le) (rate(webhook_ack_seconds_bucket[5m]))) > 2',
    '5m',
    'critical',
    'ADR-0004',
  ],
  [
    'WebhookNon2xxHigh',
    'sum(rate(webhook_acks_total{status!~"2.."}[5m])) / sum(rate(webhook_acks_total[5m])) > 0.01',
    '5m',
    'warning',
    'ADR-0004',
  ],
  [
    'WebhookPayloadTooLarge',
    'increase(webhook_acks_total{status="413"}[5m]) > 0',
    '0s',
    'warning',
    'ADR-0004',
  ],
  ['DatabaseDown', 'min by (instance) (db_up{role="worker"}) == 0', '1m', 'critical', 'ADR-0004'],
  [
    'AccountPausedOrReauth',
    'increase(account_state_changes_total{to=~"paused_abuse|reauth_required"}[5m]) > 0',
    '0s',
    'warning',
    'ADR-0005',
  ],
  [
    'SendUnknownDelivered',
    'increase(send_unknown_delivered_total[5m]) > 0',
    '0s',
    'warning',
    'ADR-0005',
  ],
  ['SendNoAccount', 'increase(send_no_account_total[5m]) > 0', '0s', 'warning', 'ADR-0005'],
  [
    'JobDead',
    'increase(jobs_dead_total{kind!="subscription_check"}[5m]) > 0',
    '0s',
    'warning',
    'ADR-0001',
  ],
  [
    'SubscriptionCheckStale',
    'time() - max by (account_id) (subscription_last_ok_timestamp_seconds) > 3600 unless on() (app_sends_paused == 1)',
    '45m',
    'critical',
    'ADR-0008 row 20',
  ],
  [
    'InboxDecodeErrors',
    'increase(inbox_decode_errors_total[5m]) > 0',
    '0s',
    'warning',
    'ADR-0008 row 16',
  ],
  [
    'SamplerStale',
    'time() - max(sampler_last_run_timestamp_seconds) > 120',
    '2m',
    'critical',
    'ADR-0008 row 9',
  ],
  ['WorkerAbsent', 'absent(up{role="worker"} == 1)', '2m', 'critical', 'ADR-0008 row 9'],
  [
    'QueueP2Stuck',
    'max(jobs_oldest_queued_seconds{priority="2"}) > 60',
    '5m',
    'critical',
    'ADR-0001',
  ],
  [
    'JobClaimP95High',
    'histogram_quantile(0.95, sum by (le) (rate(jobs_claim_seconds_bucket[5m]))) > 0.1',
    '5m',
    'warning',
    'ADR-0001',
  ],
  ['PromptSendLag', 'max(waits_prompt_unsent_1h) > 0', '0s', 'warning', 'ADR-0002'],
  [
    'WaitUnboundRebindConflict',
    'increase(wait_unbound_total{cause="rebind_conflict"}[5m]) > 0',
    '0s',
    'warning',
    'ADR-0002',
  ],
  [
    'DefinitionReparseFailed',
    'increase(definition_reparse_failures_total[5m]) > 0',
    '0s',
    'warning',
    'ADR-0003',
  ],
];

describe(`${ADR_0008_ROW_9_RULES}: metric map`, () => {
  it('every metric-map alert exists with its threshold and for', () => {
    const actual = loadRules().map((r) => [
      r.alert,
      r.expr,
      r.for,
      r.labels['severity'],
      r.annotations['owner_adr'],
    ]);
    expect(actual).toEqual(EXPECTED);
  });

  it('each rule carries only severity, a summary and owner_adr', () => {
    // Keyed by alert, so a failure names the offending rule.
    const shape = (r: AlertRule): [string, string[], string[], boolean] => [
      r.alert,
      Object.keys(r.labels),
      Object.keys(r.annotations).toSorted(),
      (r.annotations['summary'] ?? '') !== '',
    ];
    const rules = loadRules();
    expect(rules.map(shape)).toEqual(
      rules.map((r) => [r.alert, ['severity'], ['owner_adr', 'summary'], true]),
    );
  });

  it('the webhook floor is marked as tuned after launch', () => {
    expect(readFileSync(RULES, 'utf8')).toContain('tuned after launch');
  });
});

describe(`${ADR_0004_WEBHOOK_FLOOR}`, () => {
  const API: Labels = { job: 'api', role: 'api', instance: 'api-1:3000' };
  // Starts 10 min early, so every evaluation from T0 sees a full 5 min window.
  const START = T0 - 600;
  const END = T0 + 1200;
  const acks = (status: string, perStep: number): Series =>
    sampled({ ...API, status }, START, END, (t) => ((t - START) / STEP) * perStep);

  it('a Postgres outage answering only 5xx raises the floor alert after 15 min', async () => {
    // Real exporter output: status="200" comes only from initMetricLabels, so it stays at 0.
    registry.resetMetrics();
    initMetricLabels(SAMPLE);
    const store: SeriesStore = new Map();
    for (let t = START; t <= END; t += STEP) {
      metrics.webhookAcksTotal.inc({ status: '500' }, 2);
      ingestExposition(store, await registry.metrics(), t, API);
    }
    const states = run('WebhookRateBelowFloor', store, END);
    // True from T0, plus for 15 m = 900 s.
    expect(firedAt(states)).toBe(T0 + 900);
    expect(stateAt(states, T0)).toBe('pending');
  });

  it('with no api target scraped, or vector(0) keeps the floor alert true', () => {
    expect(evaluate(rule('WebhookRateBelowFloor').expr, new Map(), T0)).toEqual([{}]);
  });

  it('with no 200 series exported, rising 503 and 401 acks still raise the floor alert', () => {
    const store: SeriesStore = new Map([['webhook_acks_total', [acks('503', 2), acks('401', 1)]]]);
    const states = run('WebhookRateBelowFloor', store, END);
    expect(firedAt(states)).toBe(T0 + 900);
    expect(stateAt(states, T0)).toBe('pending');
  });

  it('a steady stream of 200 acks above the floor keeps it inactive', () => {
    // Live 5xx acks do not trigger it: a degraded but live webhook stays inactive.
    const store: SeriesStore = new Map([['webhook_acks_total', [acks('200', 1), acks('500', 2)]]]);
    expect(notInactive(run('WebhookRateBelowFloor', store, END))).toEqual([]);
  });

  it('a healthy 200 stream whose counter resets mid-window stays inactive', () => {
    const tReset = T0 + 300;
    // An api restart drops the counter to 0; a naive last - first would go negative and fire.
    const restarted = sampled(
      { ...API, status: '200' },
      START,
      END,
      (t) => (t < tReset ? t - START : t - tReset) / STEP,
    );
    const store: SeriesStore = new Map([['webhook_acks_total', [restarted]]]);
    expect(notInactive(run('WebhookRateBelowFloor', store, END))).toEqual([]);
  });
});

describe(`${ADR_0008_ROW_9}`, () => {
  const tStop = T0 + 300;
  // Runs every 30 s and freezes after tStop, while the target is still scraped.
  const stoppedSampler = sampled(WORKER, T0, T0 + 600, (t) => Math.min(t - (t % 30), tStop));

  it('a stopped sampler raises the staleness alert within about 4 min', () => {
    const store: SeriesStore = new Map([['sampler_last_run_timestamp_seconds', [stoppedSampler]]]);
    const states = run('SamplerStale', store, T0 + 600);
    expect(stateAt(states, tStop + 120)).toBe('inactive');
    expect(stateAt(states, tStop + 180)).toBe('pending');
    // True from +135 s (first 15 s tick past 120 s), plus for 120 s = 255 s.
    const fired = firedAt(states);
    expect(fired - tStop).toBeGreaterThan(240);
    expect(fired - tStop).toBeLessThanOrEqual(270);
    expect(stateAt(states, tStop + 300)).toBe('firing');
  });

  it('a second running sampler keeps the staleness alert quiet (max across replicas)', () => {
    const running = sampled(WORKER_2, T0, T0 + 600, (t) => t - (t % 30));
    const store: SeriesStore = new Map([
      ['sampler_last_run_timestamp_seconds', [stoppedSampler, running]],
    ]);
    expect(notInactive(run('SamplerStale', store, T0 + 600))).toEqual([]);
  });

  it('with no worker scraped the absence alert fires', () => {
    const api = { job: 'api', role: 'api', instance: 'api-1:3000' };
    const store: SeriesStore = new Map([['up', [sampled(api, T0, T0 + 300, () => 1)]]]);
    expect(evaluate(rule('WorkerAbsent').expr, store, T0)).toEqual([{}]);
    const states = run('WorkerAbsent', store, T0 + 300);
    // True from T0, plus for 2 m = 120 s.
    expect(stateAt(states, T0)).toBe('pending');
    expect(firstFiring(states)).toBe(T0 + 120);
  });

  it('absence alert fires when every worker reports up 0', () => {
    const store: SeriesStore = new Map([
      ['up', [sampled(WORKER, T0, T0 + 300, () => 0), sampled(WORKER_2, T0, T0 + 300, () => 0)]],
    ]);
    expect(firstFiring(run('WorkerAbsent', store, T0 + 300))).toBe(T0 + 120);
  });

  it('one worker up keeps the absence alert inactive', () => {
    const store: SeriesStore = new Map([
      ['up', [sampled(WORKER, T0, T0 + 300, () => 1), sampled(WORKER_2, T0, T0 + 300, () => 0)]],
    ]);
    expect(notInactive(run('WorkerAbsent', store, T0 + 300))).toEqual([]);
  });

  it('the first paused_abuse after a restart raises its alert', async () => {
    const restart = (): void => {
      registry.resetMetrics();
      initMetricLabels(SAMPLE);
    };
    const pause = (): void => {
      metrics.accountStateChangesTotal.inc({ to: 'paused_abuse' });
    };
    // Same WORKER target before and after T0+600, so the series sees a 1 -> 0 reset.
    const events = new Map<number, () => void>([
      [T0, restart],
      [T0 + 60, pause],
      [T0 + 600, restart],
      [T0 + 720, pause],
    ]);
    const store: SeriesStore = new Map();
    for (let t = T0; t <= T0 + 780; t += STEP) {
      events.get(t)?.();
      ingestExposition(store, await registry.metrics(), t, WORKER);
    }
    const states = run('AccountPausedOrReauth', store, T0 + 780);
    expect(stateAt(states, T0 + 60)).toBe('firing');
    expect(stateAt(states, T0 + 600)).toBe('inactive');
    expect(stateAt(states, T0 + 705)).toBe('inactive');
    expect(stateAt(states, T0 + 720)).toBe('firing');
  });

  it('a series first exported at 1 (no zero-init) never alerts', async () => {
    registry.resetMetrics();
    const store: SeriesStore = new Map();
    for (let t = T0; t <= T0 + 600; t += STEP) {
      if (t === T0 + 120) metrics.accountStateChangesTotal.inc({ to: 'paused_abuse' });
      ingestExposition(store, await registry.metrics(), t, WORKER);
    }
    expect(notInactive(run('AccountPausedOrReauth', store, T0 + 600))).toEqual([]);
  });
});

describe(`${ADR_0008_ROW_20}`, () => {
  const ACC1: Labels = { ...WORKER, account_id: 'acc-1' };
  const END = T0 + 6600;
  const store = (paused: number, lastOk: Series, end: number): SeriesStore =>
    new Map([
      ['subscription_last_ok_timestamp_seconds', [lastOk]],
      ['app_sends_paused', [sampled(WORKER, T0, end, () => paused)]],
    ]);

  it('checks failing for 105 min raise the age alert', () => {
    const states = run(
      'SubscriptionCheckStale',
      store(
        0,
        sampled(ACC1, T0, END, () => T0),
        END,
      ),
      END,
    );
    expect(stateAt(states, T0 + 3600)).toBe('inactive');
    expect(stateAt(states, T0 + 6000)).toBe('pending');
    // True from +3615 s (first tick past 1 h), plus for 45 m = 6315 s.
    const fired = firedAt(states);
    expect(fired - T0).toBeGreaterThan(6300);
    expect(fired - T0).toBeLessThanOrEqual(6360);
    expect(stateAt(states, T0 + 6360)).toBe('firing');
  });

  it("a '*' pause suppresses the alert", () => {
    const states = run(
      'SubscriptionCheckStale',
      store(
        1,
        sampled(ACC1, T0, END, () => T0),
        END,
      ),
      END,
    );
    expect(notInactive(states)).toEqual([]);
  });

  it('an account with no retained success reports 0 and alerts', () => {
    const acc2 = sampled({ ...WORKER, account_id: 'acc-2' }, T0, T0 + 3000, () => 0);
    const states = run('SubscriptionCheckStale', store(0, acc2, T0 + 3000), T0 + 3000);
    // A last success of 0 is true from T0, plus for 45 m = 2700 s.
    expect(stateAt(states, T0)).toBe('pending');
    expect(stateAt(states, T0 + 2685)).toBe('pending');
    expect(firstFiring(states)).toBe(T0 + 2700);
  });
});

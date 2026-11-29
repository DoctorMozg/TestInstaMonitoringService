import type { LevelWithSilent } from 'pino';
import { z } from 'zod';

export type Role = 'api' | 'worker' | 'migrate' | 'dev';

const LOG_LEVELS = [
  'fatal',
  'error',
  'warn',
  'info',
  'debug',
  'trace',
  'silent',
] as const satisfies readonly LevelWithSilent[];
const PLATFORM_ADAPTERS = ['fake', 'instagram'] as const;

export type Config = {
  databaseUrl: string;
  logLevel: (typeof LOG_LEVELS)[number];
  apiPort: number;
  workerHealthPort: number;
  pools: {
    ingestMax: number;
    managementMax: number;
    workerMax: number;
    ingestConnectionTimeoutMs: number;
    ingestStatementTimeoutMs: number;
  };
  webhook: {
    metaAppSecret?: string;
    metaVerifyToken?: string;
    bodyLimit: number;
  };
  managementAuth: {
    secrets: string[];
  };
  readinessDrainWaitMs: number;
  runner: {
    concurrency: number;
    leaseMs: number;
    heartbeatMs: number;
    wallCapMs: number;
    pollMinMs: number;
    pollMaxMs: number;
    drainTimeoutMs: number;
    drainAbortMarginMs: number;
  };
  adapterTimeoutMs: number;
  skewMarginMs: number;
  buckets: {
    prCapacity: number;
    prRefillPerHour: number;
    sendCapacity: number;
    sendRefillPerSecond: number;
  };
  defaultThrottlePauseMs: number;
  abuse1996PauseMs: number;
  halfRateMs: number;
  usagePauseThreshold: number;
  inactiveRescheduleMs: number;
  ambiguousDmDelayMs: number;
  ambiguousReplyDelayMs: number;
  promotionQuietMs: number;
  promptSendLagMs: number;
  waitQueueCap: number;
  alreadyRepliedPattern: RegExp;
  platformAdapter?: (typeof PLATFORM_ADAPTERS)[number];
  integrationServiceCredential?: string;
  subscriptionFields: string[];
  tickerIntervalMs: number;
  samplerIntervalMs: number;
  sweepBudgetMs: number;
  sweepBatch: number;
};

type Problem = { variable: string; reason: string };

export class ConfigError extends Error {
  override readonly name = 'ConfigError';
  readonly variables: readonly string[];

  constructor(problems: readonly Problem[]) {
    super(`Invalid configuration: ${problems.map((p) => `${p.variable} ${p.reason}`).join('; ')}`);
    this.variables = problems.map((p) => p.variable);
  }
}

const POSITIVE_REASON = 'must be a positive integer';
const PORT_REASON = 'must be an integer from 1 to 65535';
const PERCENT_REASON = 'must be an integer from 1 to 100';

// Node turns a timer delay above 2^31-1 ms into 1 ms, so larger durations must fail at boot.
const TIMER_MAX_MS = 2_147_483_647;

const requiredString = z.string({ error: 'is required' });
const optionalString = z.string().optional();

// A strict digit regex instead of z.coerce, which accepts '', '1e3', '0x10' and ' 5'.
function intVar(fallback: number, max = Number.MAX_SAFE_INTEGER, reason = POSITIVE_REASON) {
  return z
    .string()
    .regex(/^[0-9]+$/, { error: reason })
    .transform(Number)
    .pipe(
      z
        .number({ error: reason })
        .int({ error: reason })
        .min(1, { error: reason })
        .max(max, { error: reason }),
    )
    .default(fallback);
}

// An enum's error param also covers the missing-key issue, so tell the two apart by input.
function enumError(values: readonly string[]): (iss: { input: unknown }) => string {
  return (iss) => (iss.input === undefined ? 'is required' : `must be one of ${values.join(', ')}`);
}

const platformAdapter = z.enum(PLATFORM_ADAPTERS, { error: enumError(PLATFORM_ADAPTERS) });

const alreadyRepliedPattern = z
  .string()
  .default('already (been )?replied')
  .transform((source, ctx) => {
    try {
      return new RegExp(source, 'i');
    } catch (err) {
      // The SyntaxError text quotes the pattern, so only a fixed reason is reported.
      if (err instanceof SyntaxError) {
        ctx.addIssue({ code: 'custom', message: 'must be a valid regular expression' });
        return z.NEVER;
      }
      throw err;
    }
  });

const subscriptionFields = z
  .string()
  .default('comments,messages')
  .transform((raw) =>
    raw
      .split(',')
      .map((field) => field.trim())
      .filter((field) => field !== ''),
  )
  .pipe(z.array(z.string()).min(1, { error: 'must list at least one field' }));

// Key order is issue order, so ConfigError.variables follows this list.
const baseShape = {
  DATABASE_URL: requiredString,
  LOG_LEVEL: z.enum(LOG_LEVELS, { error: enumError(LOG_LEVELS) }).default('info'),
  API_PORT: intVar(3000, 65535, PORT_REASON),
  WORKER_HEALTH_PORT: intVar(3001, 65535, PORT_REASON),
  INGEST_POOL_MAX: intVar(8),
  MANAGEMENT_POOL_MAX: intVar(2),
  WORKER_POOL_MAX: intVar(5),
  INGEST_CONNECTION_TIMEOUT_MS: intVar(1000, TIMER_MAX_MS),
  INGEST_STATEMENT_TIMEOUT_MS: intVar(2000, TIMER_MAX_MS),
  META_APP_SECRET: optionalString,
  META_VERIFY_TOKEN: optionalString,
  WEBHOOK_BODY_LIMIT_BYTES: intVar(1048576),
  GATEWAY_TOKEN_SECRET: optionalString,
  GATEWAY_TOKEN_SECRET_PREVIOUS: optionalString,
  READINESS_DRAIN_WAIT_MS: intVar(5000, TIMER_MAX_MS),
  WORKER_CONCURRENCY: intVar(4),
  LEASE_MS: intVar(60000, TIMER_MAX_MS),
  HEARTBEAT_MS: intVar(20000, TIMER_MAX_MS),
  JOB_WALL_CAP_MS: intVar(300000, TIMER_MAX_MS),
  POLL_MIN_MS: intVar(250, TIMER_MAX_MS),
  POLL_MAX_MS: intVar(2000, TIMER_MAX_MS),
  DRAIN_TIMEOUT_MS: intVar(25000, TIMER_MAX_MS),
  DRAIN_ABORT_MARGIN_MS: intVar(5000, TIMER_MAX_MS),
  ADAPTER_TIMEOUT_MS: intVar(10000, TIMER_MAX_MS),
  SKEW_MARGIN_MS: intVar(5000, TIMER_MAX_MS),
  PR_BUCKET_CAPACITY: intVar(20),
  PR_REFILL_PER_HOUR: intVar(700),
  SEND_BUCKET_CAPACITY: intVar(10),
  SEND_REFILL_PER_SECOND: intVar(2),
  DEFAULT_THROTTLE_PAUSE_MS: intVar(300000, TIMER_MAX_MS),
  ABUSE_1996_PAUSE_MS: intVar(900000, TIMER_MAX_MS),
  HALF_RATE_MS: intVar(86400000, TIMER_MAX_MS),
  USAGE_PAUSE_THRESHOLD: intVar(90, 100, PERCENT_REASON),
  INACTIVE_RESCHEDULE_MS: intVar(300000, TIMER_MAX_MS),
  AMBIGUOUS_DM_DELAY_MS: intVar(60000, TIMER_MAX_MS),
  AMBIGUOUS_REPLY_DELAY_MS: intVar(30000, TIMER_MAX_MS),
  PROMOTION_QUIET_MS: intVar(30000, TIMER_MAX_MS),
  PROMPT_SEND_LAG_MS: intVar(3600000, TIMER_MAX_MS),
  WAIT_QUEUE_CAP: intVar(3),
  ALREADY_REPLIED_PATTERN: alreadyRepliedPattern,
  PLATFORM_ADAPTER: platformAdapter.optional(),
  INTEGRATION_SERVICE_CREDENTIAL: optionalString,
  SUBSCRIPTION_FIELDS: subscriptionFields,
  TICKER_INTERVAL_MS: intVar(60000, TIMER_MAX_MS),
  SAMPLER_INTERVAL_MS: intVar(30000, TIMER_MAX_MS),
  SWEEP_BUDGET_MS: intVar(240000, TIMER_MAX_MS),
  SWEEP_BATCH: intVar(1000),
};

const apiRequiredShape = {
  META_APP_SECRET: requiredString,
  META_VERIFY_TOKEN: requiredString,
  GATEWAY_TOKEN_SECRET: requiredString,
};

const workerRequiredShape = { PLATFORM_ADAPTER: platformAdapter };

const baseSchema = z.object(baseShape);
type EnvValues = z.output<typeof baseSchema>;

type DurationVar =
  | 'LEASE_MS'
  | 'HEARTBEAT_MS'
  | 'ADAPTER_TIMEOUT_MS'
  | 'POLL_MIN_MS'
  | 'POLL_MAX_MS'
  | 'DRAIN_TIMEOUT_MS'
  | 'DRAIN_ABORT_MARGIN_MS';

// [variable, bound, equal allowed]. ADR-0001 Lease: the lease must outlive the adapter timeout and
// be renewed by a heartbeat before it lapses; the drain abort margin sits inside the drain timeout.
const ORDERED_DURATIONS: readonly [DurationVar, DurationVar, boolean][] = [
  ['HEARTBEAT_MS', 'LEASE_MS', false],
  ['ADAPTER_TIMEOUT_MS', 'LEASE_MS', false],
  ['POLL_MIN_MS', 'POLL_MAX_MS', true],
  ['DRAIN_ABORT_MARGIN_MS', 'DRAIN_TIMEOUT_MS', false],
];

// Zod runs this even after non-fatal field issues (e.g. LEASE_MS=0), so an ordering is
// checked only when neither side already failed on its own.
function crossFieldRules(v: EnvValues, ctx: z.RefinementCtx): void {
  const failed = new Set(ctx.issues.map((issue) => issue.path?.[0]));
  for (const [variable, bound, equalAllowed] of ORDERED_DURATIONS) {
    const value: unknown = v[variable];
    const limit: unknown = v[bound];
    if (typeof value !== 'number' || typeof limit !== 'number') continue;
    if (failed.has(variable) || failed.has(bound)) continue;
    if (equalAllowed ? value > limit : value >= limit) {
      ctx.addIssue({
        code: 'custom',
        path: [variable],
        message: equalAllowed ? `must not exceed ${bound}` : `must be less than ${bound}`,
      });
    }
  }
  if (v.PLATFORM_ADAPTER === 'instagram' && v.INTEGRATION_SERVICE_CREDENTIAL === undefined) {
    ctx.addIssue({
      code: 'custom',
      path: ['INTEGRATION_SERVICE_CREDENTIAL'],
      message: 'is required when PLATFORM_ADAPTER is instagram',
    });
  }
  if (v.GATEWAY_TOKEN_SECRET_PREVIOUS !== undefined && v.GATEWAY_TOKEN_SECRET === undefined) {
    ctx.addIssue({
      code: 'custom',
      path: ['GATEWAY_TOKEN_SECRET'],
      message: 'is required when GATEWAY_TOKEN_SECRET_PREVIOUS is set',
    });
  }
}

const SCHEMAS = {
  migrate: baseSchema.superRefine(crossFieldRules),
  api: z.object({ ...baseShape, ...apiRequiredShape }).superRefine(crossFieldRules),
  worker: z.object({ ...baseShape, ...workerRequiredShape }).superRefine(crossFieldRules),
  dev: z
    .object({ ...baseShape, ...apiRequiredShape, ...workerRequiredShape })
    .superRefine(crossFieldRules),
} satisfies Record<Role, z.ZodType<EnvValues>>;

function problemsFrom(issues: readonly z.core.$ZodIssue[]): Problem[] {
  const problems = new Map<string, string>();
  for (const issue of issues) {
    const variable = issue.path[0];
    if (typeof variable !== 'string') {
      throw new Error(`Config issue without a variable path: ${issue.code}`);
    }
    // int() and max() can both fire on one value; the first reason is enough.
    if (!problems.has(variable)) problems.set(variable, issue.message);
  }
  return [...problems].map(([variable, reason]) => ({ variable, reason }));
}

function toConfig(v: EnvValues): Config {
  const secrets: string[] = [];
  if (v.GATEWAY_TOKEN_SECRET !== undefined) {
    secrets.push(v.GATEWAY_TOKEN_SECRET);
    if (v.GATEWAY_TOKEN_SECRET_PREVIOUS !== undefined) {
      secrets.push(v.GATEWAY_TOKEN_SECRET_PREVIOUS);
    }
  }
  return {
    databaseUrl: v.DATABASE_URL,
    logLevel: v.LOG_LEVEL,
    apiPort: v.API_PORT,
    workerHealthPort: v.WORKER_HEALTH_PORT,
    pools: {
      ingestMax: v.INGEST_POOL_MAX,
      managementMax: v.MANAGEMENT_POOL_MAX,
      workerMax: v.WORKER_POOL_MAX,
      ingestConnectionTimeoutMs: v.INGEST_CONNECTION_TIMEOUT_MS,
      ingestStatementTimeoutMs: v.INGEST_STATEMENT_TIMEOUT_MS,
    },
    webhook: {
      ...(v.META_APP_SECRET === undefined ? {} : { metaAppSecret: v.META_APP_SECRET }),
      ...(v.META_VERIFY_TOKEN === undefined ? {} : { metaVerifyToken: v.META_VERIFY_TOKEN }),
      bodyLimit: v.WEBHOOK_BODY_LIMIT_BYTES,
    },
    managementAuth: { secrets },
    readinessDrainWaitMs: v.READINESS_DRAIN_WAIT_MS,
    runner: {
      concurrency: v.WORKER_CONCURRENCY,
      leaseMs: v.LEASE_MS,
      heartbeatMs: v.HEARTBEAT_MS,
      wallCapMs: v.JOB_WALL_CAP_MS,
      pollMinMs: v.POLL_MIN_MS,
      pollMaxMs: v.POLL_MAX_MS,
      drainTimeoutMs: v.DRAIN_TIMEOUT_MS,
      drainAbortMarginMs: v.DRAIN_ABORT_MARGIN_MS,
    },
    adapterTimeoutMs: v.ADAPTER_TIMEOUT_MS,
    skewMarginMs: v.SKEW_MARGIN_MS,
    buckets: {
      prCapacity: v.PR_BUCKET_CAPACITY,
      prRefillPerHour: v.PR_REFILL_PER_HOUR,
      sendCapacity: v.SEND_BUCKET_CAPACITY,
      sendRefillPerSecond: v.SEND_REFILL_PER_SECOND,
    },
    defaultThrottlePauseMs: v.DEFAULT_THROTTLE_PAUSE_MS,
    abuse1996PauseMs: v.ABUSE_1996_PAUSE_MS,
    halfRateMs: v.HALF_RATE_MS,
    usagePauseThreshold: v.USAGE_PAUSE_THRESHOLD,
    inactiveRescheduleMs: v.INACTIVE_RESCHEDULE_MS,
    ambiguousDmDelayMs: v.AMBIGUOUS_DM_DELAY_MS,
    ambiguousReplyDelayMs: v.AMBIGUOUS_REPLY_DELAY_MS,
    promotionQuietMs: v.PROMOTION_QUIET_MS,
    promptSendLagMs: v.PROMPT_SEND_LAG_MS,
    waitQueueCap: v.WAIT_QUEUE_CAP,
    alreadyRepliedPattern: v.ALREADY_REPLIED_PATTERN,
    ...(v.PLATFORM_ADAPTER === undefined ? {} : { platformAdapter: v.PLATFORM_ADAPTER }),
    ...(v.INTEGRATION_SERVICE_CREDENTIAL === undefined
      ? {}
      : { integrationServiceCredential: v.INTEGRATION_SERVICE_CREDENTIAL }),
    subscriptionFields: v.SUBSCRIPTION_FIELDS,
    tickerIntervalMs: v.TICKER_INTERVAL_MS,
    samplerIntervalMs: v.SAMPLER_INTERVAL_MS,
    sweepBudgetMs: v.SWEEP_BUDGET_MS,
    sweepBatch: v.SWEEP_BATCH,
  };
}

export function loadConfig(env: Record<string, string | undefined>, role: Role): Config {
  // docker-compose renders `VAR=` and `${VAR:-}` as '', which must mean "unset", not a value.
  const present = Object.fromEntries(
    Object.entries(env).filter(([, value]) => value !== undefined && value !== ''),
  );
  const result = SCHEMAS[role].safeParse(present);
  if (!result.success) throw new ConfigError(problemsFrom(result.error.issues));
  return toConfig(result.data);
}

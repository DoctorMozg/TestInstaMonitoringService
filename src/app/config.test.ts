import { describe, expect, it } from 'vitest';
import { ConfigError, loadConfig, type Role } from './config.ts';

const ADR_0007_ROW_9 =
  'ADR-0007 row 9: "Configuration is read once at startup from environment variables and parsed by a Zod schema; any invalid value stops the process with the variable name in the error."';
const ADR_0007_ROW_14 =
  'ADR-0007 row 14: "Rotation: config accepts a current and a previous secret, so the gateway can switch keys without downtime."';

type Env = Record<string, string>;

const DB_PASSWORD = 'db-password-7f3a';
const APP_SECRET = 'meta-app-secret-9c1e';
const VERIFY_TOKEN = 'meta-verify-token-4b2d';
const GATEWAY_SECRET = 'gateway-current-secret-1a';
const SERVICE_CREDENTIAL = 'svc-credential-5e6f';
const PREVIOUS_SECRET = 'gateway-previous-secret-2b';
const SECRET_VALUES = [
  DB_PASSWORD,
  APP_SECRET,
  VERIFY_TOKEN,
  GATEWAY_SECRET,
  SERVICE_CREDENTIAL,
  PREVIOUS_SECRET,
];

const DB_URL = `postgres://app:${DB_PASSWORD}@db:5432/app`;
const MIGRATE_ENV: Env = { DATABASE_URL: DB_URL };
const API_ENV: Env = {
  ...MIGRATE_ENV,
  META_APP_SECRET: APP_SECRET,
  META_VERIFY_TOKEN: VERIFY_TOKEN,
  GATEWAY_TOKEN_SECRET: GATEWAY_SECRET,
};
const WORKER_ENV: Env = { ...MIGRATE_ENV, PLATFORM_ADAPTER: 'fake' };
const DEV_ENV: Env = { ...API_ENV, PLATFORM_ADAPTER: 'fake' };

// Shared by the base defaults and the api webhook expectation, so both move together.
const DEFAULT_BODY_LIMIT = 1048576;

// Default plus 1-based position, so a swapped mapping shows up as a wrong number.
// USAGE_PAUSE_THRESHOLD is capped at 100, so it gets 73 instead of 117.
const DISTINCT_NUMERIC: Env = {
  API_PORT: '3001',
  WORKER_HEALTH_PORT: '3003',
  INGEST_POOL_MAX: '11',
  MANAGEMENT_POOL_MAX: '6',
  WORKER_POOL_MAX: '10',
  INGEST_CONNECTION_TIMEOUT_MS: '1006',
  INGEST_STATEMENT_TIMEOUT_MS: '2007',
  WEBHOOK_BODY_LIMIT_BYTES: '1048584',
  READINESS_DRAIN_WAIT_MS: '5009',
  WORKER_CONCURRENCY: '14',
  LEASE_MS: '60011',
  HEARTBEAT_MS: '20012',
  JOB_WALL_CAP_MS: '300013',
  POLL_MIN_MS: '264',
  POLL_MAX_MS: '2015',
  DRAIN_TIMEOUT_MS: '25016',
  DRAIN_ABORT_MARGIN_MS: '5017',
  ADAPTER_TIMEOUT_MS: '10018',
  SKEW_MARGIN_MS: '5019',
  PR_BUCKET_CAPACITY: '40',
  PR_REFILL_PER_HOUR: '721',
  SEND_BUCKET_CAPACITY: '32',
  SEND_REFILL_PER_SECOND: '25',
  DEFAULT_THROTTLE_PAUSE_MS: '300024',
  ABUSE_1996_PAUSE_MS: '900025',
  HALF_RATE_MS: '86400026',
  USAGE_PAUSE_THRESHOLD: '73',
  INACTIVE_RESCHEDULE_MS: '300028',
  AMBIGUOUS_DM_DELAY_MS: '60029',
  AMBIGUOUS_REPLY_DELAY_MS: '30030',
  PROMOTION_QUIET_MS: '30031',
  PROMPT_SEND_LAG_MS: '3600032',
  WAIT_QUEUE_CAP: '36',
  TICKER_INTERVAL_MS: '60034',
  SAMPLER_INTERVAL_MS: '30035',
  SWEEP_BUDGET_MS: '240036',
  SWEEP_BATCH: '1037',
};

const NUMERIC_VARS = Object.keys(DISTINCT_NUMERIC);

// Every default with no role-specific field present.
const BASE_CONFIG = {
  databaseUrl: DB_URL,
  logLevel: 'info',
  apiPort: 3000,
  workerHealthPort: 3001,
  pools: {
    ingestMax: 8,
    managementMax: 2,
    workerMax: 5,
    ingestConnectionTimeoutMs: 1000,
    ingestStatementTimeoutMs: 2000,
  },
  webhook: { bodyLimit: DEFAULT_BODY_LIMIT },
  managementAuth: { secrets: [] },
  readinessDrainWaitMs: 5000,
  runner: {
    concurrency: 4,
    leaseMs: 60000,
    heartbeatMs: 20000,
    wallCapMs: 300000,
    pollMinMs: 250,
    pollMaxMs: 2000,
    drainTimeoutMs: 25000,
    drainAbortMarginMs: 5000,
  },
  adapterTimeoutMs: 10000,
  skewMarginMs: 5000,
  buckets: { prCapacity: 20, prRefillPerHour: 700, sendCapacity: 10, sendRefillPerSecond: 2 },
  defaultThrottlePauseMs: 300000,
  abuse1996PauseMs: 900000,
  halfRateMs: 86400000,
  usagePauseThreshold: 90,
  inactiveRescheduleMs: 300000,
  ambiguousDmDelayMs: 60000,
  ambiguousReplyDelayMs: 30000,
  promotionQuietMs: 30000,
  promptSendLagMs: 3600000,
  waitQueueCap: 3,
  alreadyRepliedPattern: /already (been )?replied/i,
  subscriptionFields: ['comments', 'messages'],
  tickerIntervalMs: 60000,
  samplerIntervalMs: 30000,
  sweepBudgetMs: 240000,
  sweepBatch: 1000,
};

const API_WEBHOOK = {
  metaAppSecret: APP_SECRET,
  metaVerifyToken: VERIFY_TOKEN,
  bodyLimit: DEFAULT_BODY_LIMIT,
};

function catchConfigError(env: Env, role: Role): ConfigError {
  try {
    loadConfig(env, role);
  } catch (err) {
    if (err instanceof ConfigError) return err;
    throw err;
  }
  throw new Error(`loadConfig did not throw for role ${role}`);
}

function expectNoSecrets(err: ConfigError): void {
  for (const secret of SECRET_VALUES) expect(err.message).not.toContain(secret);
}

function without(env: Env, name: string): Env {
  return Object.fromEntries(Object.entries(env).filter(([key]) => key !== name));
}

describe(`${ADR_0007_ROW_9}: defaults per role`, () => {
  it('migrate loads every default from DATABASE_URL alone', () => {
    const cfg = loadConfig(MIGRATE_ENV, 'migrate');
    expect(cfg).toEqual(BASE_CONFIG);
    expect('platformAdapter' in cfg).toBe(false);
    expect('integrationServiceCredential' in cfg).toBe(false);
    expect('metaAppSecret' in cfg.webhook).toBe(false);
    expect('metaVerifyToken' in cfg.webhook).toBe(false);
  });

  it('api loads with its three secrets', () => {
    const cfg = loadConfig(API_ENV, 'api');
    expect(cfg).toEqual({
      ...BASE_CONFIG,
      webhook: API_WEBHOOK,
      managementAuth: { secrets: [GATEWAY_SECRET] },
    });
    expect('platformAdapter' in cfg).toBe(false);
  });

  it('worker loads with PLATFORM_ADAPTER=fake and no gateway secrets', () => {
    const cfg = loadConfig(WORKER_ENV, 'worker');
    expect(cfg).toEqual({ ...BASE_CONFIG, platformAdapter: 'fake' });
    expect(cfg.managementAuth.secrets).toEqual([]);
    expect('integrationServiceCredential' in cfg).toBe(false);
    expect('metaAppSecret' in cfg.webhook).toBe(false);
  });

  it('dev loads with both the api and the worker variables', () => {
    const cfg = loadConfig(DEV_ENV, 'dev');
    expect(cfg).toEqual({
      ...BASE_CONFIG,
      webhook: API_WEBHOOK,
      managementAuth: { secrets: [GATEWAY_SECRET] },
      platformAdapter: 'fake',
    });
  });

  it('the default already-replied pattern is case-insensitive', () => {
    const pattern = loadConfig(MIGRATE_ENV, 'migrate').alreadyRepliedPattern;
    expect(pattern.flags).toBe('i');
    expect(pattern.source).toBe('already (been )?replied');
    expect(pattern.test('Already Been Replied to')).toBe(true);
    expect(pattern.test('already replied')).toBe(true);
    expect(pattern.test('replied')).toBe(false);
  });

  it('an empty string counts as unset, so the default applies', () => {
    const cfg = loadConfig(
      { ...MIGRATE_ENV, API_PORT: '', LOG_LEVEL: '', SUBSCRIPTION_FIELDS: '' },
      'migrate',
    );
    expect(cfg.apiPort).toBe(3000);
    expect(cfg.logLevel).toBe('info');
    expect(cfg.subscriptionFields).toEqual(['comments', 'messages']);
  });

  it('unrelated environment variables are ignored', () => {
    expect(loadConfig({ ...MIGRATE_ENV, PATH: '/usr/bin', HOME: '/root' }, 'migrate')).toEqual(
      BASE_CONFIG,
    );
  });

  it('every variable maps to its own field', () => {
    const env: Env = {
      ...DEV_ENV,
      ...DISTINCT_NUMERIC,
      LOG_LEVEL: 'debug',
      PLATFORM_ADAPTER: 'instagram',
      INTEGRATION_SERVICE_CREDENTIAL: SERVICE_CREDENTIAL,
      GATEWAY_TOKEN_SECRET_PREVIOUS: PREVIOUS_SECRET,
      SUBSCRIPTION_FIELDS: 'comments',
      ALREADY_REPLIED_PATTERN: 'duplicate reply',
    };
    expect(loadConfig(env, 'dev')).toEqual({
      databaseUrl: DB_URL,
      logLevel: 'debug',
      apiPort: 3001,
      workerHealthPort: 3003,
      pools: {
        ingestMax: 11,
        managementMax: 6,
        workerMax: 10,
        ingestConnectionTimeoutMs: 1006,
        ingestStatementTimeoutMs: 2007,
      },
      webhook: {
        metaAppSecret: APP_SECRET,
        metaVerifyToken: VERIFY_TOKEN,
        bodyLimit: 1048584,
      },
      managementAuth: { secrets: [GATEWAY_SECRET, PREVIOUS_SECRET] },
      readinessDrainWaitMs: 5009,
      runner: {
        concurrency: 14,
        leaseMs: 60011,
        heartbeatMs: 20012,
        wallCapMs: 300013,
        pollMinMs: 264,
        pollMaxMs: 2015,
        drainTimeoutMs: 25016,
        drainAbortMarginMs: 5017,
      },
      adapterTimeoutMs: 10018,
      skewMarginMs: 5019,
      buckets: { prCapacity: 40, prRefillPerHour: 721, sendCapacity: 32, sendRefillPerSecond: 25 },
      defaultThrottlePauseMs: 300024,
      abuse1996PauseMs: 900025,
      halfRateMs: 86400026,
      usagePauseThreshold: 73,
      inactiveRescheduleMs: 300028,
      ambiguousDmDelayMs: 60029,
      ambiguousReplyDelayMs: 30030,
      promotionQuietMs: 30031,
      promptSendLagMs: 3600032,
      waitQueueCap: 36,
      alreadyRepliedPattern: /duplicate reply/i,
      platformAdapter: 'instagram',
      integrationServiceCredential: SERVICE_CREDENTIAL,
      subscriptionFields: ['comments'],
      tickerIntervalMs: 60034,
      samplerIntervalMs: 30035,
      sweepBudgetMs: 240036,
      sweepBatch: 1037,
    });
  });
});

const MISSING_REQUIRED: { role: Role; env: Env; name: string }[] = [
  { role: 'api', env: API_ENV, name: 'META_APP_SECRET' },
  { role: 'api', env: API_ENV, name: 'META_VERIFY_TOKEN' },
  { role: 'api', env: API_ENV, name: 'GATEWAY_TOKEN_SECRET' },
  { role: 'api', env: API_ENV, name: 'DATABASE_URL' },
  { role: 'worker', env: WORKER_ENV, name: 'PLATFORM_ADAPTER' },
  { role: 'worker', env: WORKER_ENV, name: 'DATABASE_URL' },
  { role: 'migrate', env: MIGRATE_ENV, name: 'DATABASE_URL' },
  { role: 'dev', env: DEV_ENV, name: 'META_APP_SECRET' },
  { role: 'dev', env: DEV_ENV, name: 'META_VERIFY_TOKEN' },
  { role: 'dev', env: DEV_ENV, name: 'GATEWAY_TOKEN_SECRET' },
  { role: 'dev', env: DEV_ENV, name: 'PLATFORM_ADAPTER' },
  { role: 'dev', env: DEV_ENV, name: 'DATABASE_URL' },
];

describe(`${ADR_0007_ROW_9}: missing and invalid values`, () => {
  it.each(MISSING_REQUIRED)(
    '$role: a missing $name is named in the error and no value leaks',
    ({ role, env, name }) => {
      const err = catchConfigError(without(env, name), role);
      expect(err.variables).toEqual([name]);
      expect(err.message).toContain(`${name} is required`);
      expectNoSecrets(err);
    },
  );

  it('an empty required secret counts as missing', () => {
    const err = catchConfigError({ ...API_ENV, META_APP_SECRET: '' }, 'api');
    expect(err.variables).toEqual(['META_APP_SECRET']);
    expect(err.message).toContain('META_APP_SECRET is required');
  });

  it('an empty platform adapter counts as missing for the worker', () => {
    const err = catchConfigError({ ...WORKER_ENV, PLATFORM_ADAPTER: '' }, 'worker');
    expect(err.variables).toEqual(['PLATFORM_ADAPTER']);
    expect(err.message).toContain('PLATFORM_ADAPTER is required');
  });

  it('role-specific variables are not required by other roles', () => {
    expect(catchConfigError(MIGRATE_ENV, 'worker').variables).toEqual(['PLATFORM_ADAPTER']);
    expect(() => loadConfig(WORKER_ENV, 'worker')).not.toThrow();
    expect(() => loadConfig(MIGRATE_ENV, 'migrate')).not.toThrow();
  });

  it('every missing variable is reported at once', () => {
    const err = catchConfigError({}, 'dev');
    expect(err.variables.toSorted()).toEqual([
      'DATABASE_URL',
      'GATEWAY_TOKEN_SECRET',
      'META_APP_SECRET',
      'META_VERIFY_TOKEN',
      'PLATFORM_ADAPTER',
    ]);
  });

  it.each(NUMERIC_VARS)('an invalid number in %s names that variable', (name) => {
    const err = catchConfigError({ ...DEV_ENV, [name]: 'abc' }, 'dev');
    expect(err.variables).toEqual([name]);
    expect(err.message).toContain(name);
    expect(err.message).not.toContain('abc');
  });

  it.each(['abc', '1.5', '-1', '0', '1e3', '0x10', ' 5', '99999999999999999999'])(
    'API_PORT=%j is rejected as a malformed port',
    (value) => {
      const err = catchConfigError({ ...MIGRATE_ENV, API_PORT: value }, 'migrate');
      expect(err.variables).toEqual(['API_PORT']);
      expect(err.message).toContain('API_PORT must be an integer from 1 to 65535');
    },
  );

  it.each(['0', '1.5', '-1', '1e3'])(
    'LEASE_MS=%j is rejected as not a positive integer',
    (value) => {
      const err = catchConfigError({ ...MIGRATE_ENV, LEASE_MS: value }, 'migrate');
      expect(err.variables).toEqual(['LEASE_MS']);
      expect(err.message).toContain('LEASE_MS must be a positive integer');
    },
  );

  it('a port accepts 65535 and rejects 65536', () => {
    expect(loadConfig({ ...MIGRATE_ENV, API_PORT: '65535' }, 'migrate').apiPort).toBe(65535);
    const err = catchConfigError({ ...MIGRATE_ENV, WORKER_HEALTH_PORT: '65536' }, 'migrate');
    expect(err.variables).toEqual(['WORKER_HEALTH_PORT']);
    expect(err.message).toContain('WORKER_HEALTH_PORT must be an integer from 1 to 65535');
  });

  it('the usage pause threshold is a percentage from 1 to 100', () => {
    const at = (v: string): number =>
      loadConfig({ ...MIGRATE_ENV, USAGE_PAUSE_THRESHOLD: v }, 'migrate').usagePauseThreshold;
    expect(at('1')).toBe(1);
    expect(at('100')).toBe(100);
    for (const bad of ['0', '101']) {
      const err = catchConfigError({ ...MIGRATE_ENV, USAGE_PAUSE_THRESHOLD: bad }, 'migrate');
      expect(err.variables).toEqual(['USAGE_PAUSE_THRESHOLD']);
      expect(err.message).toContain('USAGE_PAUSE_THRESHOLD must be an integer from 1 to 100');
    }
  });

  it('an unknown log level is rejected', () => {
    const err = catchConfigError({ ...MIGRATE_ENV, LOG_LEVEL: 'verbose' }, 'migrate');
    expect(err.variables).toEqual(['LOG_LEVEL']);
    expect(err.message).toContain(
      'LOG_LEVEL must be one of fatal, error, warn, info, debug, trace, silent',
    );
  });

  it('an invalid already-replied pattern is named without its text', () => {
    const err = catchConfigError(
      { ...MIGRATE_ENV, ALREADY_REPLIED_PATTERN: 'leak-pattern(' },
      'migrate',
    );
    expect(err.variables).toEqual(['ALREADY_REPLIED_PATTERN']);
    expect(err.message).toContain('ALREADY_REPLIED_PATTERN must be a valid regular expression');
    expect(err.message).not.toContain('leak-pattern');
  });

  it('a custom already-replied pattern is case-insensitive', () => {
    const cfg = loadConfig(
      { ...MIGRATE_ENV, ALREADY_REPLIED_PATTERN: 'duplicate reply' },
      'migrate',
    );
    expect(cfg.alreadyRepliedPattern.test('DUPLICATE REPLY')).toBe(true);
  });

  // api does not need PLATFORM_ADAPTER, but a bad value is a bad deploy for every role.
  it.each([
    { role: 'worker', env: MIGRATE_ENV },
    { role: 'api', env: API_ENV },
  ] satisfies { role: Role; env: Env }[])(
    '$role: an unknown platform adapter is rejected',
    ({ role, env }) => {
      const err = catchConfigError({ ...env, PLATFORM_ADAPTER: 'bogus' }, role);
      expect(err.variables).toEqual(['PLATFORM_ADAPTER']);
      expect(err.message).toContain('PLATFORM_ADAPTER must be one of fake, instagram');
    },
  );

  it.each([
    { role: 'worker', env: WORKER_ENV },
    { role: 'dev', env: DEV_ENV },
  ] satisfies { role: Role; env: Env }[])(
    '$role: the instagram adapter needs the integration service credential',
    ({ role, env }) => {
      const err = catchConfigError({ ...env, PLATFORM_ADAPTER: 'instagram' }, role);
      expect(err.variables).toEqual(['INTEGRATION_SERVICE_CREDENTIAL']);
      expect(err.message).toContain(
        'INTEGRATION_SERVICE_CREDENTIAL is required when PLATFORM_ADAPTER is instagram',
      );
      expectNoSecrets(err);
    },
  );

  it('the instagram adapter with a credential loads', () => {
    const cfg = loadConfig(
      {
        ...WORKER_ENV,
        PLATFORM_ADAPTER: 'instagram',
        INTEGRATION_SERVICE_CREDENTIAL: SERVICE_CREDENTIAL,
      },
      'worker',
    );
    expect(cfg.platformAdapter).toBe('instagram');
    expect(cfg.integrationServiceCredential).toBe(SERVICE_CREDENTIAL);
  });

  it('subscription fields are trimmed and empty items dropped', () => {
    const fields = (v: string): string[] =>
      loadConfig({ ...MIGRATE_ENV, SUBSCRIPTION_FIELDS: v }, 'migrate').subscriptionFields;
    expect(fields(' comments , messages ,')).toEqual(['comments', 'messages']);
    expect(fields('comments')).toEqual(['comments']);
  });

  it('an empty subscription list is rejected', () => {
    const err = catchConfigError({ ...MIGRATE_ENV, SUBSCRIPTION_FIELDS: ',' }, 'migrate');
    expect(err.variables).toEqual(['SUBSCRIPTION_FIELDS']);
    expect(err.message).toContain('SUBSCRIPTION_FIELDS must list at least one field');
  });

  it('secret values never appear in an error message', () => {
    const err = catchConfigError(
      {
        ...DEV_ENV,
        INTEGRATION_SERVICE_CREDENTIAL: SERVICE_CREDENTIAL,
        GATEWAY_TOKEN_SECRET_PREVIOUS: PREVIOUS_SECRET,
        LOG_LEVEL: 'verbose',
        API_PORT: 'abc',
      },
      'dev',
    );
    expect(err.variables).toEqual(['LOG_LEVEL', 'API_PORT']);
    expectNoSecrets(err);
  });

  it('ConfigError is an Error subclass with a stable name', () => {
    const err = catchConfigError({}, 'migrate');
    expect(err).toBeInstanceOf(Error);
    expect(err.name).toBe('ConfigError');
    expect(err.message).toBe('Invalid configuration: DATABASE_URL is required');
  });
});

const ADR_0001_LEASE =
  'ADR-0001 Lease: "lease >= adapter timeout + commit margin. Defaults: adapter HTTP timeout 10 s, lease 60 s, heartbeat every 20 s"';

const ORDERED_PAIRS: { name: string; bound: string; reason: string; equalAllowed: boolean }[] = [
  {
    name: 'HEARTBEAT_MS',
    bound: 'LEASE_MS',
    reason: 'must be less than LEASE_MS',
    equalAllowed: false,
  },
  {
    name: 'ADAPTER_TIMEOUT_MS',
    bound: 'LEASE_MS',
    reason: 'must be less than LEASE_MS',
    equalAllowed: false,
  },
  {
    name: 'POLL_MIN_MS',
    bound: 'POLL_MAX_MS',
    reason: 'must not exceed POLL_MAX_MS',
    equalAllowed: true,
  },
  {
    name: 'DRAIN_ABORT_MARGIN_MS',
    bound: 'DRAIN_TIMEOUT_MS',
    reason: 'must be less than DRAIN_TIMEOUT_MS',
    equalAllowed: false,
  },
];

describe(`${ADR_0001_LEASE}: ordered durations`, () => {
  it.each(ORDERED_PAIRS)(
    '$name above $bound is rejected naming $name without values',
    ({ name, bound, reason }) => {
      const err = catchConfigError(
        { ...MIGRATE_ENV, [name]: '70001', [bound]: '70000' },
        'migrate',
      );
      expect(err.variables).toEqual([name]);
      expect(err.message).toContain(`${name} ${reason}`);
      expect(err.message).not.toContain('70001');
      expect(err.message).not.toContain('70000');
    },
  );

  it.each(ORDERED_PAIRS.filter((pair) => !pair.equalAllowed))(
    '$name equal to $bound is rejected',
    ({ name, bound, reason }) => {
      const err = catchConfigError(
        { ...MIGRATE_ENV, [name]: '70000', [bound]: '70000' },
        'migrate',
      );
      expect(err.variables).toEqual([name]);
      expect(err.message).toContain(`${name} ${reason}`);
    },
  );

  it.each(ORDERED_PAIRS.filter((pair) => pair.equalAllowed))(
    '$name equal to $bound loads',
    ({ name, bound }) => {
      expect(() =>
        loadConfig({ ...MIGRATE_ENV, [name]: '70000', [bound]: '70000' }, 'migrate'),
      ).not.toThrow();
    },
  );

  it.each(ORDERED_PAIRS)('$name just below $bound loads', ({ name, bound }) => {
    expect(() =>
      loadConfig({ ...MIGRATE_ENV, [name]: '69999', [bound]: '70000' }, 'migrate'),
    ).not.toThrow();
  });

  it('the default durations satisfy every ordering', () => {
    const { runner, adapterTimeoutMs } = loadConfig(DEV_ENV, 'dev');
    expect(runner.heartbeatMs).toBeLessThan(runner.leaseMs);
    expect(adapterTimeoutMs).toBeLessThan(runner.leaseMs);
    expect(runner.pollMinMs).toBeLessThanOrEqual(runner.pollMaxMs);
    expect(runner.drainAbortMarginMs).toBeLessThan(runner.drainTimeoutMs);
  });

  it('every broken ordering is reported at once', () => {
    const err = catchConfigError(
      { ...MIGRATE_ENV, LEASE_MS: '1000', POLL_MIN_MS: '3000', DRAIN_TIMEOUT_MS: '5000' },
      'migrate',
    );
    expect(err.variables).toEqual([
      'HEARTBEAT_MS',
      'ADAPTER_TIMEOUT_MS',
      'POLL_MIN_MS',
      'DRAIN_ABORT_MARGIN_MS',
    ]);
  });
});

describe('Node timer limit on durations', () => {
  it('a duration accepts 2147483647 ms and rejects 2147483648 ms', () => {
    const cfg = loadConfig({ ...MIGRATE_ENV, SWEEP_BUDGET_MS: '2147483647' }, 'migrate');
    expect(cfg.sweepBudgetMs).toBe(2147483647);
    const err = catchConfigError({ ...MIGRATE_ENV, SWEEP_BUDGET_MS: '2147483648' }, 'migrate');
    expect(err.variables).toEqual(['SWEEP_BUDGET_MS']);
    expect(err.message).toContain('SWEEP_BUDGET_MS must be a positive integer');
  });

  it('LEASE_MS above the timer limit is rejected naming LEASE_MS', () => {
    const err = catchConfigError({ ...MIGRATE_ENV, LEASE_MS: '2147483648' }, 'migrate');
    expect(err.variables).toEqual(['LEASE_MS']);
  });

  it('non-duration numbers keep their safe-integer ceiling', () => {
    const cfg = loadConfig({ ...MIGRATE_ENV, SWEEP_BATCH: '2147483648' }, 'migrate');
    expect(cfg.sweepBatch).toBe(2147483648);
  });
});

describe(`${ADR_0007_ROW_14}: gateway secret rotation`, () => {
  it('the previous secret follows the current one', () => {
    const cfg = loadConfig({ ...API_ENV, GATEWAY_TOKEN_SECRET_PREVIOUS: PREVIOUS_SECRET }, 'api');
    expect(cfg.managementAuth.secrets).toEqual([GATEWAY_SECRET, PREVIOUS_SECRET]);
  });

  it('no previous secret gives one secret', () => {
    expect(loadConfig(API_ENV, 'api').managementAuth.secrets).toEqual([GATEWAY_SECRET]);
  });

  it('an empty previous secret counts as unset', () => {
    const cfg = loadConfig({ ...API_ENV, GATEWAY_TOKEN_SECRET_PREVIOUS: '' }, 'api');
    expect(cfg.managementAuth.secrets).toEqual([GATEWAY_SECRET]);
  });

  it('a previous secret without a current one is rejected', () => {
    const err = catchConfigError(
      { ...WORKER_ENV, GATEWAY_TOKEN_SECRET_PREVIOUS: PREVIOUS_SECRET },
      'worker',
    );
    expect(err.variables).toEqual(['GATEWAY_TOKEN_SECRET']);
    expect(err.message).toContain(
      'GATEWAY_TOKEN_SECRET is required when GATEWAY_TOKEN_SECRET_PREVIOUS is set',
    );
    expectNoSecrets(err);
  });
});

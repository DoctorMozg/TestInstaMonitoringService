import { randomUUID } from 'node:crypto';
import { createServer } from 'node:http';
import type pg from 'pg';
import type { Logger } from 'pino';
import { STEP_TYPES } from '#automations/steps';
import type { Clock } from '#clock/clock';
import { createDb } from '#db/connection';
import { CHANNELS, JOB_KIND_VALUES, SEND_STATES } from '#db/enums';
import { ENGINE_EXECUTORS } from '#engine/executors/index';
import { assertSameStepKeys } from '#engine/registry';
import { DEAD_REASONS, SEND_KINDS } from '#jobs/kinds';
import { createRunner } from '#jobs/runner';
import { createFakePlatform } from '#platform/fake/fake-platform';
import type { PlatformGateway } from '#platform/port/gateway';
import { initMetricLabels, registry } from '#shared/metrics';
import type { Config } from './config.ts';
import { createJobHandlers, registerAllOnDead } from './handlers.ts';
import { manageWorkerPool } from './worker-pool.ts';

const prefix = `${randomUUID().slice(0, 8)}-`;
let gatewaySequence = 0;

export function assertSendHooks(registered: readonly string[]): void {
  const missing = SEND_KINDS.filter((kind) => !registered.includes(kind));
  if (missing.length > 0) throw new Error(`missing send onDead hooks: ${missing.join(', ')}`);
}

export function createGateway(config: Config, clock: Clock): PlatformGateway {
  if (config.platformAdapter === 'fake') {
    return createFakePlatform({
      clock,
      alreadyRepliedPattern: config.alreadyRepliedPattern,
      idPrefix: `${prefix}${String(++gatewaySequence)}-`,
    }).gateway;
  }
  if (config.platformAdapter === 'instagram')
    throw new Error('ExistingIntegration adapter is not built');
  throw new Error('PLATFORM_ADAPTER is required');
}

export async function buildWorker(deps: {
  config: Config;
  pool: pg.Pool;
  clock: Clock;
  log: Logger;
  gateway: PlatformGateway;
  executorKeys?: readonly string[];
}): Promise<{ start(): void; shutdown(): Promise<void>; healthPort: number }> {
  const { config, pool, clock, log, gateway } = deps;
  pool.on('error', (err: Error) =>
    log.error({ pool: 'worker', errorClass: err.name }, 'idle pool error'),
  );
  assertSameStepKeys(STEP_TYPES, deps.executorKeys ?? Object.keys(ENGINE_EXECUTORS));
  initMetricLabels({
    sendStates: SEND_STATES,
    channels: CHANNELS,
    jobKinds: JOB_KIND_VALUES,
    deadReasons: DEAD_REASONS,
  });
  const hooks = registerAllOnDead({ log, config, clock });
  assertSendHooks([...hooks.keys()]);
  const managedPool = manageWorkerPool(pool, log);
  const db = createDb(pool);
  const runner = createRunner({
    db,
    clock,
    log,
    hooks,
    handlers: createJobHandlers({ db, clock, log, gateway, config, hooks }),
    ...config.runner,
  });
  const server = createServer((req, res) => {
    if (req.url === '/healthz') {
      res.writeHead(200, { 'content-type': 'application/json' }).end('{"status":"ok"}');
    } else if (req.url === '/metrics') {
      void registry.metrics().then(
        (body) => res.writeHead(200, { 'content-type': registry.contentType }).end(body),
        (err: unknown) => {
          log.error({ errorClass: err instanceof Error ? err.name : typeof err }, 'metrics failed');
          res.writeHead(500).end();
        },
      );
    } else res.writeHead(404).end();
  });
  await new Promise<void>((resolve, reject) => {
    server.once('error', reject);
    server.listen(config.workerHealthPort, '0.0.0.0', () => {
      server.off('error', reject);
      resolve();
    });
  });
  server.on('error', (err: Error) =>
    log.error({ errorClass: err.name }, 'worker health server error'),
  );
  const address = server.address();
  if (address === null || typeof address === 'string')
    throw new Error('worker health server has no port');
  let closing: Promise<void> | undefined;
  function shutdown(): Promise<void> {
    closing ??= (async () => {
      try {
        await runner.drain(config.runner.drainTimeoutMs, config.runner.drainAbortMarginMs);
      } finally {
        try {
          const closed = new Promise<void>((resolve, reject) =>
            server.close((err) => (err ? reject(err) : resolve())),
          );
          server.closeAllConnections();
          await closed;
        } finally {
          await managedPool.close();
        }
      }
    })();
    return closing;
  }
  return { start: () => runner.start(), shutdown, healthPort: address.port };
}

import { setTimeout as delay } from 'node:timers/promises';
import Fastify, { type FastifyBaseLogger, type FastifyInstance } from 'fastify';
import type pg from 'pg';
import type { Logger } from 'pino';
import type { Clock } from '#clock/clock';
import { createDb } from '#db/connection';
import { CHANNELS, JOB_KIND_VALUES, SEND_STATES } from '#db/enums';
import { DEAD_REASONS } from '#jobs/kinds';
import { webhookPlugin } from '#ingest/plugin';
import { createAutomationRoutes } from '#management/automations-routes';
import { managementPlugin } from '#management/plugin';
import { initMetricLabels, registry } from '#shared/metrics';
import type { Config } from './config.ts';

export async function buildApi(deps: {
  config: Config;
  pools: { ingest: pg.Pool; management: pg.Pool };
  clock: Clock;
  log: Logger;
}): Promise<{ app: FastifyInstance; shutdown(): Promise<void>; isDraining(): boolean }> {
  const { config, pools, clock, log } = deps;
  const appSecret = config.webhook.metaAppSecret;
  const verifyToken = config.webhook.metaVerifyToken;
  if (!appSecret) throw new Error('META_APP_SECRET is required');
  if (!verifyToken) throw new Error('META_VERIFY_TOKEN is required');

  for (const [name, pool] of Object.entries(pools)) {
    pool.on('error', (err: Error) =>
      log.error({ pool: name, errorClass: err.name }, 'idle pool error'),
    );
  }
  initMetricLabels({
    sendStates: SEND_STATES,
    channels: CHANNELS,
    jobKinds: JOB_KIND_VALUES,
    deadReasons: DEAD_REASONS,
  });
  const app = Fastify({ loggerInstance: log as FastifyBaseLogger });
  let draining = false;
  let closing: Promise<void> | undefined;
  app.get('/healthz', async () => ({ status: 'ok' }));
  app.get('/readyz', async (_request, reply) =>
    reply.code(draining ? 503 : 200).send({ status: draining ? 'draining' : 'ready' }),
  );
  app.get('/metrics', async (_request, reply) =>
    reply.type(registry.contentType).send(await registry.metrics()),
  );
  void app.register(webhookPlugin, {
    db: createDb(pools.ingest),
    clock,
    log,
    appSecret,
    verifyToken,
    bodyLimit: config.webhook.bodyLimit,
    statementTimeoutMs: config.pools.ingestStatementTimeoutMs,
  });
  void app.register(managementPlugin, {
    routes: [
      createAutomationRoutes({
        db: createDb(pools.management),
        clock,
        log,
        buckets: config.buckets,
      }),
    ],
    secrets: config.managementAuth.secrets,
    clock,
  });

  function shutdown(): Promise<void> {
    closing ??= (async () => {
      draining = true;
      log.info('API draining');
      await delay(config.readinessDrainWaitMs);
      try {
        await app.close();
      } finally {
        await Promise.all([pools.ingest.end(), pools.management.end()]);
      }
    })();
    return closing;
  }
  return { app, shutdown, isDraining: () => draining };
}

import { systemClock } from '#clock/clock';
import { buildApi } from './api-app.ts';
import { ConfigError, loadConfig } from './config.ts';
import { createLogger } from './logger.ts';
import { createPools } from './pools.ts';
import {
  buildWorker,
  createGateway,
  observeWorkerPool,
  WorkerShutdownTimeout,
} from './worker-app.ts';

async function main(): Promise<void> {
  const config = loadConfig(process.env, 'dev');
  const log = createLogger({ level: config.logLevel });
  const gateway = createGateway(config, systemClock);
  const { ingest, management, worker: pool } = createPools(config, 'dev');
  if (ingest === undefined || management === undefined || pool === undefined)
    throw new Error('dev pools are missing');
  observeWorkerPool(pool, log);
  let api: Awaited<ReturnType<typeof buildApi>> | undefined;
  let worker: Awaited<ReturnType<typeof buildWorker>> | undefined;
  const workerPool = pool;
  function shutdownWorker(): Promise<void> {
    const shutdown = worker === undefined ? workerPool.end() : worker.shutdown();
    return shutdown.catch((err: unknown) => {
      if (err instanceof WorkerShutdownTimeout) {
        log.error({ errorClass: err.name }, 'dev worker shutdown timed out');
        process.exit(1);
      }
      throw err;
    });
  }
  try {
    api = await buildApi({ config, pools: { ingest, management }, clock: systemClock, log });
    worker = await buildWorker({ config, pool, clock: systemClock, log, gateway });
    await api.app.listen({ port: config.apiPort, host: '0.0.0.0' });
    worker.start();
  } catch (err) {
    await Promise.allSettled([
      api === undefined ? Promise.all([ingest.end(), management.end()]) : api.shutdown(),
      shutdownWorker(),
    ]);
    throw err;
  }
  const runningApi = api;
  process.once('SIGTERM', () => {
    void Promise.all([runningApi.shutdown(), shutdownWorker()]).then(
      () => {
        process.exitCode = 0;
      },
      (err: unknown) => {
        log.error(
          { errorClass: err instanceof Error ? err.name : typeof err },
          'dev shutdown failed',
        );
        process.exitCode = 1;
      },
    );
  });
}
if (import.meta.main) {
  try {
    await main();
  } catch (err) {
    createLogger({ level: 'info' }).error(
      {
        errorClass: err instanceof Error ? err.name : typeof err,
        ...(err instanceof Error ? { cause: err.message } : {}),
        ...(err instanceof ConfigError ? { variables: err.variables } : {}),
      },
      'dev startup failed',
    );
    process.exitCode = 1;
  }
}

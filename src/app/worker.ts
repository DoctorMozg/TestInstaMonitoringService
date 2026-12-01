import { systemClock } from '#clock/clock';
import { ConfigError, loadConfig } from './config.ts';
import { createLogger } from './logger.ts';
import { createPools } from './pools.ts';
import { buildWorker, createGateway, WorkerShutdownTimeout } from './worker-app.ts';

async function main(): Promise<void> {
  const config = loadConfig(process.env, 'worker');
  const log = createLogger({ level: config.logLevel });
  const gateway = createGateway(config, systemClock);
  const { worker: pool } = createPools(config, 'worker');
  if (pool === undefined) throw new Error('worker pool is missing');
  let worker: Awaited<ReturnType<typeof buildWorker>>;
  try {
    worker = await buildWorker({ config, pool, clock: systemClock, log, gateway });
  } catch (err) {
    await pool.end();
    throw err;
  }
  process.once('SIGTERM', () => {
    void worker.shutdown().then(
      () => {
        process.exitCode = 0;
      },
      (err: unknown) => {
        log.error(
          { errorClass: err instanceof Error ? err.name : typeof err },
          'worker shutdown failed',
        );
        if (err instanceof WorkerShutdownTimeout) process.exit(1);
        process.exitCode = 1;
      },
    );
  });
  worker.start();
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
      'worker startup failed',
    );
    process.exitCode = 1;
  }
}

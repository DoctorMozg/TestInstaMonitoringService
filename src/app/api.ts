import { systemClock } from '#clock/clock';
import { buildApi } from './api-app.ts';
import { ConfigError, loadConfig } from './config.ts';
import { createLogger } from './logger.ts';
import { createPools } from './pools.ts';

async function main(): Promise<void> {
  const config = loadConfig(process.env, 'api');
  const log = createLogger({ level: config.logLevel });
  const { ingest, management } = createPools(config, 'api');
  if (ingest === undefined || management === undefined) throw new Error('API pools are missing');
  const api = await buildApi({ config, pools: { ingest, management }, clock: systemClock, log });
  process.once('SIGTERM', () => {
    void api.shutdown().then(
      () => {
        process.exitCode = 0;
      },
      (err: unknown) => {
        log.error(
          { errorClass: err instanceof Error ? err.name : typeof err },
          'API shutdown failed',
        );
        process.exitCode = 1;
      },
    );
  });
  try {
    await api.app.listen({ port: config.apiPort, host: '0.0.0.0' });
  } catch (err) {
    await api.shutdown();
    throw err;
  }
}

if (import.meta.main) {
  try {
    await main();
  } catch (err) {
    createLogger({ level: 'info' }).error(
      {
        errorClass: err instanceof Error ? err.name : typeof err,
        ...(err instanceof ConfigError ? { variables: err.variables } : {}),
      },
      'API startup failed',
    );
    process.exitCode = 1;
  }
}

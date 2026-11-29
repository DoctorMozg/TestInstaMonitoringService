import pg from 'pg';
import type { Config, Role } from './config.ts';

function ingestPool(config: Config): pg.Pool {
  return new pg.Pool({
    connectionString: config.databaseUrl,
    max: config.pools.ingestMax,
    connectionTimeoutMillis: config.pools.ingestConnectionTimeoutMs,
  });
}

// Management and worker pools keep pg's default checkout timeout (ADR-0006 Pools).
function managementPool(config: Config): pg.Pool {
  return new pg.Pool({ connectionString: config.databaseUrl, max: config.pools.managementMax });
}

function workerPool(config: Config, max: number): pg.Pool {
  return new pg.Pool({ connectionString: config.databaseUrl, max });
}

// Callers must attach pool.on('error', ...) to each pool: pg emits idle-client errors, which
// crash the process unhandled, and this function has no logger to report them.
export function createPools(
  config: Config,
  role: Role,
): { ingest?: pg.Pool; management?: pg.Pool; worker?: pg.Pool } {
  switch (role) {
    case 'api':
      return { ingest: ingestPool(config), management: managementPool(config) };
    case 'worker':
      return { worker: workerPool(config, config.pools.workerMax) };
    case 'migrate':
      // Migrations run serially, so one connection is enough.
      return { worker: workerPool(config, 1) };
    case 'dev':
      return {
        ingest: ingestPool(config),
        management: managementPool(config),
        worker: workerPool(config, config.pools.workerMax),
      };
  }
}

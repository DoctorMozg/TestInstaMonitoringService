import { PostgreSqlContainer } from '@testcontainers/postgresql';
import { PG_IMAGE } from '../tests/support/pg-image.ts';
import {
  freePort,
  processEnv,
  startProcess,
  stopProcess,
  waitExit,
  waitHealthy,
  type ProcessHandle,
} from '../tests/e2e/processes.ts';

async function main(): Promise<void> {
  console.log(`Node ${process.versions.node}`);
  const parts = process.versions.node.split('.').map(Number);
  const [major = 0, minor = 0, patch = 0] = parts;
  if (major < 24 || (major === 24 && (minor < 22 || (minor === 22 && patch < 3)))) {
    console.warn('Node >=24.22.3 is required.');
  }
  const container = await new PostgreSqlContainer(PG_IMAGE).start();
  const children: ProcessHandle[] = [];
  try {
    const apiPort = await freePort();
    let workerPort = await freePort();
    while (workerPort === apiPort) workerPort = await freePort();
    const env = processEnv(container.getConnectionUri(), apiPort, workerPort);
    const migration = startProcess('src/app/migrate.ts', env);
    children.push(migration);
    await waitExit(migration, 30000);
    const api = startProcess('src/app/api.ts', env);
    const worker = startProcess('src/app/worker.ts', env);
    children.push(api, worker);
    await Promise.all([waitHealthy(api, apiPort), waitHealthy(worker, workerPort)]);
    await Promise.all([stopProcess(api), stopProcess(worker)]);
    console.log('API and worker start checks passed');
  } finally {
    await Promise.allSettled(
      children.map(async (child) => {
        if (child.child.exitCode === null && child.child.signalCode === null)
          await stopProcess(child);
      }),
    );
    await container.stop();
  }
}

try {
  await main();
} catch (err) {
  console.error(err);
  process.exitCode = 1;
}

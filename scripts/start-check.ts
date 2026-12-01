import { PostgreSqlContainer } from '@testcontainers/postgresql';
import { PG_IMAGE } from '../tests/support/pg-image.ts';
import {
  cleanup,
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
  let failure: unknown;
  try {
    const apiPort = await freePort();
    let workerPort = await freePort();
    while (workerPort === apiPort) workerPort = await freePort();
    const env = processEnv(container.getConnectionUri(), apiPort, workerPort);
    const migration = startProcess('src/app/migrate.ts', env, { observeListening: false });
    children.push(migration);
    await waitExit(migration, 30000);
    for (const observeListening of [false, true]) {
      const api = startProcess('src/app/api.ts', env, { observeListening });
      children.push(api);
      const worker = startProcess('src/app/worker.ts', env, { observeListening });
      children.push(worker);
      await Promise.all([waitHealthy(api, apiPort), waitHealthy(worker, workerPort)]);
      await cleanup([async () => stopProcess(api), async () => stopProcess(worker)]);
    }
    console.log('API and worker start checks passed');
  } catch (err) {
    failure = err;
  } finally {
    await cleanup(
      [
        async () =>
          cleanup(
            children.map((child) => async () => {
              if (child.child.exitCode === null && child.child.signalCode === null)
                await stopProcess(child);
            }),
          ),
        async () => {
          await container.stop();
        },
      ],
      failure,
    );
  }
}

try {
  await main();
} catch (err) {
  console.error(err);
  process.exitCode = 1;
}

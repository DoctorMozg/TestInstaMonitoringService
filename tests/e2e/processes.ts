import { spawn, type ChildProcessWithoutNullStreams } from 'node:child_process';
import { createServer } from 'node:net';
import { setTimeout as delay } from 'node:timers/promises';

export const APP_SECRET = 'test-meta-app-secret';
export const TOKEN_SECRET = 'test-gateway-token-secret';

export interface ProcessHandle {
  child: ChildProcessWithoutNullStreams;
  output(): string;
  exited: Promise<{ code: number | null; signal: NodeJS.Signals | null }>;
}

export function startProcess(script: string, env: NodeJS.ProcessEnv): ProcessHandle {
  const child = spawn(process.execPath, [script], { env: { ...process.env, ...env } });
  let output = '';
  child.stdout.on('data', (data: Buffer) => {
    output = (output + data.toString()).slice(-20000);
  });
  child.stderr.on('data', (data: Buffer) => {
    output = (output + data.toString()).slice(-20000);
  });
  const exited = new Promise<{ code: number | null; signal: NodeJS.Signals | null }>(
    (resolve, reject) => {
      child.once('error', reject);
      child.once('exit', (code, signal) => resolve({ code, signal }));
    },
  );
  return { child, output: () => output, exited };
}

export async function freePort(): Promise<number> {
  const server = createServer();
  await new Promise<void>((resolve, reject) => {
    server.once('error', reject);
    server.listen(0, '127.0.0.1', resolve);
  });
  const address = server.address();
  if (address === null || typeof address === 'string') throw new Error('freePort: no TCP address');
  await new Promise<void>((resolve, reject) =>
    server.close((err) => (err ? reject(err) : resolve())),
  );
  return address.port;
}

export function processEnv(url: string, apiPort: number, workerPort: number): NodeJS.ProcessEnv {
  return {
    DATABASE_URL: url,
    PLATFORM_ADAPTER: 'fake',
    META_APP_SECRET: APP_SECRET,
    META_VERIFY_TOKEN: 'test-verify-token',
    GATEWAY_TOKEN_SECRET: TOKEN_SECRET,
    API_PORT: String(apiPort),
    WORKER_HEALTH_PORT: String(workerPort),
  };
}

export async function waitUntil<T>(
  description: string,
  check: () => Promise<T | undefined>,
  timeoutMs: number,
): Promise<T> {
  const deadline = performance.now() + timeoutMs;
  while (performance.now() < deadline) {
    const result = await check();
    if (result !== undefined) return result;
    await delay(100);
  }
  throw new Error(`Timed out waiting for ${description}`);
}

export async function waitHealthy(handle: ProcessHandle, port: number): Promise<void> {
  await waitUntil(
    'health endpoint',
    async () => {
      if (handle.child.exitCode !== null || handle.child.signalCode !== null) {
        throw new Error(`Process exited before becoming healthy: ${handle.output()}`);
      }
      try {
        const response = await fetch(`http://127.0.0.1:${String(port)}/healthz`, {
          signal: AbortSignal.timeout(1000),
        });
        return response.status === 200 ? true : undefined;
      } catch (err) {
        if (
          err instanceof TypeError ||
          (err instanceof DOMException && err.name === 'TimeoutError')
        )
          return undefined;
        throw err;
      }
    },
    30000,
  );
}

export async function waitExit(handle: ProcessHandle, timeoutMs: number): Promise<void> {
  let timer: NodeJS.Timeout | undefined;
  try {
    const result = await Promise.race([
      handle.exited,
      new Promise<never>((_resolve, reject) => {
        timer = setTimeout(() => reject(new Error('Process exit timed out')), timeoutMs);
      }),
    ]);
    if (result.code !== 0 || result.signal !== null)
      throw new Error(
        `Process exited ${String(result.code)} / ${String(result.signal)}: ${handle.output()}`,
      );
  } finally {
    clearTimeout(timer);
  }
}

export async function stopProcess(handle: ProcessHandle): Promise<void> {
  if (handle.child.exitCode !== null || handle.child.signalCode !== null) {
    throw new Error(`Process exited before SIGTERM: ${handle.output()}`);
  }
  if (!handle.child.kill('SIGTERM')) throw new Error(`Could not send SIGTERM: ${handle.output()}`);
  try {
    await waitExit(handle, 35000);
  } catch (err) {
    handle.child.kill('SIGKILL');
    await handle.exited;
    throw err;
  }
}

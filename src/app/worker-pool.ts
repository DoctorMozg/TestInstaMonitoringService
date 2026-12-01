import { Socket } from 'node:net';
import type pg from 'pg';
import type { Logger } from 'pino';

type CheckoutCallback = (
  err: Error | undefined,
  client: pg.PoolClient | undefined,
  release: (err?: Error | boolean) => void,
) => void;

/** Owns a fresh worker pool and cancels both checkouts and connections at shutdown. */
export function manageWorkerPool(pool: pg.Pool, log: Logger): { close(): Promise<void> } {
  if (
    pool.totalCount !== 0 ||
    pool.options.stream !== undefined ||
    pool.options.Client !== undefined ||
    pool.options.onConnect !== undefined ||
    pool.options.verify !== undefined ||
    (pool.options.connectionTimeoutMillis ?? 0) !== 0
  ) {
    throw new Error('worker pool must be unused and use default connection options');
  }
  const sockets = new Set<Socket>();
  const checkedOut = new Set<pg.PoolClient>();
  const pending = new Set<(err: Error) => void>();
  const queue: Array<() => void> = [];
  let active = 0;
  let closing: Promise<void> | undefined;
  let stopping = false;
  pool.options.stream = () => {
    const socket = new Socket();
    sockets.add(socket);
    socket.once('close', () => sockets.delete(socket));
    return socket;
  };
  pool.on('acquire', (client: pg.PoolClient) => checkedOut.add(client));
  pool.on('release', (_err: Error | undefined, client: pg.PoolClient) => checkedOut.delete(client));
  const connect = pool.connect.bind(pool);

  function pump(): void {
    while (!stopping && active < pool.options.max && queue.length > 0) {
      queue.shift()?.();
    }
  }

  function checkout(): Promise<pg.PoolClient>;
  function checkout(callback: CheckoutCallback): void;
  function checkout(callback?: CheckoutCallback): Promise<pg.PoolClient> | void {
    const result = new Promise<pg.PoolClient>((resolve, reject) => {
      if (stopping) {
        reject(new Error('worker pool is closing'));
        return;
      }
      let settled = false;
      const cancel = (err: Error): void => {
        if (settled) return;
        settled = true;
        pending.delete(cancel);
        reject(err);
      };
      pending.add(cancel);
      const start = (): void => {
        if (settled) return;
        active++;
        connect((err, client) => {
          if (err !== undefined || client === undefined) {
            active--;
            cancel(err ?? new Error('worker pool returned no client'));
            pump();
            return;
          }
          const release = client.release.bind(client);
          let released = false;
          client.release = (releaseError?: Error | boolean): void => {
            if (released) return;
            released = true;
            release(releaseError);
            active--;
            pump();
          };
          if (settled) {
            client.release(true);
            return;
          }
          settled = true;
          pending.delete(cancel);
          resolve(client);
        });
      };
      queue.push(start);
      pump();
    });
    if (callback === undefined) return result;
    function deliver(client: pg.PoolClient): void {
      callback?.(undefined, client, client.release.bind(client));
    }
    function fail(err: unknown): void {
      callback?.(err instanceof Error ? err : new Error(String(err)), undefined, () => {});
    }
    void result.then(deliver, fail);
  }
  pool.connect = checkout;
  return {
    close(): Promise<void> {
      closing ??= (async () => {
        stopping = true;
        for (const cancel of pending) cancel(new Error('worker pool is closing'));
        queue.length = 0;
        // Let pg finish its next-tick idle checkouts before ending the pool.
        await new Promise<void>((resolve) => setImmediate(resolve));
        const ending = pool.end();
        if (checkedOut.size > 0) {
          log.warn({ clients: checkedOut.size }, 'closing unfinished worker database connections');
        }
        for (const client of checkedOut) {
          const release = client.release.bind(client);
          // Owners may finish cleanup after forced release.
          client.release = (): void => {};
          release(true);
        }
        const closed = [...sockets].map(
          (socket) =>
            new Promise<void>((resolve) => {
              if (socket.closed) resolve();
              else socket.once('close', resolve);
              socket.destroy();
            }),
        );
        await Promise.all([...closed, ending]);
      })();
      return closing;
    },
  };
}

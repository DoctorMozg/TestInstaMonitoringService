import { AsyncLocalStorage } from 'node:async_hooks';

export type LogFields = {
  run_id?: string;
  job_id?: string;
  job_kind?: string;
  account_id?: string;
  automation_id?: string;
  request_id?: string;
};

const storage = new AsyncLocalStorage<LogFields>();

export function runWithLogContext<T>(fields: LogFields, fn: () => T): T {
  return storage.run({ ...storage.getStore(), ...fields }, fn);
}

// A copy, because Pino's default merge writes each call's fields into the object the mixin
// returns; handing out the stored object would leak those fields into later log lines.
export function currentLogFields(): LogFields {
  return { ...storage.getStore() };
}

import { Writable } from 'node:stream';
import { setTimeout as sleep } from 'node:timers/promises';
import type { Logger } from 'pino';
import { describe, expect, it } from 'vitest';
import { runWithLogContext } from '#shared/log-context';
import { createLogger } from './logger.ts';

const ADR_0007_ROW_6_REDACTION =
  'ADR-0007 row 6: "Message text, collected values, access tokens, app secrets and signature headers are redacted by Pino\'s `redact` paths, never logged."';
const ADR_0007_ROW_6_CONTEXT =
  'ADR-0007 row 6: "Logs are Pino JSON with `run_id`, `job_id`, `job_kind`, `account_id`, `automation_id` from the AsyncLocalStorage context (ADR-0006)."';

type Line = Record<string, unknown>;

const CENSOR = '[redacted]';

function isRecord(v: unknown): v is Line {
  return typeof v === 'object' && v !== null && !Array.isArray(v);
}

function capture(level = 'info'): { logger: Logger; lines: () => Line[]; raw: () => string } {
  const chunks: string[] = [];
  const destination = new Writable({
    write(chunk: Buffer, _enc, cb: () => void) {
      chunks.push(chunk.toString('utf8'));
      cb();
    },
  });
  const raw = (): string => chunks.join('');
  const lines = (): Line[] =>
    raw()
      .split('\n')
      .filter((l) => l !== '')
      .map((l) => {
        const parsed: unknown = JSON.parse(l);
        if (!isRecord(parsed)) throw new Error(`log line is not a JSON object: ${l}`);
        return parsed;
      });
  return { logger: createLogger({ level, destination }), lines, raw };
}

// Each sentinel is unique, so a leak in raw output points at exactly one path.
const REDACTION_CASES: { path: string; logged: Line; expected: Line; sentinel: string }[] = [
  {
    path: 'text',
    logged: { text: 'sentinel-text' },
    expected: { text: CENSOR },
    sentinel: 'sentinel-text',
  },
  {
    path: '*.text',
    logged: { comment: { id: 'c-1', text: 'sentinel-comment-text' } },
    expected: { comment: { id: 'c-1', text: CENSOR } },
    sentinel: 'sentinel-comment-text',
  },
  {
    path: 'message',
    logged: { message: 'sentinel-message' },
    expected: { message: CENSOR },
    sentinel: 'sentinel-message',
  },
  {
    path: '*.message.text',
    logged: { event: { message: { mid: 'm-1', text: 'sentinel-dm-text' } } },
    expected: { event: { message: { mid: 'm-1', text: CENSOR } } },
    sentinel: 'sentinel-dm-text',
  },
  {
    path: 'value',
    logged: { value: 'sentinel@example.com' },
    expected: { value: CENSOR },
    sentinel: 'sentinel@example.com',
  },
  {
    path: 'context',
    logged: { context: { email: 'sentinel-context@example.com' } },
    expected: { context: CENSOR },
    sentinel: 'sentinel-context@example.com',
  },
  {
    path: '*.context',
    logged: { run: { id: 'r-1', context: { email: 'sentinel-run-context@example.com' } } },
    expected: { run: { id: 'r-1', context: CENSOR } },
    sentinel: 'sentinel-run-context@example.com',
  },
  {
    path: 'prompt',
    logged: { prompt: 'sentinel-prompt' },
    expected: { prompt: CENSOR },
    sentinel: 'sentinel-prompt',
  },
  {
    path: 'retryMessage',
    logged: { retryMessage: 'sentinel-retry' },
    expected: { retryMessage: CENSOR },
    sentinel: 'sentinel-retry',
  },
  {
    path: 'token',
    logged: { token: 'sentinel-token' },
    expected: { token: CENSOR },
    sentinel: 'sentinel-token',
  },
  {
    path: '*.token',
    logged: { gateway: { token: 'sentinel-gateway-token' } },
    expected: { gateway: { token: CENSOR } },
    sentinel: 'sentinel-gateway-token',
  },
  {
    path: 'accessToken',
    logged: { accessToken: 'sentinel-access-token' },
    expected: { accessToken: CENSOR },
    sentinel: 'sentinel-access-token',
  },
  {
    path: 'authorization',
    logged: { authorization: 'Bearer sentinel-auth' },
    expected: { authorization: CENSOR },
    sentinel: 'sentinel-auth',
  },
  {
    path: 'req.headers.authorization',
    logged: { req: { method: 'GET', headers: { authorization: 'Bearer sentinel-req-auth' } } },
    expected: { req: { method: 'GET', headers: { authorization: CENSOR } } },
    sentinel: 'sentinel-req-auth',
  },
  {
    path: 'secret',
    logged: { secret: 'sentinel-secret' },
    expected: { secret: CENSOR },
    sentinel: 'sentinel-secret',
  },
  {
    path: '*.secret',
    logged: { meta: { secret: 'sentinel-meta-secret' } },
    expected: { meta: { secret: CENSOR } },
    sentinel: 'sentinel-meta-secret',
  },
  {
    path: 'appSecret',
    logged: { appSecret: 'sentinel-app-secret' },
    expected: { appSecret: CENSOR },
    sentinel: 'sentinel-app-secret',
  },
  {
    path: 'serviceCredential',
    logged: { serviceCredential: 'sentinel-service-credential' },
    expected: { serviceCredential: CENSOR },
    sentinel: 'sentinel-service-credential',
  },
  {
    path: 'req.headers["x-hub-signature-256"]',
    logged: { req: { headers: { 'x-hub-signature-256': 'sha256=sentinel-sig' } } },
    expected: { req: { headers: { 'x-hub-signature-256': CENSOR } } },
    sentinel: 'sentinel-sig',
  },
  {
    path: 'headers["x-hub-signature-256"]',
    logged: { headers: { 'x-hub-signature-256': 'sha256=sentinel-bare-sig' } },
    expected: { headers: { 'x-hub-signature-256': CENSOR } },
    sentinel: 'sentinel-bare-sig',
  },
];

describe(`${ADR_0007_ROW_6_REDACTION}: redact paths`, () => {
  it.each(REDACTION_CASES)(
    `path $path is written as ${CENSOR} and its value never reaches the output`,
    ({ logged, expected, sentinel }) => {
      const { logger, lines, raw } = capture();
      logger.info(logged, 'event');
      const written = lines();
      expect(written).toHaveLength(1);
      expect(written[0]).toMatchObject(expected);
      expect(raw()).not.toContain(sentinel);
    },
  );

  it('non-sensitive fields pass through unchanged', () => {
    const { logger, lines } = capture();
    logger.info({ account_id: 'acc-1', comment_id: 'c-9', count: 3 }, 'event');
    expect(lines()[0]).toMatchObject({ account_id: 'acc-1', comment_id: 'c-9', count: 3 });
  });

  it('lines are JSON with the numeric level and msg', () => {
    const { logger, lines } = capture();
    logger.warn('w');
    expect(lines()).toEqual([expect.objectContaining({ level: 40, msg: 'w' })]);
  });

  it('the configured level filters out lower levels', () => {
    const { logger, lines } = capture('warn');
    logger.info('hidden');
    logger.warn('shown');
    expect(lines().map((l) => l['msg'])).toEqual(['shown']);
  });

  it('an unknown level throws instead of building a logger', () => {
    expect(() => createLogger({ level: 'bogus' })).toThrow(/unknown level/);
  });
});

const CONTEXT_KEYS = ['run_id', 'job_id', 'job_kind', 'account_id', 'automation_id', 'request_id'];

describe(`${ADR_0007_ROW_6_CONTEXT}: context fields`, () => {
  it('lines written inside runWithLogContext carry its fields', () => {
    const { logger, lines } = capture();
    const fields = {
      run_id: 'run-1',
      job_id: 'job-1',
      job_kind: 'send_dm',
      account_id: 'acc-1',
      automation_id: 'auto-1',
    };
    runWithLogContext(fields, () => {
      logger.info('in run');
    });
    expect(lines()[0]).toMatchObject({ ...fields, msg: 'in run' });
  });

  it('fields persist across an await inside the run', async () => {
    const { logger, lines } = capture();
    await runWithLogContext({ request_id: 'req-1' }, async () => {
      await sleep(1);
      logger.info('after await');
    });
    expect(lines()[0]).toMatchObject({ request_id: 'req-1', msg: 'after await' });
  });

  it('lines outside a run carry no context fields', () => {
    const { logger, lines } = capture();
    runWithLogContext({ run_id: 'run-1', job_id: 'job-1', request_id: 'req-1' }, () => {
      logger.info('inside');
    });
    logger.info('outside');
    const outside = lines()[1];
    expect(outside).toMatchObject({ msg: 'outside' });
    for (const key of CONTEXT_KEYS) expect(outside).not.toHaveProperty(key);
  });

  it('nested runs log the merged fields', () => {
    const { logger, lines } = capture();
    runWithLogContext({ run_id: 'run-1' }, () => {
      runWithLogContext({ job_id: 'job-2' }, () => {
        logger.info('nested');
      });
    });
    expect(lines()[0]).toMatchObject({ run_id: 'run-1', job_id: 'job-2' });
  });
});

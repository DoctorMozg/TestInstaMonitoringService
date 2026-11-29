import pino from 'pino';
import type { Logger } from 'pino';
import { currentLogFields } from '#shared/log-context';

// `*` matches one level only, so both top-level and nested forms are listed.
const REDACT_PATHS = [
  'text',
  '*.text',
  'message',
  '*.message.text',
  'value',
  'context',
  '*.context',
  'prompt',
  'retryMessage',
  'token',
  '*.token',
  'accessToken',
  'authorization',
  'req.headers.authorization',
  'secret',
  '*.secret',
  'appSecret',
  'serviceCredential',
  'req.headers["x-hub-signature-256"]',
  'headers["x-hub-signature-256"]',
];

export function createLogger(opts: { level: string; destination?: NodeJS.WritableStream }): Logger {
  // Pino's own construction error ("must be included in custom levels") misleads when no custom levels exist.
  if (!Object.hasOwn(pino.levels.values, opts.level) && opts.level !== 'silent') {
    const known = [...Object.keys(pino.levels.values), 'silent'].join(', ');
    throw new RangeError(`unknown level "${opts.level}"; expected one of ${known}`);
  }
  return pino(
    {
      level: opts.level,
      // Pino's default censor is `[Redacted]`; the project spells it lowercase.
      redact: { paths: REDACT_PATHS, censor: '[redacted]' },
      mixin: currentLogFields,
    },
    opts.destination,
  );
}

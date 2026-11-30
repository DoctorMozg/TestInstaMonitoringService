import { createHash, randomUUID, timingSafeEqual } from 'node:crypto';
import type { FastifyInstance, FastifyReply, FastifyRequest } from 'fastify';
import type { Logger } from 'pino';
import { z } from 'zod';
import { startStopwatch, type Clock, type Stopwatch } from '#clock/clock';
import { pgErrorCode, type Db } from '#db/connection';
import { metrics } from '#shared/metrics';
import { decodeWebhook, WebhookShapeError } from './decode.ts';
import { ingestRequest } from './ingest-request.ts';
import { verifySignature } from './signature.ts';

type WebhookPluginOptions = {
  db: Db;
  clock: Clock;
  log: Logger;
  appSecret: string;
  verifyToken: string;
  bodyLimit: number;
  statementTimeoutMs: number;
};

const ROUTE = '/webhooks/instagram';
const EMPTY_BODY = Buffer.alloc(0);

const handshakeQuery = z.object({
  'hub.mode': z.literal('subscribe'),
  'hub.verify_token': z.string(),
  'hub.challenge': z.string().min(1),
});

// Hashing first gives timingSafeEqual equal lengths, so the comparison leaks neither content nor length.
function sameSecret(given: string, expected: string): boolean {
  const digest = (s: string): Buffer => createHash('sha256').update(s, 'utf8').digest();
  return timingSafeEqual(digest(given), digest(expected));
}

function errorClassOf(err: unknown): string {
  return err instanceof Error ? err.constructor.name : typeof err;
}

function requirePositiveInteger(name: string, value: number): void {
  if (!Number.isSafeInteger(value) || value <= 0) {
    throw new RangeError(`webhookPlugin: ${name} must be a positive integer: ${String(value)}`);
  }
}

// Not wrapped in fastify-plugin: the buffer parser must stay inside this scope so other routes still parse JSON.
export async function webhookPlugin(
  app: FastifyInstance,
  opts: WebhookPluginOptions,
): Promise<void> {
  const { db, clock, log, appSecret, verifyToken, bodyLimit, statementTimeoutMs } = opts;
  if (appSecret === '') throw new RangeError('webhookPlugin: appSecret must be non-empty');
  if (verifyToken === '') throw new RangeError('webhookPlugin: verifyToken must be non-empty');
  requirePositiveInteger('bodyLimit', bodyLimit);
  requirePositiveInteger('statementTimeoutMs', statementTimeoutMs);

  // Every content type arrives as the exact bytes, so the signature always covers what Meta sent.
  app.removeAllContentTypeParsers();
  app.addContentTypeParser('*', { parseAs: 'buffer' }, (_request, body, done) => {
    done(null, body);
  });

  app.get(
    ROUTE,
    // The query carries the verify token, so the request line is logged without it.
    { logSerializers: { req: (req: FastifyRequest) => ({ method: req.method, url: ROUTE }) } },
    async (request, reply) => {
      const query = handshakeQuery.safeParse(request.query);
      if (!query.success || !sameSecret(query.data['hub.verify_token'], verifyToken)) {
        log.warn({ reqId: request.id }, 'webhook verification refused');
        return reply.code(403).send({ error: 'forbidden' });
      }
      log.info({ reqId: request.id }, 'webhook verification answered');
      return reply.code(200).type('text/plain').send(query.data['hub.challenge']);
    },
  );

  const stopwatches = new WeakMap<FastifyRequest, Stopwatch>();

  async function receive(request: FastifyRequest, reply: FastifyReply): Promise<FastifyReply> {
    const reqLog = log.child({ reqId: request.id });
    const raw = Buffer.isBuffer(request.body) ? request.body : EMPTY_BODY;
    const header = request.headers['x-hub-signature-256'];
    if (!verifySignature(raw, typeof header === 'string' ? header : undefined, appSecret)) {
      reqLog.warn(
        { signaturePresent: header !== undefined },
        'webhook signature missing or invalid',
      );
      return reply.code(401).send({ error: 'invalid_signature' });
    }

    let body: unknown;
    try {
      body = JSON.parse(raw.toString('utf8'));
    } catch (err) {
      if (!(err instanceof SyntaxError)) throw err;
      // V8's SyntaxError message quotes the input, so only the fact is logged.
      reqLog.warn('signed webhook body is not JSON');
      return reply.code(400).send({ error: 'invalid_json' });
    }

    let decoded: ReturnType<typeof decodeWebhook>;
    try {
      decoded = decodeWebhook(body, { receivedAt: clock.now(), newId: randomUUID });
    } catch (err) {
      if (!(err instanceof WebhookShapeError)) throw err;
      // The shape error names schema paths only, never payload values.
      reqLog.warn({ reason: err.message }, 'signed webhook body is not a Meta envelope');
      return reply.code(400).send({ error: 'invalid_envelope' });
    }

    let inserted: number;
    try {
      ({ inserted } = await ingestRequest(db, decoded.events, statementTimeoutMs));
    } catch (err) {
      // detail, where and even the message can quote payload text, so only the SQLSTATE and class are kept.
      reqLog.error(
        { pgErrorCode: pgErrorCode(err), errorClass: errorClassOf(err) },
        'webhook ingest failed',
      );
      return reply.code(500).send({ error: 'ingest_failed' });
    }

    const { decodeErrors, nulStripped } = decoded;
    metrics.inboxDecodeErrorsTotal.inc(decodeErrors);
    metrics.inboxNulStrippedTotal.inc(nulStripped);
    const counts = { items: decoded.events.length, inserted, decodeErrors, nulStripped };
    if (decodeErrors > 0) reqLog.warn(counts, 'webhook delivery stored with undecodable items');
    else reqLog.info(counts, 'webhook delivery stored');
    return reply.code(200).send();
  }

  app.post(
    ROUTE,
    {
      bodyLimit,
      onRequest: async (request) => {
        stopwatches.set(request, startStopwatch());
      },
      // onResponse also sees Fastify's own replies such as 413, and runs only after the ingest committed.
      onResponse: async (request, reply) => {
        metrics.webhookAcksTotal.inc({ status: String(reply.statusCode) });
        // Absent only when an outer onRequest hook failed before this route's ran.
        const stopwatch = stopwatches.get(request);
        if (stopwatch !== undefined)
          metrics.webhookAckSeconds.observe(stopwatch.elapsedMs() / 1000);
      },
    },
    receive,
  );
}

import type { FastifyInstance, FastifyReply, FastifyRequest } from 'fastify';
import { ZodError } from 'zod';
import type { Clock } from '#clock/clock';
import { verifyToken } from './auth.ts';
import { HttpError } from './http-errors.ts';

declare module 'fastify' {
  interface FastifyRequest {
    accountId: string;
  }
}

export type ManagementRoutes = (app: FastifyInstance) => Promise<void>;

type ErrorEnvelope = { error: { code: string; message: string; details?: unknown } };

const BEARER = /^Bearer +(\S+)$/i;

function envelope(code: string, message: string, details?: unknown): ErrorEnvelope {
  return { error: details === undefined ? { code, message } : { code, message, details } };
}

// Fastify's own content and validation errors carry a 4xx statusCode; anything else is unexpected.
function clientStatusOf(err: unknown): number | null {
  if (typeof err !== 'object' || err === null || !('statusCode' in err)) return null;
  const { statusCode } = err;
  return typeof statusCode === 'number' && statusCode >= 400 && statusCode < 500
    ? statusCode
    : null;
}

function handleError(err: unknown, request: FastifyRequest, reply: FastifyReply): FastifyReply {
  if (err instanceof HttpError) {
    return reply.status(err.status).send(envelope(err.code, err.message, err.details));
  }
  if (err instanceof ZodError) {
    const issues = err.issues.map(({ path, code, message }) => ({ path, code, message }));
    return reply.status(400).send(envelope('invalid_request', 'request is invalid', issues));
  }
  const status = clientStatusOf(err);
  if (status !== null && err instanceof Error) {
    return reply.status(status).send(envelope('invalid_request', err.message));
  }
  // Database error fields can contain customer message text, including in nested context.
  const errorClass =
    err instanceof TypeError ? 'type_error' : err instanceof Error ? 'error' : 'non_error';
  request.log.error({ error_class: errorClass }, 'management request failed');
  return reply.status(500).send(envelope('internal', 'internal error'));
}

// The URL and method are not echoed: the envelope names the failure, not the request.
function routeNotFound(_request: FastifyRequest, reply: FastifyReply): FastifyReply {
  return reply.status(404).send(envelope('not_found', 'route not found'));
}

// Not wrapped in fastify-plugin: the auth hook must stay inside this scope, away from /webhooks and /healthz.
export async function managementPlugin(
  app: FastifyInstance,
  opts: { routes: ManagementRoutes[]; secrets: string[]; clock: Clock },
): Promise<void> {
  const { routes, secrets, clock } = opts;
  if (secrets.length === 0 || secrets.some((s) => s === '')) {
    throw new RangeError('managementPlugin: secrets must list at least one non-empty secret');
  }

  app.decorateRequest('accountId', '');
  app.addHook('onRequest', async (request) => {
    const match = BEARER.exec(request.headers.authorization ?? '');
    const claims = match?.[1] === undefined ? null : verifyToken(match[1], secrets, clock.now());
    if (claims === null) {
      // Behind the gateway a rejected token means a misconfigured or rotated secret, so it is worth a look.
      request.log.warn('management request without a valid gateway token');
      throw new HttpError(401, 'unauthorized', 'missing or invalid token');
    }
    request.accountId = claims.accountId;
  });
  app.setErrorHandler(handleError);

  // One /v1 scope: Fastify allows a single not-found handler per prefix, and there may be several route factories.
  await app.register(
    async (v1) => {
      v1.setNotFoundHandler(routeNotFound);
      for (const register of routes) await v1.register(register);
    },
    { prefix: '/v1' },
  );
}

import { Writable } from 'node:stream';
import Fastify, { type FastifyInstance } from 'fastify';
import { afterAll, beforeAll, beforeEach, describe, expect, it } from 'vitest';
import { z } from 'zod';
import { FakeClock } from '../../tests/support/fake-clock.ts';
import { signToken } from './auth.ts';
import { HttpError } from './http-errors.ts';
import { managementPlugin, type ManagementRoutes } from './plugin.ts';

const ADR_0007_ROW_14_NO_TOKEN = 'ADR-0007 row 14: "Tests: no token → 401"';
const ADR_0007_ROW_14_TOKEN =
  'ADR-0007 row 14: "accepts only requests carrying a gateway-issued token" ... "that names the account id; every query is scoped by that id"';
const ADR_0007_ROW_14_ROTATION =
  'ADR-0007 row 14: "Rotation: config accepts a current and a previous secret"';
const OUTSIDE_PLUGIN =
  'ADR-0007 row 14: "registered in their own Fastify plugin with the auth hook"; design: "`/metrics` is outside the management auth plugin"';
const ADR_0008_ROW_13_V1 =
  'ADR-0008 row 13: "Management routes, all under `/v1`, in the auth plugin of ADR-0007 row 14"';
const ADR_0008_ROW_13_ENVELOPE =
  'ADR-0008 row 13: "Errors use one envelope `{error: {code, message, details?}}` from `setErrorHandler` (ADR-0006)"';

const T0 = new Date('2026-01-01T00:00:00.000Z');
const TOKEN_TTL_MS = 5 * 60_000;
const ACCT_A = 'acct-a';
const ACCT_B = 'acct-b';
const SECRET = 'current-secret-0123456789abcdef';
const PREVIOUS_SECRET = 'previous-secret-0123456789abcdef';
const OTHER_SECRET = 'other-secret-0123456789abcdef';
const INTERNAL_DETAIL = 'connect ECONNREFUSED 10.0.0.1:5432 (internal-host-marker)';
const PINO_ERROR_LEVEL = 50;

type ErrorBody = { error: { code: string; message: string; details?: unknown } };

const clock = new FakeClock(T0);
const logLines: string[] = [];
let handlerCalls = 0;
let boomRequestId: string | undefined;
let app: FastifyInstance;

const probeRoutes: ManagementRoutes = async (scope) => {
  scope.get('/probe', async (request) => {
    handlerCalls += 1;
    return { accountId: request.accountId };
  });
  scope.post('/echo', async (request) => {
    handlerCalls += 1;
    return { received: request.body };
  });
  scope.get('/zod', async () => z.object({ n: z.number() }).parse({ n: 'not a number' }));
  scope.get('/http-error', async () => {
    throw new HttpError(409, 'conflict', 'already there', { field: 'name' });
  });
  scope.get('/http-error-bare', async () => {
    throw new HttpError(404, 'not_found', 'automation not found');
  });
  scope.get('/boom', async (request) => {
    boomRequestId = request.id;
    throw new Error(`could not connect to ${INTERNAL_DETAIL}`);
  });
};

function tokenFor(accountId: string, secret = SECRET): string {
  return signToken(
    { accountId, expiresAt: new Date(clock.now().getTime() + TOKEN_TTL_MS) },
    secret,
  );
}

function bearer(token: string): Record<string, string> {
  return { authorization: `Bearer ${token}` };
}

function errorBody(raw: unknown): ErrorBody {
  return raw as ErrorBody;
}

// Exactly { error: { code: 'not_found', message } }: no details and nothing beside the envelope.
function expectNotFoundEnvelope(raw: unknown): void {
  const body = errorBody(raw);
  expect(Object.keys(body)).toEqual(['error']);
  expect(Object.keys(body.error).toSorted()).toEqual(['code', 'message']);
  expect(body.error.code).toBe('not_found');
  expect(body.error.message).toMatch(/\S/);
}

beforeAll(async () => {
  const sink = new Writable({
    write(chunk: Buffer, _encoding, callback) {
      logLines.push(chunk.toString('utf8'));
      callback();
    },
  });
  app = Fastify({ logger: { level: 'error', stream: sink } });
  app.get('/healthz', async () => ({ status: 'ok' }));
  await app.register(managementPlugin, {
    routes: [probeRoutes],
    secrets: [SECRET, PREVIOUS_SECRET],
    clock,
  });
  await app.ready();
});

afterAll(async () => {
  // app is unassigned when beforeAll failed.
  await (app as FastifyInstance | undefined)?.close();
});

beforeEach(() => {
  clock.set(T0);
  handlerCalls = 0;
  boomRequestId = undefined;
  logLines.length = 0;
});

describe(`${ADR_0007_ROW_14_NO_TOKEN}`, () => {
  it('a request without a token answers 401 and the handler does not run', async () => {
    const res = await app.inject({ method: 'GET', url: '/v1/probe' });

    expect(res.statusCode).toBe(401);
    expect(errorBody(res.json()).error.code).toBe('unauthorized');
    expect(handlerCalls).toBe(0);
  });

  it.each([
    ['a non-Bearer scheme', `Basic ${Buffer.from('a:b').toString('base64')}`],
    ['an empty Bearer value', 'Bearer '],
    ['a garbage token', 'Bearer not-a-token'],
  ])('%s answers 401', async (_label, authorization) => {
    const res = await app.inject({ method: 'GET', url: '/v1/probe', headers: { authorization } });

    expect(res.statusCode).toBe(401);
    expect(errorBody(res.json()).error.code).toBe('unauthorized');
    expect(handlerCalls).toBe(0);
  });

  it('a token signed with an unknown secret answers 401', async () => {
    const res = await app.inject({
      method: 'GET',
      url: '/v1/probe',
      headers: bearer(tokenFor(ACCT_A, OTHER_SECRET)),
    });

    expect(res.statusCode).toBe(401);
    expect(handlerCalls).toBe(0);
  });

  it('a token answers 401 once the injected clock reaches its expiry', async () => {
    const token = tokenFor(ACCT_A);
    clock.advance(TOKEN_TTL_MS);

    const res = await app.inject({ method: 'GET', url: '/v1/probe', headers: bearer(token) });

    expect(res.statusCode).toBe(401);
    expect(handlerCalls).toBe(0);
  });

  it('a POST without a token answers 401 before its body is handled', async () => {
    const res = await app.inject({ method: 'POST', url: '/v1/echo', payload: { a: 1 } });

    expect(res.statusCode).toBe(401);
    expect(handlerCalls).toBe(0);
  });

  it("a token naming the app-wide '*' account answers 401 and the handler does not run", async () => {
    const res = await app.inject({
      method: 'GET',
      url: '/v1/probe',
      headers: bearer(tokenFor('*')),
    });

    expect(res.statusCode).toBe(401);
    expect(errorBody(res.json()).error.code).toBe('unauthorized');
    expect(handlerCalls).toBe(0);
  });

  // Otherwise a caller without a token could probe which /v1 paths exist.
  it('an unknown /v1 path without a token answers 401, not 404', async () => {
    const res = await app.inject({ method: 'GET', url: '/v1/no-such-route' });

    expect(res.statusCode).toBe(401);
    expect(errorBody(res.json()).error.code).toBe('unauthorized');
  });
});

describe(`${ADR_0007_ROW_14_TOKEN}`, () => {
  it('a route under the plugin sees request.accountId from the token', async () => {
    const a = await app.inject({
      method: 'GET',
      url: '/v1/probe',
      headers: bearer(tokenFor(ACCT_A)),
    });
    const b = await app.inject({
      method: 'GET',
      url: '/v1/probe',
      headers: bearer(tokenFor(ACCT_B)),
    });

    expect(a.statusCode).toBe(200);
    expect(a.json()).toEqual({ accountId: ACCT_A });
    expect(b.json()).toEqual({ accountId: ACCT_B });
  });

  it('routes are served under the /v1 prefix', async () => {
    const res = await app.inject({
      method: 'GET',
      url: '/probe',
      headers: bearer(tokenFor(ACCT_A)),
    });

    expect(res.statusCode).toBe(404);
    expect(handlerCalls).toBe(0);
  });
});

describe(`${ADR_0007_ROW_14_ROTATION}`, () => {
  it('a token signed with the previous secret is accepted', async () => {
    const res = await app.inject({
      method: 'GET',
      url: '/v1/probe',
      headers: bearer(tokenFor(ACCT_A, PREVIOUS_SECRET)),
    });

    expect(res.statusCode).toBe(200);
    expect(res.json()).toEqual({ accountId: ACCT_A });
  });
});

describe(`${OUTSIDE_PLUGIN}`, () => {
  it('a route outside the plugin needs no token', async () => {
    const res = await app.inject({ method: 'GET', url: '/healthz' });

    expect(res.statusCode).toBe(200);
    expect(res.json()).toEqual({ status: 'ok' });
  });
});

describe(`${ADR_0008_ROW_13_ENVELOPE}`, () => {
  it('a ZodError answers 400 invalid_request with its issues in details', async () => {
    const res = await app.inject({
      method: 'GET',
      url: '/v1/zod',
      headers: bearer(tokenFor(ACCT_A)),
    });

    expect(res.statusCode).toBe(400);
    const { error } = errorBody(res.json());
    expect(error.code).toBe('invalid_request');
    expect(typeof error.message).toBe('string');
    expect(error.details).toBeDefined();
    // The issue path names the failing field.
    expect(JSON.stringify(error.details)).toContain('"n"');
  });

  it('an HttpError answers its status, code, message and details', async () => {
    const res = await app.inject({
      method: 'GET',
      url: '/v1/http-error',
      headers: bearer(tokenFor(ACCT_A)),
    });

    expect(res.statusCode).toBe(409);
    expect(res.json()).toEqual({
      error: { code: 'conflict', message: 'already there', details: { field: 'name' } },
    });
  });

  it('an HttpError without details answers an envelope without details', async () => {
    const res = await app.inject({
      method: 'GET',
      url: '/v1/http-error-bare',
      headers: bearer(tokenFor(ACCT_A)),
    });

    expect(res.statusCode).toBe(404);
    expect(res.json()).toEqual({ error: { code: 'not_found', message: 'automation not found' } });
  });

  it('an unexpected error answers 500 internal without its message and is logged at error with the request id', async () => {
    const res = await app.inject({
      method: 'GET',
      url: '/v1/boom',
      headers: bearer(tokenFor(ACCT_A)),
    });

    expect(res.statusCode).toBe(500);
    const { error } = errorBody(res.json());
    expect(error.code).toBe('internal');
    expect(res.body).not.toContain(INTERNAL_DETAIL);
    expect(res.body).not.toContain('could not connect');
    // The log may carry the error object; only the response must not echo it.
    const errorReqIds = logLines
      .map((line) => JSON.parse(line) as { level: number; reqId?: unknown })
      .filter((entry) => entry.level === PINO_ERROR_LEVEL)
      .map((entry) => entry.reqId);
    expect(boomRequestId).toEqual(expect.stringMatching(/\S/));
    expect(errorReqIds).toContain(boomRequestId);
  });

  it.each([
    ['malformed JSON', 'application/json', '{"a":', 400],
    ['an unsupported content type', 'application/x-unknown', 'a=1', 415],
  ])(
    'a Fastify content error (%s) keeps its status inside the envelope',
    async (_label, contentType, payload, status) => {
      const res = await app.inject({
        method: 'POST',
        url: '/v1/echo',
        headers: { ...bearer(tokenFor(ACCT_A)), 'content-type': contentType },
        payload,
      });

      expect(res.statusCode).toBe(status);
      const { error } = errorBody(res.json());
      expect(typeof error.code).toBe('string');
      expect(typeof error.message).toBe('string');
      expect(handlerCalls).toBe(0);
    },
  );
});

describe(`${ADR_0008_ROW_13_V1}; ${ADR_0008_ROW_13_ENVELOPE}`, () => {
  it.each([['/v1/no-such-route'], ['/v1'], ['/v1/probe/extra']])(
    'an unknown path %s answers 404 in the error envelope without echoing the path',
    async (url) => {
      const res = await app.inject({ method: 'GET', url, headers: bearer(tokenFor(ACCT_A)) });

      expect(res.statusCode).toBe(404);
      expectNotFoundEnvelope(res.json());
      expect(res.body).not.toContain('no-such-route');
      expect(res.body).not.toContain('extra');
      expect(handlerCalls).toBe(0);
    },
  );

  it('an unknown method on a known /v1 path answers 404 in the error envelope', async () => {
    const res = await app.inject({
      method: 'DELETE',
      url: '/v1/probe',
      headers: bearer(tokenFor(ACCT_A)),
    });

    expect(res.statusCode).toBe(404);
    expectNotFoundEnvelope(res.json());
    expect(handlerCalls).toBe(0);
  });

  it('an unknown path outside /v1 is not answered by the management plugin', async () => {
    const res = await app.inject({ method: 'GET', url: '/no-such-route' });

    // 404 rather than 401 shows the auth hook does not reach it either.
    expect(res.statusCode).toBe(404);
    expect(res.json()).not.toMatchObject({ error: { code: 'not_found' } });
  });
});

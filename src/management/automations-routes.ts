import { randomUUID } from 'node:crypto';
import type { Logger } from 'pino';
import { z } from 'zod';
import type { DefinitionV1 } from '#automations/definition';
import { parseStoredDefinition } from '#automations/definition';
import { findOverlaps } from '#automations/overlap';
import { validateForPublish } from '#automations/publish-validator';
import type { Clock } from '#clock/clock';
import type { BucketConfig } from '#db/accounts';
import { upsertAccountOnPublish } from '#db/accounts';
import {
  createAutomation,
  enableAutomation,
  getAutomation,
  getVersion,
  listAutomations,
  listEnabledWithDefinitions,
  listVersions,
  publishVersion,
  updateAutomation,
} from '#db/automations';
import { type Db, type Tx, withTx } from '#db/connection';
import { DISABLED_MODES } from '#db/enums';
import { metrics } from '#shared/metrics';
import { PostCommit } from '#shared/post-commit';
import { encodeCursor, parsePage } from './cursor.ts';
import { disableAutomationWithMode } from './disable.ts';
import { HttpError } from './http-errors.ts';
import type { ManagementRoutes } from './plugin.ts';

// Postgres int columns; a larger value would fail in SQL as a 500 instead of a 400.
const PG_INT_MAX = 2_147_483_647;

// ADR-0008 row 6: 1 to 100 characters after trim.
const nameSchema = z
  .string()
  .trim()
  .min(1)
  .max(100)
  .refine((s) => !s.includes('\u0000'), 'name must not contain NUL');
const prioritySchema = z.int32();

const idParams = z.strictObject({ id: z.uuid() });
const versionParams = z.strictObject({
  id: z.uuid(),
  version: z.coerce.number().int().min(1).max(PG_INT_MAX),
});
const createBody = z.strictObject({
  name: nameSchema,
  priority: prioritySchema.exactOptional(),
  definition: z.json(),
});
const patchBody = z.strictObject({
  name: nameSchema.exactOptional(),
  priority: prioritySchema.exactOptional(),
});
const publishBody = z.strictObject({ definition: z.json() });
const disableBody = z.strictObject({ mode: z.enum(DISABLED_MODES) });

function notFound(): HttpError {
  return new HttpError(404, 'not_found', 'automation not found');
}

function validDefinition(input: unknown): DefinitionV1 {
  const result = validateForPublish(input);
  if (result.ok) return result.definition;
  const { pass, stepId, message } = result;
  throw new HttpError(422, 'invalid_definition', 'definition failed publish validation', {
    pass,
    stepId,
    message,
  });
}

// ADR-0003 overlap: compared with the account's enabled automations; the candidate's own id is skipped.
async function overlapWarnings(
  tx: Tx,
  ctx: { log: Logger; post: PostCommit },
  accountId: string,
  candidate: { id: string; definition: DefinitionV1 },
): Promise<ReturnType<typeof findOverlaps>> {
  const enabled = await listEnabledWithDefinitions(tx, accountId);
  const others = enabled.flatMap((a) => {
    const parsed = parseStoredDefinition(a.definition);
    if (parsed.ok) return [{ id: a.id, name: a.name, definition: parsed.definition }];
    // ADR-0003: a failed re-parse is a deploy race and overlap warnings never reject, so only this row is left out.
    // The skip only reaches a caller once the response's transaction commits, so log and count then.
    ctx.post.add(() => {
      metrics.definitionReparseFailuresTotal.inc();
      ctx.log.error(
        { account_id: accountId, automation_id: a.id, parse_error: parsed.error },
        'stored definition does not parse; left out of overlap warnings',
      );
    });
    return [];
  });
  return findOverlaps(candidate, others);
}

export function createAutomationRoutes(deps: {
  db: Db;
  clock: Clock;
  log: Logger;
  buckets: BucketConfig;
}): ManagementRoutes {
  const { db, clock, log, buckets } = deps;

  return async (app) => {
    app.post('/automations', async (request, reply) => {
      const accountId = request.accountId;
      const body = createBody.parse(request.body);
      const definition = validDefinition(body.definition);
      const now = clock.now();
      const { result, post: afterCommit } = await withTx(db, async (tx) => {
        const post = new PostCommit();
        const { automation } = await createAutomation(tx, {
          id: randomUUID(),
          accountId,
          name: body.name,
          ...(body.priority === undefined ? {} : { priority: body.priority }),
          versionId: randomUUID(),
          definition,
          now,
        });
        await upsertAccountOnPublish(tx, { id: randomUUID(), accountId, now, buckets });
        const warnings = await overlapWarnings(tx, { log, post }, accountId, {
          id: automation.id,
          definition,
        });
        return { result: { automation, version: 1, warnings }, post };
      });
      afterCommit.flush();
      log.info(
        {
          account_id: accountId,
          automation_id: result.automation.id,
          warnings: result.warnings.length,
        },
        'automation created',
      );
      return reply.status(201).send(result);
    });

    app.get('/automations', async (request) => {
      const { limit, after } = parsePage(request.query);
      // One extra row tells whether another page follows, so a last full page gets a null cursor.
      const rows = await withTx(db, (tx) =>
        listAutomations(tx, request.accountId, {
          limit: limit + 1,
          ...(after === undefined ? {} : { after: { createdAt: after.t, id: after.id } }),
        }),
      );
      const items = rows.slice(0, limit);
      const last = items.at(-1);
      const nextCursor =
        rows.length > limit && last !== undefined
          ? encodeCursor({ t: last.createdAt, id: last.id })
          : null;
      return { items, nextCursor };
    });

    app.get('/automations/:id', async (request) => {
      const { id } = idParams.parse(request.params);
      const automation = await withTx(db, (tx) => getAutomation(tx, request.accountId, id));
      if (automation === null) throw notFound();
      return automation;
    });

    app.patch('/automations/:id', async (request) => {
      const { id } = idParams.parse(request.params);
      const patch = patchBody.parse(request.body);
      const automation = await withTx(db, (tx) =>
        updateAutomation(tx, request.accountId, id, patch),
      );
      if (automation === null) throw notFound();
      log.info({ account_id: request.accountId, automation_id: id }, 'automation updated');
      return automation;
    });

    app.post('/automations/:id/versions', async (request, reply) => {
      const accountId = request.accountId;
      const { id } = idParams.parse(request.params);
      const definition = validDefinition(publishBody.parse(request.body).definition);
      const now = clock.now();
      const { result, post: afterCommit } = await withTx(db, async (tx) => {
        const post = new PostCommit();
        const version = await publishVersion(tx, {
          automationId: id,
          accountId,
          versionId: randomUUID(),
          definition,
          now,
        });
        if (version === null) throw notFound();
        const warnings = await overlapWarnings(tx, { log, post }, accountId, { id, definition });
        return { result: { version: version.version, warnings }, post };
      });
      afterCommit.flush();
      log.info(
        { account_id: accountId, automation_id: id, version: result.version },
        'automation version published',
      );
      return reply.status(201).send(result);
    });

    app.get('/automations/:id/versions', async (request) => {
      const { id } = idParams.parse(request.params);
      const items = await withTx(db, (tx) => listVersions(tx, request.accountId, id));
      // Every automation is created with version 1, so no versions means no automation for this account.
      if (items.length === 0) throw notFound();
      return { items };
    });

    app.get('/automations/:id/versions/:version', async (request) => {
      const { id, version } = versionParams.parse(request.params);
      const record = await withTx(db, (tx) => getVersion(tx, request.accountId, id, version));
      if (record === null) throw new HttpError(404, 'not_found', 'automation version not found');
      return record;
    });

    app.post('/automations/:id/disable', async (request) => {
      const accountId = request.accountId;
      const { id } = idParams.parse(request.params);
      const { mode } = disableBody.parse(request.body);
      const result = await withTx(db, (tx) =>
        disableAutomationWithMode(tx, {
          accountId,
          automationId: id,
          mode,
          now: clock.now(),
          newId: randomUUID,
        }),
      );
      if (result === null) throw notFound();
      log.info(
        { account_id: accountId, automation_id: id, mode, request_id: result.requestId },
        'automation disabled',
      );
      return result;
    });

    app.post('/automations/:id/enable', async (request) => {
      const { id } = idParams.parse(request.params);
      const automation = await withTx(db, (tx) => enableAutomation(tx, request.accountId, id));
      if (automation === null) throw notFound();
      log.info({ account_id: request.accountId, automation_id: id }, 'automation enabled');
      return automation;
    });
  };
}

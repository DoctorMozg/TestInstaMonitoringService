import { randomUUID } from 'node:crypto';
import type { Logger } from 'pino';
import { z } from 'zod';
import type { Tx } from '#db/connection';
import type { InboxEventRecord } from '#db/inbox-events';
import { insertEcho } from '#db/outbound-echoes';
import type { PostCommit } from '#shared/post-commit';
import { textHash } from '#shared/text';

// Only the fields the echo row needs; mid, account and time are read from the decoded row.
const echoPayloadSchema = z.object({
  item: z.object({
    recipient: z.object({ id: z.string().min(1) }),
    message: z.object({ text: z.string().optional() }),
  }),
});

// ADR-0005: an echo only lands in outbound_echoes; no wait, contact or unmatched row is touched.
export async function storeEcho(
  tx: Tx,
  event: InboxEventRecord,
  obs?: { log: Logger; post: PostCommit },
): Promise<void> {
  if (event.eventKind !== 'echo') {
    throw new RangeError(
      `storeEcho: event ${event.id} has eventKind ${event.eventKind}, expected echo`,
    );
  }
  if (event.accountId === null) {
    throw new RangeError(`storeEcho: event ${event.id} has a null accountId`);
  }
  const { item } = echoPayloadSchema.parse(event.payload);
  const { text } = item.message;
  // The bot sends only text, so an attachment echo can never reconcile a send (ADR-0005 matches by text hash).
  if (text === undefined) {
    if (obs !== undefined) {
      const { log, post } = obs;
      const fields = { inbox_event_id: event.id, account_id: event.accountId };
      post.add(() => log.debug(fields, 'echo without text not stored'));
    }
    return;
  }
  await insertEcho(tx, {
    id: randomUUID(),
    mid: event.externalId,
    accountId: event.accountId,
    recipientIgsid: item.recipient.id,
    textHash: textHash(text),
    sentAt: event.eventAt,
  });
}

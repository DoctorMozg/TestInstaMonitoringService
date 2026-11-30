import { randomUUID } from 'node:crypto';
import { z } from 'zod';
import type { Tx } from '#db/connection';
import type { InboxEventRecord } from '#db/inbox-events';
import { insertEcho } from '#db/outbound-echoes';
import { textHash } from '#shared/text';

// Only the fields the echo row needs; mid, account and time are read from the decoded row.
const echoPayloadSchema = z.object({
  item: z.object({
    recipient: z.object({ id: z.string().min(1) }),
    message: z.object({ text: z.string() }),
  }),
});

// ADR-0005: an echo only lands in outbound_echoes; no wait, contact or unmatched row is touched.
export async function storeEcho(tx: Tx, event: InboxEventRecord): Promise<void> {
  if (event.eventKind !== 'echo') {
    throw new RangeError(
      `storeEcho: event ${event.id} has eventKind ${event.eventKind}, expected echo`,
    );
  }
  if (event.accountId === null) {
    throw new RangeError(`storeEcho: event ${event.id} has a null accountId`);
  }
  const { item } = echoPayloadSchema.parse(event.payload);
  await insertEcho(tx, {
    id: randomUUID(),
    mid: event.externalId,
    accountId: event.accountId,
    recipientIgsid: item.recipient.id,
    textHash: textHash(item.message.text),
    sentAt: event.eventAt,
  });
}

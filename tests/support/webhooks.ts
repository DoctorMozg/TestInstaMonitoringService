import { createHmac } from 'node:crypto';

// Builders for Meta Instagram webhook bodies in the documented shapes the decoder accepts.

type WebhookEntry = {
  id: string;
  time: number;
  changes?: unknown[];
  messaging?: unknown[];
};

export type MetaWebhook = { object: 'instagram'; entry: unknown[] };

export type CommentWebhookInput = {
  accountId: string;
  commentId: string;
  postId: string;
  fromId: string;
  text: string;
  timeSec: number;
  parentId?: string;
  selfIgScopedId?: string;
};

export type DmWebhookInput = {
  accountId: string;
  senderId: string;
  mid: string;
  text: string;
  timestampMs: number;
};

export type EchoWebhookInput = {
  accountId: string;
  recipientId: string;
  mid: string;
  text: string;
  timestampMs: number;
};

// U17: UNVERIFIED against a real payload
export function commentWebhook(input: CommentWebhookInput): MetaWebhook {
  const from: Record<string, string> = { id: input.fromId };
  if (input.selfIgScopedId !== undefined) from['self_ig_scoped_id'] = input.selfIgScopedId;
  const value: Record<string, unknown> = {
    id: input.commentId,
    text: input.text,
    from,
    media: { id: input.postId },
    timestamp: input.timeSec,
  };
  if (input.parentId !== undefined) value['parent_id'] = input.parentId;
  const entry: WebhookEntry = {
    id: input.accountId,
    time: input.timeSec,
    changes: [{ field: 'comments', value }],
  };
  return batchWebhook([entry]);
}

// U17: UNVERIFIED against a real payload
export function dmWebhook(input: DmWebhookInput): MetaWebhook {
  const entry: WebhookEntry = {
    id: input.accountId,
    time: Math.floor(input.timestampMs / 1000),
    messaging: [
      {
        sender: { id: input.senderId },
        recipient: { id: input.accountId },
        timestamp: input.timestampMs,
        message: { mid: input.mid, text: input.text },
      },
    ],
  };
  return batchWebhook([entry]);
}

// U17: UNVERIFIED against a real payload
export function echoWebhook(input: EchoWebhookInput): MetaWebhook {
  const entry: WebhookEntry = {
    id: input.accountId,
    time: Math.floor(input.timestampMs / 1000),
    messaging: [
      {
        sender: { id: input.accountId },
        recipient: { id: input.recipientId },
        timestamp: input.timestampMs,
        message: { mid: input.mid, text: input.text, is_echo: true },
      },
    ],
  };
  return batchWebhook([entry]);
}

// Entries are unknown so a test can batch a deliberately malformed entry with valid ones.
export function batchWebhook(entries: readonly unknown[]): MetaWebhook {
  return { object: 'instagram', entry: [...entries] };
}

export function sign(body: Buffer, secret: string): string {
  return `sha256=${createHmac('sha256', secret).update(body).digest('hex')}`;
}

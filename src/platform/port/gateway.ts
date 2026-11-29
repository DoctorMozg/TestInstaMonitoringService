import type { UsageInfo } from './errors.ts';

// Failures reject with PlatformError; an abort before the write is before_write/retryable, after it after_write/ambiguous.
export interface PlatformGateway {
  replyToComment(
    input: { accountId: string; commentId: string; text: string },
    signal: AbortSignal,
  ): Promise<{ commentId: string; usage: UsageInfo | null }>;
  sendPrivateReply(
    input: { accountId: string; commentId: string; text: string; retryAfterAmbiguous: boolean },
    signal: AbortSignal,
  ): Promise<{ messageId: string; recipientId: string; usage: UsageInfo | null }>;
  sendMessage(
    input: { accountId: string; recipientIgsid: string; text: string },
    signal: AbortSignal,
  ): Promise<{ messageId: string; usage: UsageInfo | null }>;
  // Returns every page of replies.
  listCommentReplies(
    input: { accountId: string; commentId: string },
    signal: AbortSignal,
  ): Promise<
    Array<{ id: string; fromId: string; text: string; timestamp: Date; parentId: string | null }>
  >;
  getSubscribedApps(
    input: { accountId: string },
    signal: AbortSignal,
  ): Promise<{ fields: string[] }>;
  subscribe(input: { accountId: string; fields: string[] }, signal: AbortSignal): Promise<void>;
}

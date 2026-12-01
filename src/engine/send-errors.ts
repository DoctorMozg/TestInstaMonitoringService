import {
  apply1996,
  getAccount,
  markAbuse,
  markReauthRequired,
  pauseAccountUntil,
  pauseAppUntil,
} from '#db/accounts';
import type { Tx } from '#db/connection';
import type { PauseAction, PlatformError } from '#platform/port/errors';
import { metrics } from '#shared/metrics';
import type { PostCommit } from '#shared/post-commit';
import type { EngineConfig } from './send.ts';

interface EffectInput {
  accountId: string;
  now: Date;
  error: PlatformError;
  config: EngineConfig;
  post: PostCommit;
}

type Effect = (tx: Tx, input: EffectInput) => Promise<Date | null>;

const until = (now: Date, ms: number): Date => new Date(now.getTime() + ms);
const pauseEnd = ({ now, error, config }: EffectInput): Date =>
  until(now, error.usage?.regainAccessMs ?? config.defaultThrottlePauseMs);
const stateChange = (post: PostCommit, to: 'paused_abuse' | 'reauth_required'): void => {
  post.add(() => metrics.accountStateChangesTotal.inc({ to }));
};

export const pauseEffects: Record<NonNullable<PauseAction>, Effect> = {
  pause_account: async (tx, input) => {
    const end = pauseEnd(input);
    await pauseAccountUntil(tx, { accountId: input.accountId, until: end, reason: 'rate_limited' });
    return end;
  },
  pause_app: async (tx, input) => {
    const end = pauseEnd(input);
    await pauseAppUntil(tx, { until: end });
    return end;
  },
  paused_abuse: async (tx, input) => {
    if (await markAbuse(tx, { accountId: input.accountId, reason: 'abuse_warning' })) {
      stateChange(input.post, 'paused_abuse');
    }
    return until(input.now, input.config.inactiveRescheduleMs);
  },
  pause_1996: async (tx, input) => {
    const result = await apply1996(tx, {
      accountId: input.accountId,
      now: input.now,
      pauseMs: input.config.abuse1996PauseMs,
      halfRateMs: input.config.halfRateMs,
    });
    if (result === 'escalated') stateChange(input.post, 'paused_abuse');
    if (result === 'escalated') return until(input.now, input.config.inactiveRescheduleMs);
    const account = await getAccount(tx, input.accountId);
    return account?.sendsPausedUntil ?? until(input.now, input.config.inactiveRescheduleMs);
  },
  reauth_required: async (tx, input) => {
    if (await markReauthRequired(tx, { accountId: input.accountId, reason: 'reauth_required' })) {
      stateChange(input.post, 'reauth_required');
    }
    return null;
  },
};

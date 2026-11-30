import { sql, type Expression, type ExpressionBuilder, type SqlBool } from 'kysely';
import type { Platform } from '#db/enums';
import type { DB } from '#db/types';
import { SEND_KINDS } from './kinds.ts';

export const PLATFORM: Platform = 'instagram';
export const APP_ACCOUNT_ID = '*';
const GATED_SEND_STATES = ['paused_abuse', 'reauth_required'] as const;

// Anti-join (ADR-0001/0005): a send job whose account has no row is still claimed.
export function notPaused(now: Date) {
  return (eb: ExpressionBuilder<DB, 'jobs'>): Expression<SqlBool> => {
    const appPaused = eb.exists(
      eb
        .selectFrom('accounts')
        .select(sql.lit(1).as('one'))
        .where('accounts.platform', '=', PLATFORM)
        .where('accounts.account_id', '=', APP_ACCOUNT_ID)
        .where('accounts.sends_paused_until', '>', now),
    );
    const accountGated = eb.exists(
      eb
        .selectFrom('accounts')
        .select(sql.lit(1).as('one'))
        .where('accounts.platform', '=', PLATFORM)
        .whereRef('accounts.account_id', '=', 'jobs.account_id')
        .where((a) =>
          a.or([
            a('accounts.sends_paused_until', '>', now),
            a('accounts.send_state', 'in', GATED_SEND_STATES),
          ]),
        ),
    );
    return eb.not(
      eb.or([
        eb.and([eb('jobs.kind', 'in', SEND_KINDS), eb.or([appPaused, accountGated])]),
        eb.and([eb('jobs.kind', '=', 'subscription_check'), appPaused]),
      ]),
    );
  };
}

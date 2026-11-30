import { sqlOf, type Tx } from '#db/connection';
import { APP_ACCOUNT_ID, PLATFORM, notPaused } from './pause-filter.ts';
import type { QueueHealth, SubscriptionHealthEntry } from './port.ts';

type Priority = keyof QueueHealth['oldestQueuedSecondsByPriority'];

function isPriority(value: number): value is Priority {
  return value === 0 || value === 1 || value === 2 || value === 3;
}

function ageSeconds(now: Date, since: Date): number {
  return (now.getTime() - since.getTime()) / 1_000;
}

export async function queueHealth(tx: Tx, now: Date): Promise<QueueHealth> {
  if (!(now instanceof Date) || Number.isNaN(now.getTime())) {
    throw new RangeError(`queueHealth: now must be a valid Date: ${String(now)}`);
  }
  const db = sqlOf(tx);
  const queuedDue = db.selectFrom('jobs').where('status', '=', 'queued').where('run_at', '<=', now);

  const claimable = await queuedDue
    .select((eb) => ['priority', eb.fn.min('run_at').as('oldest')])
    .where(notPaused(now))
    .groupBy('priority')
    .execute();
  const paused = await queuedDue
    .select((eb) => eb.fn.countAll<string>().as('n'))
    .where((eb) => eb.not(notPaused(now)(eb)))
    .executeTakeFirstOrThrow();
  const running = await db
    .selectFrom('jobs')
    .select((eb) => eb.fn.min('run_at').as('oldest'))
    .where('status', '=', 'running')
    .executeTakeFirstOrThrow();
  const prompts = await db
    .selectFrom('jobs')
    .select((eb) => ['account_id', eb.fn.countAll<string>().as('n')])
    .where('status', '=', 'queued')
    .where('kind', '=', 'send_prompt')
    .where('account_id', 'is not', null)
    .groupBy('account_id')
    .$narrowType<{ account_id: string }>()
    .execute();

  const oldestQueuedSecondsByPriority: QueueHealth['oldestQueuedSecondsByPriority'] = {
    0: 0,
    1: 0,
    2: 0,
    3: 0,
  };
  for (const row of claimable) {
    if (!isPriority(row.priority)) {
      throw new RangeError(`queueHealth: queued job has unknown priority ${String(row.priority)}`);
    }
    oldestQueuedSecondsByPriority[row.priority] = ageSeconds(now, row.oldest);
  }
  return {
    oldestQueuedSecondsByPriority,
    pausedBacklog: Number(paused.n),
    oldestRunningSeconds: running.oldest === null ? 0 : ageSeconds(now, running.oldest),
    queuedPromptsByAccount: prompts.map((r) => ({ accountId: r.account_id, count: Number(r.n) })),
  };
}

// One backward index probe per active account; a GROUP BY over jobs would read every retained
// check, since Postgres has no loose index scan.
export async function subscriptionHealth(tx: Tx): Promise<SubscriptionHealthEntry[]> {
  const rows = await sqlOf(tx)
    .selectFrom('accounts as a')
    .leftJoinLateral(
      (eb) =>
        eb
          .selectFrom('jobs')
          .select('jobs.finished_at')
          .where('jobs.kind', '=', 'subscription_check')
          .where('jobs.status', '=', 'done')
          .whereRef('jobs.account_id', '=', 'a.account_id')
          // DESC puts NULLs first, so they are excluded to keep max(finished_at) semantics.
          .where('jobs.finished_at', 'is not', null)
          .orderBy('jobs.finished_at', 'desc')
          .limit(1)
          .as('last_ok'),
      (join) => join.onTrue(),
    )
    .select(['a.account_id', 'last_ok.finished_at'])
    .where('a.platform', '=', PLATFORM)
    .where('a.send_state', '=', 'active')
    .where('a.account_id', '<>', APP_ACCOUNT_ID)
    .execute();
  return rows.map((r) => ({ accountId: r.account_id, lastOkAt: r.finished_at }));
}

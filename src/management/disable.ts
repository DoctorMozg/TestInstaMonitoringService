import { disableAutomation } from '#db/automations';
import type { Tx } from '#db/connection';
import type { DisabledMode } from '#db/enums';
import { enqueue } from '#jobs/enqueue';
import { cancelKey } from '#jobs/kinds';

// ADR-0003 disable: one cancel_runs job per version with live runs, all sharing one request id.
export async function disableAutomationWithMode(
  tx: Tx,
  p: {
    accountId: string;
    automationId: string;
    mode: DisabledMode;
    now: Date;
    newId: () => string;
  },
): Promise<{ requestId: string | null } | null> {
  if (Number.isNaN(p.now.getTime())) {
    throw new RangeError(`disableAutomationWithMode: now must be a valid Date: ${String(p.now)}`);
  }
  const disabled = await disableAutomation(tx, p.accountId, p.automationId, p.mode);
  if (disabled === null) return null;

  switch (p.mode) {
    case 'stop_new_runs':
      return { requestId: null };
    case 'cancel_in_flight': {
      const requestId = p.newId();
      for (const versionId of disabled.versionIdsWithLiveRuns) {
        await enqueue(tx, {
          kind: 'cancel_runs',
          body: { automationVersionId: versionId, requestedAt: p.now.toISOString(), requestId },
          dedupeKey: cancelKey(versionId, requestId),
          accountId: p.accountId,
          envelope: { accountId: p.accountId },
          runAt: p.now,
          now: p.now,
        });
      }
      return { requestId };
    }
  }
}

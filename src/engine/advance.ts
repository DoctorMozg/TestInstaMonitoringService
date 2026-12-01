import type { Logger } from 'pino';
import type { Tx } from '#db/connection';
import { advanceRun, endRun, type RunRecord } from '#db/runs';
import { enqueue } from '#jobs/enqueue';
import { stepKey } from '#jobs/kinds';
import type { PostCommit } from '#shared/post-commit';

export async function advanceStep(
  tx: Tx,
  p: { run: RunRecord; hasNextStep: boolean; now: Date; post: PostCommit; log: Logger },
): Promise<'advanced' | 'completed' | 'lost'> {
  const advanced = await advanceRun(tx, {
    id: p.run.id,
    expectedVersion: p.run.version,
    nextCursor: p.run.cursor + 1,
  });
  if (advanced === null) {
    p.post.add(() => p.log.warn({ runId: p.run.id }, 'step advance lost its run fence'));
    return 'lost';
  }
  if (!p.hasNextStep) {
    const ended = await endRun(tx, {
      id: advanced.id,
      expectedVersion: advanced.version,
      status: 'ended',
      endReason: 'completed',
      now: p.now,
    });
    if (ended === null) throw new Error(`advanceStep: run ${advanced.id} moved after advance`);
    p.post.add(() => p.log.info({ runId: advanced.id }, 'run completed'));
    return 'completed';
  }
  await enqueue(tx, {
    kind: 'execute_step',
    body: { runId: advanced.id, cursorSeq: advanced.cursorSeq },
    dedupeKey: stepKey(advanced.id, advanced.cursorSeq),
    accountId: advanced.accountId,
    envelope: { runId: advanced.id, accountId: advanced.accountId },
    runAt: p.now,
    now: p.now,
  });
  p.post.add(() =>
    p.log.info(
      { runId: advanced.id, cursor: advanced.cursor, cursorSeq: advanced.cursorSeq },
      'step advanced',
    ),
  );
  return 'advanced';
}

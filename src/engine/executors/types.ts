import type { DefinitionV1, StepV1 } from '#automations/definition';
import type { RunRecord } from '#db/runs';
import type { ClaimedJob } from '#jobs/port';
import type { SendDeps } from '../send.ts';

export interface StepExecContext {
  deps: SendDeps;
  job: ClaimedJob;
  signal: AbortSignal;
  run: RunRecord;
  definition: DefinitionV1;
  step: StepV1;
  cursor: number;
}
export interface StepExecutor {
  execute(ctx: StepExecContext): Promise<void>;
}

import type { JobHandler } from '#jobs/runner';
import type { SendDeps } from '../send.ts';
import { createPromptHandler } from './send-prompt.ts';

export function createSendRetryPromptHandler(deps: SendDeps): JobHandler {
  return createPromptHandler(deps, true);
}

import type { DefinitionV1 } from '#automations/definition';
import { STEP_DEFINITIONS } from '#automations/steps';
import type { Channel } from '#db/enums';

// ADR-0005: the first DM-sending step is the private reply; validator retries override this to DM.
export function channelForStep(definition: DefinitionV1, cursor: number): Channel {
  const { steps } = definition;
  const step = Number.isInteger(cursor) ? steps[cursor] : undefined;
  if (step === undefined) {
    throw new RangeError(
      `channelForStep: cursor ${String(cursor)} is outside ${steps.length} steps`,
    );
  }
  const sends = STEP_DEFINITIONS[step.type].sends;
  switch (sends) {
    case 'public_reply':
      return 'public_reply';
    case 'dm': {
      const dmSentEarlier = steps
        .slice(0, cursor)
        .some((earlier) => STEP_DEFINITIONS[earlier.type].sends === 'dm');
      return dmSentEarlier ? 'dm' : 'private_reply';
    }
    default: {
      const exhaustive: never = sends;
      throw new Error(`unsupported send type: ${String(exhaustive)}`);
    }
  }
}

import type { DefinitionV1 } from './definition.ts';

// ADR-0003: v1 rows are upcast on read by a pure function; identity until a v2 schema exists.
export function upcast(def: DefinitionV1): DefinitionV1 {
  return def;
}

// Design 0001 / ADR-0008 row 15: read the type raw, because the strict parser fails on exactly
// the dead-after-cap path this serves. Never throws; the caller logs.
export function rawStepTypeAt(definition: unknown, cursor: number): string | null {
  if (typeof definition !== 'object' || definition === null || !('steps' in definition)) {
    return null;
  }
  const { steps } = definition;
  if (!Array.isArray(steps) || !Number.isInteger(cursor) || cursor < 0) return null;
  const step: unknown = steps[cursor];
  if (typeof step !== 'object' || step === null || !('type' in step)) return null;
  return typeof step.type === 'string' ? step.type : null;
}

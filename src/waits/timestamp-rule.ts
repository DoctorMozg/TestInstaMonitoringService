function assertValidDate(field: string, value: Date): void {
  if (!(value instanceof Date) || Number.isNaN(value.getTime())) {
    throw new RangeError(`acceptsDm: ${field} must be a valid Date: ${String(value)}`);
  }
}

// ADR-0002: a DM older than the prompt's first attempt (minus skew) cannot be its answer.
export function acceptsDm(p: {
  dmEventAt: Date;
  earliestPromptStartedAt: Date | null;
  skewMs: number;
}): boolean {
  assertValidDate('dmEventAt', p.dmEventAt);
  if (!Number.isFinite(p.skewMs) || p.skewMs < 0) {
    throw new RangeError(`acceptsDm: skewMs must be a non-negative number: ${String(p.skewMs)}`);
  }
  if (p.earliestPromptStartedAt === null) return false;
  assertValidDate('earliestPromptStartedAt', p.earliestPromptStartedAt);
  return p.dmEventAt.getTime() >= p.earliestPromptStartedAt.getTime() - p.skewMs;
}

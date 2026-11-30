type Ranked = { id: string; priority: number; createdAt: Date; postScoped: boolean };

// ADR-0003 order: post-scoped first, then higher priority, then oldest created_at, then lowest id.
function compare(a: Ranked, b: Ranked): number {
  if (a.postScoped !== b.postScoped) return a.postScoped ? -1 : 1;
  if (a.priority !== b.priority) return b.priority - a.priority;
  const age = a.createdAt.getTime() - b.createdAt.getTime();
  if (age !== 0) return age;
  if (a.id === b.id) return 0;
  return a.id < b.id ? -1 : 1;
}

export function pickWinner<C extends Ranked>(
  candidates: readonly C[],
): { winner: C; losers: C[] } | null {
  const [winner, ...losers] = candidates.toSorted(compare);
  return winner === undefined ? null : { winner, losers };
}

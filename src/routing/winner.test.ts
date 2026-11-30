import { describe, expect, it } from 'vitest';
import { pickWinner } from './winner.ts';

const ADR_0003_WINNER =
  'ADR-0003: "the most specific scope wins (post-scoped over all-posts), then higher `priority`, then oldest `created_at`, then lowest `id`. ... The losers are not run."';

type Candidate = { id: string; priority: number; createdAt: Date; postScoped: boolean };

const T0 = new Date('2026-01-01T00:00:00.000Z');
const ID_1 = '00000000-0000-4000-8000-000000000001';
const ID_2 = '00000000-0000-4000-8000-000000000002';
const ID_3 = '00000000-0000-4000-8000-000000000003';
const ID_4 = '00000000-0000-4000-8000-000000000004';

// A fresh Date per candidate, so equal times are compared by value, not identity.
function candidate(id: string, over: Partial<Omit<Candidate, 'id'>> = {}): Candidate {
  return { id, priority: 0, createdAt: new Date(T0.getTime()), postScoped: false, ...over };
}

function later(): Date {
  return new Date('2026-01-02T00:00:00.000Z');
}

function winnerId(candidates: readonly Candidate[]): string | undefined {
  return pickWinner(candidates)?.winner.id;
}

function loserIds(candidates: readonly Candidate[]): string[] {
  return (pickWinner(candidates)?.losers ?? []).map((c) => c.id).toSorted();
}

function permutations<TItem>(items: readonly TItem[]): TItem[][] {
  if (items.length <= 1) return [[...items]];
  return items.flatMap((item, i) =>
    permutations([...items.slice(0, i), ...items.slice(i + 1)]).map((rest) => [item, ...rest]),
  );
}

describe(`${ADR_0003_WINNER}`, () => {
  it('returns null when no automation matched', () => {
    expect(pickWinner([])).toBeNull();
  });

  it('a single match wins with no losers', () => {
    const only = candidate(ID_1);
    expect(pickWinner([only])).toEqual({ winner: only, losers: [] });
  });

  it('post-scoped wins over all-posts even with lower priority, a newer created_at and a higher id', () => {
    const allPosts = candidate(ID_1, { priority: 100 });
    const scoped = candidate(ID_2, { postScoped: true, priority: 0, createdAt: later() });

    expect(winnerId([allPosts, scoped])).toBe(ID_2);
    expect(winnerId([scoped, allPosts])).toBe(ID_2);
  });

  it('with equal scope the higher priority wins even with a newer created_at and a higher id', () => {
    const low = candidate(ID_1, { priority: 1 });
    const high = candidate(ID_2, { priority: 5, createdAt: later() });

    expect(winnerId([low, high])).toBe(ID_2);
    expect(winnerId([high, low])).toBe(ID_2);
  });

  it('a negative priority loses to the default', () => {
    expect(winnerId([candidate(ID_1, { priority: -1 }), candidate(ID_2)])).toBe(ID_2);
  });

  it('with equal scope and priority the oldest created_at wins even with a higher id', () => {
    const newer = candidate(ID_1, { createdAt: later() });
    const older = candidate(ID_2);

    expect(winnerId([newer, older])).toBe(ID_2);
    expect(winnerId([older, newer])).toBe(ID_2);
  });

  it('with everything else equal the lowest id wins', () => {
    expect(winnerId([candidate(ID_3), candidate(ID_1), candidate(ID_2)])).toBe(ID_1);
  });

  it('scope outranks priority, which outranks created_at, which outranks id, in every input order', () => {
    const all = [
      candidate(ID_1, { priority: 9 }),
      candidate(ID_2, { postScoped: true, priority: 1, createdAt: later() }),
      candidate(ID_3, { postScoped: true, priority: 1 }),
      candidate(ID_4, { postScoped: true, priority: 0 }),
    ];

    for (const order of permutations(all)) expect(winnerId(order)).toBe(ID_3);
  });

  it('every other match is returned as a loser so the router can log it as shadowed', () => {
    const all = [
      candidate(ID_1),
      candidate(ID_2, { postScoped: true }),
      candidate(ID_3, { priority: 3 }),
    ];

    expect(winnerId(all)).toBe(ID_2);
    expect(loserIds(all)).toEqual([ID_1, ID_3]);
  });

  it('does not reorder or mutate the input list', () => {
    const all = [candidate(ID_3), candidate(ID_2, { postScoped: true }), candidate(ID_1)];
    const before = all.map((c) => ({ ...c }));

    pickWinner(all);

    expect(all).toEqual(before);
  });
});

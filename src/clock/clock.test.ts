import { setTimeout as sleep } from 'node:timers/promises';
import { describe, expect, it } from 'vitest';
import { FakeClock } from '../../tests/support/fake-clock.ts';
import { startStopwatch, systemClock, type Clock, type Stopwatch } from './clock.ts';

const ADR_0008_ROW_8 =
  'ADR-0008 row 8: "`clock/` exports the `Clock` type, the system implementation and the monotonic stopwatch (ADR-0006)"';

const START = new Date('2026-01-01T00:00:00.000Z');

describe(`${ADR_0008_ROW_8}: stopwatch`, () => {
  it('elapsed time is non-negative right after start', () => {
    const sw: Stopwatch = startStopwatch();
    expect(sw.elapsedMs()).toBeGreaterThanOrEqual(0);
  });

  it('readings never decrease', () => {
    const sw = startStopwatch();
    const readings: number[] = [];
    for (let i = 0; i < 1000; i++) readings.push(sw.elapsedMs());
    expect(readings).toEqual(readings.toSorted((a, b) => a - b));
    expect(readings[0]).toBeGreaterThanOrEqual(0);
  });

  it('elapsed time grows across a real wait', async () => {
    const sw = startStopwatch();
    await sleep(20);
    // 10 ms rather than 20 leaves room for timer granularity.
    expect(sw.elapsedMs()).toBeGreaterThanOrEqual(10);
  });
});

describe(`${ADR_0008_ROW_8}: systemClock`, () => {
  it('reads the host clock', () => {
    const before = Date.now();
    const t = systemClock.now();
    const after = Date.now();
    expect(t).toBeInstanceOf(Date);
    expect(t.getTime()).toBeGreaterThanOrEqual(before);
    expect(t.getTime()).toBeLessThanOrEqual(after);
  });
});

describe(`${ADR_0008_ROW_8}: FakeClock`, () => {
  it('starts at the given time and serves as a Clock', () => {
    const clock: Clock = new FakeClock(START);
    expect(clock.now()).toEqual(START);
  });

  it('the now method returns a copy', () => {
    const fake = new FakeClock(START);
    fake.now().setTime(0);
    expect(fake.now()).toEqual(START);

    const s = new Date(START);
    const f = new FakeClock(s);
    s.setTime(0);
    expect(f.now()).toEqual(START);
  });

  it('advance moves time forward by the given ms', () => {
    const fake = new FakeClock(START);
    fake.advance(1500);
    expect(fake.now()).toEqual(new Date('2026-01-01T00:00:01.500Z'));
    fake.advance(0);
    expect(fake.now()).toEqual(new Date('2026-01-01T00:00:01.500Z'));
  });

  it('set jumps to the given time, backwards included', () => {
    const fake = new FakeClock(START);
    fake.advance(60_000);
    const target = new Date('2025-12-31T23:00:00.000Z');
    fake.set(target);
    expect(fake.now()).toEqual(new Date('2025-12-31T23:00:00.000Z'));

    target.setTime(0);
    expect(fake.now()).toEqual(new Date('2025-12-31T23:00:00.000Z'));
  });

  it('rejects an invalid date', () => {
    expect(() => new FakeClock(new Date('nope'))).toThrow('FakeClock: invalid date: Invalid Date');
    const fake = new FakeClock(START);
    expect(() => {
      fake.set(new Date(Number.NaN));
    }).toThrow('FakeClock: invalid date: Invalid Date');
    expect(fake.now()).toEqual(START);
  });

  it('rejects a negative or non-finite advance', () => {
    const fake = new FakeClock(START);
    expect(() => {
      fake.advance(-1);
    }).toThrow('FakeClock: advance needs a finite, non-negative ms: -1');
    expect(() => {
      fake.advance(Number.NaN);
    }).toThrow('FakeClock: advance needs a finite, non-negative ms: NaN');
    expect(() => {
      fake.advance(Number.POSITIVE_INFINITY);
    }).toThrow('FakeClock: advance needs a finite, non-negative ms: Infinity');
    expect(fake.now()).toEqual(START);
  });
});

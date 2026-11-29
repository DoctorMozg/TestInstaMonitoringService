import type { Clock } from '#clock/clock';

// Stores epoch ms, so neither the caller's Date nor the returned one can move the clock.
export class FakeClock implements Clock {
  #ms: number;

  constructor(start: Date) {
    this.#ms = FakeClock.#toMs(start);
  }

  now(): Date {
    return new Date(this.#ms);
  }

  set(t: Date): void {
    this.#ms = FakeClock.#toMs(t);
  }

  advance(ms: number): void {
    if (!Number.isFinite(ms) || ms < 0) {
      throw new RangeError(`FakeClock: advance needs a finite, non-negative ms: ${String(ms)}`);
    }
    this.#ms += ms;
  }

  static #toMs(t: Date): number {
    const ms = t.getTime();
    if (Number.isNaN(ms)) throw new RangeError(`FakeClock: invalid date: ${String(t)}`);
    return ms;
  }
}

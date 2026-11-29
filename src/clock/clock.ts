// Host time is read here and nowhere else (ADR-0006 Time); only src/app/ constructs systemClock.
export interface Clock {
  now(): Date;
}

export const systemClock: Clock = {
  now() {
    return new Date();
  },
};

export interface Stopwatch {
  elapsedMs(): number;
}

// hrtime is monotonic, so latency stays non-negative when the wall clock is adjusted.
export function startStopwatch(): Stopwatch {
  const start = process.hrtime.bigint();
  return {
    elapsedMs: () => Number(process.hrtime.bigint() - start) / 1_000_000,
  };
}

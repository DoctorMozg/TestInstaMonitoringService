// Defers event-counter increments until the transaction commits,
// so a rolled-back transition is never counted (ADR-0008 row 9).
export class PostCommit {
  #callbacks: (() => void)[] = [];

  add(fn: () => void): void {
    this.#callbacks.push(fn);
  }

  // Swapping the list out before running makes delivery at-most-once:
  // a throwing callback never re-runs on a later flush.
  flush(): void {
    const pending = this.#callbacks;
    this.#callbacks = [];
    for (const fn of pending) fn();
  }

  discard(): void {
    this.#callbacks = [];
  }
}

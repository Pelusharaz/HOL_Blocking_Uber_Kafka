/**
 * KeySequencer - ADR-0003 per-key ordering.
 *
 * At most ONE item per key is "active" at a time; later items for the same key wait in FIFO order.
 * Items with different keys never block each other, so a slow message only blocks its own key
 * instead of the whole partition (the "blast radius" argument of ADR-0003).
 */
export class KeySequencer<T> {
  private readonly keys = new Map<string, T[]>();

  /** 'ready' if the item may start now, 'queued' if it must wait for the key's active item. */
  submit(key: string, item: T): 'ready' | 'queued' {
    const waiting = this.keys.get(key);
    if (waiting === undefined) {
      this.keys.set(key, []);
      return 'ready';
    }
    waiting.push(item);
    return 'queued';
  }

  /** The active item for `key` finished. Returns the next waiting item (which becomes active), if any. */
  release(key: string): T | undefined {
    const waiting = this.keys.get(key);
    if (waiting === undefined) return undefined;
    const next = waiting.shift();
    if (next === undefined) this.keys.delete(key);
    return next;
  }

  waitingCount(key: string): number {
    return this.keys.get(key)?.length ?? 0;
  }

  get activeKeys(): number {
    return this.keys.size;
  }

  clear(): void {
    this.keys.clear();
  }
}

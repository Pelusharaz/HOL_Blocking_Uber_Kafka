/**
 * OffsetTracker - the heart of FR-05 / ADR-0001.
 *
 * Messages of one partition are registered in offset order and may be resolved (acked,
 * dead-lettered or handed to a retry topic) in ANY order. The tracker exposes the highest
 * safe commit position: everything strictly below it is resolved.
 *
 *   offsets:   10  11  12  13  14
 *   resolved:   Y   Y   N   Y   Y     -> committable = 12  (first unresolved offset)
 *   after 12:   Y   Y   Y   Y   Y     -> committable = 15  (last offset + 1)
 *
 * Gaps in the offset sequence (log compaction, transaction markers) are handled because only
 * REGISTERED offsets are tracked.
 *
 * Complexity: register O(1), resolve amortised O(1), head O(1).
 */
export class OffsetTracker {
  private offsets: number[] = [];
  private resolved: boolean[] = [];
  private headIdx = 0;
  private lastCommittable: number | undefined;
  /** Number of resolved entries that sit AFTER the head (i.e. completed out of order). */
  private resolvedAhead = 0;
  private index = new Map<number, number>();

  /** Register the next offset. Returns false if it is a duplicate / out-of-order redelivery. */
  register(offset: number): boolean {
    const last = this.offsets[this.offsets.length - 1];
    if (last !== undefined && offset <= last) return false;
    this.index.set(offset, this.offsets.length);
    this.offsets.push(offset);
    this.resolved.push(false);
    return true;
  }

  /**
   * Mark an offset resolved. Returns the new commit position (next offset to read) ONLY if it
   * advanced, otherwise undefined. Resolving an unknown or already-resolved offset is a no-op.
   */
  resolve(offset: number): number | undefined {
    const idx = this.index.get(offset);
    if (idx === undefined || this.resolved[idx] === true) return undefined;
    this.resolved[idx] = true;

    if (idx !== this.headIdx) {
      this.resolvedAhead++;
      return undefined;
    }

    // Head resolved: advance over the contiguous resolved prefix.
    const startIdx = this.headIdx;
    while (this.headIdx < this.offsets.length && this.resolved[this.headIdx] === true) {
      if (this.headIdx !== startIdx) this.resolvedAhead--;
      this.index.delete(this.offsets[this.headIdx] as number);
      this.headIdx++;
    }
    this.compact();

    const next = this.currentCommittable();
    if (next !== undefined && next !== this.lastCommittable) {
      this.lastCommittable = next;
      return next;
    }
    return undefined;
  }

  /** Oldest unresolved offset and how many newer offsets are already resolved (HOL signal, FR-08). */
  head(): { offset: number; resolvedBehind: number } | undefined {
    if (this.headIdx >= this.offsets.length) return undefined;
    return { offset: this.offsets[this.headIdx] as number, resolvedBehind: this.resolvedAhead };
  }

  /** Last position returned by resolve(); the highest offset that is safe to commit. */
  get committable(): number | undefined {
    return this.lastCommittable;
  }

  get unresolved(): number {
    return this.offsets.length - this.headIdx - this.resolvedAhead;
  }

  private currentCommittable(): number | undefined {
    if (this.offsets.length === 0) return undefined;
    if (this.headIdx < this.offsets.length) return this.offsets[this.headIdx] as number;
    return (this.offsets[this.offsets.length - 1] as number) + 1;
  }

  /** Drop the resolved prefix once it grows large so memory stays proportional to the unresolved window. */
  private compact(): void {
    if (this.headIdx < 1024 || this.headIdx * 2 < this.offsets.length) return;
    const drop = this.headIdx;
    this.offsets = this.offsets.slice(drop);
    this.resolved = this.resolved.slice(drop);
    this.headIdx = 0;
    this.index = new Map(this.offsets.map((o, i) => [o, i] as [number, number]));
  }
}

import { describe, expect, it } from 'vitest';
import { OffsetTracker } from '../src/core/offset-tracker.js';

describe('OffsetTracker (FR-05)', () => {
  it('advances in order', () => {
    const t = new OffsetTracker();
    [10, 11, 12].forEach((o) => t.register(o));
    expect(t.resolve(10)).toBe(11);
    expect(t.resolve(11)).toBe(12);
    expect(t.resolve(12)).toBe(13);
    expect(t.committable).toBe(13);
  });

  it('does not advance past an unresolved head and jumps when it resolves', () => {
    const t = new OffsetTracker();
    [0, 1, 2, 3, 4].forEach((o) => t.register(o));
    expect(t.resolve(1)).toBeUndefined();
    expect(t.resolve(2)).toBeUndefined();
    expect(t.resolve(4)).toBeUndefined();
    expect(t.head()).toEqual({ offset: 0, resolvedBehind: 3 });
    expect(t.resolve(0)).toBe(3); // 0,1,2 contiguous; 3 is still unresolved
    expect(t.resolve(3)).toBe(5);
  });

  it('reports resolvedBehind for HOL detection and keeps it consistent', () => {
    const t = new OffsetTracker();
    [0, 1, 2, 3].forEach((o) => t.register(o));
    t.resolve(2); t.resolve(3);
    expect(t.head()).toEqual({ offset: 0, resolvedBehind: 2 });
    t.resolve(0);
    expect(t.head()).toEqual({ offset: 1, resolvedBehind: 2 });
    t.resolve(1);
    expect(t.head()).toBeUndefined();
    expect(t.unresolved).toBe(0);
  });

  it('handles offset gaps (compaction / transaction markers)', () => {
    const t = new OffsetTracker();
    [5, 9, 10].forEach((o) => t.register(o));
    expect(t.resolve(5)).toBe(9); // next unresolved registered offset
    expect(t.resolve(9)).toBe(10);
    expect(t.resolve(10)).toBe(11);
  });

  it('ignores duplicates, unknown and already-resolved offsets', () => {
    const t = new OffsetTracker();
    expect(t.register(3)).toBe(true);
    expect(t.register(3)).toBe(false);
    expect(t.register(2)).toBe(false);
    expect(t.resolve(99)).toBeUndefined();
    expect(t.resolve(3)).toBe(4);
    expect(t.resolve(3)).toBeUndefined();
  });

  it('returns undefined when nothing registered', () => {
    expect(new OffsetTracker().head()).toBeUndefined();
    expect(new OffsetTracker().committable).toBeUndefined();
  });

  it('PROPERTY: for random completion orders the watermark is monotonic, safe, and ends at last+1', () => {
    for (let trial = 0; trial < 200; trial++) {
      const n = 1 + Math.floor(Math.random() * 300);
      const start = Math.floor(Math.random() * 1000);
      const offsets: number[] = [];
      let cur = start;
      for (let i = 0; i < n; i++) { offsets.push(cur); cur += 1 + Math.floor(Math.random() * 3); } // strictly increasing, with gaps
      const t = new OffsetTracker();
      offsets.forEach((o) => t.register(o));
      const order = [...offsets].sort(() => Math.random() - 0.5);
      const done = new Set<number>();
      let last = -1;
      for (const o of order) {
        done.add(o);
        const wm = t.resolve(o);
        if (wm !== undefined) {
          expect(wm).toBeGreaterThan(last);
          last = wm;
          // SAFETY: every registered offset below the watermark has been resolved
          for (const x of offsets) if (x < wm) expect(done.has(x)).toBe(true);
        }
      }
      expect(t.committable).toBe((offsets[offsets.length - 1] as number) + 1);
    }
  });

  it('compacts memory for long runs without losing correctness', () => {
    const t = new OffsetTracker();
    for (let i = 0; i < 5000; i++) t.register(i);
    for (let i = 0; i < 5000; i++) expect(t.resolve(i)).toBe(i + 1);
    t.register(5000);
    expect(t.resolve(5000)).toBe(5001);
  });
});

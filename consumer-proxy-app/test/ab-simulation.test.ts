import { describe, expect, it } from 'vitest';
import { defaultSim, runBaseline, runProxy } from '../src/demo/simulate.js';

describe('A/B: sequential partition-bound consumer vs consumer proxy (same workload)', () => {
  it('removes head-of-line blocking without losing a message', async () => {
    const p = { ...defaultSim, messages: 300, partitions: 2, ratePerSec: 300, slowRate: 0.03, slowMs: 1200, poisonRate: 0.01 };
    const before = await runBaseline(p);
    const after = await runProxy(p);
    expect(before.completed && after.completed).toBe(true);
    // nothing lost: every message is either acked or dead-lettered, in both architectures
    expect(before.acked + before.deadLettered).toBeGreaterThanOrEqual(p.messages);
    expect(after.acked + after.deadLettered).toBeGreaterThanOrEqual(p.messages);
    // the point of the design
    expect(after.p95).toBeLessThan(before.p95 / 2);
    expect(after.durationMs).toBeLessThan(before.durationMs);
  }, 60_000);
});

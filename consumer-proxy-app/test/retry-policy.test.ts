import { describe, expect, it } from 'vitest';
import { RetryPolicy } from '../src/core/retry-policy.js';

const defaults = { maxAttempts: 4, tierDelaysMs: [10_000, 60_000, 600_000], jitterRatio: 0.2 };

describe('RetryPolicy (ADR-0004)', () => {
  it('walks the delay tiers and then dead-letters when exhausted', () => {
    const p = new RetryPolicy({ ...defaults, jitterRatio: 0 });
    expect(p.decide(1, 'retryable')).toEqual({ action: 'retry', nextAttempt: 2, tier: 1, delayMs: 10_000 });
    expect(p.decide(2, 'retryable')).toEqual({ action: 'retry', nextAttempt: 3, tier: 2, delayMs: 60_000 });
    expect(p.decide(3, 'retryable')).toEqual({ action: 'retry', nextAttempt: 4, tier: 3, delayMs: 600_000 });
    expect(p.decide(4, 'retryable')).toEqual({ action: 'dlq', reason: 'exhausted' });
  });

  it('dead-letters permanent failures immediately', () => {
    expect(new RetryPolicy(defaults).decide(1, 'permanent')).toEqual({ action: 'dlq', reason: 'permanent' });
  });

  it('reuses the last tier when there are more attempts than tiers', () => {
    const p = new RetryPolicy({ maxAttempts: 6, tierDelaysMs: [100, 200], jitterRatio: 0 });
    expect(p.decide(5, 'retryable')).toMatchObject({ tier: 2, delayMs: 200 });
  });

  it('keeps jitter within +/- ratio', () => {
    for (const r of [0, 0.5, 1]) {
      const d = new RetryPolicy(defaults, () => r).decide(1, 'retryable');
      expect(d.action).toBe('retry');
      if (d.action === 'retry') { expect(d.delayMs).toBeGreaterThanOrEqual(8_000); expect(d.delayMs).toBeLessThanOrEqual(12_000); }
    }
  });

  it('reproduces ADR-0004 redelivery window: 4 x 30 s + 10 s + 60 s + 600 s = 790 s', () => {
    expect(new RetryPolicy(defaults).maxRedeliveryWindowMs(30_000)).toBe(790_000);
    expect(new RetryPolicy(defaults).maxRedeliveryWindowMs(30_000, true)).toBe(120_000 + 670_000 * 1.2);
  });

  it('rejects invalid configuration', () => {
    expect(() => new RetryPolicy({ ...defaults, maxAttempts: 0 })).toThrow();
    expect(() => new RetryPolicy({ ...defaults, tierDelaysMs: [] })).toThrow();
  });
});

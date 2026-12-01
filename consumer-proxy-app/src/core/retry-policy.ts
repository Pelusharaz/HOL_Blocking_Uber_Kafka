/**
 * RetryPolicy - ADR-0004.
 *
 * Failure classes: retryable (timeouts, NACK_RETRYABLE, transport errors) and permanent.
 * Retryable failures walk through delay tiers (default 10 s, 1 min, 10 min) with +/- jitter.
 * After `maxAttempts` the message is dead-lettered; permanent failures are dead-lettered at once.
 */
export interface RetryConfig {
  maxAttempts: number;
  tierDelaysMs: number[];
  jitterRatio: number;
}

export type RetryDecision =
  | { action: 'retry'; nextAttempt: number; tier: number; delayMs: number }
  | { action: 'dlq'; reason: 'permanent' | 'exhausted' };

export class RetryPolicy {
  constructor(
    private readonly cfg: RetryConfig,
    private readonly rand: () => number = Math.random,
  ) {
    if (cfg.maxAttempts < 1) throw new RangeError('maxAttempts must be >= 1');
    if (cfg.tierDelaysMs.length < 1) throw new RangeError('at least one retry tier delay is required');
  }

  get maxAttempts(): number {
    return this.cfg.maxAttempts;
  }

  /** `attempt` is the 1-based attempt that just failed. */
  decide(attempt: number, kind: 'retryable' | 'permanent'): RetryDecision {
    if (kind === 'permanent') return { action: 'dlq', reason: 'permanent' };
    if (attempt >= this.cfg.maxAttempts) return { action: 'dlq', reason: 'exhausted' };
    const tier = Math.min(attempt, this.cfg.tierDelaysMs.length);
    const base = this.cfg.tierDelaysMs[tier - 1] as number;
    const jitter = base * this.cfg.jitterRatio * (this.rand() * 2 - 1);
    return { action: 'retry', nextAttempt: attempt + 1, tier, delayMs: Math.max(0, Math.round(base + jitter)) };
  }

  /**
   * Upper bound of the automatic redelivery window (ADR-0004 section 7). Consumers must keep
   * deduplication state at least this long. Defaults (4 x 30 s + 10 s + 60 s + 600 s) = 790 s.
   */
  maxRedeliveryWindowMs(processingTimeoutMs: number, includeJitter = false): number {
    let total = this.cfg.maxAttempts * processingTimeoutMs;
    for (let attempt = 1; attempt < this.cfg.maxAttempts; attempt++) {
      const tier = Math.min(attempt, this.cfg.tierDelaysMs.length);
      const base = this.cfg.tierDelaysMs[tier - 1] as number;
      total += includeJitter ? base * (1 + this.cfg.jitterRatio) : base;
    }
    return Math.round(total);
  }
}

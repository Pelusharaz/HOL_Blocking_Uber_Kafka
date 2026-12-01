import type { AckLatencyOutcome, EventResult, Metrics, TopicPartition } from '../core/types.js';

/** Metrics sink that keeps raw samples, so tests and the simulation can compute exact percentiles. */
export class RecordingMetrics implements Metrics {
  readonly eventLatencies: number[] = [];
  readonly results: Record<EventResult, number> = { acked: 0, retried: 0, dead_lettered: 0 };
  readonly retries: number[] = [];
  readonly dlq: string[] = [];
  readonly hol: string[] = [];
  readonly pauses: boolean[] = [];
  maxInFlight = 0;
  commits = 0;
  commitFailures = 0;

  inFlight(_g: string, n: number) { this.maxInFlight = Math.max(this.maxInFlight, n); }
  buffered() {}
  paused(_g: string, _tp: TopicPartition, p: boolean) { this.pauses.push(p); }
  lag() {}
  ackLatency(_g: string, _o: AckLatencyOutcome, _s: number) {}
  eventLatency(_g: string, r: EventResult, s: number) { this.results[r]++; if (r === 'acked' || r === 'dead_lettered') this.eventLatencies.push(s); }
  retried(_g: string, tier: number) { this.retries.push(tier); }
  deadLettered(_g: string, reason: string) { this.dlq.push(reason); }
  holEvent(_g: string, action: string) { this.hol.push(action); }
  committed() { this.commits++; }
  commitFailed() { this.commitFailures++; }
}

export function percentile(values: number[], p: number): number {
  if (values.length === 0) return NaN;
  const s = [...values].sort((a, b) => a - b);
  const idx = Math.min(s.length - 1, Math.max(0, Math.ceil((p / 100) * s.length) - 1));
  return s[idx] as number;
}

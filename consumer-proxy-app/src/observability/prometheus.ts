import { Counter, Gauge, Histogram, Registry, collectDefaultMetrics } from 'prom-client';
import type { Metrics, TopicPartition } from '../core/types.js';

/** Prometheus implementation of the Metrics port (SRS FR-13). */
export class PrometheusMetrics implements Metrics {
  readonly registry = new Registry();

  private readonly inflightG: Gauge<'group'>;
  private readonly bufferedG: Gauge<'group' | 'topic' | 'partition'>;
  private readonly pausedG: Gauge<'group' | 'topic' | 'partition'>;
  private readonly lagG: Gauge<'group' | 'topic' | 'partition'>;
  private readonly ackLatencyH: Histogram<'group' | 'outcome'>;
  private readonly eventLatencyH: Histogram<'group' | 'result'>;
  private readonly retriesC: Counter<'group' | 'tier'>;
  private readonly dlqC: Counter<'group' | 'reason'>;
  private readonly holC: Counter<'group' | 'action'>;
  private readonly commitsC: Counter<'group' | 'topic' | 'partition'>;
  private readonly commitFailC: Counter<'group' | 'topic' | 'partition'>;

  constructor() {
    collectDefaultMetrics({ register: this.registry });
    const registers = [this.registry];
    const tp = ['group', 'topic', 'partition'] as const;
    this.inflightG = new Gauge({ name: 'cp_in_flight', help: 'Messages currently being processed by consumer services', labelNames: ['group'], registers });
    this.bufferedG = new Gauge({ name: 'cp_buffered', help: 'Messages held by the proxy per partition (queued + in flight + delayed)', labelNames: tp, registers });
    this.pausedG = new Gauge({ name: 'cp_partition_paused', help: '1 if fetching is paused for backpressure', labelNames: tp, registers });
    this.lagG = new Gauge({ name: 'cp_consumer_lag', help: 'Offset lag reported by the Kafka client', labelNames: tp, registers });
    this.ackLatencyH = new Histogram({
      name: 'cp_ack_latency_seconds', help: 'Time from push to ack/nack from the consumer service', labelNames: ['group', 'outcome'],
      buckets: [0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30, 60], registers,
    });
    this.eventLatencyH = new Histogram({
      name: 'cp_event_latency_seconds', help: 'End-to-end latency from Kafka record timestamp to resolution (SRS NFR-P2)', labelNames: ['group', 'result'],
      buckets: [0.01, 0.05, 0.1, 0.5, 1, 2.5, 5, 10, 30, 60, 120, 300, 900], registers,
    });
    this.retriesC = new Counter({ name: 'cp_retries_total', help: 'Messages sent to a retry tier', labelNames: ['group', 'tier'], registers });
    this.dlqC = new Counter({ name: 'cp_dead_letters_total', help: 'Messages sent to the dead-letter topic', labelNames: ['group', 'reason'], registers });
    this.holC = new Counter({ name: 'cp_hol_events_total', help: 'Head-of-line blocking events mitigated', labelNames: ['group', 'action'], registers });
    this.commitsC = new Counter({ name: 'cp_commits_total', help: 'Successful offset commits', labelNames: tp, registers });
    this.commitFailC = new Counter({ name: 'cp_commit_failures_total', help: 'Failed offset commits', labelNames: tp, registers });
  }

  private l(group: string, tp: TopicPartition) { return { group, topic: tp.topic, partition: String(tp.partition) }; }

  inFlight(group: string, n: number) { this.inflightG.set({ group }, n); }
  buffered(group: string, tp: TopicPartition, n: number) { this.bufferedG.set(this.l(group, tp), n); }
  paused(group: string, tp: TopicPartition, p: boolean) { this.pausedG.set(this.l(group, tp), p ? 1 : 0); }
  lag(group: string, tp: TopicPartition, n: number) { this.lagG.set(this.l(group, tp), n); }
  ackLatency(group: string, outcome: string, s: number) { this.ackLatencyH.observe({ group, outcome }, s); }
  eventLatency(group: string, result: string, s: number) { this.eventLatencyH.observe({ group, result }, s); }
  retried(group: string, tier: number) { this.retriesC.inc({ group, tier: String(tier) }); }
  deadLettered(group: string, reason: string) { this.dlqC.inc({ group, reason }); }
  holEvent(group: string, action: 'retry' | 'dead_letter') { this.holC.inc({ group, action }); }
  committed(group: string, tp: TopicPartition) { this.commitsC.inc(this.l(group, tp)); }
  commitFailed(group: string, tp: TopicPartition) { this.commitFailC.inc(this.l(group, tp)); }
}

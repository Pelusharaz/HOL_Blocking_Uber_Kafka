import { noopLogger, tpId, type InboundMessage, type MessageSource, type Offset, type PublishRecord, type Publisher, type TopicPartition } from '../core/types.js';

const hash = (b: Buffer | null, n: number): number => {
  if (!b) return 0;
  let h = 2166136261;
  for (const x of b) { h ^= x; h = Math.imul(h, 16777619); }
  return (h >>> 0) % n;
};

/**
 * Minimal in-memory Kafka stand-in used by the unit tests and by the A/B simulation.
 * It models exactly what the proxy relies on: partitioned append-only logs, a fetch position,
 * pause/resume, committed offsets, and redelivery from the committed offset after a rebalance.
 */
export class InMemoryBroker implements MessageSource, Publisher {
  private readonly logs = new Map<string, InboundMessage[][]>();
  private readonly position = new Map<string, number>();
  private readonly paused = new Set<string>();
  readonly committed = new Map<string, number>();
  private subscribed = new Set<string>();
  private handler?: (m: InboundMessage) => void;
  private pumping = false;
  readonly commitLog: { tp: string; next: number }[] = [];
  failCommits = false;
  failPublishes = 0;

  constructor(private readonly defaultPartitions = 4) {}

  createTopic(topic: string, partitions = this.defaultPartitions): void {
    if (!this.logs.has(topic)) this.logs.set(topic, Array.from({ length: partitions }, () => []));
  }

  partitionsOf(topic: string): number { return this.logs.get(topic)?.length ?? 0; }

  log(topic: string, partition: number): InboundMessage[] { return this.logs.get(topic)?.[partition] ?? []; }

  /** Append a record; returns its coordinates. */
  produce(topic: string, key: Buffer | null, value: Buffer | null, headers: Record<string, string> = {}, timestamp = Date.now(), partition?: number): InboundMessage {
    this.createTopic(topic);
    const parts = this.logs.get(topic) as InboundMessage[][];
    const p = partition ?? hash(key, parts.length);
    const log = parts[p] as InboundMessage[];
    const msg: InboundMessage = { topic, partition: p, offset: log.length, key, value, headers, timestamp };
    log.push(msg);
    this.schedulePump();
    return msg;
  }

  // Publisher port (retry / DLQ topics)
  async publish(topic: string, rec: PublishRecord): Promise<void> {
    if (this.failPublishes > 0) { this.failPublishes--; throw new Error('simulated broker publish failure'); }
    this.produce(topic, rec.key, rec.value, rec.headers);
  }

  // MessageSource port
  pause(tp: TopicPartition): void { this.paused.add(tpId(tp)); }
  resume(tp: TopicPartition): void { this.paused.delete(tpId(tp)); this.schedulePump(); }
  isPaused(tp: TopicPartition): boolean { return this.paused.has(tpId(tp)); }
  async commit(tp: TopicPartition, nextOffset: Offset): Promise<void> {
    if (this.failCommits) throw new Error('simulated commit failure');
    this.committed.set(tpId(tp), nextOffset);
    this.commitLog.push({ tp: tpId(tp), next: nextOffset });
  }

  /** Start delivering the given topics to `handler` (like consumer.subscribe + run). */
  subscribe(topics: string[], handler: (m: InboundMessage) => void): void {
    for (const t of topics) { this.createTopic(t); this.subscribed.add(t); }
    this.handler = handler;
    this.schedulePump();
  }

  /** Simulate a rebalance: every partition restarts from its committed offset (unresolved messages are redelivered). */
  rebalance(): void {
    for (const [t, parts] of this.logs) for (let p = 0; p < parts.length; p++) {
      this.position.set(`${t}:${p}`, this.committed.get(`${t}:${p}`) ?? 0);
    }
    this.paused.clear();
    this.schedulePump();
  }

  /** Records that were never committed past (diagnostics). */
  uncommitted(topic: string, partition: number): number {
    const end = this.log(topic, partition).length;
    return end - (this.committed.get(`${topic}:${partition}`) ?? 0);
  }

  private schedulePump(): void {
    if (this.pumping || !this.handler) return;
    this.pumping = true;
    setImmediate(() => this.pump());
  }

  private pump(): void {
    this.pumping = false;
    if (!this.handler) return;
    let delivered = 0;
    for (const topic of this.subscribed) {
      const parts = this.logs.get(topic) as InboundMessage[][];
      for (let p = 0; p < parts.length; p++) {
        const id = `${topic}:${p}`;
        if (this.paused.has(id)) continue;
        const log = parts[p] as InboundMessage[];
        let pos = this.position.get(id) ?? 0;
        let batch = 0;
        while (pos < log.length && batch < 100 && !this.paused.has(id)) {
          this.handler(log[pos] as InboundMessage);
          pos++; batch++; delivered++;
          this.position.set(id, pos);
        }
        this.position.set(id, pos);
      }
    }
    if (delivered > 0) this.schedulePump();
  }
}

export { noopLogger };

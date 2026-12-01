import { KeySequencer } from './key-sequencer.js';
import { OffsetTracker } from './offset-tracker.js';
import { RetryPolicy, type RetryConfig, type RetryDecision } from './retry-policy.js';
import { H, attemptOf, dlqTopic, messageIdOf, notBeforeOf, originOf, retryTopic, userHeaders } from './headers.js';
import {
  noopLogger, noopMetrics, tpId,
  type DeliveryClient, type DeliveryOutcome, type DeliveryRequest, type InboundMessage, type Logger, type MessageSource,
  type Metrics, type Ordering, type PublishRecord, type Publisher, type TopicPartition,
} from './types.js';

export interface DispatcherConfig {
  groupId: string;
  ordering: Ordering;
  /** FR-04: N messages in flight per partition (parallelism no longer capped by partition count). */
  maxInFlightPerPartition: number;
  /** FR-11: bulkhead - total in-flight messages for this consumer group. */
  maxInFlightTotal: number;
  /** Backpressure: pause a partition when this many messages are buffered/in flight. */
  maxBufferedPerPartition: number;
  /** Backpressure (PER_KEY): pause a partition when one key has this many waiting messages. */
  maxQueuedPerKey: number;
  processingTimeoutMs: number;
  retry: RetryConfig;
  /** FR-08: a message in flight longer than this, with newer messages already resolved, is "blocking". */
  holMaxAgeMs: number;
  holMinResolvedBehind: number;
  holCheckIntervalMs: number;
  commitIntervalMs: number;
  /** Retries when publishing to a retry/DLQ topic fails, and the pause before the whole message is re-queued. */
  publishAttempts: number;
  publishBackoffMs: number;
  requeueDelayMs: number;
}

export const defaultDispatcherConfig = (groupId: string): DispatcherConfig => ({
  groupId,
  ordering: 'NONE',
  maxInFlightPerPartition: 16,
  maxInFlightTotal: 256,
  maxBufferedPerPartition: 1000,
  maxQueuedPerKey: 100,
  processingTimeoutMs: 30_000,
  retry: { maxAttempts: 4, tierDelaysMs: [10_000, 60_000, 600_000], jitterRatio: 0.2 },
  holMaxAgeMs: 60_000,
  holMinResolvedBehind: 1,
  holCheckIntervalMs: 1_000,
  commitIntervalMs: 1_000,
  publishAttempts: 3,
  publishBackoffMs: 200,
  requeueDelayMs: 1_000,
});

export interface DispatcherDeps {
  source: MessageSource;
  delivery: DeliveryClient;
  publisher: Publisher;
  metrics?: Metrics;
  logger?: Logger;
  now?: () => number;
}

type EntryState = 'delayed' | 'waiting' | 'ready' | 'inflight' | 'diverting' | 'settled';

interface Entry {
  msg: InboundMessage;
  ps: PartitionState;
  messageId: string;
  attempt: number;
  key: string | null;
  state: EntryState;
  slotHeld: boolean;
  registeredAt: number;
  /** Set when the message FIRST starts being processed; HOL age is measured from here. */
  startedAt: number | undefined;
  abort: AbortController | undefined;
  timer: NodeJS.Timeout | undefined;
  orderingGap: boolean;
}

interface PartitionState {
  tp: TopicPartition;
  tracker: OffsetTracker;
  entries: Map<number, Entry>;
  ready: Entry[];
  sequencer: KeySequencer<Entry>;
  overflowKeys: Set<string>;
  gapKeys: Set<string>;
  inFlight: number;
  buffered: number;
  paused: boolean;
  pendingCommit: number | undefined;
  lastCommitted: number | undefined;
  committing: boolean;
}

export interface PartitionStats {
  topic: string;
  partition: number;
  buffered: number;
  inFlight: number;
  paused: boolean;
  committable: number | undefined;
  lastCommitted: number | undefined;
}

const sleep = (ms: number, signal?: AbortSignal): Promise<void> =>
  new Promise((resolve) => {
    if (signal?.aborted) return resolve();
    const t = setTimeout(done, ms);
    const onAbort = () => { clearTimeout(t); done(); };
    function done() { signal?.removeEventListener('abort', onAbort); resolve(); }
    signal?.addEventListener('abort', onAbort, { once: true });
  });

/**
 * Dispatcher - decouples parallelism from partitions and commits from processing order.
 *
 * Responsibilities, with the SRS requirement each one implements:
 *   accept()            FR-01  take messages from the source without blocking the Kafka client
 *   start()/pump()      FR-04  up to N in-flight messages per partition, bounded per group (FR-11)
 *   run()               FR-02/03  push over the DeliveryClient, require an ack or nack
 *   settle()+tracker    FR-05  commit only the highest contiguous resolved offset
 *   retry/DLQ           FR-06/07  retry tiers (NONE) or in-place retry (PER_KEY), then dead-letter
 *   holTick()           FR-08/09  detect a blocking message and move it out of the commit path
 *   KeySequencer        FR-10  optional per-key ordering
 *   revokeAll()         FR-14  drop in-flight state on rebalance; unresolved messages are redelivered
 *   metrics             FR-13
 */
export class Dispatcher {
  private readonly cfg: DispatcherConfig;
  private readonly source: MessageSource;
  private readonly delivery: DeliveryClient;
  private readonly publisher: Publisher;
  private readonly metrics: Metrics;
  private readonly log: Logger;
  private readonly now: () => number;
  private readonly retry: RetryPolicy;

  private partitions = new Map<string, PartitionState>();
  private inFlightTotal = 0;
  private rr = 0;
  private running = false;
  private draining = false;
  private commitTimer: NodeJS.Timeout | undefined;
  private holTimer: NodeJS.Timeout | undefined;

  constructor(cfg: DispatcherConfig, deps: DispatcherDeps, rand: () => number = Math.random) {
    this.cfg = cfg;
    this.source = deps.source;
    this.delivery = deps.delivery;
    this.publisher = deps.publisher;
    this.metrics = deps.metrics ?? noopMetrics;
    this.log = deps.logger ?? noopLogger;
    this.now = deps.now ?? Date.now;
    this.retry = new RetryPolicy(cfg.retry, rand);
  }

  start(): void {
    if (this.running) return;
    this.running = true;
    this.draining = false;
    this.commitTimer = setInterval(() => void this.flushCommits(), this.cfg.commitIntervalMs);
    this.holTimer = setInterval(() => this.holTick(), this.cfg.holCheckIntervalMs);
    this.commitTimer.unref();
    this.holTimer.unref();
  }

  /** FR-01. Synchronous and non-blocking: the Kafka client must never wait on processing. */
  accept(msg: InboundMessage): void {
    if (!this.running || this.draining) return;
    const ps = this.partitionOf(msg);
    if (!ps.tracker.register(msg.offset)) {
      this.log.debug({ tp: tpId(ps.tp), offset: msg.offset }, 'duplicate registration ignored');
      return;
    }
    const keyBuf = msg.key;
    const entry: Entry = {
      msg, ps, messageId: messageIdOf(msg), attempt: attemptOf(msg),
      key: this.cfg.ordering === 'PER_KEY' && keyBuf !== null ? keyBuf.toString('base64') : null,
      state: 'ready', slotHeld: false, registeredAt: this.now(), startedAt: undefined,
      abort: undefined, timer: undefined, orderingGap: false,
    };
    ps.entries.set(msg.offset, entry);
    ps.buffered++;

    const delay = notBeforeOf(msg) - this.now();
    if (delay > 0) {
      entry.state = 'delayed';
      entry.timer = setTimeout(() => { entry.timer = undefined; if (entry.state === 'delayed') this.enqueue(entry); }, delay);
      entry.timer.unref?.();
    } else {
      this.enqueue(entry);
    }
    this.updateGauges(ps);
    this.checkBackpressure(ps);
  }

  /** FR-14. Called on a consumer-group rebalance. Unresolved messages are redelivered from the committed offset. */
  async revokeAll(): Promise<void> {
    await this.flushCommits().catch(() => undefined);
    for (const ps of this.partitions.values()) {
      for (const e of ps.entries.values()) {
        if (e.timer) clearTimeout(e.timer);
        e.abort?.abort();
        e.state = 'settled';
        e.slotHeld = false;
      }
      ps.entries.clear();
      ps.ready.length = 0;
      ps.sequencer.clear();
      this.metrics.paused(this.cfg.groupId, ps.tp, false);
      this.metrics.buffered(this.cfg.groupId, ps.tp, 0);
    }
    this.partitions.clear();
    this.inFlightTotal = 0;
    this.metrics.inFlight(this.cfg.groupId, 0);
  }

  /** Graceful stop: refuse new messages, let in-flight work finish (bounded), then commit. */
  async shutdown(timeoutMs = 15_000): Promise<void> {
    this.draining = true;
    const deadline = this.now() + timeoutMs;
    while (this.now() < deadline && this.hasLiveWork()) await sleep(20);
    for (const ps of this.partitions.values()) for (const e of ps.entries.values()) {
      if (e.timer) clearTimeout(e.timer);
      e.abort?.abort();
    }
    await this.flushCommits().catch(() => undefined);
    this.running = false;
    if (this.commitTimer) clearInterval(this.commitTimer);
    if (this.holTimer) clearInterval(this.holTimer);
  }

  stats(): PartitionStats[] {
    return [...this.partitions.values()].map((ps) => ({
      topic: ps.tp.topic, partition: ps.tp.partition, buffered: ps.buffered, inFlight: ps.inFlight,
      paused: ps.paused, committable: ps.tracker.committable, lastCommitted: ps.lastCommitted,
    }));
  }

  get inFlight(): number { return this.inFlightTotal; }

  // ---------------------------------------------------------------- scheduling

  private hasLiveWork(): boolean {
    for (const ps of this.partitions.values()) for (const e of ps.entries.values()) if (e.state === 'inflight' || e.state === 'diverting') return true;
    return false;
  }

  private partitionOf(msg: InboundMessage): PartitionState {
    const tp: TopicPartition = { topic: msg.topic, partition: msg.partition };
    const id = tpId(tp);
    let ps = this.partitions.get(id);
    if (!ps) {
      ps = {
        tp, tracker: new OffsetTracker(), entries: new Map(), ready: [], sequencer: new KeySequencer<Entry>(),
        overflowKeys: new Set(), gapKeys: new Set(), inFlight: 0, buffered: 0, paused: false,
        pendingCommit: undefined, lastCommitted: undefined, committing: false,
      };
      this.partitions.set(id, ps);
    }
    return ps;
  }

  /** Put an entry through the (optional) key sequencer, then try to start work. */
  private enqueue(entry: Entry): void {
    const ps = entry.ps;
    if (entry.key !== null) {
      if (ps.sequencer.submit(entry.key, entry) === 'queued') {
        entry.state = 'waiting';
        if (ps.sequencer.waitingCount(entry.key) >= this.cfg.maxQueuedPerKey) ps.overflowKeys.add(entry.key);
        this.checkBackpressure(ps);
        return;
      }
    }
    this.makeReady(entry);
  }

  private makeReady(entry: Entry): void {
    entry.state = 'ready';
    entry.ps.ready.push(entry);
    this.pump();
  }

  /** Round-robin over partitions so one busy partition cannot starve the others. */
  private pump(): void {
    if (!this.running) return;
    const list = [...this.partitions.values()];
    if (list.length === 0) return;
    let progressed = true;
    while (progressed && this.inFlightTotal < this.cfg.maxInFlightTotal) {
      progressed = false;
      for (let i = 0; i < list.length && this.inFlightTotal < this.cfg.maxInFlightTotal; i++) {
        const ps = list[(this.rr + i) % list.length] as PartitionState;
        if (ps.inFlight < this.cfg.maxInFlightPerPartition && ps.ready.length > 0) {
          const entry = ps.ready.shift() as Entry;
          if (entry.state !== 'ready') continue;
          this.startEntry(entry);
          progressed = true;
        }
      }
      this.rr++;
    }
  }

  private startEntry(entry: Entry): void {
    const ps = entry.ps;
    entry.state = 'inflight';
    entry.slotHeld = true;
    if (entry.startedAt === undefined) entry.startedAt = this.now();
    ps.inFlight++;
    this.inFlightTotal++;
    if (entry.key !== null && ps.gapKeys.delete(entry.key)) entry.orderingGap = true;
    this.metrics.inFlight(this.cfg.groupId, this.inFlightTotal);
    void this.run(entry);
  }

  private releaseSlot(entry: Entry): void {
    if (!entry.slotHeld) return;
    entry.slotHeld = false;
    entry.ps.inFlight--;
    this.inFlightTotal--;
    this.metrics.inFlight(this.cfg.groupId, this.inFlightTotal);
  }

  // ---------------------------------------------------------------- processing

  private async run(entry: Entry): Promise<void> {
    try {
      for (;;) {
        if (entry.state !== 'inflight') return;
        const t0 = this.now();
        const outcome = await this.callDelivery(entry);
        if (entry.state !== 'inflight') return; // diverted by the HOL monitor or revoked meanwhile
        this.metrics.ackLatency(this.cfg.groupId, this.latencyLabel(outcome), (this.now() - t0) / 1000);

        if (outcome.status === 'ACK') { this.settle(entry, 'acked'); return; }

        const decision = this.retry.decide(entry.attempt, outcome.status === 'NACK_PERMANENT' ? 'permanent' : 'retryable');
        if (decision.action === 'dlq') {
          await this.deadLetter(entry, decision.reason, outcome.detail);
          if (entry.state !== 'inflight') return;
          this.settle(entry, 'dead_lettered');
          return;
        }
        if (entry.key !== null) {
          // PER_KEY: retry IN PLACE so ordering is preserved; the key stays blocked (ADR-0003/0004).
          await sleep(decision.delayMs, entry.abort?.signal);
          if (entry.state !== 'inflight') return;
          entry.attempt = decision.nextAttempt;
          continue;
        }
        // NONE: hand the message to a delayed retry topic and move on (this is what unblocks the partition).
        await this.publishRetry(entry, decision, outcome.detail);
        if (entry.state !== 'inflight') return;
        this.metrics.retried(this.cfg.groupId, decision.tier);
        this.settle(entry, 'retried');
        return;
      }
    } catch (err) {
      // Publishing to retry/DLQ failed after all attempts. NEVER resolve: re-queue so nothing is lost.
      this.log.error({ err: String(err), tp: tpId(entry.ps.tp), offset: entry.msg.offset }, 'retry/DLQ publish failed; re-queueing message');
      this.requeueLater(entry);
    }
  }

  private async callDelivery(entry: Entry): Promise<DeliveryOutcome> {
    const ac = new AbortController();
    entry.abort = ac;
    const origin = originOf(entry.msg);
    const req: DeliveryRequest = {
      messageId: entry.messageId, topic: origin.topic, partition: origin.partition, offset: origin.offset,
      key: entry.msg.key, value: entry.msg.value, headers: userHeaders(entry.msg.headers),
      timestampMs: entry.msg.timestamp, attempt: entry.attempt, orderingGap: entry.orderingGap,
      replay: entry.msg.headers[H.replay] === 'true', consumerGroup: this.cfg.groupId,
    };
    try {
      return await this.delivery.deliver(req, { signal: ac.signal, deadlineMs: this.cfg.processingTimeoutMs });
    } catch (err) {
      return { status: 'NACK_RETRYABLE', detail: ac.signal.aborted ? 'aborted' : `delivery error: ${String(err)}` };
    }
  }

  private latencyLabel(o: DeliveryOutcome): 'ack' | 'retryable' | 'permanent' {
    return o.status === 'ACK' ? 'ack' : o.status === 'NACK_PERMANENT' ? 'permanent' : 'retryable';
  }

  /** Marks the message resolved: frees the slot, releases the key, advances the commit watermark. */
  private settle(entry: Entry, result: 'acked' | 'retried' | 'dead_lettered'): void {
    if (entry.state === 'settled') return;
    const ps = entry.ps;
    if (this.partitions.get(tpId(ps.tp)) !== ps) { entry.state = 'settled'; return; } // revoked partition
    this.releaseSlot(entry);
    entry.state = 'settled';
    if (entry.timer) clearTimeout(entry.timer);
    ps.entries.delete(entry.msg.offset);
    ps.buffered--;
    const wm = ps.tracker.resolve(entry.msg.offset);
    if (wm !== undefined) ps.pendingCommit = wm;
    this.metrics.eventLatency(this.cfg.groupId, result, Math.max(0, this.now() - entry.msg.timestamp) / 1000);

    if (entry.key !== null) {
      if (result === 'dead_lettered') ps.gapKeys.add(entry.key);
      const next = ps.sequencer.release(entry.key);
      if (next) { this.makeReady(next); }
      if (ps.sequencer.waitingCount(entry.key) <= Math.floor(this.cfg.maxQueuedPerKey / 2)) ps.overflowKeys.delete(entry.key);
    }
    this.updateGauges(ps);
    this.checkBackpressure(ps);
    this.pump();
  }

  /** The message could not be settled (broker publish failing). Keep it unresolved and try again later. */
  private requeueLater(entry: Entry): void {
    if (entry.state === 'settled') return;
    this.releaseSlot(entry);
    entry.state = 'delayed';
    entry.abort?.abort();
    entry.timer = setTimeout(() => {
      entry.timer = undefined;
      if (entry.state !== 'delayed') return;
      if (entry.key !== null) this.makeReady(entry); // key is still held by this entry; do not re-submit
      else this.enqueue(entry);
    }, this.cfg.requeueDelayMs);
    entry.timer.unref?.();
    this.pump();
  }

  // ---------------------------------------------------------------- retry / DLQ publishing

  private baseRecord(entry: Entry): { record: PublishRecord; origin: ReturnType<typeof originOf> } {
    const origin = originOf(entry.msg);
    const now = this.now();
    const headers: Record<string, string> = {
      ...userHeaders(entry.msg.headers),
      [H.messageId]: entry.messageId,
      [H.origTopic]: origin.topic,
      [H.origPartition]: String(origin.partition),
      [H.origOffset]: String(origin.offset),
      [H.firstFailureTs]: entry.msg.headers[H.firstFailureTs] ?? String(now),
      [H.lastFailureTs]: String(now),
    };
    return { record: { key: entry.msg.key, value: entry.msg.value, headers }, origin };
  }

  private async publishRetry(entry: Entry, d: Extract<RetryDecision, { action: 'retry' }>, detail?: string): Promise<void> {
    const { record, origin } = this.baseRecord(entry);
    record.headers[H.attempt] = String(d.nextAttempt);
    record.headers[H.notBefore] = String(this.now() + d.delayMs);
    if (detail) record.headers[H.lastError] = detail.slice(0, 512);
    await this.publishWithRetry(retryTopic(origin.topic, d.tier), record);
  }

  private async deadLetter(entry: Entry, reason: string, detail?: string): Promise<void> {
    const { record, origin } = this.baseRecord(entry);
    record.headers[H.attempt] = String(entry.attempt);
    record.headers[H.dlqReason] = reason;
    if (detail) record.headers[H.lastError] = detail.slice(0, 512);
    await this.publishWithRetry(dlqTopic(origin.topic), record);
    this.metrics.deadLettered(this.cfg.groupId, reason);
  }

  private async publishWithRetry(topic: string, record: PublishRecord): Promise<void> {
    let lastErr: unknown;
    for (let i = 0; i < this.cfg.publishAttempts; i++) {
      try { await this.publisher.publish(topic, record); return; } catch (err) {
        lastErr = err;
        await sleep(this.cfg.publishBackoffMs * (i + 1));
      }
    }
    throw lastErr;
  }

  // ---------------------------------------------------------------- HOL detection and mitigation (FR-08, FR-09)

  private holTick(): void {
    const now = this.now();
    for (const ps of this.partitions.values()) {
      for (let guard = 0; guard < 16; guard++) {
        const head = ps.tracker.head();
        if (!head || head.resolvedBehind < this.cfg.holMinResolvedBehind) break;
        const entry = ps.entries.get(head.offset);
        if (!entry || entry.state !== 'inflight' || entry.startedAt === undefined) break;
        if (now - entry.startedAt < this.cfg.holMaxAgeMs) break;
        void this.divert(entry);
        if (entry.state === 'inflight') break;
      }
    }
  }

  /**
   * Move a blocking message out of the commit path.
   *  NONE:    republish to the next retry tier (counts as an attempt), or the DLQ if attempts are exhausted.
   *  PER_KEY: dead-letter (re-publishing to a retry topic would break per-key order); the next message
   *           for that key is delivered with orderingGap = true.
   * The in-flight call is cancelled; if the service still completes it later, ADR-0002 idempotency applies.
   */
  private async divert(entry: Entry): Promise<void> {
    if (entry.state !== 'inflight') return;
    entry.state = 'diverting';
    entry.abort?.abort();
    this.log.warn({ tp: tpId(entry.ps.tp), offset: entry.msg.offset, key: entry.key }, 'head-of-line blocking detected; diverting message');
    try {
      const decision = entry.key === null ? this.retry.decide(entry.attempt, 'retryable') : ({ action: 'dlq', reason: 'exhausted' } as const);
      if (decision.action === 'retry') {
        await this.publishRetry(entry, decision, 'head-of-line blocking: processing exceeded holMaxAgeMs');
        this.metrics.retried(this.cfg.groupId, decision.tier);
        this.metrics.holEvent(this.cfg.groupId, 'retry');
        this.settle(entry, 'retried');
      } else {
        await this.deadLetter(entry, 'hol-blocked', 'head-of-line blocking: processing exceeded holMaxAgeMs');
        this.metrics.holEvent(this.cfg.groupId, 'dead_letter');
        this.settle(entry, 'dead_lettered');
      }
    } catch (err) {
      this.log.error({ err: String(err) }, 'HOL diversion publish failed; re-queueing message');
      this.requeueLater(entry);
    }
  }

  // ---------------------------------------------------------------- backpressure

  private checkBackpressure(ps: PartitionState): void {
    const over = ps.buffered >= this.cfg.maxBufferedPerPartition || ps.overflowKeys.size > 0;
    const low = ps.buffered <= Math.floor(this.cfg.maxBufferedPerPartition / 2) && ps.overflowKeys.size === 0;
    if (over && !ps.paused) {
      ps.paused = true;
      this.source.pause(ps.tp);
      this.metrics.paused(this.cfg.groupId, ps.tp, true);
    } else if (ps.paused && low) {
      ps.paused = false;
      this.source.resume(ps.tp);
      this.metrics.paused(this.cfg.groupId, ps.tp, false);
    }
  }

  private updateGauges(ps: PartitionState): void {
    this.metrics.buffered(this.cfg.groupId, ps.tp, ps.buffered);
  }

  // ---------------------------------------------------------------- commits (FR-05)

  async flushCommits(): Promise<void> {
    const jobs: Promise<void>[] = [];
    for (const ps of this.partitions.values()) {
      const next = ps.pendingCommit;
      if (next === undefined || next === ps.lastCommitted || ps.committing) continue;
      ps.committing = true;
      jobs.push(
        this.source.commit(ps.tp, next).then(
          () => { ps.lastCommitted = Math.max(ps.lastCommitted ?? 0, next); this.metrics.committed(this.cfg.groupId, ps.tp); },
          (err) => { this.metrics.commitFailed(this.cfg.groupId, ps.tp); this.log.warn({ tp: tpId(ps.tp), err: String(err) }, 'offset commit failed; will retry'); },
        ).finally(() => { ps.committing = false; }),
      );
    }
    await Promise.all(jobs);
  }
}

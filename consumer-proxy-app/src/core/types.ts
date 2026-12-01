/**
 * Core domain types and ports (hexagonal architecture).
 *
 * The dispatcher in `dispatcher.ts` depends ONLY on the interfaces declared here.
 * Kafka (kafkajs), gRPC and Prometheus are adapters that implement these ports,
 * which is what makes the core logic unit-testable without any infrastructure.
 */

/** Kafka offsets are int64; JS numbers are exact up to 2^53, which is enough for this prototype. */
export type Offset = number;

export interface TopicPartition {
  topic: string;
  partition: number;
}

export interface InboundMessage {
  topic: string;
  partition: number;
  offset: Offset;
  key: Buffer | null;
  value: Buffer | null;
  headers: Record<string, string>;
  /** Producer/log-append timestamp in epoch milliseconds. Used for end-to-end latency. */
  timestamp: number;
}

/** SRS FR-10 / ADR-0003: NONE (default) = no ordering; PER_KEY = one in-flight message per record key. */
export type Ordering = 'NONE' | 'PER_KEY';

/** SRS FR-03 / ADR-0004 classification of a service reply. */
export type AckStatus = 'ACK' | 'NACK_RETRYABLE' | 'NACK_PERMANENT';

export interface DeliveryRequest {
  /** Stable across retries/redeliveries (ADR-0002). */
  messageId: string;
  /** ORIGINAL topic/partition/offset, even when the message is read from a retry topic. */
  topic: string;
  partition: number;
  offset: Offset;
  key: Buffer | null;
  value: Buffer | null;
  headers: Record<string, string>;
  timestampMs: number;
  /** 1-based delivery attempt (ADR-0004). */
  attempt: number;
  /** True if an earlier message with the same key was dead-lettered (ADR-0003). */
  orderingGap: boolean;
  replay: boolean;
  consumerGroup: string;
}

export interface DeliveryOutcome {
  status: AckStatus;
  detail?: string;
}

/** Port: how the proxy pushes a message to a consumer service (implemented over gRPC). */
export interface DeliveryClient {
  /** Must resolve (never reject) for transport errors, mapping them to NACK_RETRYABLE/NACK_PERMANENT. */
  deliver(req: DeliveryRequest, opts: { signal: AbortSignal; deadlineMs: number }): Promise<DeliveryOutcome>;
  close(): Promise<void>;
}

/** Port: the broker side of consumption (implemented by the kafkajs adapter). */
export interface MessageSource {
  pause(tp: TopicPartition): void;
  resume(tp: TopicPartition): void;
  /** Commit `nextOffset` = last processed offset + 1 (Kafka convention). */
  commit(tp: TopicPartition, nextOffset: Offset): Promise<void>;
}

export interface PublishRecord {
  key: Buffer | null;
  value: Buffer | null;
  headers: Record<string, string>;
}

/** Port: publishing to retry and dead-letter topics. */
export interface Publisher {
  publish(topic: string, record: PublishRecord): Promise<void>;
}

export type AckLatencyOutcome = 'ack' | 'retryable' | 'permanent' | 'aborted';
export type EventResult = 'acked' | 'retried' | 'dead_lettered';

/** Port: observability (SRS FR-13). */
export interface Metrics {
  inFlight(group: string, n: number): void;
  buffered(group: string, tp: TopicPartition, n: number): void;
  paused(group: string, tp: TopicPartition, paused: boolean): void;
  lag(group: string, tp: TopicPartition, n: number): void;
  ackLatency(group: string, outcome: AckLatencyOutcome, seconds: number): void;
  eventLatency(group: string, result: EventResult, seconds: number): void;
  retried(group: string, tier: number): void;
  deadLettered(group: string, reason: string): void;
  holEvent(group: string, action: 'retry' | 'dead_letter'): void;
  committed(group: string, tp: TopicPartition): void;
  commitFailed(group: string, tp: TopicPartition): void;
}

export interface Logger {
  debug(obj: object | string, msg?: string): void;
  info(obj: object | string, msg?: string): void;
  warn(obj: object | string, msg?: string): void;
  error(obj: object | string, msg?: string): void;
}

export const noopLogger: Logger = { debug() {}, info() {}, warn() {}, error() {} };

export const noopMetrics: Metrics = {
  inFlight() {}, buffered() {}, paused() {}, lag() {}, ackLatency() {}, eventLatency() {},
  retried() {}, deadLettered() {}, holEvent() {}, committed() {}, commitFailed() {},
};

export const tpId = (tp: TopicPartition): string => `${tp.topic}:${tp.partition}`;

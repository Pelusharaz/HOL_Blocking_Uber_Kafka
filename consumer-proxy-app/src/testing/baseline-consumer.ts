import type { DeliveryClient, DeliveryRequest, InboundMessage, MessageSource, Publisher } from '../core/types.js';
import { RetryPolicy, type RetryConfig } from '../core/retry-policy.js';
import { dlqTopic, messageIdOf, originOf } from '../core/headers.js';
import { RecordingMetrics } from './recording-metrics.js';

const sleep = (ms: number) => new Promise<void>((r) => setTimeout(r, ms));

/**
 * The "BEFORE" architecture: a classic pull consumer. One message at a time per partition, offset
 * committed after each message, retries done IN PLACE (so a failing message blocks the partition).
 * It uses the same DeliveryClient so the A/B comparison differs only in the consumption model.
 */
export class BaselineConsumer {
  private readonly chains = new Map<string, Promise<void>>();
  private readonly policy: RetryPolicy;

  constructor(
    private readonly source: MessageSource, private readonly publisher: Publisher, private readonly delivery: DeliveryClient,
    private readonly metrics: RecordingMetrics, private readonly timeoutMs: number, retry: RetryConfig,
  ) {
    this.policy = new RetryPolicy(retry);
  }

  accept(msg: InboundMessage): void {
    const id = `${msg.topic}:${msg.partition}`;
    const prev = this.chains.get(id) ?? Promise.resolve();
    this.chains.set(id, prev.then(() => this.process(msg)));
  }

  async idle(): Promise<void> { await Promise.all(this.chains.values()); }

  private async process(msg: InboundMessage): Promise<void> {
    const origin = originOf(msg);
    const base: Omit<DeliveryRequest, 'attempt'> = {
      messageId: messageIdOf(msg), topic: origin.topic, partition: origin.partition, offset: origin.offset, key: msg.key,
      value: msg.value, headers: msg.headers, timestampMs: msg.timestamp, orderingGap: false, replay: false, consumerGroup: 'baseline',
    };
    let attempt = 1;
    for (;;) {
      const out = await this.delivery.deliver({ ...base, attempt }, { signal: new AbortController().signal, deadlineMs: this.timeoutMs });
      if (out.status === 'ACK') { this.metrics.eventLatency('baseline', 'acked', (Date.now() - msg.timestamp) / 1000); break; }
      const d = this.policy.decide(attempt, out.status === 'NACK_PERMANENT' ? 'permanent' : 'retryable');
      if (d.action === 'dlq') {
        await this.publisher.publish(dlqTopic(origin.topic), { key: msg.key, value: msg.value, headers: msg.headers });
        this.metrics.deadLettered('baseline', d.reason);
        this.metrics.eventLatency('baseline', 'dead_lettered', (Date.now() - msg.timestamp) / 1000);
        break;
      }
      await sleep(d.delayMs); // blocks the partition: this IS head-of-line blocking
      attempt = d.nextAttempt;
    }
    await this.source.commit({ topic: msg.topic, partition: msg.partition }, msg.offset + 1);
  }
}

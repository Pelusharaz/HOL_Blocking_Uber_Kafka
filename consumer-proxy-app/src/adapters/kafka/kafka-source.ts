import type { Consumer, KafkaMessage, IHeaders } from 'kafkajs';
import type { InboundMessage, MessageSource, Offset, TopicPartition } from '../../core/types.js';

/** MessageSource backed by a kafkajs Consumer running with autoCommit disabled. */
export class KafkaSource implements MessageSource {
  constructor(private readonly consumer: Pick<Consumer, 'pause' | 'resume' | 'commitOffsets'>) {}

  pause(tp: TopicPartition): void {
    this.consumer.pause([{ topic: tp.topic, partitions: [tp.partition] }]);
  }

  resume(tp: TopicPartition): void {
    this.consumer.resume([{ topic: tp.topic, partitions: [tp.partition] }]);
  }

  async commit(tp: TopicPartition, nextOffset: Offset): Promise<void> {
    await this.consumer.commitOffsets([{ topic: tp.topic, partition: tp.partition, offset: String(nextOffset) }]);
  }
}

export function headersToRecord(h: IHeaders | undefined): Record<string, string> {
  const out: Record<string, string> = {};
  if (!h) return out;
  for (const [k, v] of Object.entries(h)) {
    const first = Array.isArray(v) ? v[0] : v;
    if (first === undefined || first === null) continue;
    out[k] = Buffer.isBuffer(first) ? first.toString('utf8') : String(first);
  }
  return out;
}

export function toInbound(topic: string, partition: number, m: KafkaMessage): InboundMessage {
  const offset = Number(m.offset);
  if (!Number.isSafeInteger(offset)) throw new RangeError(`offset ${m.offset} exceeds 2^53 (prototype limitation)`);
  return {
    topic, partition, offset,
    key: m.key ?? null,
    value: m.value ?? null,
    headers: headersToRecord(m.headers),
    timestamp: Number(m.timestamp),
  };
}

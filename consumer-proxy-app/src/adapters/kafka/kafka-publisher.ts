import type { Producer } from 'kafkajs';
import type { PublishRecord, Publisher } from '../../core/types.js';

/** Publisher for retry/DLQ topics. Uses an idempotent producer with acks=all (no loss, no duplicates on retry). */
export class KafkaPublisher implements Publisher {
  constructor(private readonly producer: Pick<Producer, 'send'>) {}

  async publish(topic: string, record: PublishRecord): Promise<void> {
    await this.producer.send({
      topic,
      acks: -1,
      messages: [{ key: record.key, value: record.value, headers: record.headers }],
    });
  }
}

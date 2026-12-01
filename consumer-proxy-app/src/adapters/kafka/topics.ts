import type { Admin } from 'kafkajs';
import { dlqTopic, retryTopic } from '../../core/headers.js';
import type { Logger } from '../../core/types.js';

/** All derived topics for one source topic: retry tiers 1..tiers plus the dead-letter topic. */
export function derivedTopics(source: string, tiers: number): string[] {
  const out: string[] = [];
  for (let t = 1; t <= tiers; t++) out.push(retryTopic(source, t));
  out.push(dlqTopic(source));
  return out;
}

/**
 * Create retry/DLQ topics with the SAME partition count as the source topic (so a key keeps mapping to
 * the same partition number everywhere). Idempotent: existing topics are left untouched.
 */
export async function ensureDerivedTopics(
  admin: Admin, sources: string[], tiers: number, replicationFactor: number, log: Logger,
): Promise<void> {
  const meta = await admin.fetchTopicMetadata({ topics: sources });
  const wanted: { topic: string; numPartitions: number; replicationFactor: number }[] = [];
  for (const t of meta.topics) {
    for (const d of derivedTopics(t.name, tiers)) wanted.push({ topic: d, numPartitions: t.partitions.length, replicationFactor });
  }
  const created = await admin.createTopics({ waitForLeaders: true, topics: wanted });
  log.info({ requested: wanted.length, createdAny: created }, 'ensured retry/DLQ topics');
}

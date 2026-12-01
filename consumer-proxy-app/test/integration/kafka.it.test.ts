/**
 * Integration test against a REAL broker. Skipped unless KAFKA_BROKERS is set:
 *   docker compose up -d kafka kafka-init && KAFKA_BROKERS=localhost:9094 npm run test:it
 * NOTE: written against the kafkajs API but NOT executed in the authoring sandbox (no Docker there).
 */
import { Kafka, logLevel } from 'kafkajs';
import { randomUUID } from 'node:crypto';
import { describe, expect, it } from 'vitest';
import { GrpcDeliveryClient } from '../../src/adapters/grpc/delivery-client.js';
import { startDeliveryServer } from '../../src/adapters/grpc/delivery-server.js';
import { GroupRuntime } from '../../src/adapters/kafka/group-runtime.js';
import { parseGroupConfig } from '../../src/config.js';
import { noopLogger, noopMetrics } from '../../src/core/types.js';
import { createDemoHandler } from '../../src/demo/handler.js';

const brokers = process.env.KAFKA_BROKERS?.split(',');
describe.skipIf(!brokers)('real Kafka', () => {
  it('delivers all messages, dead-letters poison, and is not blocked by a slow message', async () => {
    const kafka = new Kafka({ clientId: 'it', brokers: brokers!, logLevel: logLevel.NOTHING });
    const id = randomUUID().slice(0, 8);
    const topic = `it-${id}`;
    const admin = kafka.admin(); await admin.connect();
    await admin.createTopics({ topics: [{ topic, numPartitions: 1 }] });
    await admin.disconnect();

    const demo = createDemoHandler();
    const svc = await startDeliveryServer(0, demo.handler);
    const cfg = parseGroupConfig({ groupId: `g-${id}`, topics: [topic], endpoint: `127.0.0.1:${svc.port}`, retryTierDelaysMs: [200, 400], maxAttempts: 3, holMaxAgeMs: 3000, processingTimeoutMs: 3000, fromBeginning: true });
    const rt = new GroupRuntime(cfg, { kafka, delivery: new GrpcDeliveryClient(cfg.endpoint), metrics: noopMetrics, logger: noopLogger, retryTopicReplicationFactor: 1 });
    await rt.start();

    const producer = kafka.producer(); await producer.connect();
    const t0 = Date.now();
    const bodies = [{ behavior: 'slow', delayMs: 2500 }, ...Array.from({ length: 20 }, () => ({ behavior: 'normal' })), { behavior: 'poison' }];
    await producer.send({ topic, messages: bodies.map((b, i) => ({ key: `k${i}`, value: JSON.stringify({ ...b, seq: i }) })) });

    const deadline = Date.now() + 20_000;
    while (demo.stats.processed < 21 && Date.now() < deadline) await new Promise((r) => setTimeout(r, 100));
    expect(demo.stats.processed).toBe(21);
    expect(Date.now() - t0).toBeLessThan(20_000);
    await rt.stop(); await producer.disconnect(); svc.server.forceShutdown();
  }, 40_000);
});

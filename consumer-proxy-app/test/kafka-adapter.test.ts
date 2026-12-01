import type { Kafka } from 'kafkajs';
import { describe, expect, it, vi } from 'vitest';
import { GroupRuntime } from '../src/adapters/kafka/group-runtime.js';
import { KafkaSource, headersToRecord, toInbound } from '../src/adapters/kafka/kafka-source.js';
import { parseGroupConfig } from '../src/config.js';
import { noopLogger, noopMetrics } from '../src/core/types.js';
import { ack, ScriptedDelivery } from '../src/testing/scripted-delivery.js';
import { waitFor } from './helpers.js';

describe('KafkaSource', () => {
  it('maps pause/resume/commit onto kafkajs calls; commit sends the NEXT offset as a string', async () => {
    const c = { pause: vi.fn(), resume: vi.fn(), commitOffsets: vi.fn().mockResolvedValue(undefined) };
    const s = new KafkaSource(c);
    s.pause({ topic: 't', partition: 2 });
    s.resume({ topic: 't', partition: 2 });
    await s.commit({ topic: 't', partition: 2 }, 42);
    expect(c.pause).toHaveBeenCalledWith([{ topic: 't', partitions: [2] }]);
    expect(c.resume).toHaveBeenCalledWith([{ topic: 't', partitions: [2] }]);
    expect(c.commitOffsets).toHaveBeenCalledWith([{ topic: 't', partition: 2, offset: '42' }]);
  });
});

describe('record conversion', () => {
  it('flattens headers (Buffer, string, array, undefined)', () => {
    expect(headersToRecord({ a: Buffer.from('1'), b: '2', c: [Buffer.from('3'), Buffer.from('4')], d: undefined })).toEqual({ a: '1', b: '2', c: '3' });
    expect(headersToRecord(undefined)).toEqual({});
  });
  it('converts a kafkajs message and rejects unsafe offsets', () => {
    const m = { key: Buffer.from('k'), value: null, headers: { h: 'v' }, timestamp: '1700000000000', offset: '7', attributes: 0 };
    expect(toInbound('t', 1, m)).toEqual({ topic: 't', partition: 1, offset: 7, key: Buffer.from('k'), value: null, headers: { h: 'v' }, timestamp: 1700000000000 });
    expect(() => toInbound('t', 1, { ...m, offset: '9007199254740993' })).toThrow(RangeError);
  });
});

/** Minimal fake of the kafkajs surface GroupRuntime touches. */
function fakeKafka() {
  const handlers: Record<string, () => void> = {};
  const calls = { createdTopics: [] as string[], subscribed: [] as string[], commits: [] as unknown[], sent: [] as { topic: string; messages: unknown[] }[], resolved: [] as string[], run: undefined as undefined | Record<string, unknown> };
  const consumer = {
    events: { REBALANCING: 'rebalancing', CRASH: 'crash' },
    on: (e: string, h: () => void) => { handlers[e] = h; return () => undefined; },
    connect: async () => undefined, disconnect: vi.fn(async () => undefined),
    subscribe: async ({ topics }: { topics: string[] }) => { calls.subscribed.push(...topics); },
    run: async (cfg: Record<string, unknown>) => { calls.run = cfg; },
    pause: vi.fn(), resume: vi.fn(),
    commitOffsets: async (o: unknown[]) => { calls.commits.push(...o); },
  };
  const producer = { connect: async () => undefined, disconnect: vi.fn(async () => undefined), send: async (r: { topic: string; messages: unknown[] }) => { calls.sent.push(r); return []; } };
  const admin = {
    connect: async () => undefined, disconnect: async () => undefined,
    listTopics: async () => ['orders'],
    fetchTopicMetadata: async () => ({ topics: [{ name: 'orders', partitions: [{}, {}] }] }),
    createTopics: async ({ topics }: { topics: { topic: string }[] }) => { calls.createdTopics.push(...topics.map((t) => t.topic)); return true; },
  };
  const kafka = { admin: () => admin, producer: () => producer, consumer: () => consumer } as unknown as Kafka;
  return { kafka, calls, handlers, consumer, producer };
}

describe('GroupRuntime wiring (fake kafkajs)', () => {
  const cfg = parseGroupConfig({ groupId: 'g', topics: ['orders'], endpoint: 'svc:1', retryTierDelaysMs: [10, 20], maxAttempts: 3 });

  it('creates derived topics, subscribes to source+retry topics (not DLQ), disables auto-commit/auto-resolve', async () => {
    const f = fakeKafka();
    const rt = new GroupRuntime(cfg, { kafka: f.kafka, delivery: new ScriptedDelivery(async () => ack), metrics: noopMetrics, logger: noopLogger, retryTopicReplicationFactor: 1 });
    await rt.start();
    expect(rt.state).toBe('RUNNING');
    expect(f.calls.createdTopics).toEqual(expect.arrayContaining(['orders.retry.1', 'orders.retry.2', 'orders.dlq']));
    expect(f.calls.subscribed.sort()).toEqual(['orders', 'orders.retry.1', 'orders.retry.2']);
    expect(f.calls.run).toMatchObject({ autoCommit: false, eachBatchAutoResolve: false });
    await rt.stop();
    expect(rt.state).toBe('STOPPED');
    expect(f.consumer.disconnect).toHaveBeenCalled();
    expect(f.producer.disconnect).toHaveBeenCalled();
  });

  it('eachBatch hands messages to the dispatcher without waiting, resolves the fetch offset, and commits after ACK', async () => {
    const f = fakeKafka();
    const delivery = new ScriptedDelivery(async () => ack);
    const rt = new GroupRuntime(cfg, { kafka: f.kafka, delivery, metrics: noopMetrics, logger: noopLogger, retryTopicReplicationFactor: 1 });
    await rt.start();
    const resolved: string[] = [];
    const eachBatch = f.calls.run?.eachBatch as (p: unknown) => Promise<void>;
    await eachBatch({
      batch: {
        topic: 'orders', partition: 0, offsetLag: () => '3',
        messages: [0, 1, 2].map((o) => ({ offset: String(o), key: Buffer.from('k'), value: Buffer.from('v'), headers: {}, timestamp: String(Date.now()), attributes: 0 })),
      },
      resolveOffset: (o: string) => resolved.push(o), heartbeat: async () => undefined, isRunning: () => true, isStale: () => false,
    });
    expect(resolved).toEqual(['0', '1', '2']);
    await waitFor(() => f.calls.commits.length > 0 && (f.calls.commits.at(-1) as { offset: string }).offset === '3', 3000, 'commit of offset 3');
    expect(delivery.calls.length).toBe(3);
    await rt.stop();
  });

  it('a REBALANCING event revokes in-flight state (FR-14)', async () => {
    const f = fakeKafka();
    const delivery = new ScriptedDelivery(() => new Promise(() => undefined)); // never completes
    const rt = new GroupRuntime(cfg, { kafka: f.kafka, delivery, metrics: noopMetrics, logger: noopLogger, retryTopicReplicationFactor: 1 });
    await rt.start();
    const eachBatch = f.calls.run?.eachBatch as (p: unknown) => Promise<void>;
    await eachBatch({
      batch: { topic: 'orders', partition: 0, offsetLag: () => '0', messages: [{ offset: '0', key: null, value: Buffer.from('v'), headers: {}, timestamp: '1', attributes: 0 }] },
      resolveOffset: () => undefined, heartbeat: async () => undefined, isRunning: () => true, isStale: () => false,
    });
    await waitFor(() => rt.partitionStats().some((s) => s.inFlight === 1), 2000, 'in flight');
    f.handlers.rebalancing?.();
    await waitFor(() => rt.partitionStats().every((s) => s.inFlight === 0 && s.buffered === 0), 2000, 'revoked');
    expect(f.calls.commits).toHaveLength(0); // nothing resolved, nothing committed
    await rt.stop();
  });
});

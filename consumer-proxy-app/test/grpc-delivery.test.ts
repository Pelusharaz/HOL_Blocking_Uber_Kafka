import type * as grpc from '@grpc/grpc-js';
import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import { GrpcDeliveryClient } from '../src/adapters/grpc/delivery-client.js';
import { startDeliveryServer } from '../src/adapters/grpc/delivery-server.js';
import type { DeliveryOutcome, DeliveryRequest } from '../src/core/types.js';
import { wait } from '../src/testing/scripted-delivery.js';
import { createDemoHandler } from '../src/demo/handler.js';
import { rig, waitFor } from './helpers.js';
import { Dispatcher, defaultDispatcherConfig } from '../src/core/dispatcher.js';
import { InMemoryBroker } from '../src/testing/in-memory-broker.js';
import { RecordingMetrics } from '../src/testing/recording-metrics.js';
import { derivedTopics } from '../src/adapters/kafka/topics.js';

const req = (over: Partial<DeliveryRequest> = {}): DeliveryRequest => ({
  messageId: 'orders:0:1', topic: 'orders', partition: 0, offset: 1, key: Buffer.from('k'), value: Buffer.from('{"behavior":"normal"}'),
  headers: { h: 'v' }, timestampMs: 1700000000000, attempt: 1, orderingGap: false, replay: false, consumerGroup: 'g', ...over,
});
const opts = (ms = 2000) => ({ signal: new AbortController().signal, deadlineMs: ms });

describe('gRPC delivery contract (IF-02) over a real HTTP/2 connection', () => {
  const seen: DeliveryRequest[] = [];
  let behaviour: (r: DeliveryRequest, s: AbortSignal) => Promise<DeliveryOutcome> = async () => ({ status: 'ACK' });
  let server: grpc.Server;
  let client: GrpcDeliveryClient;

  beforeAll(async () => {
    const s = await startDeliveryServer(0, async (r, sig) => { seen.push(r); return behaviour(r, sig); });
    server = s.server;
    client = new GrpcDeliveryClient(`127.0.0.1:${s.port}`);
  });
  afterAll(async () => { await client.close(); server.forceShutdown(); });

  it('round-trips every field of the request and maps ACK', async () => {
    behaviour = async () => ({ status: 'ACK', detail: 'ok' });
    const out = await client.deliver(req({ orderingGap: true, replay: true, attempt: 3 }), opts());
    expect(out).toEqual({ status: 'ACK', detail: 'ok' });
    const got = seen[seen.length - 1] as DeliveryRequest;
    expect(got).toMatchObject({
      messageId: 'orders:0:1', topic: 'orders', partition: 0, offset: 1, timestampMs: 1700000000000, attempt: 3,
      orderingGap: true, replay: true, consumerGroup: 'g', headers: { h: 'v' },
    });
    expect(got.key?.toString()).toBe('k');
    expect(got.value?.toString()).toBe('{"behavior":"normal"}');
  });

  it('maps NACK_RETRYABLE and NACK_PERMANENT', async () => {
    behaviour = async () => ({ status: 'NACK_RETRYABLE', detail: 'later' });
    expect(await client.deliver(req(), opts())).toEqual({ status: 'NACK_RETRYABLE', detail: 'later' });
    behaviour = async () => ({ status: 'NACK_PERMANENT', detail: 'never' });
    expect(await client.deliver(req(), opts())).toEqual({ status: 'NACK_PERMANENT', detail: 'never' });
  });

  it('turns a missed deadline into NACK_RETRYABLE (DEADLINE_EXCEEDED)', async () => {
    behaviour = async (_r, sig) => { await wait(1000, sig); return { status: 'ACK' }; };
    const out = await client.deliver(req(), opts(80));
    expect(out.status).toBe('NACK_RETRYABLE');
    expect(out.detail).toContain('DEADLINE_EXCEEDED');
  });

  it('cancels the RPC when the proxy aborts (HOL diversion) and the service observes the cancellation', async () => {
    let serviceSawCancel = false;
    behaviour = async (_r, sig) => { await wait(5000, sig); serviceSawCancel = sig.aborted; return { status: 'ACK' }; };
    const ac = new AbortController();
    const p = client.deliver(req(), { signal: ac.signal, deadlineMs: 5000 });
    setTimeout(() => ac.abort(), 50);
    expect((await p).detail).toBe('aborted');
    await waitFor(() => serviceSawCancel, 2000, 'service-side cancellation');
  });

  it('does not even send when already aborted', async () => {
    const before = seen.length;
    const ac = new AbortController(); ac.abort();
    expect((await client.deliver(req(), { signal: ac.signal, deadlineMs: 1000 })).status).toBe('NACK_RETRYABLE');
    expect(seen.length).toBe(before);
  });

  it('multiplexes many concurrent calls over one channel', async () => {
    behaviour = async () => { await wait(30); return { status: 'ACK' }; };
    const t0 = Date.now();
    const outs = await Promise.all(Array.from({ length: 50 }, (_v, i) => client.deliver(req({ offset: i }), opts())));
    expect(outs.every((o) => o.status === 'ACK')).toBe(true);
    expect(Date.now() - t0).toBeLessThan(1000); // 50 x 30 ms would be 1.5 s if serialised
  });

  it('maps an unreachable service to NACK_RETRYABLE (never throws)', async () => {
    const dead = new GrpcDeliveryClient('127.0.0.1:1');
    const out = await dead.deliver(req(), opts(500));
    expect(out.status).toBe('NACK_RETRYABLE');
    await dead.close();
  });
});

describe('full path: broker -> Dispatcher -> gRPC -> demo service (idempotent consumer, ADR-0002)', () => {
  it('handles ack, transient, malformed and poison messages end-to-end and absorbs duplicate deliveries', async () => {
    const demo = createDemoHandler();
    const s = await startDeliveryServer(0, demo.handler);
    const delivery = new GrpcDeliveryClient(`127.0.0.1:${s.port}`);
    const broker = new InMemoryBroker(2);
    const metrics = new RecordingMetrics();
    const cfg = {
      ...defaultDispatcherConfig('e2e'), processingTimeoutMs: 2000, commitIntervalMs: 10, holCheckIntervalMs: 10, holMaxAgeMs: 60_000,
      retry: { maxAttempts: 3, tierDelaysMs: [20, 20], jitterRatio: 0 },
    };
    for (const t of ['orders', ...derivedTopics('orders', 2)]) broker.createTopic(t, 2);
    const d = new Dispatcher(cfg, { source: broker, delivery, publisher: broker, metrics });
    d.start();
    broker.subscribe(['orders', 'orders.retry.1', 'orders.retry.2'], (m) => d.accept(m));

    const behaviours = ['normal', 'normal', 'transient', 'malformed', 'poison', 'normal'];
    behaviours.forEach((b, i) => broker.produce('orders', Buffer.from(`k${i}`), Buffer.from(JSON.stringify({ behavior: b, seq: i })), {}, Date.now(), i % 2));
    await waitFor(() => metrics.results.acked + metrics.results.dead_lettered === behaviours.length, 8000, 'all terminal');

    expect(metrics.results.acked).toBe(4); // 3 normal + 1 transient (succeeds on attempt 3)
    expect(metrics.dlq.sort()).toEqual(['exhausted', 'permanent']); // poison + malformed
    // a duplicate delivery (at-least-once, ADR-0002) is absorbed by the idempotent consumer
    const dupOf = broker.log('orders', 0)[0];
    expect(dupOf).toBeDefined();
    const dup = await delivery.deliver({
      messageId: 'orders:0:0', topic: 'orders', partition: 0, offset: 0, key: Buffer.from('k0'),
      value: Buffer.from(JSON.stringify({ behavior: 'normal', seq: 0 })), headers: {}, timestampMs: Date.now(),
      attempt: 1, orderingGap: false, replay: false, consumerGroup: 'e2e',
    }, { signal: new AbortController().signal, deadlineMs: 1000 });
    expect(dup.status).toBe('ACK');
    expect(demo.stats.duplicates).toBe(1);
    expect(demo.stats.processed).toBe(4);
    await d.shutdown(500);
    await delivery.close();
    s.server.forceShutdown();
  });
});

// keep helper import referenced for tree-shaking linters
void rig;

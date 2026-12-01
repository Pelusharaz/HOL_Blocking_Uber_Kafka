import { defaultDispatcherConfig, Dispatcher, type DispatcherConfig } from '../src/core/dispatcher.js';
import type { InboundMessage } from '../src/core/types.js';
import { InMemoryBroker } from '../src/testing/in-memory-broker.js';
import { RecordingMetrics } from '../src/testing/recording-metrics.js';
import { ScriptedDelivery, type Handler } from '../src/testing/scripted-delivery.js';
import { derivedTopics } from '../src/adapters/kafka/topics.js';

export const waitFor = async (cond: () => boolean, timeoutMs = 5_000, what = 'condition'): Promise<void> => {
  const t0 = Date.now();
  while (!cond()) {
    if (Date.now() - t0 > timeoutMs) throw new Error(`timed out waiting for ${what}`);
    await new Promise((r) => setTimeout(r, 5));
  }
};

export const sleep = (ms: number) => new Promise<void>((r) => setTimeout(r, ms));

export function deferred<T = void>() {
  let resolve!: (v: T) => void;
  const promise = new Promise<T>((r) => { resolve = r; });
  return { promise, resolve };
}

export const msg = (partition: number, offset: number, key: string | null = null, value = '{}', headers: Record<string, string> = {}, topic = 'orders'): InboundMessage => ({
  topic, partition, offset, key: key === null ? null : Buffer.from(key), value: Buffer.from(value), headers, timestamp: Date.now(),
});

/** Fast timings so tests run in milliseconds. */
export const testConfig = (over: Partial<DispatcherConfig> = {}): DispatcherConfig => ({
  ...defaultDispatcherConfig('test'),
  maxInFlightPerPartition: 4, maxInFlightTotal: 64, processingTimeoutMs: 2_000,
  retry: { maxAttempts: 3, tierDelaysMs: [20, 40], jitterRatio: 0 },
  holMaxAgeMs: 60_000, holCheckIntervalMs: 10, commitIntervalMs: 10,
  publishAttempts: 2, publishBackoffMs: 2, requeueDelayMs: 30,
  ...over,
});

export interface Rig {
  broker: InMemoryBroker; delivery: ScriptedDelivery; metrics: RecordingMetrics; dispatcher: Dispatcher;
  committed(topic: string, partition: number): number | undefined;
}

/** Wires a Dispatcher to the in-memory broker. Subscribes to the source topic AND its retry topics, like GroupRuntime. */
export function rig(handler: Handler, over: Partial<DispatcherConfig> = {}, partitions = 2): Rig {
  const broker = new InMemoryBroker(partitions);
  const cfg = testConfig(over);
  for (const t of ['orders', ...derivedTopics('orders', cfg.retry.tierDelaysMs.length)]) broker.createTopic(t, partitions);
  const delivery = new ScriptedDelivery(handler);
  const metrics = new RecordingMetrics();
  const dispatcher = new Dispatcher(cfg, { source: broker, delivery, publisher: broker, metrics });
  dispatcher.start();
  broker.subscribe(['orders', ...derivedTopics('orders', cfg.retry.tierDelaysMs.length).filter((t) => !t.endsWith('.dlq'))], (m) => dispatcher.accept(m));
  return { broker, delivery, metrics, dispatcher, committed: (t, p) => broker.committed.get(`${t}:${p}`) };
}

import { Dispatcher, defaultDispatcherConfig, type DispatcherConfig } from '../core/dispatcher.js';
import { BaselineConsumer } from '../testing/baseline-consumer.js';
import { InMemoryBroker } from '../testing/in-memory-broker.js';
import { RecordingMetrics, percentile } from '../testing/recording-metrics.js';
import { ScriptedDelivery } from '../testing/scripted-delivery.js';
import { createDemoHandler } from './handler.js';
import { derivedTopics } from '../adapters/kafka/topics.js';

/**
 * A/B simulation = the evaluation plan of SRS section 5, runnable without Kafka.
 *   BEFORE: classic pull consumer (1 message at a time per partition, in-place retries)
 *   AFTER : the proxy Dispatcher (N in flight per partition, per-message acks, HOL mitigation, retry tiers)
 * Both run against the same in-memory broker, the same simulated service and the same workload.
 */
export interface SimParams {
  messages: number; partitions: number; ratePerSec: number; slowRate: number; slowMs: number; poisonRate: number; workers: number;
}
export const defaultSim: SimParams = { messages: 800, partitions: 4, ratePerSec: 200, slowRate: 0.01, slowMs: 1500, poisonRate: 0.01, workers: 16 };

export interface SimResult {
  name: string; durationMs: number; throughput: number; p50: number; p95: number; p99: number; max: number;
  acked: number; deadLettered: number; holEvents: number; retries: number; duplicates: number; completed: boolean;
}

const RETRY = { maxAttempts: 4, tierDelaysMs: [100, 300, 600], jitterRatio: 0.2 };
const TIMEOUT_MS = 2_000;

function workload(p: SimParams, broker: InMemoryBroker, onDone: () => void): void {
  let sent = 0;
  const perTick = Math.max(1, Math.round(p.ratePerSec / 50));
  const timer = setInterval(() => {
    for (let j = 0; j < perTick && sent < p.messages; j++, sent++) {
      const r = Math.random();
      const behavior = r < p.poisonRate ? 'poison' : r < p.poisonRate + p.slowRate ? 'slow' : 'normal';
      const key = Buffer.from(`k${sent % 64}`);
      broker.produce('orders', key, Buffer.from(JSON.stringify({ id: sent, behavior, delayMs: p.slowMs })), {}, Date.now());
    }
    if (sent >= p.messages) { clearInterval(timer); onDone(); }
  }, 20);
}

async function waitUntil(cond: () => boolean, timeoutMs: number): Promise<boolean> {
  const t0 = Date.now();
  while (!cond()) { if (Date.now() - t0 > timeoutMs) return false; await new Promise((r) => setTimeout(r, 20)); }
  return true;
}

function summarise(name: string, m: RecordingMetrics, durationMs: number, dup: number, completed: boolean, p: SimParams): SimResult {
  const l = m.eventLatencies.map((s) => s * 1000);
  return {
    name, durationMs, throughput: (p.messages / durationMs) * 1000, p50: percentile(l, 50), p95: percentile(l, 95), p99: percentile(l, 99),
    max: Math.max(...l), acked: m.results.acked, deadLettered: m.results.dead_lettered, holEvents: m.hol.length, retries: m.retries.length,
    duplicates: dup, completed,
  };
}

export async function runBaseline(p: SimParams): Promise<SimResult> {
  const broker = new InMemoryBroker(p.partitions);
  broker.createTopic('orders', p.partitions);
  const metrics = new RecordingMetrics();
  const demo = createDemoHandler();
  const delivery = new ScriptedDelivery(demo.handler);
  const consumer = new BaselineConsumer(broker, broker, delivery, metrics, TIMEOUT_MS, RETRY);
  broker.subscribe(['orders'], (m) => consumer.accept(m));
  const t0 = Date.now();
  let produced = false;
  workload(p, broker, () => { produced = true; });
  const ok = await waitUntil(() => produced && metrics.results.acked + metrics.results.dead_lettered >= p.messages, 120_000);
  return summarise('BEFORE: pull consumer', metrics, Date.now() - t0, demo.stats.duplicates, ok, p);
}

export async function runProxy(p: SimParams, overrides: Partial<DispatcherConfig> = {}): Promise<SimResult> {
  const broker = new InMemoryBroker(p.partitions);
  broker.createTopic('orders', p.partitions);
  for (const t of derivedTopics('orders', RETRY.tierDelaysMs.length)) broker.createTopic(t, p.partitions);
  const metrics = new RecordingMetrics();
  const demo = createDemoHandler();
  const delivery = new ScriptedDelivery(demo.handler);
  const cfg: DispatcherConfig = {
    ...defaultDispatcherConfig('sim'), maxInFlightPerPartition: p.workers, maxInFlightTotal: p.workers * p.partitions,
    processingTimeoutMs: TIMEOUT_MS, retry: RETRY, holMaxAgeMs: 400, holCheckIntervalMs: 50, commitIntervalMs: 50,
    ...overrides,
  };
  const d = new Dispatcher(cfg, { source: broker, delivery, publisher: broker, metrics });
  d.start();
  broker.subscribe(['orders', ...derivedTopics('orders', RETRY.tierDelaysMs.length).filter((t) => !t.endsWith('.dlq'))], (m) => d.accept(m));
  const t0 = Date.now();
  let produced = false;
  workload(p, broker, () => { produced = true; });
  const ok = await waitUntil(() => produced && metrics.results.acked + metrics.results.dead_lettered >= p.messages, 120_000);
  const duration = Date.now() - t0;
  await d.shutdown(2_000);
  return summarise('AFTER: consumer proxy', metrics, duration, demo.stats.duplicates, ok, p);
}

function print(rs: SimResult[]): void {
  const f = (n: number, d = 0) => (Number.isFinite(n) ? n.toFixed(d) : 'n/a');
  const rows: [string, (r: SimResult) => string][] = [
    ['completed', (r) => String(r.completed)], ['total duration (ms)', (r) => f(r.durationMs)],
    ['throughput (msg/s)', (r) => f(r.throughput, 1)], ['latency p50 (ms)', (r) => f(r.p50)], ['latency p95 (ms)', (r) => f(r.p95)],
    ['latency p99 (ms)', (r) => f(r.p99)], ['latency max (ms)', (r) => f(r.max)], ['acked', (r) => String(r.acked)],
    ['dead-lettered', (r) => String(r.deadLettered)], ['HOL events mitigated', (r) => String(r.holEvents)],
    ['messages sent to retry tiers', (r) => String(r.retries)], ['duplicate deliveries absorbed', (r) => String(r.duplicates)],
  ];
  const w = 32;
  console.log(['metric'.padEnd(w), ...rs.map((r) => r.name.padEnd(26))].join(' '));
  console.log('-'.repeat(w + 27 * rs.length));
  for (const [label, fn] of rows) console.log([label.padEnd(w), ...rs.map((r) => fn(r).padEnd(26))].join(' '));
}

async function main(): Promise<void> {
  const num = (name: string, d: number) => { const i = process.argv.indexOf(`--${name}`); return i >= 0 ? Number(process.argv[i + 1]) : d; };
  const p: SimParams = {
    messages: num('messages', defaultSim.messages), partitions: num('partitions', defaultSim.partitions), ratePerSec: num('rate', defaultSim.ratePerSec),
    slowRate: num('slow-rate', defaultSim.slowRate), slowMs: num('slow-ms', defaultSim.slowMs), poisonRate: num('poison-rate', defaultSim.poisonRate),
    workers: num('workers', defaultSim.workers),
  };
  console.log('Simulation parameters:', p, '\n(slow messages block ONLY on first attempt; poison messages always fail and end in the DLQ)\n');
  const before = await runBaseline(p);
  const after = await runProxy(p);
  print([before, after]);
  console.log('\nThese numbers come from an in-memory simulation with simulated service latencies. They illustrate the mechanism;');
  console.log('they are NOT measurements of real Kafka or of Uber. Run the docker-compose stack for an end-to-end check.');
}

if (process.argv[1]?.endsWith('simulate.ts') || process.argv[1]?.endsWith('simulate.js')) {
  main().catch((e) => { console.error(e); process.exit(1); });
}

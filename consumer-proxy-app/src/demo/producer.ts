import { Kafka, logLevel } from 'kafkajs';

/**
 * Load generator. Usage:
 *   npm run demo-producer -- --topic orders --count 2000 --keys 50 --slow-rate 0.01 --poison-rate 0.005 --transient-rate 0.02
 */
function arg(name: string, def: string): string {
  const i = process.argv.indexOf(`--${name}`);
  return i >= 0 && process.argv[i + 1] ? (process.argv[i + 1] as string) : def;
}

async function main(): Promise<void> {
  const topic = arg('topic', 'orders');
  const count = Number(arg('count', '1000'));
  const keys = Number(arg('keys', '50'));
  const slowRate = Number(arg('slow-rate', '0.01'));
  const slowMs = Number(arg('slow-ms', '20000'));
  const poisonRate = Number(arg('poison-rate', '0.005'));
  const transientRate = Number(arg('transient-rate', '0.02'));
  const malformedRate = Number(arg('malformed-rate', '0.002'));
  const ratePerSec = Number(arg('rate', '200'));

  const kafka = new Kafka({ clientId: 'demo-producer', brokers: (process.env.KAFKA_BROKERS ?? 'localhost:9092').split(','), logLevel: logLevel.WARN });
  const producer = kafka.producer();
  await producer.connect();

  const seqByKey = new Map<string, number>();
  const counts: Record<string, number> = {};
  const batchSize = Math.max(1, Math.round(ratePerSec / 20));
  for (let sent = 0; sent < count; sent += batchSize) {
    const n = Math.min(batchSize, count - sent);
    const messages = Array.from({ length: n }, (_v, j) => {
      const i = sent + j;
      const key = `k${i % keys}`;
      const seq = (seqByKey.get(key) ?? -1) + 1;
      seqByKey.set(key, seq);
      const r = Math.random();
      let behavior = 'normal';
      if (r < malformedRate) behavior = 'malformed';
      else if (r < malformedRate + poisonRate) behavior = 'poison';
      else if (r < malformedRate + poisonRate + slowRate) behavior = 'slow';
      else if (r < malformedRate + poisonRate + slowRate + transientRate) behavior = 'transient';
      counts[behavior] = (counts[behavior] ?? 0) + 1;
      return { key, value: JSON.stringify({ id: `evt-${i}`, behavior, seq, delayMs: slowMs }) };
    });
    await producer.send({ topic, messages });
    await new Promise((r) => setTimeout(r, 50));
  }
  await producer.disconnect();
  console.log('produced', count, 'messages to', topic, counts);
}

main().catch((e) => { console.error(e); process.exit(1); });

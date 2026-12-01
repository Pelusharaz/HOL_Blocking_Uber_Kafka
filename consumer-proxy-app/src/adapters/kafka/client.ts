import { Kafka, logLevel, type KafkaConfig, type SASLOptions } from 'kafkajs';
import type { EnvConfig } from '../../config.js';

export function createKafka(env: EnvConfig): Kafka {
  const cfg: KafkaConfig = {
    clientId: env.KAFKA_CLIENT_ID,
    brokers: env.KAFKA_BROKERS.split(',').map((s) => s.trim()).filter(Boolean),
    logLevel: logLevel.WARN,
    retry: { initialRetryTime: 300, retries: 8 },
    connectionTimeout: 10_000,
  };
  if (env.KAFKA_SSL === 'true') cfg.ssl = true;
  if (env.KAFKA_SASL_MECHANISM) {
    if (!env.KAFKA_SASL_USERNAME || !env.KAFKA_SASL_PASSWORD) throw new Error('KAFKA_SASL_USERNAME and KAFKA_SASL_PASSWORD are required with KAFKA_SASL_MECHANISM');
    cfg.sasl = { mechanism: env.KAFKA_SASL_MECHANISM, username: env.KAFKA_SASL_USERNAME, password: env.KAFKA_SASL_PASSWORD } as SASLOptions;
  }
  return new Kafka(cfg);
}

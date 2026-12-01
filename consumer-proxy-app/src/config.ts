import { z } from 'zod';
import type { DispatcherConfig } from './core/dispatcher.js';

/** Validated per-consumer-group configuration (SRS FR-04, FR-06, FR-08, FR-10, FR-11, FR-12). Defaults follow ADR-0004. */
export const groupConfigSchema = z
  .object({
    groupId: z.string().min(1),
    topics: z.array(z.string().min(1)).min(1),
    endpoint: z.string().min(1),
    ordering: z.enum(['NONE', 'PER_KEY']).default('NONE'),
    maxInFlightPerPartition: z.number().int().min(1).max(10_000).default(16),
    maxInFlightTotal: z.number().int().min(1).max(100_000).default(256),
    maxBufferedPerPartition: z.number().int().min(1).default(1000),
    maxQueuedPerKey: z.number().int().min(1).default(100),
    processingTimeoutMs: z.number().int().min(1).default(30_000),
    maxAttempts: z.number().int().min(1).max(50).default(4),
    retryTierDelaysMs: z.array(z.number().int().min(0)).min(1).default([10_000, 60_000, 600_000]),
    retryJitterRatio: z.number().min(0).max(1).default(0.2),
    holMaxAgeMs: z.number().int().min(1).default(60_000),
    holMinResolvedBehind: z.number().int().min(1).default(1),
    holCheckIntervalMs: z.number().int().min(10).default(1_000),
    commitIntervalMs: z.number().int().min(10).default(1_000),
    fromBeginning: z.boolean().default(false),
  })
  .strict()
  .refine((c) => c.holMaxAgeMs >= 1, { message: 'holMaxAgeMs must be positive' });

export type GroupConfig = z.infer<typeof groupConfigSchema>;

export function parseGroupConfig(input: unknown): GroupConfig {
  return groupConfigSchema.parse(input);
}

export function toDispatcherConfig(c: GroupConfig): DispatcherConfig {
  return {
    groupId: c.groupId,
    ordering: c.ordering,
    maxInFlightPerPartition: c.maxInFlightPerPartition,
    maxInFlightTotal: c.maxInFlightTotal,
    maxBufferedPerPartition: c.maxBufferedPerPartition,
    maxQueuedPerKey: c.maxQueuedPerKey,
    processingTimeoutMs: c.processingTimeoutMs,
    retry: { maxAttempts: c.maxAttempts, tierDelaysMs: c.retryTierDelaysMs, jitterRatio: c.retryJitterRatio },
    holMaxAgeMs: c.holMaxAgeMs,
    holMinResolvedBehind: c.holMinResolvedBehind,
    holCheckIntervalMs: c.holCheckIntervalMs,
    commitIntervalMs: c.commitIntervalMs,
    publishAttempts: 3,
    publishBackoffMs: 200,
    requeueDelayMs: 1_000,
  };
}

const envSchema = z.object({
  KAFKA_BROKERS: z.string().default('localhost:9092'),
  KAFKA_CLIENT_ID: z.string().default('consumer-proxy'),
  KAFKA_SSL: z.enum(['true', 'false']).default('false'),
  KAFKA_SASL_MECHANISM: z.enum(['plain', 'scram-sha-256', 'scram-sha-512']).optional(),
  KAFKA_SASL_USERNAME: z.string().optional(),
  KAFKA_SASL_PASSWORD: z.string().optional(),
  /** Replication factor used when the proxy creates retry/DLQ topics. */
  RETRY_TOPIC_REPLICATION_FACTOR: z.coerce.number().int().min(1).default(1),
  ADMIN_GRPC_PORT: z.coerce.number().int().default(9090),
  ADMIN_TOKEN: z.string().optional(),
  HTTP_PORT: z.coerce.number().int().default(8080),
  GROUPS_FILE: z.string().optional(),
  /** Set to "true" to use TLS when calling consumer services. */
  DELIVERY_TLS: z.enum(['true', 'false']).default('false'),
  LOG_LEVEL: z.enum(['trace', 'debug', 'info', 'warn', 'error']).default('info'),
});

export type EnvConfig = z.infer<typeof envSchema>;

export function loadEnv(env: NodeJS.ProcessEnv = process.env): EnvConfig {
  return envSchema.parse(env);
}

import fs from 'node:fs';
import { GrpcDeliveryClient } from './adapters/grpc/delivery-client.js';
import { GroupRuntime } from './adapters/kafka/group-runtime.js';
import { createKafka } from './adapters/kafka/client.js';
import { startAdminServer } from './admin/admin-server.js';
import { startHttpServer } from './admin/http-server.js';
import { loadEnv, parseGroupConfig } from './config.js';
import { GroupManager } from './group-manager.js';
import { createLogger } from './observability/logger.js';
import { PrometheusMetrics } from './observability/prometheus.js';

async function main(): Promise<void> {
  const env = loadEnv();
  const log = createLogger(env.LOG_LEVEL);
  const metrics = new PrometheusMetrics();
  const kafka = createKafka(env);

  const manager = new GroupManager(
    (cfg) => new GroupRuntime(cfg, {
      kafka, metrics, logger: log, retryTopicReplicationFactor: env.RETRY_TOPIC_REPLICATION_FACTOR,
      delivery: new GrpcDeliveryClient(cfg.endpoint, { tls: env.DELIVERY_TLS === 'true', roundRobin: cfg.endpoint.startsWith('dns:') }),
    }),
    log,
  );

  const http = await startHttpServer(env.HTTP_PORT, metrics, manager);
  const { server: admin } = await startAdminServer(manager, { port: env.ADMIN_GRPC_PORT, token: env.ADMIN_TOKEN }, log);
  if (!env.ADMIN_TOKEN) log.warn('ADMIN_TOKEN is not set: the admin API is unauthenticated (acceptable only for local development)');

  if (env.GROUPS_FILE) {
    const groups = JSON.parse(fs.readFileSync(env.GROUPS_FILE, 'utf8')) as unknown[];
    for (const g of groups) await manager.upsert(parseGroupConfig(g));
  }

  let stopping = false;
  const stop = async (sig: string) => {
    if (stopping) return;
    stopping = true;
    log.info({ sig }, 'shutting down: draining in-flight messages and committing offsets');
    await manager.stopAll();
    admin.forceShutdown();
    http.close();
    process.exit(0);
  };
  process.on('SIGINT', () => void stop('SIGINT'));
  process.on('SIGTERM', () => void stop('SIGTERM'));
}

main().catch((err) => {
  console.error('fatal', err);
  process.exit(1);
});

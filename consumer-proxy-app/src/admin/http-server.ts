import http from 'node:http';
import type { GroupManager } from '../group-manager.js';
import type { PrometheusMetrics } from '../observability/prometheus.js';

/** /metrics (Prometheus), /healthz (liveness), /readyz (all groups RUNNING). */
export function startHttpServer(port: number, metrics: PrometheusMetrics, manager: GroupManager): Promise<http.Server> {
  const server = http.createServer(async (req, res) => {
    try {
      if (req.url === '/metrics') {
        res.writeHead(200, { 'content-type': metrics.registry.contentType });
        res.end(await metrics.registry.metrics());
      } else if (req.url === '/healthz') {
        res.writeHead(200).end('ok');
      } else if (req.url === '/readyz') {
        res.writeHead(manager.ready ? 200 : 503).end(manager.ready ? 'ready' : 'not ready');
      } else {
        res.writeHead(404).end();
      }
    } catch {
      res.writeHead(500).end();
    }
  });
  return new Promise((resolve) => server.listen(port, '0.0.0.0', () => resolve(server)));
}

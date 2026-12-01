import http from 'node:http';
import { startDeliveryServer } from '../adapters/grpc/delivery-server.js';
import { createDemoHandler } from './handler.js';

/** Demo consumer service: implements the MessageDelivery gRPC contract and NOTHING Kafka-related. */
async function main(): Promise<void> {
  const port = Number(process.env.PORT ?? 50051);
  const statsPort = Number(process.env.STATS_PORT ?? 8081);
  const { handler, stats } = createDemoHandler();
  await startDeliveryServer(port, handler, '0.0.0.0');
  http.createServer((_q, s) => { s.writeHead(200, { 'content-type': 'application/json' }); s.end(JSON.stringify(stats)); }).listen(statsPort);
  console.log(`demo service: gRPC :${port}, stats http://localhost:${statsPort}`);
}

main().catch((e) => { console.error(e); process.exit(1); });

import * as grpc from '@grpc/grpc-js';
import { MessageDeliveryService } from './proto.js';
import type { DeliveryOutcome, DeliveryRequest } from '../../core/types.js';

export type DeliveryHandler = (req: DeliveryRequest, signal: AbortSignal) => Promise<DeliveryOutcome>;

/**
 * Server side of the MessageDelivery contract. A consumer SERVICE (any language) implements this
 * one RPC and nothing Kafka-related. This helper is the TypeScript reference implementation, used
 * by the demo service and by the integration tests.
 */
export function addDeliveryService(server: grpc.Server, handler: DeliveryHandler): void {
  server.addService(MessageDeliveryService.service, {
    Deliver: (call: grpc.ServerUnaryCall<Record<string, unknown>, unknown>, cb: grpc.sendUnaryData<{ status: string; detail: string }>) => {
      const ac = new AbortController();
      call.on('cancelled', () => ac.abort());
      const r = call.request;
      const key = r.key as Buffer;
      const value = r.value as Buffer;
      const req: DeliveryRequest = {
        messageId: String(r.messageId), topic: String(r.topic), partition: Number(r.partition), offset: Number(r.offset),
        key: key.length ? key : null, value: value.length ? value : null,
        headers: (r.headers as Record<string, string>) ?? {}, timestampMs: Number(r.timestampMs), attempt: Number(r.attempt),
        orderingGap: Boolean(r.orderingGap), replay: Boolean(r.replay), consumerGroup: String(r.consumerGroup),
      };
      handler(req, ac.signal).then(
        (o) => cb(null, { status: o.status, detail: o.detail ?? '' }),
        (e) => cb(null, { status: 'NACK_RETRYABLE', detail: String(e) }),
      );
    },
  });
}

export async function startDeliveryServer(port: number, handler: DeliveryHandler, host = '127.0.0.1'): Promise<{ server: grpc.Server; port: number }> {
  const server = new grpc.Server();
  addDeliveryService(server, handler);
  const bound = await new Promise<number>((res, rej) =>
    server.bindAsync(`${host}:${port}`, grpc.ServerCredentials.createInsecure(), (e, p) => (e ? rej(e) : res(p))));
  return { server, port: bound };
}

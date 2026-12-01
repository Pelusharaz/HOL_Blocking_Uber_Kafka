import * as grpc from '@grpc/grpc-js';
import { MessageDeliveryService } from './proto.js';
import type { DeliveryClient, DeliveryOutcome, DeliveryRequest } from '../../core/types.js';

/** gRPC status codes for which retrying the SAME message later can reasonably succeed. */
const RETRYABLE = new Set<number>([
  grpc.status.DEADLINE_EXCEEDED, grpc.status.UNAVAILABLE, grpc.status.RESOURCE_EXHAUSTED,
  grpc.status.ABORTED, grpc.status.CANCELLED, grpc.status.INTERNAL, grpc.status.UNKNOWN,
]);

interface DeliverWire {
  status: 'ACK_STATUS_UNSPECIFIED' | 'ACK' | 'NACK_RETRYABLE' | 'NACK_PERMANENT';
  detail: string;
}

export interface GrpcDeliveryOptions {
  tls?: boolean;
  /** Client-side load balancing across the endpoint's resolved addresses (use with a dns:/// target). */
  roundRobin?: boolean;
}

/**
 * DeliveryClient over gRPC (SRS IF-02). One channel per consumer group is shared by all in-flight
 * calls (HTTP/2 multiplexing), so N in-flight messages do NOT need N connections.
 */
export class GrpcDeliveryClient implements DeliveryClient {
  private readonly client: grpc.Client & { Deliver: (...args: unknown[]) => grpc.ClientUnaryCall };

  constructor(endpoint: string, opts: GrpcDeliveryOptions = {}) {
    const creds = opts.tls ? grpc.credentials.createSsl() : grpc.credentials.createInsecure();
    const channelOptions: grpc.ChannelOptions = {
      'grpc.keepalive_time_ms': 30_000,
      'grpc.keepalive_timeout_ms': 10_000,
      'grpc.keepalive_permit_without_calls': 1,
      'grpc.max_receive_message_length': 16 * 1024 * 1024,
      'grpc.max_send_message_length': 16 * 1024 * 1024,
    };
    if (opts.roundRobin) channelOptions['grpc.service_config'] = JSON.stringify({ loadBalancingConfig: [{ round_robin: {} }] });
    this.client = new MessageDeliveryService(endpoint, creds, channelOptions) as unknown as GrpcDeliveryClient['client'];
  }

  deliver(req: DeliveryRequest, opts: { signal: AbortSignal; deadlineMs: number }): Promise<DeliveryOutcome> {
    return new Promise<DeliveryOutcome>((resolve) => {
      if (opts.signal.aborted) return resolve({ status: 'NACK_RETRYABLE', detail: 'aborted before send' });

      const wire = {
        messageId: req.messageId, topic: req.topic, partition: req.partition, offset: req.offset,
        key: req.key ?? Buffer.alloc(0), value: req.value ?? Buffer.alloc(0), headers: req.headers,
        timestampMs: req.timestampMs, attempt: req.attempt, orderingGap: req.orderingGap, replay: req.replay,
        consumerGroup: req.consumerGroup,
      };

      let settled = false;
      const finish = (o: DeliveryOutcome) => {
        if (settled) return;
        settled = true;
        opts.signal.removeEventListener('abort', onAbort);
        resolve(o);
      };

      const call = this.client.Deliver(
        wire,
        new grpc.Metadata(),
        { deadline: Date.now() + opts.deadlineMs },
        (err: grpc.ServiceError | null, res?: DeliverWire) => {
          if (err) {
            const retryable = RETRYABLE.has(err.code);
            return finish({ status: retryable ? 'NACK_RETRYABLE' : 'NACK_PERMANENT', detail: `grpc ${grpc.status[err.code] ?? err.code}: ${err.details || err.message}` });
          }
          if (!res) return finish({ status: 'NACK_RETRYABLE', detail: 'empty response' });
          switch (res.status) {
            case 'ACK': return finish({ status: 'ACK', detail: res.detail });
            case 'NACK_PERMANENT': return finish({ status: 'NACK_PERMANENT', detail: res.detail });
            // NACK_RETRYABLE, or an unspecified status, is retried: safer than losing the message.
            default: return finish({ status: 'NACK_RETRYABLE', detail: res.detail || 'unspecified status' });
          }
        },
      );
      const onAbort = () => { call.cancel(); finish({ status: 'NACK_RETRYABLE', detail: 'aborted' }); };
      opts.signal.addEventListener('abort', onAbort, { once: true });
    });
  }

  close(): Promise<void> {
    this.client.close();
    return Promise.resolve();
  }
}

import type { DeliveryClient, DeliveryOutcome, DeliveryRequest } from '../core/types.js';

export type Handler = (req: DeliveryRequest, signal: AbortSignal) => Promise<DeliveryOutcome>;

/** In-process DeliveryClient driven by a function; honours abort signals and deadlines like the gRPC client. */
export class ScriptedDelivery implements DeliveryClient {
  readonly calls: DeliveryRequest[] = [];
  active = 0;
  maxActive = 0;

  constructor(private readonly handler: Handler) {}

  async deliver(req: DeliveryRequest, opts: { signal: AbortSignal; deadlineMs: number }): Promise<DeliveryOutcome> {
    this.calls.push(req);
    this.active++;
    this.maxActive = Math.max(this.maxActive, this.active);
    const deadline = new AbortController();
    const timer = setTimeout(() => deadline.abort(), opts.deadlineMs);
    try {
      const result = await Promise.race([
        this.handler(req, opts.signal),
        new Promise<DeliveryOutcome>((resolve) => {
          deadline.signal.addEventListener('abort', () => resolve({ status: 'NACK_RETRYABLE', detail: 'deadline exceeded' }), { once: true });
          opts.signal.addEventListener('abort', () => resolve({ status: 'NACK_RETRYABLE', detail: 'aborted' }), { once: true });
        }),
      ]);
      return result;
    } finally {
      clearTimeout(timer);
      this.active--;
    }
  }

  async close(): Promise<void> {}
}

export const wait = (ms: number, signal?: AbortSignal): Promise<void> =>
  new Promise((resolve) => {
    const t = setTimeout(resolve, ms);
    signal?.addEventListener('abort', () => { clearTimeout(t); resolve(); }, { once: true });
  });

export const ack: DeliveryOutcome = { status: 'ACK' };

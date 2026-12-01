import type { DeliveryOutcome, DeliveryRequest } from '../core/types.js';
import { wait } from '../testing/scripted-delivery.js';

/**
 * Behaviour of the DEMO consumer service. A real service would put its business logic here.
 * It demonstrates the three things ADR-0002 asks of a consumer:
 *   1. idempotency (de-duplicate on messageId),
 *   2. correct ACK / NACK_RETRYABLE / NACK_PERMANENT classification,
 *   3. tolerating redelivery and (in NONE mode) out-of-order delivery.
 *
 * Payload: JSON { id, behavior, seq?, delayMs?, failUntilAttempt?, slowFirstAttempts? }
 *   normal     -> ACK immediately
 *   slow       -> sleep delayMs on the first `slowFirstAttempts` attempts (default 1), then ACK
 *   transient  -> NACK_RETRYABLE until attempt >= failUntilAttempt (default 3), then ACK
 *   poison     -> always NACK_RETRYABLE (exhausts retries and lands in the DLQ)
 *   malformed  -> NACK_PERMANENT (straight to the DLQ)
 */
export interface DemoStats {
  processed: number;
  duplicates: number;
  retryableNacks: number;
  permanentNacks: number;
  orderViolations: number;
  orderingGapsSeen: number;
}

interface Payload {
  id?: string; behavior?: string; seq?: number; delayMs?: number; failUntilAttempt?: number; slowFirstAttempts?: number;
}

export function createDemoHandler() {
  const done = new Set<string>(); // production: a TTL cache or a database unique constraint (>= redelivery window)
  const lastSeqByKey = new Map<string, number>();
  const stats: DemoStats = { processed: 0, duplicates: 0, retryableNacks: 0, permanentNacks: 0, orderViolations: 0, orderingGapsSeen: 0 };

  const handler = async (req: DeliveryRequest, signal: AbortSignal): Promise<DeliveryOutcome> => {
    let p: Payload;
    try { p = JSON.parse(req.value?.toString('utf8') ?? '{}') as Payload; } catch {
      stats.permanentNacks++;
      return { status: 'NACK_PERMANENT', detail: 'payload is not valid JSON' };
    }
    if (req.orderingGap) stats.orderingGapsSeen++;
    if (done.has(req.messageId)) { stats.duplicates++; return { status: 'ACK', detail: 'duplicate ignored' }; }

    switch (p.behavior ?? 'normal') {
      case 'malformed':
        stats.permanentNacks++;
        return { status: 'NACK_PERMANENT', detail: 'malformed business payload' };
      case 'poison':
        stats.retryableNacks++;
        return { status: 'NACK_RETRYABLE', detail: 'downstream dependency unavailable' };
      case 'transient':
        if (req.attempt < (p.failUntilAttempt ?? 3)) { stats.retryableNacks++; return { status: 'NACK_RETRYABLE', detail: 'transient failure' }; }
        break;
      case 'slow':
        if (req.attempt <= (p.slowFirstAttempts ?? 1)) await wait(p.delayMs ?? 5_000, signal);
        if (signal.aborted) return { status: 'NACK_RETRYABLE', detail: 'cancelled' };
        break;
      default:
        break;
    }

    if (req.key && typeof p.seq === 'number') {
      const k = req.key.toString('utf8');
      const last = lastSeqByKey.get(k);
      if (last !== undefined && p.seq < last) stats.orderViolations++;
      lastSeqByKey.set(k, Math.max(last ?? -1, p.seq));
    }
    done.add(req.messageId);
    stats.processed++;
    return { status: 'ACK' };
  };

  return { handler, stats };
}

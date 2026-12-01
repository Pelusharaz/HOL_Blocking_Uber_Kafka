import type { InboundMessage } from './types.js';

/**
 * Wire protocol for retry/dead-letter records. All system headers share the `x-cp-` prefix
 * so they can never collide with application headers.
 */
export const H = {
  messageId: 'x-cp-message-id',
  origTopic: 'x-cp-orig-topic',
  origPartition: 'x-cp-orig-partition',
  origOffset: 'x-cp-orig-offset',
  attempt: 'x-cp-attempt',
  notBefore: 'x-cp-not-before',
  lastError: 'x-cp-last-error',
  firstFailureTs: 'x-cp-first-failure-ts',
  lastFailureTs: 'x-cp-last-failure-ts',
  dlqReason: 'x-cp-dlq-reason',
  replay: 'x-cp-replay',
} as const;

export const RETRY_INFIX = '.retry.';
export const DLQ_SUFFIX = '.dlq';

export const retryTopic = (origTopic: string, tier: number): string => `${origTopic}${RETRY_INFIX}${tier}`;
export const dlqTopic = (origTopic: string): string => `${origTopic}${DLQ_SUFFIX}`;

export interface Origin {
  topic: string;
  partition: number;
  offset: number;
}

/** The original coordinates of a message, whether it was read from its source topic or a retry topic. */
export function originOf(msg: InboundMessage): Origin {
  const t = msg.headers[H.origTopic];
  const p = msg.headers[H.origPartition];
  const o = msg.headers[H.origOffset];
  if (t !== undefined && p !== undefined && o !== undefined) {
    const partition = Number(p);
    const offset = Number(o);
    if (Number.isInteger(partition) && Number.isSafeInteger(offset)) return { topic: t, partition, offset };
  }
  return { topic: msg.topic, partition: msg.partition, offset: msg.offset };
}

/** Stable message ID (ADR-0002): identical for the original delivery, every retry and every replay. */
export function messageIdOf(msg: InboundMessage): string {
  const existing = msg.headers[H.messageId];
  if (existing) return existing;
  const o = originOf(msg);
  return `${o.topic}:${o.partition}:${o.offset}`;
}

export function attemptOf(msg: InboundMessage): number {
  const a = Number(msg.headers[H.attempt]);
  return Number.isInteger(a) && a >= 1 ? a : 1;
}

/** Epoch ms before which a (retry) message must not be delivered; 0 if none. */
export function notBeforeOf(msg: InboundMessage): number {
  const v = Number(msg.headers[H.notBefore]);
  return Number.isFinite(v) && v > 0 ? v : 0;
}

/** Strip system headers so they are rebuilt cleanly on each hop. */
export function userHeaders(headers: Record<string, string>): Record<string, string> {
  const out: Record<string, string> = {};
  for (const [k, v] of Object.entries(headers)) if (!k.startsWith('x-cp-')) out[k] = v;
  return out;
}

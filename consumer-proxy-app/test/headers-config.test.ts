import { describe, expect, it } from 'vitest';
import { H, attemptOf, dlqTopic, messageIdOf, notBeforeOf, originOf, retryTopic, userHeaders } from '../src/core/headers.js';
import { loadEnv, parseGroupConfig, toDispatcherConfig } from '../src/config.js';
import { msg } from './helpers.js';

describe('headers', () => {
  it('derives original coordinates and a stable message id from a plain message', () => {
    const m = msg(2, 41);
    expect(originOf(m)).toEqual({ topic: 'orders', partition: 2, offset: 41 });
    expect(messageIdOf(m)).toBe('orders:2:41');
    expect(attemptOf(m)).toBe(1);
  });

  it('keeps identity across a retry hop', () => {
    const m = msg(0, 7, 'k', '{}', {
      [H.messageId]: 'orders:2:41', [H.origTopic]: 'orders', [H.origPartition]: '2', [H.origOffset]: '41', [H.attempt]: '3',
    }, 'orders.retry.2');
    expect(originOf(m)).toEqual({ topic: 'orders', partition: 2, offset: 41 });
    expect(messageIdOf(m)).toBe('orders:2:41');
    expect(attemptOf(m)).toBe(3);
  });

  it('names derived topics and strips system headers', () => {
    expect(retryTopic('orders', 2)).toBe('orders.retry.2');
    expect(dlqTopic('orders')).toBe('orders.dlq');
    expect(userHeaders({ a: '1', [H.attempt]: '2' })).toEqual({ a: '1' });
    expect(notBeforeOf(msg(0, 0, null, '{}', { [H.notBefore]: '123' }))).toBe(123);
    expect(notBeforeOf(msg(0, 0, null, '{}', { [H.notBefore]: 'bogus' }))).toBe(0);
  });
});

describe('config', () => {
  it('applies ADR-0004 defaults', () => {
    const c = parseGroupConfig({ groupId: 'g', topics: ['orders'], endpoint: 'svc:50051' });
    expect(c.ordering).toBe('NONE');
    expect(c.maxAttempts).toBe(4);
    expect(c.retryTierDelaysMs).toEqual([10_000, 60_000, 600_000]);
    expect(c.processingTimeoutMs).toBe(30_000);
    expect(c.holMaxAgeMs).toBe(60_000);
    expect(toDispatcherConfig(c).retry.maxAttempts).toBe(4);
  });

  it('rejects unknown keys and invalid values', () => {
    expect(() => parseGroupConfig({ groupId: 'g', topics: [], endpoint: 'x' })).toThrow();
    expect(() => parseGroupConfig({ groupId: 'g', topics: ['t'], endpoint: 'x', typo: 1 })).toThrow();
    expect(() => parseGroupConfig({ groupId: 'g', topics: ['t'], endpoint: 'x', maxInFlightPerPartition: 0 })).toThrow();
  });

  it('loads environment with defaults', () => {
    const e = loadEnv({});
    expect(e.KAFKA_BROKERS).toBe('localhost:9092');
    expect(e.ADMIN_GRPC_PORT).toBe(9090);
  });
});

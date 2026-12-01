import { describe, expect, it } from 'vitest';
import { H } from '../src/core/headers.js';
import type { DeliveryRequest } from '../src/core/types.js';
import { ack, wait } from '../src/testing/scripted-delivery.js';
import { deferred, msg, rig, sleep, waitFor } from './helpers.js';

const json = (o: object) => JSON.stringify(o);

describe('Dispatcher: parallelism and commits (FR-04, FR-05)', () => {
  it('processes up to N messages of ONE partition concurrently (parallelism > 1 consumer per partition)', async () => {
    const gate = deferred();
    const r = rig(async () => { await gate.promise; return ack; }, { maxInFlightPerPartition: 4 });
    for (let i = 0; i < 10; i++) r.broker.produce('orders', Buffer.from('k'), Buffer.from('{}'), {}, Date.now(), 0);
    await waitFor(() => r.delivery.maxActive === 4, 2000, '4 in flight');
    expect(r.delivery.maxActive).toBe(4); // never exceeds N
    gate.resolve();
    await waitFor(() => r.committed('orders', 0) === 10, 3000, 'commit of all 10');
    await r.dispatcher.shutdown(500);
  });

  it('never commits past an unresolved head, then jumps to the contiguous prefix when it resolves', async () => {
    const gate = deferred();
    const r = rig(async (req) => { if (req.offset === 0) await gate.promise; return ack; }, { holMaxAgeMs: 60_000 });
    for (let i = 0; i < 5; i++) r.broker.produce('orders', null, Buffer.from('{}'), {}, Date.now(), 0);
    await waitFor(() => r.metrics.results.acked === 4, 2000, 'offsets 1..4 acked');
    await sleep(60); // several commit ticks
    expect(r.committed('orders', 0)).toBeUndefined(); // SAFETY: offset 0 still in flight, nothing may be committed
    gate.resolve();
    await waitFor(() => r.committed('orders', 0) === 5, 2000, 'commit 5');
    // every commit ever issued was monotonic
    const seq = r.broker.commitLog.map((c) => c.next);
    expect([...seq].sort((a, b) => a - b)).toEqual(seq);
    await r.dispatcher.shutdown(500);
  });

  it('a slow message does not delay unrelated messages in the same partition', async () => {
    const r = rig(async (req) => { if (req.offset === 0) await wait(300); return ack; }, { holMaxAgeMs: 60_000 });
    for (let i = 0; i < 20; i++) r.broker.produce('orders', null, Buffer.from('{}'), {}, Date.now(), 0);
    const t0 = Date.now();
    await waitFor(() => r.metrics.results.acked >= 19, 2000, '19 fast messages');
    expect(Date.now() - t0).toBeLessThan(250); // they did not wait for the 300 ms message
    await r.dispatcher.shutdown(1000);
  });
});

describe('Dispatcher: retries and dead-lettering (FR-06, FR-07, ADR-0004)', () => {
  it('moves a retryable failure to the retry tier, which redelivers it with the SAME message id and attempt 2', async () => {
    const seen: DeliveryRequest[] = [];
    const r = rig(async (req) => { seen.push(req); return req.attempt === 1 ? { status: 'NACK_RETRYABLE', detail: 'boom' } : ack; });
    const m = r.broker.produce('orders', Buffer.from('k'), Buffer.from('{}'), { trace: 'abc' }, Date.now(), 1);
    await waitFor(() => seen.length === 2, 3000, 'redelivery');
    expect(seen[0]?.attempt).toBe(1);
    expect(seen[1]?.attempt).toBe(2);
    expect(seen[1]?.messageId).toBe(seen[0]?.messageId);
    expect(seen[1]).toMatchObject({ topic: 'orders', partition: 1, offset: m.offset }); // ORIGINAL coordinates
    expect(seen[1]?.headers).toEqual({ trace: 'abc' }); // system headers are not leaked to the service
    expect(r.broker.log('orders.retry.1', 1).length + r.broker.log('orders.retry.1', 0).length).toBe(1);
    await waitFor(() => r.committed('orders', 1) === 1, 2000, 'source commit');
    await r.dispatcher.shutdown(500);
  });

  it('honours the not-before delay of a retry record', async () => {
    const times: number[] = [];
    const r = rig(async () => { times.push(Date.now()); return times.length === 1 ? { status: 'NACK_RETRYABLE' } : ack; },
      { retry: { maxAttempts: 3, tierDelaysMs: [150, 150], jitterRatio: 0 } });
    r.broker.produce('orders', null, Buffer.from('{}'), {}, Date.now(), 0);
    await waitFor(() => times.length === 2, 3000, 'second delivery');
    expect((times[1] as number) - (times[0] as number)).toBeGreaterThanOrEqual(140);
    await r.dispatcher.shutdown(500);
  });

  it('dead-letters permanent failures immediately with a reason header', async () => {
    const r = rig(async () => ({ status: 'NACK_PERMANENT', detail: 'bad payload' }));
    r.broker.produce('orders', Buffer.from('k'), Buffer.from('x'), {}, Date.now(), 0);
    await waitFor(() => r.metrics.dlq.length === 1, 2000, 'dlq');
    expect(r.delivery.calls).toHaveLength(1);
    const rec = r.broker.log('orders.dlq', 0).concat(r.broker.log('orders.dlq', 1))[0];
    expect(rec?.headers[H.dlqReason]).toBe('permanent');
    expect(rec?.headers[H.lastError]).toBe('bad payload');
    expect(rec?.headers[H.origOffset]).toBe('0');
    await waitFor(() => r.committed('orders', 0) === 1, 2000, 'commit past dead-lettered message');
    await r.dispatcher.shutdown(500);
  });

  it('dead-letters after maxAttempts and advances the commit past the poison message', async () => {
    const r = rig(async () => ({ status: 'NACK_RETRYABLE', detail: 'down' }));
    r.broker.produce('orders', null, Buffer.from('{}'), {}, Date.now(), 0);
    r.broker.produce('orders', null, Buffer.from('{}'), {}, Date.now(), 0);
    await waitFor(() => r.metrics.dlq.length === 2, 4000, 'both dead-lettered');
    expect(r.metrics.dlq.every((x) => x === 'exhausted')).toBe(true);
    expect(new Set(r.delivery.calls.map((c) => c.attempt))).toEqual(new Set([1, 2, 3]));
    expect(r.metrics.retries).toEqual([1, 1, 2, 2]);
    await waitFor(() => r.committed('orders', 0) === 2, 2000, 'source commit');
    await r.dispatcher.shutdown(500);
  });

  it('treats a delivery client that throws as a retryable failure', async () => {
    let n = 0;
    const r = rig(async () => { n++; if (n === 1) throw new Error('client exploded'); return ack; });
    r.broker.produce('orders', null, Buffer.from('{}'), {}, Date.now(), 0);
    await waitFor(() => r.metrics.results.acked === 1, 3000, 'eventual ack');
    await r.dispatcher.shutdown(500);
  });

  it('NEVER loses a message when the retry publish fails: it stays unresolved and is retried', async () => {
    const r = rig(async (req) => (req.attempt === 1 ? { status: 'NACK_RETRYABLE' } : ack), { publishAttempts: 2, requeueDelayMs: 20 });
    r.broker.failPublishes = 5; // first 5 publish attempts fail (2 tries per round -> at least 2 rounds)
    r.broker.produce('orders', null, Buffer.from('{}'), {}, Date.now(), 0);
    await sleep(40);
    expect(r.committed('orders', 0)).toBeUndefined(); // unresolved while publishing keeps failing
    await waitFor(() => r.metrics.results.acked === 1, 5000, 'eventual ack after publish recovers');
    await waitFor(() => r.committed('orders', 0) === 1, 2000, 'commit');
    await r.dispatcher.shutdown(500);
  });
});

describe('Dispatcher: head-of-line blocking mitigation (FR-08, FR-09, NFR-P3)', () => {
  it('detects a hanging head message, cancels it, diverts it to a retry tier and unblocks the commit', async () => {
    let aborted = false;
    const r = rig(async (req, signal) => {
      if (req.offset === 0 && req.attempt === 1) { await wait(60_000, signal); aborted = signal.aborted; return ack; }
      return ack;
    }, { holMaxAgeMs: 120 });
    for (let i = 0; i < 6; i++) r.broker.produce('orders', null, Buffer.from('{}'), {}, Date.now(), 0);
    const t0 = Date.now();
    await waitFor(() => r.metrics.hol.length === 1, 3000, 'HOL event');
    expect(Date.now() - t0).toBeLessThan(1500); // NFR-P3: removed from the commit path within a bounded time
    expect(aborted).toBe(true);
    await waitFor(() => r.committed('orders', 0) === 6, 3000, 'commit advanced past the diverted message');
    await waitFor(() => r.metrics.results.acked === 6, 3000, 'diverted message redelivered and acked');
    expect(r.metrics.hol).toEqual(['retry']);
    await r.dispatcher.shutdown(500);
  });

  it('does NOT divert a slow head when nothing behind it has completed (it is slow, not blocking)', async () => {
    const r = rig(async () => { await wait(400); return ack; }, { holMaxAgeMs: 100, maxInFlightPerPartition: 1 });
    r.broker.produce('orders', null, Buffer.from('{}'), {}, Date.now(), 0);
    r.broker.produce('orders', null, Buffer.from('{}'), {}, Date.now(), 0);
    await sleep(250);
    expect(r.metrics.hol).toHaveLength(0);
    await waitFor(() => r.metrics.results.acked === 2, 3000, 'both acked');
    await r.dispatcher.shutdown(500);
  });
});

describe('Dispatcher: per-key ordering (FR-10, ADR-0003)', () => {
  it('serialises each key (in order) while different keys run in parallel', async () => {
    const order: Record<string, number[]> = {};
    const active: Record<string, number> = {};
    let maxPerKey = 0;
    const r = rig(async (req) => {
      const k = req.key?.toString() ?? '';
      const seq = (JSON.parse(req.value?.toString() ?? '{}') as { seq: number }).seq;
      active[k] = (active[k] ?? 0) + 1;
      maxPerKey = Math.max(maxPerKey, active[k] as number);
      await wait(5 + Math.random() * 10);
      (order[k] ??= []).push(seq);
      active[k] = (active[k] as number) - 1;
      return ack;
    }, { ordering: 'PER_KEY', maxInFlightPerPartition: 8 });
    const keys = ['a', 'b', 'c', 'd'];
    const seqs: Record<string, number> = {};
    for (let i = 0; i < 80; i++) {
      const k = keys[i % 4] as string;
      seqs[k] = (seqs[k] ?? -1) + 1;
      r.broker.produce('orders', Buffer.from(k), Buffer.from(json({ seq: seqs[k] })), {}, Date.now(), 0);
    }
    await waitFor(() => r.metrics.results.acked === 80, 5000, 'all acked');
    expect(maxPerKey).toBe(1); // never two messages of the same key at once
    for (const k of keys) expect(order[k]).toEqual([...(order[k] as number[])].sort((x, y) => x - y)); // in order
    expect(r.delivery.maxActive).toBeGreaterThan(1); // keys ran in parallel
    await waitFor(() => r.committed('orders', 0) === 80, 3000, 'commit');
    await r.dispatcher.shutdown(500);
  });

  it('retries IN PLACE (no reordering), dead-letters, then flags the next message of that key with orderingGap', async () => {
    const calls: { off: number; attempt: number; gap: boolean }[] = [];
    const r = rig(async (req) => {
      calls.push({ off: req.offset, attempt: req.attempt, gap: req.orderingGap });
      return req.offset === 0 ? { status: 'NACK_RETRYABLE', detail: 'always failing' } : ack;
    }, { ordering: 'PER_KEY' });
    r.broker.produce('orders', Buffer.from('k'), Buffer.from('{}'), {}, Date.now(), 0);
    r.broker.produce('orders', Buffer.from('k'), Buffer.from('{}'), {}, Date.now(), 0);
    await waitFor(() => r.metrics.results.acked === 1 && r.metrics.dlq.length === 1, 4000, 'dlq + ack');
    // offset 1 was delivered only AFTER offset 0 exhausted its attempts
    const lastOf0 = calls.map((c, i) => (c.off === 0 ? i : -1)).filter((i) => i >= 0).pop() as number;
    const firstOf1 = calls.findIndex((c) => c.off === 1);
    expect(firstOf1).toBeGreaterThan(lastOf0);
    expect(calls.filter((c) => c.off === 0).map((c) => c.attempt)).toEqual([1, 2, 3]);
    expect(calls.find((c) => c.off === 1)?.gap).toBe(true);
    expect(r.metrics.retries).toHaveLength(0); // no retry-topic hops in PER_KEY mode
    await r.dispatcher.shutdown(500);
  });

  it('HOL in PER_KEY mode dead-letters the blocking message so its key (and the commit) are released', async () => {
    const r = rig(async (req, signal) => {
      if (req.offset === 0) await wait(60_000, signal);
      return ack;
    }, { ordering: 'PER_KEY', holMaxAgeMs: 100 });
    r.broker.produce('orders', Buffer.from('slow'), Buffer.from('{}'), {}, Date.now(), 0);
    r.broker.produce('orders', Buffer.from('other'), Buffer.from('{}'), {}, Date.now(), 0);
    r.broker.produce('orders', Buffer.from('slow'), Buffer.from('{}'), {}, Date.now(), 0);
    await waitFor(() => r.metrics.hol.length === 1, 3000, 'hol');
    expect(r.metrics.hol).toEqual(['dead_letter']);
    await waitFor(() => r.committed('orders', 0) === 3, 3000, 'commit');
    await r.dispatcher.shutdown(500);
  });
});

describe('Dispatcher: backpressure, rebalance, shutdown (FR-11, FR-14)', () => {
  it('pauses the partition when buffers fill and resumes when they drain', async () => {
    const gate = deferred();
    const r = rig(async () => { await gate.promise; return ack; }, { maxBufferedPerPartition: 10, maxInFlightPerPartition: 2 });
    for (let i = 0; i < 30; i++) r.broker.produce('orders', null, Buffer.from('{}'), {}, Date.now(), 0);
    await waitFor(() => r.broker.isPaused({ topic: 'orders', partition: 0 }), 2000, 'pause');
    gate.resolve();
    await waitFor(() => r.metrics.results.acked === 30, 5000, 'all processed');
    expect(r.broker.isPaused({ topic: 'orders', partition: 0 })).toBe(false);
    expect(r.metrics.pauses).toContain(true);
    expect(r.metrics.pauses[r.metrics.pauses.length - 1]).toBe(false);
    await r.dispatcher.shutdown(500);
  });

  it('bounds in-flight messages for the whole group (bulkhead)', async () => {
    const gate = deferred();
    const r = rig(async () => { await gate.promise; return ack; }, { maxInFlightPerPartition: 8, maxInFlightTotal: 5 }, 4);
    for (let p = 0; p < 4; p++) for (let i = 0; i < 6; i++) r.broker.produce('orders', null, Buffer.from('{}'), {}, Date.now(), p);
    await waitFor(() => r.delivery.maxActive >= 5, 2000, 'saturate');
    await sleep(50);
    expect(r.delivery.maxActive).toBe(5);
    gate.resolve();
    await waitFor(() => r.metrics.results.acked === 24, 4000, 'drain');
    await r.dispatcher.shutdown(500);
  });

  it('does not starve other partitions when one partition is saturated', async () => {
    const gate = deferred();
    const r = rig(async (req) => { if (req.partition === 0) await gate.promise; return ack; },
      { maxInFlightPerPartition: 2, maxInFlightTotal: 4 }, 2);
    for (let i = 0; i < 20; i++) r.broker.produce('orders', null, Buffer.from('{}'), {}, Date.now(), 0);
    for (let i = 0; i < 5; i++) r.broker.produce('orders', null, Buffer.from('{}'), {}, Date.now(), 1);
    await waitFor(() => r.committed('orders', 1) === 5, 2000, 'partition 1 completes while partition 0 is stuck');
    gate.resolve();
    await r.dispatcher.shutdown(1500);
  });

  it('rebalance: drops in-flight state, late completions never commit, and unresolved messages are redelivered', async () => {
    const gate = deferred();
    let calls = 0;
    const r = rig(async () => { calls++; await gate.promise; return ack; });
    for (let i = 0; i < 3; i++) r.broker.produce('orders', null, Buffer.from('{}'), {}, Date.now(), 0);
    await waitFor(() => calls === 3, 2000, 'in flight');
    await r.dispatcher.revokeAll();
    gate.resolve(); // the old calls finish AFTER the revocation
    await sleep(80);
    expect(r.committed('orders', 0)).toBeUndefined(); // stale completions must not commit
    expect(r.metrics.results.acked).toBe(0);
    r.broker.rebalance(); // broker redelivers from the committed offset (none)
    await waitFor(() => r.metrics.results.acked === 3, 3000, 'redelivered and acked');
    await waitFor(() => r.committed('orders', 0) === 3, 2000, 'commit');
    await r.dispatcher.shutdown(500);
  });

  it('graceful shutdown waits for in-flight work and flushes the final commit', async () => {
    const r = rig(async () => { await wait(80); return ack; }, { commitIntervalMs: 10_000 }); // periodic commit effectively off
    for (let i = 0; i < 4; i++) r.broker.produce('orders', null, Buffer.from('{}'), {}, Date.now(), 0);
    await waitFor(() => r.delivery.active > 0, 2000, 'started');
    await r.dispatcher.shutdown(2000);
    expect(r.metrics.results.acked).toBe(4);
    expect(r.committed('orders', 0)).toBe(4);
  });

  it('survives commit failures and keeps retrying the commit', async () => {
    const r = rig(async () => ack);
    r.broker.failCommits = true;
    for (let i = 0; i < 3; i++) r.broker.produce('orders', null, Buffer.from('{}'), {}, Date.now(), 0);
    await waitFor(() => r.metrics.commitFailures > 0, 2000, 'a failed commit');
    r.broker.failCommits = false;
    await waitFor(() => r.committed('orders', 0) === 3, 2000, 'commit recovers');
    await r.dispatcher.shutdown(500);
  });

  it('ignores messages after shutdown has begun', async () => {
    const r = rig(async () => ack);
    await r.dispatcher.shutdown(100);
    r.dispatcher.accept(msg(0, 0));
    await sleep(30);
    expect(r.delivery.calls).toHaveLength(0);
  });
});

describe('Dispatcher: chaos / no-loss property', () => {
  it('under random slowness and failures every message reaches exactly one terminal state and every offset is committed', async () => {
    const N = 300;
    const r = rig(async (req, signal) => {
      const roll = (req.offset * 2654435761 + req.partition * 97 + req.attempt * 13) % 100; // deterministic pseudo-random
      if (roll < 5 && req.attempt === 1) { await wait(250, signal); return ack; } // slow first attempt
      if (roll >= 5 && roll < 25 && req.attempt < 3) return { status: 'NACK_RETRYABLE' }; // transient
      if (roll >= 25 && roll < 28) return { status: 'NACK_PERMANENT' }; // poison
      await wait(Math.random() * 3, signal);
      return ack;
    }, { maxInFlightPerPartition: 8, holMaxAgeMs: 80, retry: { maxAttempts: 4, tierDelaysMs: [10, 20, 30], jitterRatio: 0 } }, 3);
    r.broker.failPublishes = 0;
    for (let i = 0; i < N; i++) r.broker.produce('orders', Buffer.from(`k${i % 17}`), Buffer.from('{}'), {}, Date.now());
    await waitFor(() => r.metrics.results.acked + r.metrics.results.dead_lettered === N, 20_000, 'all terminal');
    await sleep(100);
    expect(r.metrics.results.acked + r.metrics.results.dead_lettered).toBe(N); // exactly once each
    // all source and retry-topic offsets are committed to the end of their logs (no gaps, no loss)
    for (const topic of ['orders', 'orders.retry.1', 'orders.retry.2', 'orders.retry.3']) {
      for (let p = 0; p < 3; p++) {
        const end = r.broker.log(topic, p).length;
        if (end > 0) await waitFor(() => r.committed(topic, p) === end, 5000, `${topic}[${p}] committed to end`);
      }
    }
    const dlqTotal = [0, 1, 2].reduce((s, p) => s + r.broker.log('orders.dlq', p).length, 0);
    expect(dlqTotal).toBe(r.metrics.results.dead_lettered);
    await r.dispatcher.shutdown(500);
  });
});

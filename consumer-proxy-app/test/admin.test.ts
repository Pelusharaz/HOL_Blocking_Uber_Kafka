import * as grpc from '@grpc/grpc-js';
import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import { ProxyAdminService } from '../src/adapters/grpc/proto.js';
import type { GroupRuntimeLike, GroupState } from '../src/adapters/kafka/group-runtime.js';
import { authorised, fromWire, startAdminServer } from '../src/admin/admin-server.js';
import type { GroupConfig } from '../src/config.js';
import { GroupManager } from '../src/group-manager.js';
import { noopLogger } from '../src/core/types.js';

class FakeRuntime implements GroupRuntimeLike {
  state: GroupState = 'STOPPED';
  starts = 0; stops = 0;
  constructor(readonly config: GroupConfig, private readonly log: string[]) {}
  async start() { this.starts++; this.state = 'RUNNING'; this.log.push(`start:${this.config.groupId}:${this.config.ordering}`); }
  async stop() { this.stops++; this.state = 'STOPPED'; this.log.push(`stop:${this.config.groupId}`); }
  partitionStats() { return [{ topic: 'orders', partition: 0, buffered: 2, inFlight: 1, paused: false, committable: 5, lastCommitted: 5 }]; }
}

type Call = (m: string, body: unknown, token?: string) => Promise<Record<string, unknown>>;

describe('admin API (IF-03, FR-12, NFR-SEC1)', () => {
  const log: string[] = [];
  let server: grpc.Server;
  let client: grpc.Client;
  let call: Call;

  beforeAll(async () => {
    const manager = new GroupManager((c) => new FakeRuntime(c, log), noopLogger);
    const s = await startAdminServer(manager, { port: 0, token: 's3cret', host: '127.0.0.1' }, noopLogger);
    server = s.server;
    client = new ProxyAdminService(`127.0.0.1:${s.port}`, grpc.credentials.createInsecure());
    call = (method, body, token) => new Promise((resolve, reject) => {
      const md = new grpc.Metadata();
      if (token) md.set('authorization', `Bearer ${token}`);
      (client as unknown as Record<string, (...a: unknown[]) => void>)[method]!(body, md, (e: grpc.ServiceError | null, r: Record<string, unknown>) => (e ? reject(e) : resolve(r)));
    });
  });
  afterAll(() => { client.close(); server.forceShutdown(); });

  const cfg = { groupId: 'orders-svc', topics: ['orders'], endpoint: 'svc:50051', ordering: 'NONE' };

  it('rejects calls without a valid token', async () => {
    await expect(call('ListConsumerGroups', {})).rejects.toMatchObject({ code: grpc.status.UNAUTHENTICATED });
    await expect(call('ListConsumerGroups', {}, 'wrong')).rejects.toMatchObject({ code: grpc.status.UNAUTHENTICATED });
  });

  it('rejects an invalid configuration with INVALID_ARGUMENT and a useful message', async () => {
    await expect(call('UpsertConsumerGroup', { config: { groupId: 'x', topics: [], endpoint: 'e' } }, 's3cret'))
      .rejects.toMatchObject({ code: grpc.status.INVALID_ARGUMENT, details: expect.stringContaining('topics') });
  });

  it('registers, lists, reconfigures (restarting only that group) and removes a group', async () => {
    const created = await call('UpsertConsumerGroup', { config: cfg }, 's3cret');
    expect(created).toMatchObject({ state: 'RUNNING', config: { groupId: 'orders-svc', ordering: 'NONE', maxAttempts: 4 } });
    expect((created.partitions as unknown[])[0]).toMatchObject({ topic: 'orders', buffered: 2, inFlight: 1, lastCommitted: 5 });

    await call('UpsertConsumerGroup', { config: { ...cfg, ordering: 'PER_KEY', maxInFlightPerPartition: 32 } }, 's3cret');
    expect(log).toEqual(['start:orders-svc:NONE', 'stop:orders-svc', 'start:orders-svc:PER_KEY']);

    const list = await call('ListConsumerGroups', {}, 's3cret');
    expect(list.groups as unknown[]).toHaveLength(1);
    expect((list.groups as { config: { ordering: string; maxInFlightPerPartition: number } }[])[0]?.config).toMatchObject({ ordering: 'PER_KEY', maxInFlightPerPartition: 32 });

    expect(await call('RemoveConsumerGroup', { groupId: 'orders-svc' }, 's3cret')).toEqual({ removed: true });
    expect(await call('RemoveConsumerGroup', { groupId: 'orders-svc' }, 's3cret')).toEqual({ removed: false });
  });

  it('serialises concurrent changes to the same group', async () => {
    log.length = 0;
    await Promise.all([1, 2, 3].map(() => call('UpsertConsumerGroup', { config: cfg }, 's3cret')));
    // never two starts without a stop in between
    for (let i = 0; i < log.length; i++) if (log[i]?.startsWith('start') && i > 0) expect(log[i - 1]).toBe('stop:orders-svc');
    await call('RemoveConsumerGroup', { groupId: 'orders-svc' }, 's3cret');
  });

  it('treats proto3 zero values as "use the default"', () => {
    const c = fromWire({ groupId: 'g', topics: ['t'], endpoint: 'e', ordering: 'ORDERING_UNSPECIFIED', maxInFlightPerPartition: 0, maxInFlightTotal: 0,
      processingTimeoutMs: 0, maxAttempts: 0, retryTierDelaysMs: [], holMaxAgeMs: 0, fromBeginning: false });
    expect(c).toMatchObject({ ordering: 'NONE', maxInFlightPerPartition: 16, maxAttempts: 4, holMaxAgeMs: 60_000 });
  });

  it('authorised(): open when no token is configured; constant-time compare otherwise', () => {
    const md = new grpc.Metadata();
    expect(authorised(md, undefined)).toBe(true);
    expect(authorised(md, 'x')).toBe(false);
    md.set('authorization', 'Bearer x');
    expect(authorised(md, 'x')).toBe(true);
  });
});

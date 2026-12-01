import { timingSafeEqual } from 'node:crypto';
import * as grpc from '@grpc/grpc-js';
import { ZodError } from 'zod';
import { ProxyAdminService } from '../adapters/grpc/proto.js';
import { parseGroupConfig, type GroupConfig } from '../config.js';
import type { GroupManager } from '../group-manager.js';
import type { GroupRuntimeLike } from '../adapters/kafka/group-runtime.js';
import type { Logger } from '../core/types.js';

interface WireConfig {
  groupId: string; topics: string[]; endpoint: string; ordering: string;
  maxInFlightPerPartition: number; maxInFlightTotal: number; processingTimeoutMs: number;
  maxAttempts: number; retryTierDelaysMs: number[]; holMaxAgeMs: number; fromBeginning: boolean;
}

/** proto3 cannot distinguish "unset" from 0, so 0 / empty means "use the default". */
export function fromWire(w: WireConfig): GroupConfig {
  const raw: Record<string, unknown> = { groupId: w.groupId, topics: w.topics, endpoint: w.endpoint, fromBeginning: w.fromBeginning };
  if (w.ordering === 'PER_KEY') raw.ordering = 'PER_KEY';
  if (w.ordering === 'NONE') raw.ordering = 'NONE';
  const pos: [keyof WireConfig, string][] = [
    ['maxInFlightPerPartition', 'maxInFlightPerPartition'], ['maxInFlightTotal', 'maxInFlightTotal'],
    ['processingTimeoutMs', 'processingTimeoutMs'], ['maxAttempts', 'maxAttempts'], ['holMaxAgeMs', 'holMaxAgeMs'],
  ];
  for (const [from, to] of pos) if (Number(w[from]) > 0) raw[to] = Number(w[from]);
  if (w.retryTierDelaysMs?.length) raw.retryTierDelaysMs = w.retryTierDelaysMs.map(Number);
  return parseGroupConfig(raw);
}

export function toWire(cfg: GroupConfig): WireConfig {
  return {
    groupId: cfg.groupId, topics: cfg.topics, endpoint: cfg.endpoint, ordering: cfg.ordering,
    maxInFlightPerPartition: cfg.maxInFlightPerPartition, maxInFlightTotal: cfg.maxInFlightTotal,
    processingTimeoutMs: cfg.processingTimeoutMs, maxAttempts: cfg.maxAttempts,
    retryTierDelaysMs: cfg.retryTierDelaysMs, holMaxAgeMs: cfg.holMaxAgeMs, fromBeginning: cfg.fromBeginning,
  };
}

function statusOf(rt: GroupRuntimeLike) {
  return {
    config: toWire(rt.config),
    state: rt.state,
    partitions: rt.partitionStats().map((p) => ({
      topic: p.topic, partition: p.partition, buffered: p.buffered, inFlight: p.inFlight, paused: p.paused,
      lastCommitted: p.lastCommitted ?? -1,
    })),
  };
}

export interface AdminServerOptions { port: number; token?: string; host?: string }

export function authorised(md: grpc.Metadata, token: string | undefined): boolean {
  if (!token) return true;
  const header = md.get('authorization')[0];
  if (typeof header !== 'string') return false;
  const given = Buffer.from(header.replace(/^Bearer\s+/i, ''));
  const want = Buffer.from(token);
  return given.length === want.length && timingSafeEqual(given, want);
}

export async function startAdminServer(manager: GroupManager, opts: AdminServerOptions, log: Logger): Promise<{ server: grpc.Server; port: number }> {
  const server = new grpc.Server();
  const guard = <Req, Res>(fn: (req: Req) => Promise<Res> | Res) =>
    async (call: grpc.ServerUnaryCall<Req, Res>, cb: grpc.sendUnaryData<Res>) => {
      if (!authorised(call.metadata, opts.token)) return cb({ code: grpc.status.UNAUTHENTICATED, details: 'missing or invalid admin token' });
      try { cb(null, await fn(call.request)); } catch (err) {
        if (err instanceof ZodError) return cb({ code: grpc.status.INVALID_ARGUMENT, details: err.issues.map((i) => `${i.path.join('.')}: ${i.message}`).join('; ') });
        log.error({ err: String(err) }, 'admin call failed');
        cb({ code: grpc.status.INTERNAL, details: String(err) });
      }
    };

  server.addService(ProxyAdminService.service, {
    UpsertConsumerGroup: guard(async (req: { config: WireConfig }) => statusOf(await manager.upsert(fromWire(req.config)))),
    RemoveConsumerGroup: guard(async (req: { groupId: string }) => ({ removed: await manager.remove(req.groupId) })),
    ListConsumerGroups: guard(() => ({ groups: manager.list().map(statusOf) })),
  });

  const port = await new Promise<number>((resolve, reject) =>
    server.bindAsync(`${opts.host ?? '0.0.0.0'}:${opts.port}`, grpc.ServerCredentials.createInsecure(), (err, p) => (err ? reject(err) : resolve(p))));
  log.info({ port, auth: Boolean(opts.token) }, 'admin gRPC server listening');
  return { server, port };
}

import type { GroupConfig } from './config.js';
import type { GroupRuntimeLike } from './adapters/kafka/group-runtime.js';
import type { Logger } from './core/types.js';

export type RuntimeFactory = (cfg: GroupConfig) => GroupRuntimeLike;

/**
 * Owns the lifecycle of all consumer groups and serialises changes per group (SRS FR-12).
 * Reconfiguring a group restarts only that group's runtime; other groups are unaffected.
 */
export class GroupManager {
  private readonly groups = new Map<string, GroupRuntimeLike>();
  private readonly locks = new Map<string, Promise<unknown>>();

  constructor(private readonly factory: RuntimeFactory, private readonly log: Logger) {}

  private serialise<T>(id: string, fn: () => Promise<T>): Promise<T> {
    const prev = this.locks.get(id) ?? Promise.resolve();
    const next = prev.catch(() => undefined).then(fn);
    this.locks.set(id, next);
    return next.finally(() => { if (this.locks.get(id) === next) this.locks.delete(id); });
  }

  upsert(cfg: GroupConfig): Promise<GroupRuntimeLike> {
    return this.serialise(cfg.groupId, async () => {
      const existing = this.groups.get(cfg.groupId);
      if (existing) {
        this.log.info({ group: cfg.groupId }, 'reconfiguring consumer group (restarting its runtime)');
        await existing.stop();
        this.groups.delete(cfg.groupId);
      }
      const rt = this.factory(cfg);
      await rt.start();
      this.groups.set(cfg.groupId, rt);
      return rt;
    });
  }

  remove(groupId: string): Promise<boolean> {
    return this.serialise(groupId, async () => {
      const rt = this.groups.get(groupId);
      if (!rt) return false;
      await rt.stop();
      this.groups.delete(groupId);
      return true;
    });
  }

  get(groupId: string): GroupRuntimeLike | undefined { return this.groups.get(groupId); }
  list(): GroupRuntimeLike[] { return [...this.groups.values()]; }

  async stopAll(): Promise<void> {
    await Promise.all([...this.groups.keys()].map((id) => this.remove(id)));
  }

  /** Ready when every configured group is RUNNING (vacuously true with no groups). */
  get ready(): boolean { return this.list().every((g) => g.state === 'RUNNING'); }
}

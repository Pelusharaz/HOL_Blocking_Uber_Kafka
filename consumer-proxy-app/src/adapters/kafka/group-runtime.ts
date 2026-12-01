import type { Consumer, EachBatchPayload, Kafka, Producer } from 'kafkajs';
import { Dispatcher, type PartitionStats } from '../../core/dispatcher.js';
import type { GroupConfig } from '../../config.js';
import { toDispatcherConfig } from '../../config.js';
import type { DeliveryClient, Logger, Metrics } from '../../core/types.js';
import { KafkaPublisher } from './kafka-publisher.js';
import { KafkaSource, toInbound } from './kafka-source.js';
import { derivedTopics, ensureDerivedTopics } from './topics.js';

export type GroupState = 'STARTING' | 'RUNNING' | 'STOPPED';

/** What the GroupManager and the admin API need from a running consumer group. */
export interface GroupRuntimeLike {
  readonly config: GroupConfig;
  readonly state: GroupState;
  start(): Promise<void>;
  stop(): Promise<void>;
  partitionStats(): PartitionStats[];
}

export interface GroupRuntimeDeps {
  kafka: Kafka;
  delivery: DeliveryClient;
  metrics: Metrics;
  logger: Logger;
  retryTopicReplicationFactor: number;
}

/**
 * One consumer group = one Kafka consumer + one producer + one Dispatcher + one gRPC channel.
 * Separate instances per group give the isolation required by SRS FR-11 (a slow service cannot
 * exhaust another group's connections, buffers or in-flight slots).
 */
export class GroupRuntime implements GroupRuntimeLike {
  state: GroupState = 'STOPPED';
  private consumer?: Consumer;
  private producer?: Producer;
  private dispatcher?: Dispatcher;

  constructor(readonly config: GroupConfig, private readonly deps: GroupRuntimeDeps) {}

  async start(): Promise<void> {
    const { kafka, delivery, metrics, logger } = this.deps;
    const cfg = this.config;
    this.state = 'STARTING';

    const admin = kafka.admin();
    await admin.connect();
    try {
      await ensureDerivedTopics(admin, cfg.topics, cfg.retryTierDelaysMs.length, this.deps.retryTopicReplicationFactor, logger);
    } finally {
      await admin.disconnect();
    }

    this.producer = kafka.producer({ idempotent: true, maxInFlightRequests: 1, allowAutoTopicCreation: false });
    await this.producer.connect();

    this.consumer = kafka.consumer({
      groupId: cfg.groupId, sessionTimeout: 30_000, heartbeatInterval: 3_000,
      maxBytesPerPartition: 1_048_576, allowAutoTopicCreation: false,
    });
    const source = new KafkaSource(this.consumer);
    const dispatcher = new Dispatcher(toDispatcherConfig(cfg), { source, delivery, publisher: new KafkaPublisher(this.producer), metrics, logger });
    this.dispatcher = dispatcher;
    dispatcher.start();

    // FR-14: on rebalance drop in-flight state; uncommitted messages are redelivered from the committed offset.
    this.consumer.on(this.consumer.events.REBALANCING, () => {
      logger.warn({ group: cfg.groupId }, 'rebalancing: revoking in-flight state');
      void dispatcher.revokeAll();
    });
    this.consumer.on(this.consumer.events.CRASH, (e) => {
      logger.error({ group: cfg.groupId, err: String(e.payload.error), restart: e.payload.restart }, 'consumer crashed');
      if (!e.payload.restart) this.state = 'STOPPED';
    });

    await this.consumer.connect();
    const subscribe = [...cfg.topics, ...cfg.topics.flatMap((t) => derivedTopics(t, cfg.retryTierDelaysMs.length).filter((d) => !d.endsWith('.dlq')))];
    await this.consumer.subscribe({ topics: subscribe, fromBeginning: cfg.fromBeginning });
    await this.consumer.run({
      autoCommit: false,
      eachBatchAutoResolve: false,
      eachBatch: (payload) => this.onBatch(payload, dispatcher),
    });
    this.state = 'RUNNING';
    logger.info({ group: cfg.groupId, topics: subscribe, ordering: cfg.ordering }, 'consumer group running');
  }

  /** FR-01: hand every message to the dispatcher immediately; never block the fetch loop on processing. */
  private async onBatch({ batch, resolveOffset, heartbeat, isRunning, isStale }: EachBatchPayload, dispatcher: Dispatcher): Promise<void> {
    this.deps.metrics.lag(this.config.groupId, { topic: batch.topic, partition: batch.partition }, Number(batch.offsetLag()));
    for (const m of batch.messages) {
      if (!isRunning() || isStale()) break;
      dispatcher.accept(toInbound(batch.topic, batch.partition, m));
      resolveOffset(m.offset); // advances the FETCH position only; commits are driven by the OffsetTracker
    }
    await heartbeat();
  }

  async stop(): Promise<void> {
    await this.dispatcher?.shutdown();
    await this.consumer?.disconnect().catch(() => undefined);
    await this.producer?.disconnect().catch(() => undefined);
    await this.deps.delivery.close().catch(() => undefined);
    this.state = 'STOPPED';
  }

  partitionStats(): PartitionStats[] {
    return this.dispatcher?.stats() ?? [];
  }
}

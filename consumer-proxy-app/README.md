# Kafka Consumer Proxy — prototype

A working prototype of the **push-based consumer proxy** proposed to remove *head-of-line (HOL) blocking*
in partition-bound Kafka pull consumers. Case study: Uber + Apache Kafka (Master's Software Architecture course).

> **Status of claims.** [Fact] Uber publicly describes a consumer proxy (uForwarder) built on these ideas.
> [Proposal] This repository is a *student re-implementation of the idea*, **not** Uber's internal code or design.
> [Assumption] All numeric defaults (delays, timeouts, thresholds) are starting values taken from ADR-0004 / the SRS.
> Per-key ordering mode is the author's own extension (ADR-0003).

## The problem in one picture

A pull consumer commits offsets in order, so one slow or poisonous message at the head of a partition stalls every message behind it.
The proxy decouples *parallelism* from *partitions*: it fetches fast, pushes each message to the service over gRPC, lets them finish
out of order, and commits only the **highest contiguous acknowledged offset**.

```mermaid
flowchart LR
  K[(Kafka topic<br/>partitions)] -->|fetch, no blocking| C[KafkaSource<br/>kafkajs consumer]
  C --> D[Dispatcher<br/>OffsetTracker · KeySequencer<br/>RetryPolicy · HOL detector]
  D -->|gRPC Deliver| S[Consumer service<br/>any language]
  S -->|ACK / NACK| D
  D -->|retry tiers, DLQ| R[(topic.retry.N<br/>topic.dlq)]
  D -->|commit contiguous offset| K
  A[Admin gRPC API<br/>token auth] --> M[GroupManager] --> D
  D --> P[/metrics Prometheus/]
```

Hexagonal layout: `src/core` has **no** Kafka/gRPC imports (ports: `MessageSource`, `Publisher`, `DeliveryClient`, `Metrics`, `Logger`);
`src/adapters` supplies kafkajs and gRPC implementations; `src/testing` supplies an in-memory broker so the core is tested deterministically.

## Quick start

```bash
npm ci
npm run typecheck && npm test        # unit + gRPC + admin + adapter + A/B tests
npm run simulate                     # A/B simulation, no Kafka needed (illustrative numbers)
```

With Docker (see *Honest limitations*):

```bash
docker compose up --build            # kafka (KRaft), proxy, demo-service, prometheus
docker compose --profile load run --rm producer     # generate load incl. slow/poison messages
curl localhost:8081                  # demo service stats (processed, duplicates, order violations)
curl localhost:8080/metrics | grep cp_   # proxy metrics;  Prometheus UI: http://localhost:9091
```

Register or change a consumer group at runtime (FR-12) over the admin gRPC API (`proto/consumerproxy/v1/admin.proto`),
sending `authorization: Bearer $ADMIN_TOKEN`; or pre-load groups from `config/groups.json` via `GROUPS_FILE`.

## Contract for consumer services

Implement one RPC (`proto/consumerproxy/v1/delivery.proto`): `MessageDelivery.Deliver(DeliverRequest) -> DeliverResponse`.

| Status | Meaning | Proxy action |
|---|---|---|
| `ACK` | processed | message resolved; offset may commit |
| `NACK_RETRYABLE` (or gRPC deadline/unavailable) | transient failure | republish to next retry tier with delay |
| `NACK_PERMANENT` | poison | dead-letter immediately |

Delivery is **at-least-once** (ADR-0002): services must be idempotent (use `message_id`; see `src/demo/handler.ts`).
`attempt`, `ordering_gap` and `replay` fields let the service reason about retries and ordering.

## Traceability: requirements → code → tests

| Requirement | Implementation | Verified by |
|---|---|---|
| FR-01 consume without blocking | `group-runtime.ts` `onBatch` → `Dispatcher.accept` | `kafka-adapter.test.ts` |
| FR-02/03 gRPC push, ack/nack | `adapters/grpc/*`, `dispatcher.ts` `callDelivery` | `grpc-delivery.test.ts` |
| FR-04 N in flight per partition | `dispatcher.ts` (`maxInFlightPerPartition`, pause/resume backpressure) | `dispatcher.test.ts` |
| FR-05 commit contiguous offset | `core/offset-tracker.ts` | `offset-tracker.test.ts` (incl. property test), mutation-checked |
| FR-06 retry tiers + backoff/jitter | `core/retry-policy.ts`, `publishRetry` | `retry-policy.test.ts`, `dispatcher.test.ts` |
| FR-07 DLQ with failure metadata | `deadLetter`, `core/headers.ts` | `dispatcher.test.ts`, E2E in `grpc-delivery.test.ts` |
| FR-08/09 HOL detect + divert | `dispatcher.ts` `holTick`/`divert` | `dispatcher.test.ts`, `ab-simulation.test.ts`, mutation-checked |
| FR-10 per-key ordering (extension) | `core/key-sequencer.ts`, PER_KEY branch | `key-sequencer.test.ts`, `dispatcher.test.ts` |
| FR-11 group isolation | one `GroupRuntime` (consumer+producer+channel+dispatcher) per group | structural; `admin.test.ts` for serialised lifecycle |
| FR-12 runtime config | `admin/admin-server.ts`, `group-manager.ts` | `admin.test.ts` |
| FR-13 metrics | `observability/prometheus.ts` (`cp_*`) | partly via `RecordingMetrics`; Prometheus exposition only smoke-tested |
| FR-14 rebalance safety | `revokeAll` on REBALANCING | `dispatcher.test.ts`, `kafka-adapter.test.ts` |
| NFR-SEC1 admin auth | bearer token, `timingSafeEqual` | `admin.test.ts` |
| NFR-C1 idempotent consumer | demo handler dedup by `message_id` | `grpc-delivery.test.ts` |
| NFR-P1/P3/R2/A1/S1 | **not measured** — need a real cluster and load test | — |

## Simulation (illustrative only)

`npm run simulate` runs the *same* synthetic workload (800 msgs, 4 partitions, 1% slow, 1% poison) through a sequential baseline consumer
and through the proxy core, both on an in-memory broker. One run on the author's sandbox:

| | duration | p50 | p95 | p99 | max |
|---|---|---|---|---|---|
| Before (sequential) | 7.9 s | 1257 ms | 3309 ms | 3664 ms | 3903 ms |
| After (proxy) | 4.9 s | 0 ms | 1 ms | 482 ms | 659 ms |

Both outcomes acknowledged 791 and dead-lettered 9 messages. These numbers show the *mechanism*, not production performance:
no network, no real Kafka, random workload.

## Honest limitations

- **Limited live run.** The Compose stack, a 2,000-message demo load and the integration test have been run on one machine against a
  single-broker Kafka (2026-12-01). The kafkajs unit tests use a hand-written fake. Multi-broker, failover and performance behaviour are **unverified**.
- **HOL diversion** did not trigger in the Compose demo: `holMaxAgeMs` (8000) exceeds `processingTimeoutMs` (5000). It is covered by the tests and the simulation.
- **DLQ replay** (ADR-0004 §6) and the `replay` flag are defined in the contract but no replay tool is implemented.
- **Offsets are JS numbers** (safe below 2^53); larger offsets throw.
- **PER_KEY mode:** an HOL event or exhausted retries dead-letters the blocking message and flags `ordering_gap` on the next message for that key.
  This is a prototype clarification of ADR-0003/0004.
- **Stack choice.** TypeScript/Node 22 + kafkajs was chosen because the build sandbox could not fetch Go/Java dependencies. A production system would more
  likely use Java or Go (uForwarder is Java). The hexagonal core is meant to port cleanly.
- Delivery TLS/mTLS is a flag (`DELIVERY_TLS`) with no certificate management; the admin API uses a static bearer token; no rate limiting.
- One mutation (removing the stale-entry guard in `settle`) is not caught by tests because `revokeAll` already covers that path (defence in depth).

## Layout

```
proto/consumerproxy/v1/   delivery.proto (service contract), admin.proto (control plane)
src/core/                 offset-tracker, key-sequencer, retry-policy, dispatcher, headers, ports (no I/O)
src/adapters/{kafka,grpc} kafkajs source/publisher/group runtime; gRPC client/server
src/admin/                admin gRPC API, /metrics /healthz /readyz
src/testing/              in-memory broker, scripted delivery, baseline consumer
src/demo/                 demo service, load generator, A/B simulation
test/                     vitest suites (+ test/integration, env-guarded)
../docs/                  SRS, ADR-0001..0004 and presentations
```

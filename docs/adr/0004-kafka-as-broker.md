# ADR-0004: Use Kafka as the message broker

**Status:** Accepted
**Date:** 2026-06-25
**Deciders:** SA

## Context
[ADR-0003](0003-queue-based-decoupling.md) decided we need a queue. Now: *which one?* Requirements:
- Absorb 10× bursts and retain data so a downstream outage doesn't lose events.
- Preserve per-session ordering.
- Scale consumers horizontally as traffic grows.
- Be a good thing for a junior to learn (transferable industry skill).

## Decision
Use **Apache Kafka** as the broker, with:
- a single topic `click-events`;
- **`session_id` as the partition key** so one session's events stay ordered in one partition;
- the Worker running as a **consumer group** so it can scale to multiple instances later.

To contain Kafka's cost, **the producer and consumer sit behind small Go interfaces** (e.g. `EventPublisher`, `EventConsumer`) so the rest of the code doesn't depend on Kafka directly.

## Consequences
### Positive
- **High throughput + retention.** Kafka is built for exactly this firehose-with-replay shape. Retention means a DB outage is survivable: events wait, then drain.
- **Partitioning = ordering + parallelism.** Keying by `session_id` gives ordered-per-session *and* horizontal scaling across partitions.
- **Consumer groups** make scaling the worker a config/ops change, not a rewrite.
- **Industry-standard skill** for the junior.

### Negative / Trade-offs
- **Operationally heavy.** Kafka is a lot to run (brokers, plus ZooKeeper or KRaft) — genuinely **overkill at our current scale.** For a single junior's learning project, a 10k/sec ceiling doesn't *require* Kafka.
- **Steeper learning curve** than a simple queue.
- **Local dev needs Docker** (tracked in `#005`).

### Hard-to-reverse aspects
- ⚠️ **Two decisions here are expensive to change later:**
  1. **The broker choice itself** — operational muscle memory and infra build up around it. *Mitigation:* the `EventPublisher`/`EventConsumer` interfaces keep our application code broker-agnostic, so a swap is contained to one package.
  2. **The partition key (`session_id`)** — it determines how existing data is distributed; changing it later means repartitioning/migrating. We're deciding it deliberately now.

## Alternatives considered
- **Redis Streams** — much simpler to run and *probably sufficient at our real scale*. Rejected for the primary path mainly on the learning-value and retention/replay strength of Kafka, but it's the leading fallback if Kafka's ops burden hurts. (Flagged honestly: if this were purely about shipping fastest, Redis Streams would be the pragmatic pick.)
- **RabbitMQ** — a strong traditional message broker, but its strengths (complex routing, per-message ack semantics) aren't what we need, and replay/retention is weaker than Kafka's log model.
- **Cloud-managed (AWS SQS / GCP Pub/Sub)** — least ops, scales effortlessly, but ties us to a provider and gives less hands-on learning. A great choice for a real product; deferred because we're learning the mechanics.

> Because we programmed to an interface, revisiting this ADR (e.g. *"swap Kafka for Redis Streams"*) would be a contained change, not a rewrite — which is exactly why the interface exists.

# ADR-0003: Decouple ingest from storage with a message queue

**Status:** Accepted
**Date:** 2026-06-25
**Deciders:** SA

## Context
Click traffic is **spiky**. Our NFRs assume ~1,000 events/sec sustained but bursts to ~10,000/sec ([non-functional-requirements.md](../non-functional-requirements.md)). Databases handle a steady write rate well but fall over under sudden 10× spikes. If the Ingest API wrote directly to the database:
- a traffic spike would hammer the DB, slowing or crashing it;
- a slow/unavailable DB would make the API slow/unavailable too — the failure spreads;
- we couldn't scale "accepting events" separately from "writing events."

## Decision
Place a **message queue between the Ingest API and the database.** The API *produces* events into the queue and returns quickly; a separate Worker *consumes* from the queue at a controlled pace and writes to the DB. (Which queue technology = [ADR-0004](0004-kafka-as-broker.md).)

## Consequences
### Positive
- **Shock absorber.** The queue soaks up bursts; the worker drains at a rate the DB can handle. The spike never reaches the database.
- **Fault isolation.** If the DB is down, events wait safely in the queue instead of being lost or blocking ingest.
- **Independent scaling.** Scale the API for *accept* throughput and the worker for *write* throughput separately.
- **Durability for the `202` promise.** With the producer waiting for broker acknowledgement, an accepted event survives a crash.

### Negative / Trade-offs
- **More moving parts.** A queue is another system to run, monitor, and understand. Operational complexity goes up.
- **Eventual consistency.** Data isn't queryable the instant it's accepted — there's a short lag while it flows through the queue. Acceptable per our latency NFR (end-to-end p99 < 5s).
- **At-least-once / duplicates.** Queues redeliver on failure, so the same event can be stored twice. We handle this with a client-generated `event_id` and dedup-on-insert ([data-model.md](../data-model.md)). We explicitly chose **at-least-once over exactly-once** because exactly-once is far more complex for marginal benefit in analytics.

### Hard-to-reverse aspects
- Introducing the queue shapes the whole data flow and the worker's existence. Removing it later would be a major redesign — but it's the right call given the burst requirement, so we commit.

## Alternatives considered
- **Write directly to the DB from the API** — simplest to build, but fails the burst requirement and couples API availability to DB availability. Rejected.
- **In-memory buffer inside the API** (no external queue) — cheaper, but the buffer dies with the process: a crash loses accepted events, breaking our durability promise. Rejected for the acknowledged-data path.
- **Batch to object storage (e.g. files/S3) then load** — viable for pure batch analytics, but adds end-to-end latency (minutes) and doesn't give us the streaming worker model we want to learn. Deferred.

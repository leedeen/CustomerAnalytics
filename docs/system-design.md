# System Design — CustomerAnalytics

**Status:** Stable · **Owner:** Solution Architect · **Last updated:** 2026-06-25

## 1. Purpose

This document is the high-level map of the system. After reading it you should be able to point at any component and say what it does, what it talks to, and why it exists. Detailed contracts (API shapes, data fields) live in their own documents; this one is about **boundaries and flow**.

## 2. Goals and non-goals

**Goals**
- Reliably collect click-stream events from many browsers.
- Absorb sudden traffic spikes without losing data or knocking over the database.
- Keep the three runtime pieces (ingest, queue, worker) independently scalable and replaceable.
- Be simple enough for one junior engineer to build and operate while learning Go.

**Non-goals (for now)**
- Real-time dashboards / live querying — we optimise for *collection*, not yet for *analytics queries*.
- Exactly-once delivery — we accept rare duplicates and deal with them at read time (see §6).
- Multi-region / high-availability deployment — single-region is fine at our scale.
- User authentication of the collector — out of scope for v1 (see Open Questions).

## 3. Architecture at a glance

```
Browser          Ingest API           Message Queue        Worker            Database
(JS collector) ─► (Go, HTTP/REST) ───► (Kafka topic) ─────► (Go consumer) ──► (TBD: #008)
                  validate + publish    buffer + decouple    drain + persist
```

### 3.1 System context (C4 — Level 1)

Who and what touches the system.

```mermaid
flowchart LR
    visitor([Website Visitor]) -->|clicks around| collector[Browser JS Collector]
    collector -->|HTTPS, batched JSON| system[CustomerAnalytics System]
    system -->|stored events| analyst([Analyst / Future Dashboards])
```

### 3.2 Containers (C4 — Level 2)

The independently deployable/runnable pieces.

```mermaid
flowchart LR
    collector[Browser JS Collector]
    api[Ingest API - Go net/http]
    kafka[(Kafka topic: click-events)]
    worker[Worker - Go consumer]
    db[(Database - TBD #008)]
    ops((Ops probes / metrics))

    collector -->|POST /v1/events| api
    api -->|produce, key=session_id| kafka
    kafka -->|consume| worker
    worker -->|INSERT| db
    api -.->|GET /healthz| ops
    worker -.->|metrics/logs| ops
```

## 4. Components and responsibilities

| Component | Responsibility | Explicitly NOT responsible for | Tracker |
|-----------|----------------|-------------------------------|---------|
| **Ingest API** | Accept HTTP batches, validate them, publish to Kafka, return a status code fast. | Storing data, business logic, retries to the DB. | #003 ✅ #004 ✅ #006 ✅ |
| **Kafka (broker)** | Durably buffer events between ingest and worker; absorb bursts; preserve per-session order. | Transforming or validating data. | #005 ✅ |
| **Worker** | Consume events at a controlled pace, write them to the DB, commit offsets, shut down gracefully. | Talking to browsers; it never sees HTTP. | #007 ✅ #009 #010 |
| **Database** | Durable long-term storage of events for later analysis. | Rate-limiting or buffering — that's the queue's job. | #008 #009 |

**The key idea:** the Ingest API and the Worker never talk to each other directly. Kafka sits between them as a shock absorber. The API can accept a 10,000-event burst in one second; the worker keeps draining at, say, 1,000/sec without the database ever feeling the spike.

## 5. Request flow (the happy path and the unhappy paths)

```mermaid
sequenceDiagram
    participant C as Browser Collector
    participant A as Ingest API
    participant K as Kafka
    participant W as Worker
    participant D as Database

    C->>A: POST /v1/events (batch JSON)
    A->>A: Validate batch
    alt batch is malformed
        A-->>C: 400 Bad Request
    else batch is valid
        A->>K: Produce events (acks=all, key=session_id)
        alt broker unreachable
            A-->>C: 503 Service Unavailable (client should retry)
        else broker acknowledged
            A-->>C: 202 Accepted
        end
    end
    Note over K,W: ...later, asynchronously...
    K-->>W: Deliver event
    W->>D: INSERT event
    W->>K: Commit offset (only after successful write)
```

## 6. Key design decisions and trade-offs

Each links to a full Architecture Decision Record. Read the ADR for the alternatives we rejected.

### 6.1 Publish to Kafka *before* returning 202 — [ADR-0003](adr/0003-queue-based-decoupling.md)
`202 Accepted` is a **promise**: "I've taken responsibility for this data." If we returned 202 *before* the event was safely in Kafka and then crashed, we'd have lied to the client and lost data. So the Ingest API publishes synchronously with `acks=all` (the broker confirms the write is replicated) and only *then* returns 202. Slightly slower, but honest. Our latency budget (NFR doc) easily affords it.

> 🧠 **Junior question to chew on:** if the broker is *slow* rather than *down*, what should the API do — wait, or shed load? Hold that thought until we discuss back-pressure.

### 6.2 At-least-once delivery, dedupe at read time — [ADR-0003](adr/0003-queue-based-decoupling.md)
If a client times out and retries, or the worker reprocesses after a crash, an event can be stored twice. Guaranteeing exactly-once is expensive and complex. Instead every event carries a **client-generated `event_id`** (see [data-model.md](data-model.md)); duplicates can be collapsed later with `SELECT DISTINCT`/dedup queries. We trade *write-time complexity* for *read-time cleanup*.

### 6.3 Partition Kafka by `session_id` — [ADR-0004](adr/0004-kafka-as-broker.md)
Kafka only guarantees ordering *within a partition*. By using `session_id` as the message key, all events from one user's session land in the same partition and stay in order, while different sessions spread across partitions for parallelism. This is **hard to change later** (it affects how data is distributed), so we're deciding it now.

### 6.4 Program to interfaces for the broker and the DB — [ADR-0004](adr/0004-kafka-as-broker.md), [ADR-0005](adr/0005-database-selection.md)
Kafka and our database choice are the two heaviest commitments. To keep them swappable, the producer and the storage layer each sit behind a small Go interface (e.g. an `EventPublisher` and an `EventStore`). Your `net/http` handler depends on the *interface*, not on Kafka directly. This also makes testing trivial — you can pass a fake in tests.

## 7. Failure modes

| What fails | What the system does | Why that's acceptable |
|------------|---------------------|------------------------|
| Browser → API request lost | Client retries the batch | Events carry `event_id`; duplicates are deduped at read time. |
| Kafka is down | API returns `503`; client retries | No false 202s; no data acknowledged-then-lost. |
| Worker crashes mid-batch | Offset not committed → Kafka redelivers on restart | At-least-once; a duplicate is the worst case, never a loss. |
| Database is down | Worker stops committing offsets; events pile up *safely* in Kafka | Kafka's retention buys us time to fix the DB; nothing is lost. |
| Traffic spike (10x) | Kafka buffers; worker drains steadily | This is the entire reason the queue exists. |

## 8. What changes at 10× scale

We are **not** building these now, but here's the upgrade path so today's design doesn't trap us:

- **Ingest API:** stateless by design → run N replicas behind a load balancer. No code change needed.
- **Kafka:** increase partition count and add brokers; more partitions = more worker parallelism.
- **Worker:** run it as a **consumer group** with M instances; Kafka hands each instance a slice of partitions automatically.
- **Database:** this is the likely bottleneck. Batch inserts in the worker, then revisit storage engine — see [ADR-0005](adr/0005-database-selection.md). Switching engines is the most expensive future move, which is why we hide it behind an interface today.

## 9. Open questions (need a decision before the relevant milestone)

1. **Database engine** — OLTP (Postgres) vs OLAP (ClickHouse)? Tracked in [ADR-0005](adr/0005-database-selection.md), to be ratified in `#008`.
2. **Collector authentication** — do we need an API key / origin check to stop spam events? Probably yes before production; deferred for v1.
3. **PII & retention** — `page_url` can contain personal data in query strings. How long do we retain raw events? Needs a policy (see [data-model.md](data-model.md) Open Questions).
4. **Synchronous vs buffered publish** — §6.1 chooses synchronous. If p99 latency becomes a problem we may revisit with an in-process buffer + WAL, but that adds the very complexity we're avoiding.

## 10. Related documents
- [non-functional-requirements.md](non-functional-requirements.md) — the targets this design must hit.
- [data-model.md](data-model.md) — the exact shape of an event.
- [api-contract.md](api-contract.md) — the HTTP interface.
- [adr/](adr/) — the decision log.

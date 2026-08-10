# Non-Functional Requirements (NFRs) — CustomerAnalytics

**Status:** Stable (targets are assumptions to validate) · **Owner:** Solution Architect · **Last updated:** 2026-06-25

## 1. Purpose

Functional requirements say *what* the system does ("accept click events"). **Non-functional** requirements say *how well* it must do it — how fast, how reliable, how much load. These numbers drive design choices: they're the reason we have a queue at all.

> ⚠️ **The numbers below are illustrative starting assumptions, not measured facts.** We have no production traffic yet. Treat them as a target to design against and revise once we have real data. An SA who states fake numbers as truth is doing harm — these are explicitly labelled assumptions.

## 2. Assumptions

| Assumption | Value | Why we picked it |
|------------|-------|------------------|
| Active concurrent users (typical) | ~5,000 | Mid-size website ballpark. |
| Events per user per minute | ~12 (one every 5s) | Matches the README's batching cadence. |
| Sustained event rate | ~1,000 events/sec | 5,000 users × 12/min ÷ 60 ≈ 1,000/sec. |
| Peak burst rate | ~10,000 events/sec | 10× sustained — flash sale, viral moment. |
| Average event size | ~300 bytes JSON | Small structured record. |

## 3. Requirements

### 3.1 Throughput
- **Sustained:** handle **1,000 events/sec** without queue growth (worker keeps up).
- **Burst:** accept **10,000 events/sec** for short periods; the queue may grow temporarily but nothing is dropped.
- *Design implication:* the Ingest API must be cheap per request (validate + publish only). The queue absorbs the gap between burst arrival and worker drain rate.

### 3.2 Latency
- **Ingest `POST /v1/events`:** p99 < **50 ms** (excluding network). The handler only validates and publishes — it must never wait on the database.
- **End-to-end (click → stored in DB):** p99 < **5 seconds** is fine. This is an analytics pipeline, not a payment system; a few seconds of lag is invisible to users.
- *Design implication:* this generous end-to-end budget is exactly what lets us put a queue in the middle and decouple.

### 3.3 Durability (the most important one)
- **Once the API returns `202`, the event must not be lost** even if a server crashes one millisecond later.
- *Design implication:* this is why the API publishes to Kafka with `acks=all` *before* returning 202, and why the worker commits its offset *only after* a successful DB write. See [system-design.md §6.1](system-design.md#61-publish-to-kafka-before-returning-202--adr-0003).

### 3.4 Availability
- **Ingest API:** target **99.9%** ("three nines" ≈ 43 min downtime/month). Losing ingest means losing events permanently, so this is the priority.
- **Worker / DB path:** lower bar. If the worker or DB is down, events wait safely in Kafka (within its retention window) and drain later — degraded, not lost.

### 3.5 Scalability
- Every component must scale **horizontally** (add more copies), not just **vertically** (bigger machine).
- *Design implication:* the Ingest API holds no per-user state between requests (stateless), so we can run many copies behind a load balancer. The worker scales as a Kafka consumer group.

> **⚠️ The worker's ceiling is real and currently low** (measured against the implementation from `#007`). `Run` calls the handler **synchronously, one message at a time**, so a single instance does `1 / handler_latency` events per second. Instances scale that linearly — but only **up to the partition count**, which is **3**. A 4th instance sits idle.
>
> ```
> max throughput ≈ 3 × (1 / handler_latency)
> ```
>
> Today the handler is a `log.Printf`, so §3.1's 1,000 events/sec is trivially met. **`#009` replaces it with a database round-trip** (realistically 1–5 ms), which puts a single instance at roughly 200–1,000 events/sec. Three instances clear the sustained target; nothing clears the 10,000/sec burst — which is fine, because that's exactly what the queue is for (§3.1).
>
> Three levers, in the order to reach for them: **more instances** (capped at 3 partitions — raise the partition count to go further), **batch inside the handler** (amortise the round-trip), and **concurrency inside one worker** — which **breaks per-session ordering** unless sharded by key. [ADR-0004](adr/0004-kafka-as-broker.md) bought that ordering deliberately; don't spend it casually. See also *high-water mark* in [glossary.md](glossary.md) — concurrent processing within a partition makes offset commits unsafe.

### 3.6 Consistency
- **Eventual consistency is acceptable.** An event is queryable seconds after the click, not instantly.
- **At-least-once**, not exactly-once: duplicates are possible and handled at read time via `event_id`.

### 3.7 Observability
- Every component emits **structured (JSON) logs** with a consistent shape (`#011`, Go's `slog`).
- The Ingest API exposes a **health check** (`#012`) so load balancers can route around sick instances.
- *Minimum to debug production:* request counts, error counts, queue lag (how far behind the worker is).

### 3.8 Security (v1 baseline — deliberately minimal)
- Transport is **HTTPS** in production (terminated at a load balancer/proxy, not in our Go code for v1).
- **Input is untrusted:** validate strictly, cap batch size and body size to prevent a single request exhausting memory (see [api-contract.md](api-contract.md)).
- Collector authentication (API keys, origin allow-list) is an **Open Question** — see [system-design.md §9](system-design.md#9-open-questions-need-a-decision-before-the-relevant-milestone).

## 4. How these map to design decisions

| NFR | Drives | Where |
|-----|--------|-------|
| Burst 10× sustained | Existence of the message queue | [ADR-0003](adr/0003-queue-based-decoupling.md) |
| Durability after 202 | Synchronous publish + `acks=all`; commit-after-write | [system-design.md §6.1](system-design.md) |
| Horizontal scalability | Stateless API; consumer-group worker | [system-design.md §8](system-design.md) |
| Low ingest latency | Handler does validate+publish only, never DB | §3.2 above |

## 5. Open questions
1. What are the **real** traffic numbers? Revisit this whole doc after the first week of production data.
2. What's our **availability budget** for the analytics read path — does anyone page if dashboards lag by an hour?
3. Do we need a **rate limit** per client/IP to protect ingest from abuse? (Ties to the security Open Question.)

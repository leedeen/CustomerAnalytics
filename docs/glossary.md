# Glossary — CustomerAnalytics

**Status:** Reference · **Owner:** Solution Architect

Plain-language definitions of terms used across the design docs, in the context of *this* project. Read any time you hit a word you're unsure about.

| Term | Meaning here |
|------|--------------|
| **Click-stream** | The sequence of interactions (clicks, page views, scrolls) a user generates while browsing. Our "product" is collecting this. |
| **Microservice** | A small, independently deployable service with one job. Our Ingest API is one; the Worker is another. |
| **Ingest** | The act of *receiving* data into the system. The Ingest API is the front door. |
| **Message queue / Broker** | A durable buffer that sits between two services so they don't have to run at the same speed. Kafka is our broker. |
| **Producer** | Code that *writes* messages into the queue. Our Ingest API is a producer. |
| **Consumer** | Code that *reads* messages from the queue. Our Worker is a consumer. |
| **Topic** | A named stream of messages in Kafka. Ours is `click-events`. |
| **Partition** | A topic is split into partitions for parallelism. Ordering is guaranteed only *within* a partition — which is why the partition **key** matters. |
| **Partition key** | The value Kafka hashes to pick a partition. We use `session_id` so one session's events stay ordered together. |
| **Offset** | A consumer's bookmark — "I've processed up to message N in this partition." |
| **Commit (offset)** | Saving that bookmark. We commit *only after* a successful DB write, so a crash replays unsaved work instead of losing it. |
| **Consumer group** | A set of worker instances that split a topic's partitions between them — how we scale the Worker horizontally. |
| **Back-pressure** | What a system does when it's receiving work faster than it can process. Our answer: the queue buffers; if even that can't keep up at the front door, the API returns `503`. |
| **Idempotency** | Doing the same operation twice has the same effect as doing it once. `event_id` + dedup on insert makes our writes idempotent. |
| **At-least-once delivery** | Every event is delivered *one or more* times — never zero, but possibly with duplicates. We chose this (simpler than exactly-once) and dedupe at read time. |
| **Eventual consistency** | Data becomes visible *soon*, not *instantly*. An event is queryable a few seconds after the click. |
| **Throughput** | How much work per unit time — e.g. events/second. |
| **Latency** | How long one operation takes — e.g. milliseconds per request. |
| **p50 / p99** | Percentiles. p99 latency = "99% of requests are at least this fast." p99 matters more than average because it catches the bad cases users actually feel. |
| **OLTP** | *Online Transaction Processing* — databases tuned for many small reads/writes (e.g. PostgreSQL). |
| **OLAP** | *Online Analytical Processing* — databases tuned for big aggregate queries over lots of rows (e.g. ClickHouse). Click-stream analysis leans this way eventually. |
| **Stateless** | A service that keeps no per-client memory between requests, so you can run many copies freely. Our Ingest API is stateless. |
| **Graceful shutdown** | Finishing in-flight work (and committing offsets) before exiting, instead of dropping it. Tracked in `#010`. |
| **NFR** | *Non-Functional Requirement* — a "how well" requirement (speed, reliability) vs a "what" requirement. See [non-functional-requirements.md](non-functional-requirements.md). |
| **ADR** | *Architecture Decision Record* — a short doc capturing one decision and why. See [adr/](adr/). |
| **acks=all** | A Kafka producer setting: wait until all in-sync replicas confirm the write before considering it done. Maximum durability; we use it for the `202` promise. |

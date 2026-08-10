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
| **acks=all** | A Kafka producer setting: wait until all in-sync replicas confirm the write before considering it done. Maximum durability; we use it for the `202` promise. ⚠️ At replication-factor 1 (our local setup) it is **behaviourally identical** to `acks=1` — there is only one replica to wait for. Verified by code inspection in `#006`, not by experiment. |

## Kafka operations vocabulary

Terms you meet when running or debugging the broker rather than designing against it. All of these came up verifying `#006`.

| Term | Meaning here |
|------|--------------|
| **Bootstrap server** | The address a client connects to *first*, just to ask "who leads which partition?" The broker replies with its **advertised** addresses, and the client then talks to those. This is why a wrong advertised address fails on the *second* connection, not the first. |
| **Listener** | A port the broker accepts connections on. We run three: `INTERNAL` (9092, in-network), `EXTERNAL` (9094, from the WSL host), `CONTROLLER` (9093, cluster-internal, never published). |
| **Bind vs. advertise** | The **bind** address is where the broker *listens* (`0.0.0.0` — all interfaces). The **advertised** address is what it *tells clients to call back on*. One address cannot serve clients in two network locations, which is the whole reason for three listeners. See `#005`. |
| **Replication factor (RF)** | How many copies of each partition exist across brokers. Ours is **1** — single broker, no redundancy. Fine for local dev, unacceptable in production. |
| **ISR (in-sync replicas)** | The replicas currently caught up with the partition leader. `kafka-topics.sh --describe` prints it as a list of **broker IDs**, not a count — `Isr: 1` means "broker 1", not "one replica". |
| **min.insync.replicas** | The minimum ISR count required for an `acks=all` write to succeed. Only consulted when `acks=all`; `acks=1` ignores it entirely. |
| **CreateTime / LogAppendTime** | The topic's `message.timestamp.type`. **`CreateTime`** (the default, and ours) stores the timestamp the *producer* set. `LogAppendTime` makes the broker overwrite it with its own clock. Matters because the broker uses this timestamp for retention and log rolling — see [data-model.md §4](data-model.md). |
| **Retention** | How long Kafka keeps messages before deleting them, decided per log segment using message **timestamps**. This is why the envelope timestamp must not come from a client clock. |
| **Dynamic config** | A broker/topic setting changed at runtime via `kafka-configs.sh`, no restart needed. It **overrides** the default and persists. `--describe` shows overrides only — an empty `Configs:` means "all defaults". |
| **Backoff** | Waiting progressively longer between retries. Our client library defaults to 10 attempts with `attempt² × 100 ms` (capped at 1 s), which is where the ~7.4 s broker-down `503` comes from. |
| **Poison pill** | A message a consumer cannot process (malformed, wrong schema). Our topic contains a few by accident — they exercise **two different** branches: raw garbage fails `json.Unmarshal`, while `{"probe":…}` is *valid JSON* that decodes to a zero-value event and fails `Validate()`. Malformed bytes and well-formed-but-wrong are different failure classes. |
| **Rebalance** | What Kafka does when an instance joins or leaves a consumer group: it reassigns partitions among the current members. Consumption pauses briefly while it happens — expected, not a fault. |
| **High-water mark (offsets)** | Kafka stores **one offset per partition**, not a tick per message. Committing offset 100 marks 0–99 done *whether or not you processed them*. Safe only because our worker loop is strictly sequential within a partition — adding concurrency there would turn this into silent data loss. |
| **`StartOffset`** | Where a **brand-new** consumer group begins reading when it has no committed offset. Default is the oldest available message, so a fresh group replays the whole topic. Looks identical to "my commits aren't working" — check the group ID before blaming the commits. |
| **Consumer lag** | `LOG-END-OFFSET − CURRENT-OFFSET`: how many messages the worker is behind. The number that says whether it's keeping up with [NFR §3.1](non-functional-requirements.md). Read it with `kafka-consumer-groups.sh --describe`. |

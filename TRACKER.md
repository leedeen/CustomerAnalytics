# TRACKER.md — CustomerAnalytics Issue Tracker

> Managed by the PM role. Do not edit statuses manually — ask `PM:` to update them.
> Status: `[ ] Todo` → `[~] In Progress` → `[x] Done`
>
> **Before starting any issue, read its `Design ref`** in [`docs/`](docs/). The tracker says *what* and *in what order*; the design docs say *why* and *to what spec*. If an issue and a doc disagree, that's a bug — raise it with `SA:`.

---

## Milestone 1: Project Foundation

| ID | Title | Design ref | Status |
|---|---|---|---|
| #001 | Initialise Go module and project layout | — | [x] Done |
| #002 | Define the ClickEvent data model | data-model | [x] Done |
| #003 | Build the HTTP ingest endpoint (POST /v1/events) | ingest-endpoint-design · api-contract · ADR-0002/0004 | [x] Done |
| #004 | Add request validation to the ingest endpoint | data-model §6 · api-contract · ingest-validation-design | [x] Done |

---

## Milestone 2: Message Queue Integration

| ID | Title | Design ref | Status |
|---|---|---|---|
| #005 | Set up local Kafka with Docker Compose | ADR-0004 | [x] Done |
| #006 | Write the Kafka producer (EventPublisher) | ADR-0003/0004/0006 · system-design §6.1 | [x] Done |
| #007 | Write the Kafka consumer worker | ADR-0004 · glossary · sdev-guides/007 | [x] Done |

---

## Milestone 3: Storage

| ID | Title | Design ref | Status |
|---|---|---|---|
| #008 | Ratify DB choice and set it up | ADR-0005/0007 · db-decision · data-model §5 | [x] Done |
| #009 | Write the DB writer (EventStore) | data-model §5 · ADR-0003/0005 | [ ] Todo |
| #010 | Add graceful shutdown to the worker | system-design §5 | [ ] Todo |

---

## Milestone 4: Observability & Hardening

| ID | Title | Design ref | Status |
|---|---|---|---|
| #011 | Add structured logging (slog) | NFR §3.7 | [ ] Todo |
| #012 | Add health-check endpoint (GET /v1/healthz) | api-contract §4 · NFR §3.7 | [ ] Todo |
| #013 | Write integration tests for the ingest flow | api-contract · data-model | [ ] Todo |

---

## Issue Detail

### #001 — Initialise Go module and project layout
- **Status:** [x] Done
- **Design ref:** [system-design.md](docs/system-design.md) (component boundaries)
- **Description:** Create the Go module and establish the folder structure for the project.
- **Acceptance Criteria:**
  - `go.mod` exists with module path `github.com/<user>/customeranalytics`
  - Standard Go layout: `cmd/api/` and `cmd/worker/` (two binaries — see component table), `internal/` for shared packages
  - `go build ./...` succeeds with no errors
- **Dependencies:** None

---

### #002 — Define the ClickEvent data model
- **Status:** [x] Done
- **Design ref:** [data-model.md](docs/data-model.md) — implement the §2 field table exactly
- **Description:** Define the Go struct that represents a single click event.
- **Acceptance Criteria:**
  - Struct lives in `internal/model/event.go`
  - Fields match [data-model.md §2](docs/data-model.md): `event_id` (UUID), `type`, `element_id` (optional), `page_url`, `session_id`, `occurred_at`, `received_at`
  - JSON tags on every field; `element_id` uses `omitempty`
  - `received_at` is **server-set**, never trusted from the client — so it may be absent on decode
  - `type` is constrained to a known set (`click`, `page_view`, `scroll`, …)
  - A unit test validates JSON marshal/unmarshal round-trip
- **Dependencies:** #001
- **Note:** This **supersedes** the original 5-field list — `event_id` and `received_at` were added by the SA ([data-model.md §2.1](docs/data-model.md)) to enable dedup and trustworthy timestamps.

---

### #003 — Build the HTTP ingest endpoint (POST /v1/events)
- **Status:** [x] Done
- **Design ref:** [ingest-endpoint-design.md](docs/ingest-endpoint-design.md) (handler structure + `EventPublisher` seam), [api-contract.md §3](docs/api-contract.md), [ADR-0002](docs/adr/0002-rest-over-websockets.md), [ADR-0004](docs/adr/0004-kafka-as-broker.md) (interface)
- **Description:** Expose the versioned REST endpoint that accepts a batch of ClickEvents.
- **Acceptance Criteria:**
  - `POST /v1/events` accepts an `application/json` array of events
  - Returns `202 Accepted` with body `{"accepted": N}` on success
  - Returns `400` if the body cannot be decoded or the array is empty
  - Returns `415` if `Content-Type` is not `application/json`
  - Rejects bodies over the 1 MB cap with `413`
  - Handler depends on an **`EventPublisher` interface**, not on Kafka directly. A temporary stub implementation is fine until #006 — this is what lets you build and test the handler before Kafka exists.
  - Manually testable with `curl` (see [api-contract.md §5](docs/api-contract.md))
- **Dependencies:** #002

---

### #004 — Add request validation to the ingest endpoint
- **Status:** [x] Done
- **Design ref:** [ingest-validation-design.md](docs/ingest-validation-design.md) (where validation lives + the two-pass structure), [data-model.md §6](docs/data-model.md) (rules), [api-contract.md §3](docs/api-contract.md) (error shape)
- **Description:** Reject malformed or incomplete events before they reach the queue.
- **Acceptance Criteria:**
  - Each event validated per [data-model.md §6](docs/data-model.md): required fields present (`event_id`, `type`, `page_url`, `session_id`, `occurred_at`), `type` in the allowed set, `occurred_at` parses as RFC 3339
  - Empty batch → `400`; batch larger than 500 events → `400`
  - Errors use the envelope `{"error", "message", "index"}` identifying the offending event ([api-contract.md §3](docs/api-contract.md))
  - **Whole-batch rejection:** if any event is invalid, reject the whole batch (the v1 choice — see api-contract Open Question #2)
  - A valid batch still returns `202`
- **Dependencies:** #003

---

### #005 — Set up local Kafka with Docker Compose
- **Status:** [x] Done
- **Design ref:** [ADR-0004](docs/adr/0004-kafka-as-broker.md)
- **Description:** Run a single-broker Kafka instance locally for development.
- **Acceptance Criteria:**
  - `docker compose up` starts Kafka (KRaft mode preferred, or ZooKeeper)
  - Topic `click-events` is created on startup with **multiple partitions** (e.g. 3) so the worker can scale later
  - Can produce/consume a test message with `kafka-console-producer` / `kafka-console-consumer`
- **Dependencies:** #001
- **Note:** Partitioning *by `session_id`* is a producer concern, implemented in #006 — here we just provision the partitions.

---

### #006 — Write the Kafka producer (EventPublisher)
- **Status:** [x] Done
- **Design ref:** [ADR-0003](docs/adr/0003-queue-based-decoupling.md), [ADR-0004](docs/adr/0004-kafka-as-broker.md), [ADR-0006](docs/adr/0006-kafka-client-library.md), [system-design.md §6.1](docs/system-design.md)
- **Description:** Provide the real Kafka implementation of the `EventPublisher` interface from #003.
- **Acceptance Criteria:**
  - Each event published as a **separate message keyed by `session_id`** (preserves per-session order)
  - Producer uses **`acks=all`** and publishes **synchronously *before* the handler returns `202`** (the durability promise)
  - If the broker is unreachable or the publish fails, the handler returns **`503`** (not `500`) so the client retries — this also feeds the health check (#012)
  - Messages are visible in `kafka-console-consumer` after a valid POST
- **Dependencies:** #004, #005

---

### #007 — Write the Kafka consumer worker
- **Status:** [x] Done
- **Design ref:** [ADR-0004](docs/adr/0004-kafka-as-broker.md), [glossary.md](docs/glossary.md) (consumer group, offset), [sdev-guides/007-kafka-consumer.md](docs/sdev-guides/007-kafka-consumer.md), [sdev-guides/kafka-testing-runbook.md](docs/sdev-guides/kafka-testing-runbook.md)
- **Description:** A separate Go binary that reads from `click-events` and prints each event (storage comes in #009).
- **Acceptance Criteria:**
  - Separate binary under `cmd/worker/`
  - Consumes as a **consumer group** (named group ID) so it can scale to multiple instances later
  - Reads via an **`EventConsumer` interface**; deserialises each message into `model.ClickEvent`
  - Logs each received event to stdout
  - Runs alongside the API without conflict
- **Dependencies:** #006

---

### #008 — Ratify DB choice and set it up
- **Status:** [x] Done
- **Design ref:** [ADR-0005](docs/adr/0005-database-selection.md) (**Accepted** 2026-08-10), [ADR-0007](docs/adr/0007-no-orm-database-sql-pgx.md), [db-decision.md](docs/db-decision.md), [data-model.md §5](docs/data-model.md), [sdev-guides/008](docs/sdev-guides/008-postgres-setup.md)
- **Description:** Make the database decision official, then stand it up locally.
- **Acceptance Criteria:**
  - Confirm PostgreSQL (or override with justification) and record it in `docs/db-decision.md`
  - **Flip [ADR-0005](docs/adr/0005-database-selection.md) status from Proposed → Accepted** (or supersede it if you chose differently)
  - DB runs locally via Docker Compose (reuse the #005 compose file)
  - Schema/init script creates the `click_events` table per [data-model.md §5](docs/data-model.md): `event_id` PRIMARY KEY, indexes on `occurred_at` and `session_id`
- **Dependencies:** #005

---

### #009 — Write the DB writer (EventStore)
- **Status:** [ ] Todo
- **Design ref:** [data-model.md §5/§5.1](docs/data-model.md), [ADR-0003](docs/adr/0003-queue-based-decoupling.md) (at-least-once), [ADR-0005](docs/adr/0005-database-selection.md)
- **Description:** Persist each consumed event to the database behind an `EventStore` interface.
- **Acceptance Criteria:**
  - Define an **`EventStore` interface** + an implementation for the chosen DB
  - Worker inserts each event after consuming it
  - **Dedup on insert** using the `event_id` primary key (`INSERT ... ON CONFLICT DO NOTHING`) — this is what makes at-least-once safe
  - DB errors are logged; a single insert failure does not crash the worker
  - Records are visible via a DB client after an end-to-end test
- **Dependencies:** #007, #008

---

### #010 — Add graceful shutdown to the worker
- **Status:** [ ] Todo
- **Design ref:** [system-design.md §5](docs/system-design.md), [glossary.md](docs/glossary.md) (graceful shutdown, offset commit)
- **Description:** The worker should finish in-flight work before exiting on SIGINT/SIGTERM.
- **Acceptance Criteria:**
  - `CTRL+C` (SIGINT/SIGTERM) causes the worker to finish its current message, **commit the offset only after a successful DB write**, and exit cleanly
  - Uses `context` cancellation to coordinate shutdown
  - No messages are lost during shutdown (at-least-once preserved)
- **Dependencies:** #009

---

### #011 — Add structured logging (slog)
- **Status:** [ ] Todo
- **Design ref:** [non-functional-requirements.md §3.7](docs/non-functional-requirements.md)
- **Description:** Replace any `fmt.Println` / `log.Print` with Go's `log/slog` package.
- **Acceptance Criteria:**
  - All log output is JSON-formatted
  - Each line includes `level`, `time`, `msg`, and relevant context fields
  - Both the API and the worker share the same logger setup (e.g. an `internal/` helper)
- **Dependencies:** #009

---

### #012 — Add health-check endpoint (GET /v1/healthz)
- **Status:** [ ] Todo
- **Design ref:** [api-contract.md §4](docs/api-contract.md), [non-functional-requirements.md §3.7](docs/non-functional-requirements.md)
- **Description:** Expose a probe so a load balancer can route around a sick instance.
- **Acceptance Criteria:**
  - `GET /v1/healthz` returns `200` with `{"status": "ok"}` when healthy and able to reach Kafka
  - Returns `503` with `{"status": "degraded"}` when the Kafka producer cannot be reached
- **Dependencies:** #006

---

### #013 — Write integration tests for the ingest flow
- **Status:** [ ] Todo
- **Design ref:** [api-contract.md](docs/api-contract.md), [data-model.md](docs/data-model.md)
- **Description:** End-to-end test: POST events → confirm they appear in the DB.
- **Acceptance Criteria:**
  - Test spins up dependencies (testcontainers or the compose stack)
  - POSTs a known batch to `/v1/events` and queries the DB to assert the rows exist
  - **Dedup check:** posting the same `event_id` twice results in exactly one row
  - Runs with `go test ./...`
- **Dependencies:** #010

---

## Deferred / Future Backlog

Captured from the **Open Questions** in the design docs. Not scheduled — parked here so they aren't lost. Promote to a numbered issue (and write/update an ADR) when we decide to tackle one.

| ID | Item | Source | Why deferred |
|----|------|--------|--------------|
| #D01 | Collector authentication (API key / origin allow-list) | api-contract Q1 · NFR §3.8 | Not needed for local v1; required before public exposure. |
| #D02 | PII redaction in `page_url` + data retention policy | data-model Q1/Q2 | Needs a privacy decision before storing real traffic. |
| #D03 | Rate limiting + `429 Too Many Requests` | api-contract Q3 · NFR Q3 | Abuse protection; only matters once publicly reachable. |
| #D04 | Partial-batch acceptance (vs whole-batch reject) | api-contract Q2 | v1 rejects whole batch; revisit if collectors find it painful. |
| #D05 | `type` enum governance (canonical list + how to add) | data-model Q3 | Fine with a hardcoded set until event types proliferate. |
| #D06 | Schema evolution strategy (adding fields later) | data-model Q4 | No second version of the schema yet. |
| #D07 | Re-validate NFR numbers against real traffic | NFR §1/Q1 | Current targets are assumptions; need production data. |
| #D08 | Plausibility bound on `occurred_at` (reject times implausibly far from `received_at`) | #006 observation · data-model §2.1 | `Validate()` checks presence/format only; a future-dated `occurred_at` was accepted in testing. Harmless while it stays out of the Kafka envelope — revisit if it ever drives retention or time-based queries. |
| #D09 | **Dead-letter topic** for messages the worker cannot process | #007 design decision · glossary (poison pill) | v1 is **log-and-skip**: the failure branch inside `Run` is the seam, so swapping in a DLQ publish is one call. Deferred because a DLQ needs a second topic provisioned in Compose, a `kafka.Writer` inside the worker (making it a producer too), and a message schema `data-model.md` doesn't define — most of an issue's work bolted onto one whose goal is "read and print". **Must answer before building:** what happens when the *dead-letter publish itself* fails? Commit the original offset → lose exactly the data the DLQ existed to save; don't commit → stuck on the poison pill, the failure mode the DLQ was meant to prevent. Also revisit once #009 exists — a DB write failure is a different error class from unparseable JSON and likely wants a different policy. |

---

## Changelog

- **2026-08-10** — #008 **closed** (graded **A**, SDEV). Two halves: a decision and an artefact. **Decision:** PostgreSQL **ratified, no override** — [ADR-0005](docs/adr/0005-database-selection.md) flipped **Proposed → Accepted** after six weeks deliberately unratified (the tracker required an explicit human step rather than letting the most expensive-to-reverse choice become true by default). Recorded in new [db-decision.md](docs/db-decision.md), which states honestly that **Postgres is not the technically optimal engine** — click-stream analytics is textbook columnar/OLAP territory and ClickHouse is purpose-built for it — and that we chose otherwise for *transferable learning*, sufficiency against the actual NFRs, and the free dedup that `PRIMARY KEY (event_id)` + `ON CONFLICT DO NOTHING` gives [ADR-0003](docs/adr/0003-queue-based-decoupling.md)'s at-least-once design. §5 records **revisit triggers** (slow analytical queries after indexing/partitioning; sustained writes near the NFR ceiling; hundreds of millions of rows; the §8 10× review) plus the distinction that matters: ClickHouse was rejected for *unfamiliarity*, which **expires with experience**, unlike a technical disqualification. A second decision surfaced mid-issue and got its own record — **[ADR-0007](docs/adr/0007-no-orm-database-sql-pgx.md): no ORM**, use `database/sql` + `jackc/pgx/v5` via the `stdlib` adapter, behind `EventStore`. Rationale: the data layer is *one table, one statement*, and `ON CONFLICT DO NOTHING` is the mechanism at-least-once depends on — putting an ORM dialect over the single most important statement in the system trades certainty for nothing. `sqlc` recorded as the strongest alternative (SQL stays visible, hand-scanning goes away), rejected only as disproportionate for one query; **revisit at ~10 queries, several related tables, or a real migration story**. GORM/`ent` rejected as over-engineered; `lib/pq` noted as maintenance-mode. **Artefact:** `postgres:16-alpine` (pinned, matching #005's discipline) added to the **existing** `docker-compose.yml`, `${VAR:-default}` env + healthcheck, named volume on `/var/lib/postgresql/data` — **the path the image actually uses**, applying #005's `KAFKA_LOG_DIRS` lesson without needing to relearn it — `pg_isready` healthcheck (which #009's worker should `depends_on`), and `scripts/init.sql` mounted `:ro` at `/docker-entrypoint-initdb.d/`. **Verified against the live database, not the compose file:** connected from the host with `pgx`/`database/sql` (incidentally proving ADR-0007's approach before #009 depends on it) — all 7 columns with correct types and nullability, `click_events_pkey`, and both indexes (`session_id`, `occurred_at`) and **no extras**, resisting over-indexing on a write-heavy table. **Dedup proven by experiment:** the same `event_id` inserted twice returned `rows affected: 1` then `0`, `count(*) = 1`. Persistence confirmed across `docker compose down` (no `-v`) → `up` — the check that caught #005's wrong-path volume, since a misconfigured volume looks identical to a working one until you restart. Guide: [sdev-guides/008](docs/sdev-guides/008-postgres-setup.md), which flagged the init-script trap (scripts run **only when the data directory is empty**; later edits are silently ignored — `down -v` to force a re-run). **Findings carried forward:** ⚠️ **`element_id` NULL vs `""`** — the column is nullable but the Go struct is a plain `string` where absent is the empty string, so an element-less event inserts `''`, **not NULL**, unless #009 converts. Two different values; **#009 decides, #013 asserts** (**#009/#013**). `restart: unless-stopped` is on Postgres but not the broker — functionally harmless (an explicit `stop` is still respected, so failure tests work) but an unexplained asymmetry; match it or justify it. `timestamptz` stores **microseconds** while `received_at` carries nanoseconds — silent truncation on insert, so no exact-equality assertions across layers (**#013**, and see [data-model.md §4.1](docs/data-model.md)). The init script is a **local-development device, not a migration tool** — a production migration strategy is unowned (ADR-0007 §revisit). Next: **#009** — `EventStore`, and the worker finally gets somewhere to write.
- **2026-08-10** — #007 **closed** (graded **A−**, SDEV). `internal/worker/consumer.go`: `EventConsumer` interface + `KafkaConsumer` over a `*kafka.Reader`; `cmd/worker/main.go` wires it. **All five criteria observed, none inferred.** Four design decisions were made *before* any code, and each paid off: (0) `TopicEvents` moved to `internal/model` — zero new packages/edges since the worker imports `model` anyway, and the interfaces never belonged in a shared package (Go defines interfaces **where consumed**, so `EventPublisher` stayed in `ingest`); (1) **push shape** `Run(ctx, handle func(ClickEvent) error) error` — pull would have forced `Consume` to hand back something committable, leaking Kafka into the caller exactly where the abstraction is needed; the `error` return on `handle` is the load-bearing part, it's the signal the commit gates on. **`Run` returns `nil` on cancellation** (documented in the interface's doc comment) — verified: `^C` → `Worker shut down cleanly.`, no `[FATAL]`, exit 0; (2) **`FetchMessage` + `CommitMessages`**, not `ReadMessage` — the latter auto-commits *before* `handle` runs, so a crash mid-handle would mark a message done and never redeliver it, breaking ADR-0003's at-least-once guarantee. Noted for later: offsets are a **high-water mark**, committing 100 marks 0–99 done, so the sequential loop is what keeps this safe — concurrency inside a partition would turn it into silent data loss; (3) **log-and-skip** for poison pills, DLQ deferred to #D09 with the seam preserved. **Verification (all observed):** two instances on one group ID split a 3-event batch with zero overlap — terminal A got both `sess_aaa` events, terminal B got the lone `sess_bbb` — so partition distribution **and** per-session ordering held simultaneously; restart after `^C` resumed instead of replaying (offsets confirmed real, the foundation #010 assumes); both error branches fired on the junk left in `click-events` by #006 — `sdasda` failed *unmarshal* → `[WARN]` with partition/offset, while `{"probe":…}` is **valid JSON** so it deserialised into a zero-value event and failed *`Validate()`* → `[CRITICAL]`. **Malformed bytes and well-formed-but-wrong are different failure classes** and the code separates them; #009 will need that. Per-session ordering was directly visible in one run: every `sess_aaa` event appeared in produce order despite global interleaving across 3 partitions. Journey banked: three rounds of **"make the symptom disappear" instead of "handle the case"** — (a) `io.EOF` returned an error, "fixed" by making *both* branches `return nil`, which silently swallowed **every** fetch failure (broker down = reported success) and left the `if` as dead code; (b) the retry then compared `errors.Is(ctx.Err(), io.EOF)` — `ctx.Err()` only ever returns `nil`/`Canceled`/`DeadlineExceeded`, so the check was always false and `Close()` was still unhandled while *looking* handled; (c) `MaxBytes` dropped `10e6`→`10e2` to "cap the log", but `MaxBytes` limits the **broker's fetch batch** and per kafka-go's own docs *"the broker will truncate a message to satisfy this maximum"* — a truncation-shaped data-loss risk that fixed nothing, since the log cap belongs at the `log.Printf`. Landed as a `truncateBytes` helper with a length guard and a visible marker. Also: `log.Fatalf` **skips deferred functions** (`os.Exit` doesn't unwind), so the first `main` leaked the reader on every error path — same family as #006's unreachable `Close()`; fixed with the `run() error` pattern and then **proven by an accidental broker outage**: `Closing Kafka consumer reader...` printed *before* `[FATAL]`, exit 1. Restated lesson: **a mechanism you haven't seen survive a restart is a mechanism you haven't verified.** Beyond scope but kept: `signal.NotifyContext` wired real SIGINT/SIGTERM handling — that's #010's cancellation half arriving early, so **don't double-count it** when scoping #010. **Findings carried forward:** `handle` receives only a `ClickEvent`, no Kafka metadata, so a handler-side failure can't name its message — mitigated by returning the wrapped error so `Run` logs partition/offset (**#009** must not regress this). Log-and-skip means *every* path commits; **#009 introduces the opposite case** — a failed DB write must **not** commit, so the message is redelivered; that's a fourth branch and the three near-duplicate log-and-commit blocks should be consolidated first. A fresh consumer group reads from the **oldest** offset (`StartOffset` default) — relevant to #013. `KAFKA_GROUP_ID` is env-overridable while the topic is a const; defensible (a second debug consumer wants its own group) but a **typo silently creates a new group with no offsets**, replaying or skipping everything — the startup log line is the only mitigation. Worker log timestamps are local while `received_at` is UTC (8h apart here) — **#011** normalises this. Topic still holds accumulated duplicate `event_id`s from repeated curls — free dedup fixtures for **#009**. Next: **#008** — ratify the DB choice and stand it up.
- **2026-08-10** — #007 → **In Progress**. SA/SDEV docs refreshed against what #006 actually taught, then the issue opened. Docs: [data-model.md §4](docs/data-model.md) gained the **message-timestamp row** (`received_at`, never `occurred_at` — `CreateTime` semantics mean the broker uses it for retention/log-rolling, so a client clock must not steer it) plus **§4.1** recording that the same instant is stored at three precisions (ns payload → **ms** Kafka envelope → µs `timestamptz`), so no exact-equality assertions across layers (#009/#013); §6 now names the **plausibility gap** (`occurred_at` presence/format checked, never sanity — safe *only because* §4 keeps it out of the envelope, tracked as #D08). [api-contract.md](docs/api-contract.md) §5 de-staled and given **§5.1** on the observed ~7.4s broker-down `503`. [glossary.md](docs/glossary.md) gained a **Kafka operations vocabulary** section (bootstrap server, listener, bind-vs-advertise, RF, ISR — *broker IDs, not a count* — `min.insync.replicas`, CreateTime/LogAppendTime, retention, dynamic config, backoff, poison pill) and the `acks=all` entry now carries the RF=1 caveat so nobody reads it as demonstrated. New **[kafka-testing-runbook.md](docs/sdev-guides/kafka-testing-runbook.md)** — *living*, unlike per-issue guides — codifies the do/verify command pairs, the 9092-vs-9094 confusion, and §10 "what you cannot prove locally". [docs/README.md](docs/README.md) now states the **SA-docs-vs-SDEV-guides** boundary. `006-kafka-producer.md` marked **CLOSED**, including an honest note that its verification step was under-specified (never said to print message keys, so following it exactly left criterion 1 unproven) — superseded by the runbook. **#007 opened** with [sdev-guides/007-kafka-consumer.md](docs/sdev-guides/007-kafka-consumer.md): four decisions front-loaded before any code — (0) where shared Kafka vocabulary lives, since `cmd/worker` importing `internal/ingest` for one string drags the HTTP layer into the worker binary; (1) `EventConsumer` shape, pull `Consume(ctx) (ClickEvent, error)` vs push `Run(ctx, handle)` — decided by which makes "the DB write succeeded" visible where #010 must commit the offset; (2) `kafka.Reader`'s two read methods, one auto-committing and one not — choosing wrong turns #010 from an addition into a rewrite; (3) poison-pill policy, made concrete by the junk already sitting in `click-events` from #006 verification. Verification step includes running **two worker instances on one group ID** to prove partition splitting, and a restart to make offset commits observable.
- **2026-08-06** — #006 **closed** (graded **A**, SDEV). `internal/ingest/publisher.go`: `KafkaPublisher` wraps a `*kafka.Writer` (`Addr: kafka.TCP(brokers...)`, `Balancer: &kafka.Hash{}`, `Async: false`, `RequiredAcks: kafka.RequireAll`); `Publish` marshals the event, keys the message by `session_id`, stamps `Time: e.ReceivedAt`, and calls `WriteMessages` synchronously. Wired in `cmd/api/main.go` — broker address from **`KAFKA_BROKERS` env with a `localhost:9094` default** (varies per environment ⇒ an input), topic from **`ingest.TopicEvents` const** (never varies ⇒ part of the program); a startup `log.Printf` echoes both, which is the cheap answer to "make config drift loud." **Evidence per criterion, stated by kind** — (1) *separate message keyed by `session_id`*: **observed** — one 3-event POST produced three console-consumer lines with keys `sess_aaa`/`sess_aaa`/`sess_bbb`; (2) *`acks=all`*: **source-traced only** — `publisher.go` → `writer.go:736` → `produce.go:150` → `Acks: int16(-1)` on the wire; the `min.insync.replicas=2` experiment was **inconclusive** (broker accepted `acks=-1` and `acks=1` identically at `Isr: 1`, RF=1) — behavioural proof needs a multi-broker cluster, do not claim it; (3) *synchronous before `202`*: **observed**, implied by (4); (4) *broker down → `503`*: **observed**; (5) *visible in `kafka-console-consumer`*: **observed**. Same output confirmed `Time: e.ReceivedAt` on the wire (`CreateTime:1785945014560` decodes to `2026-08-05T15:50:14.560Z`) and both JSON tags doing their right job in one payload — `element_id` absent via `omitempty` (string), `received_at` present via `omitzero`. Batch shares one `received_at` **by design** (`handler.go` stamps once outside the loop — one request, one receipt time); don't "fix" it into a per-event `time.Now()`. **Model change carried by this issue:** `ReceivedAt` `*time.Time` → `time.Time` + `json:",omitzero"`. Journey banked, nine review rounds: **`omitempty` is a silent no-op on structs** — its "empty" list is `false`/`0`/`""`/nil pointer/empty slice-map-array, and no struct qualifies, so the tag compiled, vetted, and did nothing while year-1 timestamps flowed to Kafka; `omitzero` (Go 1.24+) asks the type via `IsZero()` instead, which `time.Time` implements. The `*time.Time` was never a modelling decision — it existed **only** to make `omitempty` fire on nil, and it forced a `*e.ReceivedAt` deref that was a latent panic on any caller that skipped the stamp. Two green-over-broken incidents on the way: `go build` stayed green while the *test* package was rubble (test files aren't part of `go build`), and a compile error was cleared by **deleting the assertion** rather than answering it — a silent coverage downgrade that left the field's contract enforced by nothing. Fixed by the flip ritual: write the test, flip the tag to `omitempty`, **watch it go red**, flip back. Restated lesson, fifth variant this project: **a change isn't done when it compiles; it's done when something would fail if it were wrong.** Inverted twin of the #005 lesson also seen today — `kafka-configs.sh --delete-config` printed `Invalid config(s)` while having correctly applied the delete; #005's commands exited `0` while doing nothing. Both directions, same rule: exit status and error text are proxies, `--describe` is the thing. Also fixed: `go.mod` `// indirect` on a directly-imported `kafka-go` (`go mod tidy`); an editor auto-import of `golang.org/x/tools/.../passes/defers` triggered by the word "defer"; a first `Close()` attempt placed after `panic(err)` and therefore **unreachable** (`ListenAndServe` always returns non-nil) — landed as a deferred closure that logs the close error, since `defer` discards return values. Committed as `b5b56dc`. **Findings carried forward:** broker-down `503` takes **~7.4s** — kafka-go `MaxAttempts: 10` with `attempt²×100ms` backoff capped at 1s (the library's own `TODO` calls this default too high), blowing NFR §3.2's 50 ms p99; the knob is `Writer.MaxAttempts`, **not** `DialTimeout` (**#012** — an LB will time out the health probe before it answers). `received_at` now exists at **three precisions** — nanoseconds in the JSON payload, **milliseconds** in the Kafka envelope, microseconds in Postgres `timestamptz` — so no exact-equality assertions across layers (**#009/#013**). All `Publish` errors map to `503`, including marshal failures that aren't "temporarily unavailable" (**#012**). `TopicEvents` lives in `internal/ingest`, so the worker will import the HTTP package for one string (**#007**). Topic contains non-JSON junk (a shell command typed at a `>>>` producer prompt, two probe messages) — free poison-pill data for worker error handling (**#007**). Test payloads carried `occurred_at` **ten minutes in the future** and nothing rejected them — `Validate()` checks presence and format, never plausibility; had `Time: e.OccurredAt` survived, client clocks would be driving Kafka retention (**new backlog #D08**). Still open: plain-text `503` (no JSON envelope) awaiting `SA:`; `// 3. Build the payload object` scaffolding at `handler.go:108` (#004-era); yamllint line-length on compose line 12. Next: **#007** — the Kafka consumer worker.
- **2026-08-02** — #006 → **In Progress**. SA proposed the Kafka client library choice ([ADR-0006](docs/adr/0006-kafka-client-library.md), Accepted): `segmentio/kafka-go` over `confluent-kafka-go` (rejected — cgo/`librdkafka` build friction), `sarama` (viable runner-up, more verbose config API), and `franz-go` (viable, more protocol surface than needed). Decision was low-stakes by design — ADR-0004's `EventPublisher` interface contains a future swap to one file. Next: implement the real `EventPublisher` — `kafka.Writer` keyed by `session_id`, `RequiredAcks: kafka.RequireAll`, synchronous `WriteMessages` before `202`, broker failure → `503`.
- **2026-07-16** — #005 **closed** (graded **A**, SDEV). `docker-compose.yml` at repo root: single-broker `apache/kafka:3.8.0` (pinned, not `latest`) in **KRaft** mode (`broker,controller`, no ZooKeeper), plus a one-shot `init-kafka` service that creates `click-events` with **3 partitions** and exits. All three criteria verified by inspecting the artefact, not the exit code: `--describe` reports `PartitionCount: 3`, and a console producer→consumer round-trip succeeded **through `localhost:9094`** — the external listener, i.e. the exact path #006's Go client will take. **Three-listener model** is the substance of this issue: `INTERNAL://broker:9092` (in-network), `EXTERNAL://localhost:9094` (WSL host, the only published port — controller 9093 deliberately *not* exposed), `CONTROLLER://…9093`; all bound `0.0.0.0` (bind address) while each *advertises* the address true from its client's vantage (callback address). Bind-vs-advertise is the whole lesson — one address cannot serve both client locations. `KAFKA_CONTROLLER_QUORUM_VOTERS` moved `localhost`→`broker:9093` for consistency (worked either way; changed because it would mislead the next reader). Persistence added beyond scope: `KAFKA_LOG_DIRS: /var/lib/kafka/data` **declared explicitly** + named volume mounted there — the image's real default was `/tmp/kafka-logs`, matching *none* of its three `server.properties` files, so a volume on the config-file path persisted nothing. Proven by probe → `docker compose down` (no `-v`) → `up` → message read back from a new broker process. Journey banked: **five** green-lights-over-broken-code in one issue — (1) `command:` as a *string* is tokenized by **Compose** before `sh` sees it, so backslash continuations died and flags ran as commands (`--create: not found`); (2) the "fix" (`>` folded scalar) made it *quieter* — Compose reduced the script to `["set","-e"]`, so `sh` ran bare `set`, dumped env, **exited 0**, created nothing; (3) list-form `command:` finally passed the script as **one argument** for `sh` to tokenize; (4) `docker compose up -d` exit 0 ≠ topic exists; (5) a mounted volume on the wrong path looks *identical* to a working one and never errors. Tool that ended it: `docker inspect <c> --format '{{json .Config.Cmd}}'` — shows what argv actually arrived vs. what you meant. Restated lesson, now fourth time this project: **check the thing you care about, never its proxy.** Deferred: yamllint line-length (102) on `KAFKA_LISTENER_SECURITY_PROTOCOL_MAP` — relax the rule (`.yamllint`, 80 is a Python default), don't fold the scalar (`>` joins with **spaces**, risking whitespace inside a Kafka config value). Also still open: redundant `idx := i` at `internal/ingest/handler.go:68` (per-iteration loop vars since Go 1.22; module on 1.25) — delete on next touch. `ServeEvents` refactor **declined** (SDEV): the candidate seam is the *gates* at the top, but #006 changes the *publish loop* at the bottom, so the cleanup wouldn't ease the next change; the typed-error/testability version carries to **#013** with the existing side-effect debt. Next: **#006** — real `EventPublisher`; take the durability contract to `SA:` first.
- **2026-07-15** — #004 **closed** (graded **A**, SDEV; SA + PM concur on alignment). Handler half landed in `internal/ingest/handler.go`: `writeError(w, status, code, message, index *int)` renders the `{error,message,index}` envelope (`index` is `*int`+`omitempty` so a nil offender omits the field *and* index 0 still serializes — the zero-value trap sidestepped); #003's two batch-level 400s migrated onto it as `malformed_json` / `invalid_batch_size`; **two-pass structure (D2)** added — a full `ClickEvent.Validate()` pass (first-offender short-circuit → `400 validation_failed` `event[i]: …`, `&i`) runs *before* the publish loop, so an invalid event publishes **nothing**. 503 stays plain-text `http.Error` (scope creep reverted; envelope-on-503 deferred to `SA:`). Tests: `valid_batch`/`failing_publisher` fixtures swapped from placeholder `{"event":"test"}` to real events (the swap was load-bearing — the new pass rejects zero-value events), and new `TestServeEvents_WholeBatchRejection` posts `[valid, invalid]` and asserts **both** `400` **and** `len(pub.saw)==0` — the suite's first side-effect assertion, plus first on-wire check of the envelope (`error`, `*index==1`). Journey banked: an `ElementID` (should be `element_id`) key sat green through several passes — case-insensitive JSON match fails on the underscore, so the value silently dropped; only unmasked because a status-only assertion never inspected the field. Same lesson, restated: **green over a wrong fixture is false confidence.** Remaining #003 side-effect debt (N-published, UTC `ReceivedAt` stamp, `exactly failAfter` on 503) carried to #013. Next: **#005** (local Kafka via Docker Compose) — unblocks the real producer (#006).
- **2026-07-14** — #004 **model half done** (still In Progress — handler half outstanding). `internal/model/event.go`: `EventType` enum grown to `click`/`page_view`/`scroll` + `Valid()` (D4); `ClickEvent.Validate() error` implements the [data-model §6](docs/data-model.md) rules — required fields via `strings.TrimSpace` (rejects whitespace-only), `Type.Valid()`, `OccurredAt.IsZero()` (D5: format already enforced at decode, so presence-only). `event_test.go`: 9-row table-driven `TestClickEvent_Validate` with `t.Run` subtests, incl. the `page_view`-with-no-`element_id` tagged-union case. **Graded A** (SDEV) after four review passes — mutation-tested: deleting any one rule (incl. `TrimSpace`) turns exactly the row named after it red. Journey worth recording: an inverted `if e.Type.Valid()` shipped green because no test called `Validate()`; then mutate-and-restore, then copy-paste row contamination — each produced a green suite over broken code. Lesson banked: **a test you haven't seen fail is a test you haven't verified.** Remaining for #004: `writeError` helper → migrate #003's 400s → **two-pass handler (D2)** → handler tests (incl. the batch-with-one-bad-event case asserting the publisher saw *zero*), and replacing #003's placeholder fixtures (`{"event":"test"}`) with real events.
- **2026-07-12** — #004 → **In Progress**. SA wrote [ingest-validation-design.md](docs/ingest-validation-design.md): validation split as `model.ClickEvent.Validate()` (per-event rules) + handler (batch shape, error envelope); **two-pass structure** (validate-all before publish-any) to preserve whole-batch rejection. Scope call recorded: JSON `{error,message,index}` envelope covers **all 400s** (incl. retrofitting #003's decode/empty 400s), 413/415 stay plain text. Noted: `occurred_at` format already enforced at decode (it's `time.Time`), so validation only checks non-zero; `EventType` enum must grow beyond `click`. Build order: enum → `Validate()` → `writeError` → two-pass handler → tests.
- **2026-07-12** — #003 closed: `POST /v1/events` live in `internal/ingest/handler.go` (`ServeEvents`), depending on the `EventPublisher` interface (`publisher.go`) with a `StubPublisher` until #006; route wired in `cmd/api/main.go` (`POST /v1/events`, Go 1.22 method pattern) on `:8080`. All acceptance criteria met — `202 {"accepted":N}`, `400` (empty/undecodable), `415`, `413` (1 MB cap via `MaxBytesReader`). `handler_test.go` is table-driven across all 7 status paths; `build`/`vet`/`test` clean. **Graded B–** (SDEV): asserts status codes only — side-effect assertions (`saw` slice: N published, UTC `ReceivedAt` stamp, `exactly failAfter` on 503, decode `{"accepted":N}`) still owed; carry into #013. Also: test bodies use placeholder JSON (`{"event":"test"}`), so once #004 validation lands those fixtures must become real events. Next: #004.
- **2026-06-27** — #002 closed (graded **A** by SDEV): `internal/model/event.go` defines `ClickEvent` (7 fields, JSON tags, `element_id`/`received_at` `omitempty`), `EventType` enum, `received_at` as `*time.Time` (absent → `nil`). `event_test.go` covers marshal/unmarshal round-trip + absent-`received_at` decode; both pass, gofmt/vet clean. Next: #003.
- **2026-06-27** — Formally reconciled data-model.md §2.1: PM **accepted** the SA's two added fields (`event_id`, `received_at`); §2.1 marked resolved. #002's criteria already reflected both, so no criteria change — this just closes the open proposal on paper.
- **2026-06-27** — #001 closed: `go.mod` initialised (`github.com/leedeen01/CustomerAnalytics`, go 1.25), `cmd/api` + `cmd/worker` + `internal` layout created, both `package main` stubs build clean (`go build ./...` OK). Next: #002.
- **2026-06-25** — Aligned the tracker with the SA design docs in `docs/`: added `Design ref` to every issue; updated #002 for the `event_id`/`received_at` fields; moved API paths to `/v1/`; specified the producer durability contract (`acks=all` before `202`, `503` on broker failure) in #006; introduced the `EventPublisher`/`EventStore`/`EventConsumer` interfaces across #003/#006/#007/#009; added the ADR-0005 ratification step to #008; added the Deferred backlog (#D01–#D07).

*Last updated: 2026-08-10* (#001–#008 done · Milestones 1–2 complete · Postgres ratified and running, `click_events` live with dedup proven · next: **#009** `EventStore` — connect the worker to the database)

# Database Decision — Ratification Record

**Status:** ✅ **Ratified** · **Date:** 2026-08-10 · **Ratified by:** junior dev (engine choice) + PM (scheduling) on the SA's proposal
**Formalises:** [ADR-0005](adr/0005-database-selection.md), Proposed 2026-06-25 → **Accepted** 2026-08-10 · **Issue:** `#008`

---

## 1. The decision

**PostgreSQL**, as proposed in [ADR-0005](adr/0005-database-selection.md). No override.

All database access stays behind a Go **`EventStore` interface** (`#009`), so the *code* cost of changing engines later stays contained to one file.

## 2. Why this document exists separately from the ADR

The ADR argues the case. This records that a human **deliberately agreed** to it, and when.

ADR-0005 was left `Proposed` for six weeks on purpose — it is the most expensive decision in the project to reverse, and the tracker required an explicit ratification step rather than letting it become true by default. That step is now done.

## 3. The reasoning, stated honestly

**Postgres is not the technically optimal engine for this workload.** Click-stream analytics — high-volume append-only writes, aggregate scans over time ranges — is textbook columnar/OLAP territory, and ClickHouse is purpose-built for exactly it. Pretending otherwise would make this document useless later.

We chose Postgres anyway, for reasons that are about **this project and this engineer**, not about benchmarks:

| Reason | Detail |
|---|---|
| **Transferable learning** | The stated goal is a junior Go developer learning to build systems. Postgres teaches SQL, indexes, transactions, and upsert semantics — all of which apply everywhere. ClickHouse would teach ClickHouse, while Kafka is still new. |
| **Sufficient for the requirements we actually have** | [NFR §3.1](non-functional-requirements.md) asks for 1,000 events/sec sustained. Postgres handles that comfortably, especially batched. Nothing in the NFRs needs columnar performance. |
| **`PRIMARY KEY (event_id)` is free dedup** | `INSERT ... ON CONFLICT DO NOTHING` makes our at-least-once design ([ADR-0003](adr/0003-queue-based-decoupling.md)) safe with no extra machinery. This is a direct, concrete fit — not a consolation prize. |
| **In-ecosystem upgrade path** | Batch inserts → time-based table partitioning → TimescaleDB, all without leaving Postgres. |

## 4. What we accept by choosing this

- ⚠️ **The data migration is real.** The `EventStore` interface keeps the *code* change small if we switch engines. It does nothing for moving the data itself. This is the one genuinely hard-to-reverse consequence, and we are accepting it knowingly.
- Big aggregate scans over hundreds of millions of rows will eventually be slow in a way a columnar store would not be.
- Write throughput has a ceiling a purpose-built ingest engine would beat.

## 5. When to revisit — the triggers

A decision without a revisit condition is a decision nobody can ever reopen. Reconsider when **any** of these becomes true:

1. **Analytical queries get slow enough to hurt** — the dominant time-range aggregations from [data-model.md §5](data-model.md) stop returning in acceptable time, and indexing/partitioning has already been tried.
2. **Sustained write volume approaches the NFR ceiling** and batching no longer absorbs it — see the worker throughput note in [NFR §3.5](non-functional-requirements.md).
3. **Row count reaches the hundreds of millions**, where the columnar advantage stops being theoretical.
4. **The "10× scale" review** in [system-design.md §8](system-design.md) is triggered for any other reason — re-examine storage as part of it.

**ClickHouse remains the named migration target**, and the reason for rejecting it (learning curve, operational unfamiliarity) is one that *expires* as the team gains experience. That is different from a technical disqualification, and the distinction should survive into whoever reads this next.

## 6. Consequences for the work

- `docker-compose.yml` gains a Postgres service alongside the broker — **the same file**, not a second one (`#008`).
- `click_events` schema per [data-model.md §5](data-model.md): `event_id` PRIMARY KEY, indexes on `occurred_at` and `session_id`.
- `#009` implements `EventStore` with `ON CONFLICT DO NOTHING`.
- ⚠️ **Timestamp precision:** `timestamptz` stores **microseconds**, while `received_at` arrives with nanosecond precision in the JSON payload. Truncation on insert is silent — see [data-model.md §4.1](data-model.md). No exact-equality assertions across layers in `#013`.

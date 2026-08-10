# ADR-0005: Database engine selection

**Status:** ✅ **Accepted** — ratified 2026-08-10 in `#008`, recorded in [db-decision.md](../db-decision.md)
**Date:** 2026-06-25 (proposed) · 2026-08-10 (accepted)
**Deciders:** SA proposes; junior dev + PM ratify

## Context
The Worker needs somewhere durable to write events ([data-model.md](../data-model.md)). The access pattern has two sides that pull in different directions:
- **Writes:** high-volume, append-heavy, one row per event.
- **Reads (future):** analytical — aggregations over time ranges, "events per page per day," session reconstruction. This is **OLAP**-shaped work.

This is the classic **OLTP vs OLAP** tension, and the most consequential storage decision in the project — which is why it gets its own ADR and is left *Proposed* until we deliberately ratify it.

## Decision (proposed)
**Start with PostgreSQL.** Revisit if/when analytical query performance becomes the bottleneck. Keep all DB access behind a Go **`EventStore` interface** so switching engines later is contained.

## Consequences
### Positive
- **Lowest learning curve / highest payoff.** Postgres is a transferable skill the junior will use everywhere; rich tooling and docs.
- **More than fast enough to start.** At ~1,000 writes/sec (batched by the worker) Postgres is comfortable.
- **Has an upgrade path** without leaving the ecosystem: batch inserts, table partitioning by time, or the TimescaleDB extension for time-series.
- **`PRIMARY KEY (event_id)` gives free dedup** via `INSERT ... ON CONFLICT DO NOTHING` — directly supporting our at-least-once design.

### Negative / Trade-offs
- **Not purpose-built for analytics.** Big aggregate scans over hundreds of millions of rows are where a columnar OLAP engine would crush Postgres.
- **Write throughput has a ceiling** that a columnar store designed for ingest would beat at large scale.

### Hard-to-reverse aspects
- ⚠️ **Switching storage engines later is the single most expensive future migration** (move the data, rewrite the storage layer, re-point the worker). *Mitigation:* the `EventStore` interface keeps the *code* change small, but the *data migration* is still real. We accept this because starting on ClickHouse would slow the junior down for performance we don't yet need.

## Alternatives considered
- **ClickHouse** (columnar OLAP) — *purpose-built* for exactly this click-stream-analytics workload; spectacular at large aggregate queries and high-volume ingest. Rejected **for now** purely on learning curve and operational unfamiliarity — it's the prime candidate to migrate *to* if/when Postgres analytics get slow. Revisit at the "10× scale" point in [system-design.md §8](../system-design.md#8-what-changes-at-10-scale).
- **SQLite** — delightfully simple, zero-ops, but single-writer and not built for a concurrent server workload. Rejected as too small for a real pipeline (fine only for throwaway experiments).
- **A NoSQL store (e.g. MongoDB/Cassandra)** — Cassandra suits high-volume writes, but we'd lose SQL's easy ad-hoc analytics and add operational complexity comparable to Kafka's. Not justified at our scale.

## Ratified (#008) — 2026-08-10
Postgres **confirmed, no override.** The full record, including the honest acknowledgement that ClickHouse is the technically better fit for this workload and that we chose otherwise for learning-curve reasons, is in [db-decision.md](../db-decision.md).

**Revisit triggers** are listed there — analytical queries getting slow, sustained writes approaching the NFR ceiling, row counts in the hundreds of millions, or the [§8 "10× scale"](../system-design.md#8-what-changes-at-10-scale) review. ClickHouse stays the named migration target: the reason it was rejected **expires with experience**, unlike a technical disqualification.

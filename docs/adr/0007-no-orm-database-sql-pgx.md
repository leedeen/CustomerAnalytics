# ADR-0007: Database access with `database/sql` + `pgx` — no ORM

**Status:** ✅ **Accepted** — 2026-08-10
**Date:** 2026-08-10
**Deciders:** SA proposes; junior dev ratifies
**Related:** [ADR-0005](0005-database-selection.md) (Postgres), [db-decision.md](../db-decision.md), [ADR-0003](0003-queue-based-decoupling.md) (at-least-once)

## Context

With Postgres ratified ([ADR-0005](0005-database-selection.md)), `#009` needs a way to talk to it. Go offers a spectrum: the `database/sql` standard interface, thin helpers over it, code generators, and full ORMs.

The scope this has to serve is narrow and known:

- **One table** (`click_events`), no relationships, no joins.
- **One write path** — a single statement:
  ```sql
  INSERT INTO click_events (...) VALUES (...) ON CONFLICT (event_id) DO NOTHING
  ```
- Reads are analytical and **not yet in scope**; when they arrive they are more likely to come from BI tooling than from application code.

## Decision

**Use `database/sql` with the `jackc/pgx/v5` driver via its `stdlib` adapter. No ORM.**

All access stays behind the `EventStore` interface (`#009`), consistent with the interface-at-every-boundary pattern from [ADR-0004](0004-kafka-as-broker.md).

## Consequences

### Positive
- **The critical statement stays visible.** `ON CONFLICT DO NOTHING` is the mechanism that makes [ADR-0003](0003-queue-based-decoupling.md)'s at-least-once delivery safe. Writing it directly means its semantics are exactly what we intend, not what an ORM's dialect translates them into.
- **Transferable learning.** `database/sql` and SQL apply to every Go project and every database; an ORM's DSL applies to that ORM. This is the same reasoning that chose Postgres in [db-decision.md](../db-decision.md) — *"teaches SQL, indexes, transactions, and upsert semantics."*
- **No hidden queries.** Reflection-based ORMs generate SQL you didn't write, turning a compile-time concern into a runtime surprise — a poor fit for a write-heavy hot path.
- **Modern, maintained driver.** `pgx` is the actively developed Postgres driver for Go; `lib/pq` is in maintenance mode.
- **Small dependency surface**, consistent with [ADR-0006](0006-kafka-client-library.md)'s reasoning on `kafka-go`.

### Negative / Trade-offs
- **Manual row scanning.** Every column is mapped by hand. With one struct this is trivial; at ten tables it becomes real toil.
- **No free migrations.** ORMs often bundle schema migration tooling. We have an init script (`#008`), which is fine for local development and **not** a production migration story.
- **SQL typos are runtime errors**, not compile errors. Mitigated by `#013`'s integration tests.

### Hard-to-reverse aspects
None meaningful. `EventStore` isolates all database access to one file, so adopting a helper or generator later touches that file only. This is deliberately a **low-stakes, reversible** decision — the same property [ADR-0006](0006-kafka-client-library.md) relied on.

## Alternatives considered

- **`sqlc`** — you write SQL, it generates type-safe Go. Genuinely good, and the strongest alternative: it keeps SQL visible while removing the hand-scanning toil. Rejected **for now** only because a code-generation step is disproportionate for a single query. **Revisit at roughly ten queries.**
- **`sqlx`** — thin extension over `database/sql` adding struct scanning. Reasonable and cheap, but the ergonomic win is negligible with one struct.
- **`pgx` native API (not via `database/sql`)** — faster and with richer Postgres type support. A legitimate choice for a Postgres-only project; rejected here because `database/sql` is the more transferable interface for a developer still learning Go. Worth revisiting if performance measurement ever justifies it.
- **GORM** — the most popular Go ORM. Rejected: reflection-heavy, generates queries we didn't write, expresses upserts through its own dialect, and adds a substantial abstraction for a schema with one table and no relationships.
- **`ent`** — code-generated, schema-as-code, type-safe; strong at complex graphs of related entities. Rejected as over-engineered for a single table.

## When to revisit

Reconsider when **any** of these becomes true:

1. The schema grows to **several related tables** with foreign keys and joins — the point where hand-written queries become genuine toil rather than clarity.
2. Query count reaches roughly **ten**, where `sqlc`'s generation step starts paying for itself.
3. A **production migration strategy** is needed (the `#008` init script is a local-development device, not a migration tool).

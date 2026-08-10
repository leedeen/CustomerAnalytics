# Architecture Decision Records (ADRs)

An **ADR** captures *one* significant architectural decision: the context, the decision, and — most importantly — the **trade-offs and alternatives we rejected**. The goal is that six months from now, when someone asks "why on earth did we use Kafka?", the answer is written down instead of lost.

## Why we bother
- Decisions outlive the people who made them. Code shows *what*; ADRs show *why*.
- They make trade-offs explicit, so we can revisit a decision when the trade-offs change.
- For a junior dev, the reasoning *is* the lesson — the rejected alternatives teach as much as the chosen one.

## Status values
- **Proposed** — under discussion, not yet committed.
- **Accepted** — decided; build against it.
- **Superseded by ADR-XXXX** — replaced by a newer decision. We never delete ADRs; we supersede them, keeping the history.

## How to add one
Copy the template below, give it the next number, fill it in, and add a row to the index. Keep it short — one decision, one page.

## Index

| ADR | Title | Status |
|-----|-------|--------|
| [0001](0001-language-go.md) | Use Go for the backend services | Accepted |
| [0002](0002-rest-over-websockets.md) | HTTP/REST (not WebSockets) for ingest | Accepted |
| [0003](0003-queue-based-decoupling.md) | Decouple ingest from storage with a message queue | Accepted |
| [0004](0004-kafka-as-broker.md) | Use Kafka as the message broker | Accepted |
| [0005](0005-database-selection.md) | Database engine selection | Accepted — ratified 2026-08-10 ([db-decision.md](../db-decision.md)) |
| [0006](0006-kafka-client-library.md) | Use `segmentio/kafka-go` as the Kafka client library | Accepted |
| [0007](0007-no-orm-database-sql-pgx.md) | Database access with `database/sql` + `pgx` — no ORM | Accepted |

## Template

```markdown
# ADR-XXXX: <short title>

**Status:** Proposed | Accepted | Superseded by ADR-YYYY
**Date:** YYYY-MM-DD
**Deciders:** <roles/people>

## Context
What forces are at play? What problem are we solving? What constraints apply?

## Decision
What we're going to do, stated plainly.

## Consequences
### Positive
### Negative / Trade-offs
### Hard-to-reverse aspects

## Alternatives considered
For each: what it is, and why we rejected (or deferred) it.
```

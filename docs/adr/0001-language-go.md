# ADR-0001: Use Go for the backend services

**Status:** Accepted
**Date:** 2026-06-25
**Deciders:** SA, with the team's learning goals in mind

## Context
We need a language for two backend services: the Ingest API (HTTP, I/O-bound) and the Worker (queue consumer, I/O-bound, long-running). Constraints:
- The team is one junior dev who wants to learn Go.
- Both services are concurrency-heavy and I/O-bound (waiting on network, queue, DB), not CPU-bound.
- We want simple deployment and a strong standard library so we lean on few third-party dependencies early.

## Decision
Build both services in **Go**.

## Consequences
### Positive
- **Concurrency model fits the problem.** Goroutines + channels make "handle many connections" and "consume a stream" natural — exactly our two services.
- **Batteries included.** `net/http` is production-grade in the stdlib; `encoding/json`, `log/slog`, and `context` cover most of what we need without frameworks.
- **Single static binary.** Deployment is "copy one file and run it" — ideal for Docker images and a junior operator.
- **Mature Kafka and Postgres clients** exist in the ecosystem.

### Negative / Trade-offs
- Go's error handling (`if err != nil`) is verbose; the junior must build the habit of handling every error.
- The data/analytics tooling ecosystem is richer in Python/JVM — if this project grew a heavy analytics layer, that part might not be Go.
- Generics are recent; some patterns familiar from other languages feel different here.

### Hard-to-reverse aspects
- Moderately reversible per service, since they're decoupled by the queue — we could rewrite the Worker in another language later without touching the API. The queue boundary protects us.

## Alternatives considered
- **Node.js/TypeScript** — great for I/O too, but heavier runtime, weaker for the CPU-touching bits, and not the team's learning goal.
- **Python** — excellent for analytics, but the GIL and runtime overhead make it a weaker fit for a high-throughput ingest path; would likely need more moving parts to scale.
- **Java/Kotlin** — strongest Kafka story, but heavier to operate and a steeper first-language choice for a junior; more ceremony per service.

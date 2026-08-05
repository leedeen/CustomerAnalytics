# ADR-0006: Use `segmentio/kafka-go` as the Kafka client library

**Status:** Accepted
**Date:** 2026-08-02
**Deciders:** SA proposes; junior dev concurs

## Context
[ADR-0004](0004-kafka-as-broker.md) picked Kafka as the broker and put an `EventPublisher` interface between the handler and it, but didn't pick a Go client library — that's issue `#006`. The real `EventPublisher` implementation needs to satisfy the producer's durability contract: publish **synchronously**, with **`acks=all`**, and surface a broker failure as `503` rather than `500`.

Because `EventPublisher` already exists as an interface, this decision is lower-stakes than ADR-0004 — a bad pick here costs a rewrite of one file, not a system redesign.

## Decision
Use **`segmentio/kafka-go`** for both the producer (`#006`) and, later, the consumer (`#007`).

## Consequences
### Positive
- **No cgo.** Unlike `confluent-kafka-go` (which wraps the C library `librdkafka`), this is pure Go — no C compiler or `librdkafka` headers needed in the Docker build, simpler cross-compilation.
- **API maps directly onto the durability contract.** A `kafka.Writer` with `RequiredAcks: kafka.RequireAll` and `Async: false` (the default) makes `WriteMessages` *be* the synchronous acks=all publish; the error it returns *is* the 503 signal. Little ceremony between "what the contract requires" and "what the code says."
- **Idiomatic, minimal API** (`Writer`/`Reader` feel like `io.Writer`/`io.Reader`) — lowest ceremony to learn correctly, which matters more here than exposing every protocol knob.
- **Reversible if wrong.** Contained to `internal/ingest/publisher.go` (and its `#007` consumer counterpart) if we ever need to switch.

### Negative / Trade-offs
- **Less protocol exposure than `sarama` or `franz-go`.** Those clients surface more of Kafka's actual wire protocol, which has its own learning value we're trading away here.
- **Historically lighter maintenance** than `sarama` at points in its history (ownership changes). Not a concern for our usage — we're using a small, stable slice of the API (produce/consume, no transactions).
- **Less feature-complete at the edges** (e.g. exactly-once transactions) than `confluent-kafka-go` or `franz-go` — irrelevant here since ADR-0003 already committed us to at-least-once.

### Hard-to-reverse aspects
None significant — this is the point of the `EventPublisher`/`EventConsumer` interfaces from ADR-0004. Swapping clients later touches one package, not the system.

## Alternatives considered
- **`confluent-kafka-go`** — most mature/fastest, backed by `librdkafka`, but its cgo dependency adds real Docker build friction for a learning project. Rejected on ops simplicity.
- **`IBM/sarama`** — pure Go, extremely battle-tested, but a more verbose/sprawling config API than the contract needs. Good runner-up if `kafka-go`'s maintenance history ever becomes a real problem.
- **`twmb/franz-go`** — modern, pure-Go, fast, closer to full protocol coverage than `kafka-go`. Attractive, but more API surface to learn than needed for this contract. Worth revisiting if we outgrow `kafka-go`'s feature set.

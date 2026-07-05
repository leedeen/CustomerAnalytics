# Ingest Endpoint Design — `POST /v1/events` (#003)

**Status:** Stable · **Owner:** Solution Architect · **Last updated:** 2026-06-27
**Design ref for:** tracker issue `#003`. Implements [api-contract.md §3](api-contract.md). Builds on [data-model.md](data-model.md) (the `ClickEvent` from #002) and [ADR-0002](adr/0002-rest-over-websockets.md) (REST), [ADR-0004](adr/0004-kafka-as-broker.md) (Kafka is the eventual sink).

---

## 1. Purpose

Describe *how* the HTTP ingest handler is structured so you can build and test the entire HTTP layer **before Kafka exists**. The headline idea is one new pattern: the handler depends on an **interface** (`EventPublisher`), not on Kafka. A throwaway stub satisfies that interface for now; the real Kafka producer (#006) drops in later with **zero changes to the handler**.

This doc is about *boundaries and flow*. The exact status codes and bodies are owned by [api-contract.md §3](api-contract.md) — when in doubt, that doc wins.

---

## 2. Architecture Diagram

Where #003 sits, and the seam it introduces:

```
                 ┌──────────────────────────────────────────────┐
                 │                cmd/api (main)                 │
                 │  starts HTTP server, wires dependencies       │
                 └───────────────────┬──────────────────────────┘
                                     │ injects an EventPublisher
                                     ▼
   HTTP request   ┌──────────────────────────────────┐
  ───────────────▶│        Ingest Handler             │
  POST /v1/events │  (internal/ingest)                │
                  │                                    │
                  │  1. check Content-Type   → 415     │
                  │  2. cap body size        → 413     │
                  │  3. decode JSON array    → 400     │
                  │  4. batch empty/too big  → 400     │
                  │  5. (validation = #004)            │
                  │  6. publish each event ──┐         │
                  │  7. 202 {"accepted": N}  │         │
                  └──────────────────────────┼─────────┘
                                             │ calls
                                             ▼
                            ┌────────────────────────────────┐
                            │   EventPublisher (interface)    │  ◀── the seam
                            │   Publish(ctx, ClickEvent) error│
                            └────────────────────────────────┘
                                  ▲                     ▲
                   implements     │                     │   implements
                  ┌───────────────┴──────┐   ┌──────────┴──────────────┐
                  │  StubPublisher        │   │  KafkaPublisher          │
                  │  (now — logs/no-op)   │   │  (#006 — real Kafka)     │
                  └───────────────────────┘   └──────────────────────────┘
```

The handler only ever knows about the **interface** in the middle. Which concrete box sits underneath is decided once, in `cmd/api/main.go`. Today it's `StubPublisher`; in #006 you swap the wiring to `KafkaPublisher` and the handler is none the wiser.

### Request flow (happy + sad paths)

```mermaid
flowchart TD
    A[POST /v1/events] --> B{Content-Type<br/>application/json?}
    B -- no --> E415[415 Unsupported Media Type]
    B -- yes --> C{Body <= 1 MB?}
    C -- no --> E413[413 Payload Too Large]
    C -- yes --> D{Valid JSON array<br/>+ non-empty + <= 500?}
    D -- no --> E400[400 Bad Request]
    D -- yes --> V[validate events — #004]
    V --> P{Publish all via<br/>EventPublisher}
    P -- publish failed --> E503[503 Service Unavailable]
    P -- ok --> OK[202 Accepted<br/>&#123;accepted: N&#125;]
```

---

## 3. Key Decisions + Trade-offs

### D1 — The handler depends on an interface, not on Kafka
**Decision:** define `EventPublisher` (one method: `Publish(ctx, ClickEvent) error`) and have the handler hold *that*, not a Kafka client.

**Why:** this is the classic Go *dependency-inversion* move. The handler's job is "accept HTTP, turn bytes into events, hand them off." *Where* they go is not its concern. By depending on a small interface:
- You can build and **test the handler today** with a fake publisher — no broker, no Docker, no network.
- #006 implements the same interface for real and swaps it in at the wiring point. The handler code doesn't change.

**Link to what you've seen:** you already met an interface without realising it — `json.Marshal` works on *any* type via struct tags, and `*testing.T` is an interface-shaped dependency your tests receive. `EventPublisher` is you *defining* one of your own.

**Trade-off:** one extra layer of indirection. For a junior reading the code, "where does the event actually go?" now takes one hop to answer. That cost is worth paying because the alternative — the handler `import`ing a Kafka library directly — makes the handler impossible to unit-test without a broker and welds two concerns together. **Keep the interface tiny** (one method); a fat interface would be over-engineering at this scale.

> ⚠️ **Hard-to-reverse-ish:** the *shape* of `EventPublisher` (its method signature) is a small internal contract that #006 and the handler both depend on. Picking `Publish(ctx, ClickEvent) error` now — single event, context-aware, returns an error — is deliberate. Changing it later means touching both sides, so get the signature right before #006.

### D2 — Batch in, single events out
**Decision:** the endpoint accepts a JSON **array**, but the handler calls `Publish` **once per event**.

**Why:** the batch is a *transport optimisation for the browser* (fewer HTTP requests). But Kafka partitions by `session_id` ([data-model.md §4](data-model.md)), and that only works on individual messages. So the handler's job includes *un-batching*. See the design note in [data-model.md §4](data-model.md) — this is that decision made concrete.

**Trade-off:** publishing N events is N calls, each of which can fail. That raises the "what if event 3 of 10 fails to publish?" question — see Open Questions.

### D3 — A `StubPublisher` is a first-class deliverable, not a hack
**Decision:** ship a real `StubPublisher` type that satisfies `EventPublisher` (e.g. logs the event and returns `nil`).

**Why:** it's what lets #003 be *done and tested* independently of #005/#006. This is the payoff of D1 made tangible. It is not throwaway scratch code — it's the thing that proves the seam works, and it doubles as a test double.

**Trade-off:** a stub that always returns `nil` can't exercise the `503` path. That's fine for #003 (the `503`/`acks=all` durability promise is genuinely #006's job per [api-contract.md §3](api-contract.md)) — but write the handler so it *would* return `503` when `Publish` returns an error, even though the stub never does. Wire the behaviour now; the real failure arrives in #006.

### D4 — Where `received_at` gets stamped
**Decision:** the **server** sets `received_at` here, in the ingest path, before publishing — never trusts a client value ([data-model.md §2.1](data-model.md)).

**Why:** this is the only place that sees "the moment we took responsibility." Stamp it once, on each event, after decode and before handoff. This is where your `*time.Time` field (#002) goes from `nil` to set — the design choice you defended now earns its keep.

**Trade-off / flag:** strictly, #003's acceptance criteria don't *list* stamping, and you *could* defer it to #006. But it belongs logically at ingest. Recommendation: stamp it in #003 so the event is complete before it crosses the seam. Raise with PM if you'd rather scope it to #006.

### D5 — Component boundary: handler lives in `internal/`, wiring lives in `cmd/api`
**Decision:** the handler + `EventPublisher` interface + stub live under `internal/` (e.g. `internal/ingest`). `cmd/api/main.go` only *constructs* and *wires* them.

**Why:** keeps `main` thin (start server, inject dependencies) and the testable logic in an importable package — the same `cmd/` vs `internal/` split you set up in #001. A handler buried in `package main` can't be imported by a test in another package and tempts you toward globals.

**Trade-off:** more packages/files than dumping it all in `main.go`. At this size that's a feature (separation, testability), not bureaucracy.

---

## 4. What this looks like at 10× scale

Nothing here changes structurally. The interface seam is exactly what *enables* scale moves later: swap `StubPublisher`→`KafkaPublisher` (#006), add buffering/async publish, or batch-publish to Kafka — all behind `EventPublisher`, all invisible to the handler. That's the whole point of paying for D1 now.

---

## 5. Open Questions

1. **Partial publish failure (D2).** If event 3 of 10 fails to `Publish`, do we 503 the whole batch (client retries all — simplest, and dedup via `event_id` makes re-sending safe) or accept the published ones and report the rest? **v1 leans whole-batch-fails → 503**, consistent with the whole-batch-validation choice in [api-contract.md Open Q2](api-contract.md). Confirm before #006.
2. **Does the stub belong in `internal/ingest` or its own `internal/publisher` package?** Co-locating with the interface is simplest now; splitting helps if publishers multiply. Defer — start co-located.
3. **`received_at` stamping scope (D4)** — #003 or #006? SA recommends #003. PM to confirm.

---

## 6. Acceptance-criteria cross-check (so the doc and tracker agree)

| api-contract.md §3 / #003 criterion | Where in this doc |
|---|---|
| `202 {"accepted": N}` on success | Flow step 7, mermaid `OK` |
| `400` on bad/empty/oversized-count batch | Flow steps 3–4 |
| `413` over 1 MB | Flow step 2 |
| `415` wrong Content-Type | Flow step 1 |
| Handler depends on `EventPublisher`, stub until #006 | D1, D3 |
| `503` when publish fails | D3, mermaid `E503` |
| Manually testable with curl | [api-contract.md §5](api-contract.md) |

If anything here ever contradicts api-contract.md, **api-contract.md is the source of truth** — raise the mismatch with SA.

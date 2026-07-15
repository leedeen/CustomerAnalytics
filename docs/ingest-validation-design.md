# Ingest Validation Design — `POST /v1/events` (#004)

**Status:** Stable · **Owner:** Solution Architect · **Last updated:** 2026-07-12
**Design ref for:** tracker issue `#004`. Implements the rules in [data-model.md §6](data-model.md) and the error shape in [api-contract.md §3](api-contract.md). Builds directly on [ingest-endpoint-design.md](ingest-endpoint-design.md) (the #003 handler) and the `ClickEvent` from [data-model.md §2](data-model.md).

---

## 1. Purpose

#003 checks whether a request is *well-formed transport* — right `Content-Type`, decodable JSON, within size/count limits. It does **not** check whether the events inside make sense. #004 adds that: reject a batch whose events are missing required fields, carry an unknown `type`, or lack a usable `occurred_at` — **before** anything is published.

This doc answers one question the code shouldn't answer by accident: **where does validation live?** Get that boundary right and the rules stay testable, reusable, and out of the HTTP plumbing.

> When this doc and [api-contract.md](api-contract.md) disagree on status codes or the error body, **api-contract.md wins.**

---

## 2. Architecture Diagram

Where the validation step slots into the existing #003 flow. The **critical** structural point: validation is a *complete pass that finishes before the publish loop begins*.

```
  POST /v1/events
        │
        ▼
  ┌─────────────────────────── Ingest Handler (internal/ingest) ───────────────────────────┐
  │  1. Content-Type  → 415        │  (#003, unchanged)                                       │
  │  2. body ≤ 1 MB   → 413        │                                                          │
  │  3. decode array  → 400        │  ← occurred_at FORMAT is enforced HERE (see D5)          │
  │  4. non-empty & ≤ 500 → 400    │                                                          │
  │  ───────────────────────────── NEW in #004 ─────────────────────────────                 │
  │  5. VALIDATE EVERY EVENT ──────► first failure → 400 {error,message,index}                │
  │        (full pass, no publish yet)                                                        │
  │  ───────────────────────────── only if the WHOLE batch passes ──────────                 │
  │  6. stamp received_at + publish each  → 503 on publish failure                            │
  │  7. 202 {"accepted": N}                                                                   │
  └──────────────────────────────────────────────────────────────────────────────────────────┘

           per-event rules live on the model              batch shape + HTTP envelope live in the handler
           ┌───────────────────────────────┐              ┌──────────────────────────────────────────┐
           │ model.ClickEvent.Validate()    │  ◀── D1 ──▶ │ non-empty, ≤500, map error→{…,index}, 400  │
           │ required fields · type · time  │              └──────────────────────────────────────────┘
           └───────────────────────────────┘
```

The seam in D1 (below) is the whole design: the **model** owns "is a single event well-formed?"; the **handler** owns "is the batch the right shape, and how do I report a failure over HTTP?".

---

## 3. Key Decisions + Trade-offs

### D1 — Per-event rules live on the model; batch + HTTP concerns live in the handler
**Decision:** add a method `func (e ClickEvent) Validate() error` to `internal/model`. It checks the *field-level* invariants: required fields present/non-empty, `type` in the allowed set, `occurred_at` non-zero. The **handler** keeps the *batch-level* rules (non-empty, ≤ 500) and owns turning a failure into the `{error, message, index}` HTTP envelope.

**Why:** "what makes a `ClickEvent` well-formed" is a fact about the *data type*, not about HTTP. Putting it on the model means:
- It's unit-testable with zero HTTP scaffolding — feed it a struct, check the error.
- The worker (#009) can reuse the *same* check as defense-in-depth before a DB insert, without importing anything from `internal/ingest`.
- `model` imports nothing from `net/http` — it stays a pure data package.

**Reconciles with [data-model.md §6](data-model.md)** ("validation belongs in the Ingest API's validation step"): the *step* — the act of rejecting with `400` and naming the bad event — is still the handler's job. The handler *calls* `e.Validate()`; the rules just live next to the data they describe. No contradiction.

**Link to what you've seen:** this is the same instinct as a `String()` method — behaviour that belongs to a type lives on the type. `Validate()` is "a `ClickEvent` knows whether it's valid."

**Trade-off:** two places touch validation (model = rules, handler = orchestration) instead of one big inline block. That's the point — but it means a reader follows one hop. Worth it for testability and worker reuse. **Acceptable alternative:** if you'd rather keep everything in `ServeEvents` for now, that's a defensible *C+→B* choice at this scale; you'd trade worker-reuse and pure-model for fewer files. SA recommends the model method.

### D2 — Validate the *entire* batch before publishing *any* event  ⚠️ the one that bites
**Decision:** #004 restructures the handler into **two sequential passes**: (1) validate every event to completion; only if the whole batch is clean do you enter (2) the stamp-and-publish loop.

**Why:** the v1 contract is **whole-batch rejection** ([api-contract.md §3](api-contract.md), [Open Q2](api-contract.md)). Today the #003 handler stamps `received_at` and publishes **in the same loop** (`handler.go:71–82`). If you simply added a validation check *inside* that loop, you could publish events 0 and 1, then discover event 2 is invalid — and **you cannot un-publish**. That silently violates the all-or-nothing promise and leaks partial batches into Kafka.

So validation must be a *separate, earlier* pass. This is the single most important structural change in #004, and the easiest to get subtly wrong.

**Trade-off:** you iterate the batch twice (validate, then publish). For ≤ 500 small structs that cost is negligible, and correctness wins.

### D3 — One error-envelope helper; decide the #003 consistency question
**Decision:** introduce a small helper — `writeError(w, status, code, message, index)` — that renders the `{error, message, index}` JSON envelope, and use it for validation failures. It **short-circuits at the first invalid event** and reports that event's `index` (single `index` field in the contract = first offender).

**Why:** one helper keeps every error response byte-identical in shape, so a collector can parse failures programmatically.

> ✅ **Resolved 2026-07-12 (scope call):** the JSON envelope covers **all `400` responses** — the new per-event validation failures *and* #003's decode/empty/too-many 400s. `413` and `415` **stay plain-text `http.Error`** for now (they carry no meaningful `index`; revisit if a client needs to parse them). So #004 includes migrating #003's `400` paths (`handler.go:55`, `:58`) off `http.Error` and onto `writeError`. See Open Q1.

### D4 — The `type` enum is currently anaemic — #004 must grow it
**Decision:** `#004` extends `model` with the full allowed `EventType` set and a membership check (e.g. `func (t EventType) Valid() bool`).

**Why:** `event.go` today defines **only** `EventClick = "click"`. [data-model.md §2](data-model.md) specifies `click`, `page_view`, `scroll`, …. Validation *is* the enum check, so the enum has to actually exist first. Model both the constants and a set/`Valid()` so the check is `O(1)` and the allowed list has exactly one home.

**Trade-off / flag:** where the canonical list of types lives, and how a new type is added without a code change, is a real governance question — deferred, see [data-model.md Open Q3](data-model.md) and Open Q4 below. For v1 a hardcoded set on the model is right; don't build enum-config machinery you don't need yet.

### D5 — `occurred_at` format is *already* validated — don't re-check it
**Decision:** #004 checks only that `occurred_at` is **present (non-zero)**. It does **not** re-parse RFC 3339.

**Why:** `OccurredAt` is a `time.Time` ([event.go:19](../internal/model/event.go)). `encoding/json` unmarshals `time.Time` from RFC 3339 and **errors on a malformed string** — so a bad timestamp already fails at **decode (step 3 → 400)**, before validation runs. The type system did the format check for you. What decode *can't* catch is a **missing** `occurred_at`: an absent field leaves the zero value (`0001-01-01T00:00:00Z`), which is syntactically fine. So the only rule left for validation is "not the zero time."

**Trade-off:** a malformed timestamp yields the generic decode-400, not a nice per-field `{…, index}` envelope naming `occurred_at`. Acceptable for v1 — the client still gets a 400. Flag it if collectors need field-level detail on timestamp errors (then you'd decode into a string and parse manually — more work, deferred).

---

## 4. What this looks like at 10× scale

Validation is per-request, CPU-cheap, and stateless — it does not change structurally at scale. The only likely evolution is **D4**: if event types proliferate or need to change without a deploy, the allowed set moves from a hardcoded const to config/a registry (data-model Open Q3). Nothing else here is a scale bottleneck.

---

## 5. Open Questions

1. **Error-format consistency (D3):** ✅ **Resolved 2026-07-12** — envelope for **all `400`s** (validation + #003's decode/empty/too-many); `413`/`415` stay plain text. #004 migrates the #003 `400` paths onto `writeError`.
2. **`page_url` depth:** validate only *non-empty* (v1), or actually parse it as a URL? SA recommends non-empty only — real URL parsing is permissive and PII/query-string handling is already deferred ([data-model.md Open Q1](data-model.md), tracker #D02).
3. **Worker-side re-validation (#009):** should the worker call `ClickEvent.Validate()` again before insert (defense-in-depth), or trust the ingest gate? Defer to #009; D1 is what makes it *possible* either way.
4. **`type` enum governance (D4):** where does the canonical allowed-types list live, and how is a new type added without breaking old clients? Mirrors [data-model.md Open Q3](data-model.md) / tracker #D05.
5. **`occurred_at` sanity bounds:** should we reject timestamps absurdly far in the future/past (clock skew, spoofing)? Out of scope for #004 (presence only); note for a later hardening pass.

---

## 6. Acceptance-criteria cross-check (doc ↔ tracker #004)

| #004 criterion ([TRACKER.md](../TRACKER.md)) | Where in this design |
|---|---|
| Required fields present per [data-model.md §6](data-model.md) | D1 (`ClickEvent.Validate`) |
| `type` in allowed set | D1 + D4 (grow enum + `Valid()`) |
| `occurred_at` parses as RFC 3339 | D5 — enforced at decode; validation checks non-zero |
| Empty batch → 400; > 500 → 400 | D1 (handler keeps batch-shape rules) |
| Error envelope `{error, message, index}` naming the offender | D3 (`writeError` helper, first-offender index) |
| Whole-batch rejection | **D2** (validate-all before publish-any) |
| Valid batch still returns 202 | Diagram steps 6–7 (unchanged from #003) |

If anything here contradicts [api-contract.md](api-contract.md), that doc is the source of truth — raise the mismatch with SA.

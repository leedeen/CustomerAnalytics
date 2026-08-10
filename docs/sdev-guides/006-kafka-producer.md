# SDEV Guide — #006: Write the Kafka producer (EventPublisher)

**Role:** SDEV mentorship notes, not an architecture doc — see the boundary note below.
**Issue:** [`#006`](../../TRACKER.md) · **Design ref:** [ADR-0003](../adr/0003-queue-based-decoupling.md), [ADR-0004](../adr/0004-kafka-as-broker.md), [ADR-0006](../adr/0006-kafka-client-library.md)

> ## ✅ CLOSED — `#006` was completed and graded **A** on 2026-08-06
>
> Kept as a learning record, **not as current truth**. Two things it says are now settled, and one it got wrong:
> - **Step 4 (config):** landed as `KAFKA_BROKERS` env var (default `localhost:9094`) + `ingest.TopicEvents` const. Broker address varies per environment ⇒ an input; topic name never varies ⇒ part of the program.
> - **Step 5 (503):** the existing path was already correct. The plain-text (non-envelope) `503` remains an open `SA:` question.
> - **Step 6 was under-specified:** it never told you to print message **keys**, so following it exactly leaves the `session_id` criterion unproven. Use **[kafka-testing-runbook.md](kafka-testing-runbook.md)** instead — it supersedes this section and is maintained.
>
> For what actually happened, including the nine-round `omitempty`/`omitzero` detour, see `#006`'s changelog in [`TRACKER.md`](../../TRACKER.md).

---

> This is a checklist and set of skeletons for implementing #006, not a design document — it belongs to the *how do I build this* question, not the *why did we choose this* question that `docs/adr/` and the rest of `docs/` answer (see [`docs/README.md`](../README.md) on document ownership). It'll go stale once #006 closes; that's fine, it's scaffolding, not the source of truth. No working implementation code appears below on purpose — you write every line, this just marks the path and asks the questions worth pausing on.

---

## Step 0 — Get the dependency

```
go get github.com/segmentio/kafka-go
```

Check `go.mod` and `go.sum` after — you should see the module added. Run `go build ./...` once just to confirm nothing's broken yet.

**Why this library:** [ADR-0006](../adr/0006-kafka-client-library.md) picked `segmentio/kafka-go` over `confluent-kafka-go` (needs cgo — a C compiler and `librdkafka` in the Docker build, unnecessary friction here) and over `sarama`/`franz-go` (more capable, but more API surface than this contract needs). It's pure Go and its `Writer` maps almost directly onto "publish synchronously with acks=all."

---

## Step 1 — Skeleton the type in `publisher.go`

Add this shape (signatures only — you fill the bodies):

```go
type KafkaPublisher struct {
    writer *kafka.Writer
}

func NewKafkaPublisher(brokers []string, topic string) *KafkaPublisher {
    // construct a *kafka.Writer here
}

func (p *KafkaPublisher) Publish(ctx context.Context, e model.ClickEvent) error {
    // build and write one kafka.Message here
}
```

Leave `StubPublisher` exactly as it is — don't touch it.

**Why a new type instead of editing `StubPublisher`:** both types satisfy the same `EventPublisher` interface (that's the point of the interface from #003/ADR-0004 — the handler doesn't know or care which one it's holding). `StubPublisher` is still wired into `handler_test.go`; if you repurpose it into the real Kafka implementation, your existing tests either break or start silently hitting a real broker. Two types, one interface, each doing one job.

---

## Step 2 — Fill in `NewKafkaPublisher`

Go read the [`kafka.Writer` docs](https://pkg.go.dev/github.com/segmentio/kafka-go#Writer) and find the three fields that matter for this contract:
- the one that takes your broker addresses
- the one that takes the topic name
- the one that sets acknowledgement level — look for the constant that means "wait for all in-sync replicas," not just the leader

**Question to answer yourself before moving on:** what's the *default* value of `Writer.Async`? Is that default compatible with "publish synchronously before the handler returns `202`," or do you need to set it explicitly? Check the doc comment, don't guess.

**Why acks=all + synchronous matters:** this is the actual durability promise the `202` response makes to the caller — "your event is safely committed to Kafka, not just handed to a buffer that might still lose it." `RequiredAcks: kafka.RequireAll` waits for every in-sync replica to confirm the write before the broker acks back, so a single broker crashing right after doesn't lose the message. Async writing would return `202` *before* that confirmation — faster, but it turns the `202` into a lie if the write later fails. ADR-0003 explicitly chose "durability for the `202` promise" as a design goal, so this isn't a knob to tune for performance later — it's the contract.

---

## Step 3 — Fill in `Publish`

Pseudocode:

```
1. Marshal `e` into JSON bytes (you already have this from #002 — same encoding used everywhere else)
2. Build a kafka.Message with:
     - Key: the field that makes session_id-ordering work (check the Message struct — which field does kafka-go partition on?)
     - Value: the JSON bytes
3. Call the writer's write method, passing ctx and the message
4. Return whatever error it gives you, unchanged
```

**Question to answer yourself:** `kafka.Message.Key` expects `[]byte`. `session_id` on your struct is a `string`. What's the one-line conversion?

**Why key by `session_id`:** Kafka only guarantees message ordering *within a partition*, not across the whole topic. ADR-0004 chose to partition `click-events` by `session_id` specifically so that all events from one user's session land in the same partition and are consumed in the order they happened — e.g. `page_view` before `click` before `scroll` for the same session. If you left the key empty (or used something else, like `event_id`), kafka-go would round-robin messages across partitions and same-session events could arrive at the worker out of order. This also sets up #007 and #009's dedup story — same key, same partition, predictable ordering for whatever reconstructs a session later.

---

## Step 4 — Wire it into `cmd/api/main.go`

Currently you construct `StubPublisher{}` somewhere and pass it to your handler setup. Replace that call with `NewKafkaPublisher(...)`.

Decide now, don't defer it: where do the broker address (`localhost:9094`, from #005's compose file) and topic name (`click-events`) come from? Options, cheapest to most robust:
- hardcoded string literals in `main.go`
- package-level `const`
- read from an environment variable with a sane default

Any of the three is acceptable for this issue — just be able to explain your choice when it's reviewed.

**Why this isn't a throwaway detail:** `#005`'s changelog records a real incident on this exact project — a Kafka listener configured with the wrong address (bind vs. advertise) looked fine until a client actually tried to connect from outside the Docker network. Broker address handling is a recurring place bugs hide precisely because a typo or wrong host still compiles and often even starts up cleanly; it just fails (or silently no-ops) the moment something tries to use it. Whichever option you pick, the important part is that it's a single, findable place — not the same string typed in two files that can drift out of sync.

---

## Step 5 — Handle the failure path in `handler.go`

Find where `Publish` (or your `EventPublisher` interface call) is invoked in `ServeEvents`. Right now, what does it do if `Publish` returns a non-nil error? Read that line carefully.

The acceptance criteria says a publish failure must produce **`503`**, not `500` or a silent success. Check: does the current code path already do that, or does it need a change? If it needs a change, you already have `writeError` from #004 — should this envelope through it, or stay plain-text like the existing 503? (Flagged as an unresolved question in the #004 changelog — worth a look before deciding.)

**Why `503` specifically, not `500`:** these two codes mean different things to an HTTP client. `500` says "something is broken, don't bother retrying the same way." `503` says "the service is temporarily unavailable — retry later, possibly with backoff." A Kafka broker being briefly unreachable is exactly the "temporarily unavailable" case, and #003's acceptance criteria already anticipated this. It also matters beyond this issue: `#012` (the health-check endpoint, still Todo) is specified to report `degraded` precisely when the producer can't reach Kafka — so getting the failure signal right here is what that later issue will build on.

---

## Step 6 — Prove it, don't assume it

Once it builds:
1. `docker compose up` (Kafka from #005)
2. Start your API
3. In one terminal: `docker exec -it <kafka-container> /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic click-events`
4. In another: `curl` a valid batch to `POST /v1/events`
5. **Confirm the message shows up in the consumer terminal** — not just that curl returned `202`. A `202` with nothing actually published is exactly the kind of "green over broken" bug that's bitten this project before (see the #005 changelog).
6. Then kill Kafka (`docker compose stop kafka` or similar) and re-curl — confirm you get `503`, not a hang or a `500`.

**Why this step exists at all:** this project has a documented pattern of code that *looked* done — compiled, ran, returned the expected status code — while doing the wrong thing underneath (see the #004 and #005 changelog entries: a JSON field silently dropped, a Compose script that ran `set` and created nothing, both invisible from the outside). "Restated lesson, now fourth time this project: check the thing you care about, never its proxy." A `202` from curl is a proxy; a message actually landing in the consumer is the thing itself.

---

## Step 7 — Self-check against the acceptance criteria

Before requesting review, walk `#006`'s criteria in `TRACKER.md` one by one and confirm each in your own words:
- [ ] separate message per event, keyed by `session_id`
- [ ] `acks=all`
- [ ] synchronous, before `202`
- [ ] broker-down → `503`
- [ ] visible in `kafka-console-consumer`

Bring the diff plus answers to the two "questions to answer yourself" above for review — that's usually where the interesting bugs hide.

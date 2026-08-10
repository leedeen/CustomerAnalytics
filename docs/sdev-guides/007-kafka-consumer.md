# SDEV Guide — #007: Write the Kafka consumer worker

**Role:** SDEV mentorship notes · **Issue:** [`#007`](../../TRACKER.md)
**Design ref:** [ADR-0003](../adr/0003-queue-based-decoupling.md), [ADR-0004](../adr/0004-kafka-as-broker.md), [glossary.md](../glossary.md)
**Verify with:** [kafka-testing-runbook.md](kafka-testing-runbook.md)

> Scaffolding, like `006-kafka-producer.md` — disposable once the issue closes. No working implementation code below on purpose. This marks the path and flags the questions worth stopping on.
>
> `#006`'s guide had a real defect: its verification step never told you to print message keys, so following it exactly left a criterion unproven. Verification for this issue lives in the **runbook**, which is maintained.

---

## Step 0 — Resolve the placement question first

You deferred this in `#006` and it's now due, because it changes where files go.

`TopicEvents` lives in `internal/ingest`. The moment `cmd/worker` needs the topic name, the worker binary imports the package containing your HTTP handler, `MaxBytesReader`, the 415 gate, and `writeError` — to read one string.

Ask the placement question properly: **who is this fact *about*?** Not who uses it first.

The topic name isn't a fact about the ingest handler. It's the contract *between* producer and consumer — which is how [data-model.md §4](../data-model.md) already frames it, alongside the key and value.

| Home | Reads as | Cost |
|---|---|---|
| `internal/ingest` (today) | `ingest.TopicEvents` | worker imports the HTTP layer |
| `internal/model` | `model.TopicEvents` | already imported by both; but is a broker topic a *data model* concern? |
| new `internal/events` | `events.TopicEvents` | a package for one string — earning its keep yet? |

**Decide before you write anything else**, because the same question is about to arrive twice more: the consumer group ID, and the `EventConsumer` interface. If those three end up in three different packages, that's the answer telling you it wanted its own home all along.

---

## Step 1 — Design the `EventConsumer` interface

This is the interesting part of the issue. `#003` gave you:

```go
type EventPublisher interface {
    Publish(ctx context.Context, e model.ClickEvent) error
}
```

The mirror image is *not* obvious. Two shapes:

**A — pull.** The caller asks for the next event.
```go
Consume(ctx context.Context) (model.ClickEvent, error)
```

**B — push.** The caller hands over a function and the consumer drives.
```go
Run(ctx context.Context, handle func(model.ClickEvent) error) error
```

Work through these before choosing — the answers matter more than the choice:

1. **Who owns the loop?** In A, `main` writes `for { … }`. In B, the consumer owns it and calls you back.
2. **Where does the offset commit go?** `#010` requires committing *only after* a successful DB write. Which shape makes "the write succeeded" visible at the point where you'd commit? This is the deciding question.
3. **Which is easier to fake in a test?** `#013` will want a consumer that yields three known events without a broker.

Whichever you pick, keep the interface ignorant of Kafka — same discipline as `EventPublisher`. `#009` will slot an `EventStore` in behind it.

> ### ✅ Decided (2026-08-10): **shape B (push)**
>
> ```go
> Run(ctx context.Context, handle func(model.ClickEvent) error) error
> ```
>
> **Why:** `#010` requires committing the offset only after a successful DB write, so whatever commits must *know* the write succeeded. Shape B keeps `fetch → handle → commit` inside `Run`, where that's visible. Shape A would force `Consume` to hand back something committable (a message handle, an offset), leaking Kafka into the caller — the abstraction failing exactly where it's needed.
>
> **The load-bearing detail:** `handle` returns an `error`. Without that return there is no signal to gate the commit on, and the whole design collapses. It looks incidental; it isn't.
>
> **Return contract — `Run` returns `nil` when `ctx` is cancelled.** Cancellation is the only intended exit and there is one caller, so `main` needs no special case. The alternative (`ctx.Err()`) makes a *correct* Ctrl+C shutdown return a non-nil error, and any `if err != nil { log.Fatal }` in `main` then reports a clean stop as a crash. The stdlib solves this with a documented sentinel (`http.ErrServerClosed`) because `net/http` has millions of callers; we have one, so `nil` is simpler and unforgettable. **This must be stated in `Run`'s doc comment** — an unwritten return contract is how `#010` becomes a debugging session.
>
> **Bonus:** `#013` can fake `EventConsumer` with a `Run` that calls `handle` on three canned events — no broker, no Docker, real coverage of the processing path.

---

## Step 2 — `kafka.Reader`, and the trap inside it

Read the [`kafka.Reader` docs](https://pkg.go.dev/github.com/segmentio/kafka-go#Reader). Find the field that makes this a **consumer group** rather than a lone reader — the acceptance criteria require a named group ID so the worker can scale later.

Then find the two read methods. They look interchangeable and are not:

- one **automatically commits** the offset
- one requires you to commit **explicitly**

**Answer this before writing the loop:** which one do you need, given `#010` says the offset must be committed only *after* a successful DB write? Pick the wrong one now and `#010` becomes a rewrite rather than an addition. This is the single highest-leverage decision in the issue.

Read the doc comments on both. Don't guess.

---

## Step 3 — Deserialise, and survive a bad message

Unmarshal each message's `Value` into a `model.ClickEvent`.

**Your topic already contains messages that will fail.** During `#006` verification, a shell command was typed at a `>>>` producer prompt and two `{"probe":…}` messages were sent. They're sitting in `click-events` right now.

That's free test data, and it forces the question the acceptance criteria don't ask but `#009` does: **what should the worker do with a message it cannot parse?**

- crash? (then one bad message halts the pipeline forever)
- skip and commit? (then you've silently discarded data)
- skip and log? (what does anyone do with that log line later?)

There's no universally right answer — but there's a wrong one, which is not deciding. See *poison pill* in [glossary.md](../glossary.md).

> ### ✅ Decided (2026-08-10): **log and skip**
>
> Log the failure with enough context to find the message again (partition, offset, and the raw bytes or a prefix of them), commit the offset, carry on.
>
> **A dead-letter topic was considered and deferred to `#D09`** — it needs a second topic in Compose, a `kafka.Writer` inside the worker, and a message schema that `data-model.md` doesn't define. It also has an unanswered failure mode: if the *dead-letter publish* fails, committing loses the data the DLQ existed to save, and not committing leaves you stuck on the poison pill.
>
> **The seam is what matters.** The `handle`-returns-error branch inside `Run` is a single decision point — swapping "log it" for "publish it to the DLQ" is one call. Build the branch cleanly and `#D09` becomes an addition, not a rewrite. Same reasoning that made Step 2's commit-mode choice load-bearing.
>
> Note for later: `#009` introduces a *different* error class — a DB write failure is not an unparseable message, and probably wants a different policy. Don't assume one branch covers both.

---

## Step 4 — Wire `cmd/worker/main.go`

It's still `Hello, World!`. Reuse the `#006` pattern rather than inventing a second one:

```
brokers  ← KAFKA_BROKERS env, default localhost:9094
topic    ← the const (wherever Step 0 put it)
groupID  ← ?
```

**Where does the group ID come from?** Run Step 0's reasoning again: does it vary per environment, or is it a fact about the system? Your answer should match what you did for the topic — and if it doesn't, be able to say why.

Log the resolved config at startup, same as the API. That line has already earned its keep once.

---

## Step 5 — Prove it

Use [kafka-testing-runbook.md](kafka-testing-runbook.md) — §2 (bring the stack up), §4 (consumer with keys), §5 (send traffic).

1. `docker compose up`, API running, worker running — **all three at once**. "Runs alongside the API without conflict" is an acceptance criterion, not an assumption.
2. `curl` a batch of 3 events across 2 sessions.
3. Confirm the worker logs **three** events with the right fields.
4. Then the one that matters: **start a second worker instance.** Same group ID. Send another batch. Do the two instances *split* the events, or does each get all of them? That's the difference between a consumer group and two independent readers — and it's the criterion the group ID exists for.
5. Restart the worker. Does it replay everything, or resume where it left off? That's your offset commit, observable.

---

## Step 6 — Self-check

- [ ] separate binary under `cmd/worker/`
- [ ] consumes as a **consumer group** (named group ID)
- [ ] reads via an **`EventConsumer` interface**; deserialises into `model.ClickEvent`
- [ ] logs each event to stdout
- [ ] runs alongside the API without conflict

Bring the diff plus your answers to the four decisions — placement (Step 0), interface shape (Step 1), commit mode (Step 2), poison-pill policy (Step 3). Those are where the review will actually be.

**And remember `#006`'s lesson:** a criterion is closed when you've *seen* it, not when the code that should cause it compiles.

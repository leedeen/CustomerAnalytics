# SDEV Guide — #007: Write the Kafka consumer worker

**Role:** SDEV mentorship notes · **Issue:** [`#007`](../../TRACKER.md)
**Design ref:** [ADR-0003](../adr/0003-queue-based-decoupling.md), [ADR-0004](../adr/0004-kafka-as-broker.md), [glossary.md](../glossary.md)
**Verify with:** [kafka-testing-runbook.md](kafka-testing-runbook.md)

> ## ✅ CLOSED — `#007` completed and graded **A−** on 2026-08-10
>
> Kept as a learning record, **not** current truth. All four decisions below were made before any code and all held up. What the guide didn't anticipate:
> - **`log.Fatalf` skips deferred functions** (`os.Exit` doesn't unwind the stack), so the first `main` leaked the reader on every error path. Fixed with the `run() error` pattern — `main` does nothing but call it and exit on the result.
> - **`io.EOF`** is how `FetchMessage` reports a closed reader; it needs to be a *third* clean-exit case alongside `context.Canceled`, not folded into either.
> - **`MaxBytes` is not a log limit.** It caps the broker's fetch batch, and kafka-go's docs warn the broker *truncates messages* to satisfy it. Cap the log at the `log.Printf`.
> - `signal.NotifyContext` landed here, which is **`#010`'s cancellation half** — don't double-count it.
>
> For the full account including the three "make the symptom disappear" rounds, see `#007`'s changelog in [`TRACKER.md`](../../TRACKER.md). Verification lives in [kafka-testing-runbook.md](kafka-testing-runbook.md).

---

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

> ### ✅ Decided (2026-08-10): **`internal/model`** — done, `model.TopicEvents`
>
> **Why:** count the import edges. The worker must import `model` anyway to unmarshal into `ClickEvent`, so this adds **zero new packages and zero new dependency edges**. `internal/events` would cost one of each for two constants. And [data-model.md](../data-model.md) is titled *"what a click event is at every stage of its life"* — §4 already puts Topic/Key/Value/Timestamp alongside the field table, so the design doc had made this call before we asked.
>
> **Half the question dissolved first:** the *interfaces* were never part of it. Go's idiom is to **define an interface where it's consumed, not where it's implemented** — a type satisfies an interface implicitly, so the implementer never needs to see it; only the caller does. `EventPublisher` therefore stays in `internal/ingest` where the handler uses it, and `EventConsumer` belongs with the code that calls `Run`. A shared "interfaces package" is a recognised Go smell (it's the Java/C# habit) and it couples every implementer to a package none of them need. Once the interfaces are excluded, `internal/events` would have held two strings.
>
> **Reversible**, and cheap — `git mv` scale, compiler finds every reference. **Revisit when a *second topic* appears**, not on a hunch: transport topology inside the domain model is a smell at larger scale, just not at this one.
>
> ⚠️ Watch for this when the group ID lands in Step 4: two transport constants floating above `EventType` in a domain-model file. Either group them in one `const` block with a comment naming them as the Kafka mapping, or take it as the signal `internal/events` has finally earned its keep.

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

> ### ✅ Decided (2026-08-10): **`FetchMessage` + `CommitMessages`**
>
> `GroupID` still goes in the `ReaderConfig` — consumer groups are unaffected. Only the *commit* moves into our hands.
>
> **Why not `ReadMessage`:** the kafka-go docs state plainly that *"ReadMessage automatically commits offsets when using consumer groups."* Automatic means it commits **before `handle` has run**. Step 1 committed us to "commit only after `handle` succeeds" — incompatible. With `ReadMessage`, a crash mid-`handle` leaves the offset committed, the message marked done, and it is never redelivered. That is **data loss**, and it breaks the at-least-once guarantee [ADR-0003](../adr/0003-queue-based-decoupling.md) bought.
>
> The counterpart is documented at `reader.go:813`: *"FetchMessage does not commit offsets automatically when using consumer groups. Use CommitMessages to commit the offset."*
>
> #### ⚠️ Offsets are a high-water mark, not a set of ticks
>
> From `CommitMessages`' doc comment (`reader.go:870`): Kafka tracks **a single offset per partition**, so *"the highest message offset passed to CommitMessages will cause all previous messages to be committed."*
>
> Committing offset 100 marks 0–99 done as well — whether or not you actually processed them. Harmless for us because `Run` is strictly sequential within a partition. **Know why you're safe rather than being safe by accident:** the day anyone adds concurrency inside a partition (one of the throughput levers), this becomes a silent data-loss bug. It is also why [ADR-0004](../adr/0004-kafka-as-broker.md)'s per-session ordering and this commit model reinforce each other.
>
> #### Why `GroupID` disables `Lag`, `Offset`, `SetOffset`
>
> Those limitations in the kafka-go README aren't arbitrary: under a consumer group **the broker owns your position, not you**. That's the trade for automatic partition assignment across instances. Nothing to work around — it's what "consumer group" means.

### 2.1 Cancellation has to reach the loop

The fetch call takes a `ctx`. When that ctx is cancelled it returns an error — and you must tell **that** apart from a genuine read failure, because one means "shut down cleanly, return `nil`" and the other means "something is broken."

`errors.Is` is the tool. Work out which error value to compare against before you write the loop; getting it wrong means Ctrl+C logs a scary failure instead of stopping quietly, which is exactly the bug Step 1's return contract exists to prevent.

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

### 4.1 What a group ID is — and is *not* ⚠️

Easy to confuse with `session_id`. They are not the same kind of thing:

| | Identifies | Scope |
|---|---|---|
| `session_id` (partition key) | one user's browsing session | **per event** — it's data |
| **Group ID** | your fleet of worker processes | **per deployment** — it's a name |

A group ID is a **fixed string naming your worker team** — something like `click-events-worker`. Every instance uses the **same** one; that's what makes them a group. It contains no per-user, per-request, or per-time information.

Kafka uses it for exactly two jobs:

1. **Splitting partitions.** Three instances sharing one group ID over three partitions → one partition each. Different group IDs → Kafka treats them as unrelated readers and **each gets every message**. (That's what Step 5's two-instance test distinguishes.)
2. **Remembering your place.** Committed offsets are stored under the key **(group ID, topic, partition)**. The group ID is the filing label for your bookmark.

**Why a dynamic group ID would be catastrophic:** if it contained a timestamp or user ID, Kafka would look up offsets for a group name it has never seen. There's no bookmark under that label — so every restart replays the whole topic or skips everything, never resuming where you actually stopped. **`#010`'s offset-commit work would be pointless**: careful bookmarks written into a book you throw away each time.

> **Analogy.** A group ID is a *team name on a shared task list*. Everyone on `night-shift-crew` splits the tasks, and the list records how far `night-shift-crew` got. If each worker invented a fresh team name every shift — `bob-tuesday-3pm` — nobody would know what had been done, and everyone would start from scratch. You wouldn't put a customer's name in your team name.

Two practical notes: it appears in `kafka-consumer-groups.sh --list`, so pick something a stranger can read at 3am; and the escape hatch for later is that a *second, independent* consumer of `click-events` (say, an alerting service that needs its own copy of every message) uses a **different** group ID and gets its own offsets. One topic, many groups, each with their own bookmark.

---

## Step 4.5 — Layout and skeleton

Mirror `internal/ingest/publisher.go` + `cmd/api/main.go`. One convention, not two.

```
internal/worker/consumer.go   ← EventConsumer + KafkaConsumer
cmd/worker/main.go            ← wires it, supplies handle
```

Signatures only — bodies are yours:

```go
// internal/worker/consumer.go
package worker

type EventConsumer interface {
    // Run blocks until ctx is cancelled, then returns nil.  ← write the real doc comment
    Run(ctx context.Context, handle func(model.ClickEvent) error) error
}

type KafkaConsumer struct {
    reader *kafka.Reader
}

func NewKafkaConsumer(brokers []string, topic, groupID string) *KafkaConsumer

func (c *KafkaConsumer) Run(ctx context.Context, handle func(model.ClickEvent) error) error

func (c *KafkaConsumer) Close() error
```

The loop, in pseudocode:

```
for {
    FetchMessage(ctx)               ← does NOT commit; cancellation lands here
    if ctx was cancelled            → return nil
    unmarshal into model.ClickEvent
    if unmarshal fails              → log (partition, offset, raw), CommitMessages, continue
    if handle(event) returns error  → log, CommitMessages, continue    ← the #D09 seam
    CommitMessages(ctx, msg)        ← only now is the message "done"
}
```

Note every path ends in a commit — the log-and-skip policy (Step 3) means we always move forward. `#D09` changes what happens *before* the commit, not whether one occurs. `#009` is where a failed **DB write** must instead skip the commit so the message is redelivered; that's a different error class, as Step 3 warns.

**Build order:** skeleton with empty bodies → `go build ./...` green → `NewKafkaConsumer` → `Run` → `main`. Get it compiling before any logic; a syntax error blinds every other Go tool (see [runbook §9](kafka-testing-runbook.md)).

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

### Decision status

| # | Decision | State |
|---|---|---|
| 0 | Placement of shared Kafka vocabulary | ✅ `model.TopicEvents` |
| 1 | `EventConsumer` shape + return contract | ✅ push; `Run` returns `nil` on cancellation |
| 2 | Read method (auto- vs manual-commit) | ✅ `FetchMessage` + `CommitMessages` |
| 3 | Poison-pill policy | ✅ log and skip; DLQ → `#D09` |

Bring the diff plus your reasoning on all four. Those are where the review will actually be.

**And remember `#006`'s lesson:** a criterion is closed when you've *seen* it, not when the code that should cause it compiles.

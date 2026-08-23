# SDEV Guide — #009: Write the DB writer (`EventStore`)

**Role:** SDEV mentorship notes · **Issue:** [`#009`](../../TRACKER.md)
**Design ref:** [data-model.md §5/§5.1](../data-model.md), [ADR-0003](../adr/0003-queue-based-decoupling.md) (at-least-once), [ADR-0005](../adr/0005-database-selection.md) (Postgres), [ADR-0007](../adr/0007-no-orm-database-sql-pgx.md) (no ORM)
**Verify with:** [kafka-testing-runbook.md](kafka-testing-runbook.md) §2/§5, plus the `psql` checks in [008-postgres-setup.md](008-postgres-setup.md) Step 3

> ## ✅ CLOSED — `#009` completed 2026-08-23
>
> Kept as a learning record, **not** current truth. All five decisions below were resolved (see the decision table at the bottom) and the changelog in [`TRACKER.md`](../../TRACKER.md) has the full account.
>
> ⚠️ **This guide describes the guided path, which was not the one taken.** Partway through, the repo owner overrode `CLAUDE.md`'s "the junior writes all code" rule and asked Claude to implement #009–#013 directly. The steps below still describe how to build this yourself, and are preserved for exactly that.
>
> **What the guide got right:** Step 4.2's third question — *"does `FetchMessage` hand you the same message again, or the next one?"* — was the trap that shaped the implementation. It hands you the **next** one. Declining to commit does not redeliver within a run, so retryable failures had to retry **the same message in place** with backoff. Step 4.4's missing `ctx` was real, and was fixed here rather than deferred to #010.
>
> **What the guide missed:** editing `scripts/init.sql` broke the Postgres container's **file bind mount** (fixed by mounting the directory instead); and `gofmt` silently rewrites a bare `''` in a Go comment into a typographic quote.

---

> Scaffolding, like the `006`/`007` guides — disposable once the issue closes. **No working implementation code below on purpose.** This marks the path and flags the questions worth stopping on.
>
> This is the issue that closes the loop: **HTTP → Kafka → worker → Postgres**. After it, a `curl` produces a row you can `SELECT`.

---

## Step 0 — What's already decided (don't reopen these)

| Decision | Where | Status |
|---|---|---|
| PostgreSQL | [ADR-0005](../adr/0005-database-selection.md), [db-decision.md](../db-decision.md) | ✅ Accepted `#008` |
| `database/sql` + `jackc/pgx/v5` via the `stdlib` adapter, **no ORM** | [ADR-0007](../adr/0007-no-orm-database-sql-pgx.md) | ✅ Accepted `#008` |
| All DB access behind an `EventStore` interface | [ADR-0007](../adr/0007-no-orm-database-sql-pgx.md), tracker `#009` | ✅ |
| `INSERT … ON CONFLICT (event_id) DO NOTHING` as the dedup mechanism | [ADR-0003](../adr/0003-queue-based-decoupling.md), [data-model.md §5.1](../data-model.md) | ✅ Proven by hand in `#008` |
| Schema (7 columns, PK, 2 indexes) | [scripts/init.sql](../../scripts/init.sql) | ✅ Live |

`pgx` is **not in `go.mod` yet** — `#008` verified the connection from a throwaway script.

```bash
go get github.com/jackc/pgx/v5
```

⚠️ **Order matters, and the obvious order is wrong.** `go mod tidy` removes any requirement that no source file imports — so running it *now*, before the blank import exists, silently deletes the line `go get` just added. No error, no warning, `go.mod` back where it started. Another command that exits `0` while achieving nothing. Sequence it:

```
go get …                    → lands as `// indirect` (nothing imports it yet)
write the blank import      → _ "github.com/jackc/pgx/v5/stdlib"
go mod tidy                 → promotes it to a direct require
```

Read the `require` block after each of those three steps — knowing which state you're in beats being surprised by it (`#006`). `go mod why <module>` tells you what's keeping something in there.

The driver import is a **blank import** (`_ "…/pgx/v5/stdlib"`). Worth knowing *why* before you type it: what does `database/sql` do with a package you never reference? (Look at what `stdlib`'s `init()` does.)

---

## Step 1 — Settle `element_id` NULL vs `""` ⚠️

Carried forward from `#008`, and it's due now because the `INSERT` is where it becomes true.

- SQL column: `element_id TEXT` — **NULL allowed**
- Go field: `ElementID string` — absent means **`""`**

An element-less `page_view` currently inserts an **empty string**, not NULL. In SQL those are two different values: `WHERE element_id IS NULL` will not find `''`, and `WHERE element_id = ''` will not find NULL. Whichever you choose, half of the future analytics queries written by someone who assumed the other one will silently return zero rows.

Three places the conversion could live:

| Where | Shape | Cost |
|---|---|---|
| The model | `ElementID *string` | Ripples back into `#002`/`#004`/`#006` — JSON tags, `Validate()`, every test fixture, and a deref on every read |
| The store (Go side) | convert `""` → `nil` / `sql.NullString` just before the insert | One function, one file, the model stays a plain struct |
| The store (SQL side) | let the statement do it | One expression; there is a built-in function that returns NULL when two values are equal — find it |

**Questions to answer, not guess:**

1. Does "this page view had no element" mean *unknown* or *not applicable*? NULL is the SQL spelling of "no value"; `''` is a value that happens to be empty. Which is true here?
2. Does the *model* have a reason to change, or only the *database*? If only the database, why would the change land in `internal/model`?
3. You already learned in `#006` that a `*time.Time` existed only to make a JSON tag fire, and that was the wrong reason to make a field a pointer. Does that lesson apply here or not? Be able to say which, and why.

`#013` will assert on whatever you choose. Write the decision down in this guide when you make it.

---

## Step 2 — Design the `EventStore` interface

Third interface in the project. You have two precedents:

```go
// internal/ingest/publisher.go
type EventPublisher interface {
    Publish(ctx context.Context, e model.ClickEvent) error
}

// internal/worker/consumer.go
type EventConsumer interface {
    Run(ctx context.Context, handle func(model.ClickEvent) error) error
}
```

The obvious shape is the mirror of `Publish`. Before you accept the obvious one, three questions:

1. **Single or batch?** `Store(ctx, e)` vs `StoreBatch(ctx, []e)`. The worker consumes one message at a time, so where would a batch even come from? (And what would a batch do to the offset-commit rule in Step 4?) Don't build the batch version because it *sounds* faster — build it when something measures.
2. **Should a duplicate be visible to the caller?** `ON CONFLICT DO NOTHING` succeeds and affects **zero rows**. `error` alone cannot tell "inserted" from "already there". Is that distinction worth returning — for a log line now, for a metric later, for `#013`'s dedup assertion? A second return value is cheap today and an interface change tomorrow. **Note the trap in the other direction:** a duplicate is **not an error**. It is the system working exactly as [ADR-0003](../adr/0003-queue-based-decoupling.md) designed it. If it returns an error, Step 4 will refuse to commit the offset and the worker will loop on that message forever.
3. **Where does the interface live?** `#007` established the rule — Go defines an interface **where it is consumed**, not where it is implemented. So: who calls `Store`? Follow that honestly and it tells you the package. Then ask the second question: the implementation imports `pgx`. If it lands in `internal/worker`, that package now imports both Kafka *and* Postgres. Is that the boundary you want? (There is a third option, and it costs one new package.)

You also need a constructor and a closer, matching the shape of `NewKafkaPublisher`/`Close` and `NewKafkaConsumer`/`Close`. One convention across three components, not three.

---

## Step 3 — Connection lifecycle, and the trap inside `sql.Open`

Read [`database/sql`'s package docs](https://pkg.go.dev/database/sql) — specifically `Open`, `Ping`, `DB`, and `ExecContext`. Do not skim `Open`'s doc comment; it says something that surprises nearly everyone.

⚠️ **`sql.Open` does not connect to anything.** It validates arguments and returns a handle. A completely wrong host, a wrong password, a database that isn't running — all return a non-nil `*sql.DB` and a nil error. The failure surfaces later, on the first query, buried inside whatever code path happened to run first.

This is the exact failure family this project has hit five times now (`#005` ×2, `#006`, `#007` ×2): **a green result over a broken thing.** The tool that turns it into an honest startup failure is one method call on `*sql.DB`. Find it, and call it at startup — you want "database unreachable" at line 3 of `main`, not inside the first event.

Also worth deciding once you're there:

- **`*sql.DB` is a pool, not a connection.** It's safe for concurrent use and you create **one** for the process. What happens if you `sql.Open` inside the handler instead? (Answer that before writing the constructor.)
- **Pool limits.** `SetMaxOpenConns` / `SetMaxIdleConns` / `SetConnMaxLifetime` exist. With one sequential worker the defaults are fine — but know that the default for max open connections is *unlimited*, and Postgres has a hard `max_connections`. Note it; don't tune what you haven't measured.
- **DSN from where?** Apply `#006`'s rule: does it vary per environment (⇒ an input, so env var with a default) or is it a fact about the program (⇒ a const)? Compare against `KAFKA_BROKERS`. Your defaults are in [`docker-compose.yml`](../../docker-compose.yml): user `app_user`, db `app_db`, port `5432`.
- ⚠️ **The startup config log line has earned its keep twice, but a DSN contains a password.** Logging the resolved config is right; logging the credential is not — logs get shipped, pasted into issues, and screenshotted. Decide what to print.

`defer db.Close()` in the `run() error` pattern — `#007` already taught you why `log.Fatalf` would skip it.

---

## Step 4 — The commit gate: the real work of this issue

This is where `#009` is more than "add an INSERT".

Your consumer's contract, written in `internal/worker/consumer.go:23`, currently promises:

> *If unmarshaling fails **or handle returns an error**, the error is logged, the message offset is committed to avoid partition blocking, and processing continues with the next message.*

That promise was correct for `#007`, where the only failure was an unparseable message. It is **wrong for a failed database write**. If the DB is down and you commit anyway, the message is marked done and never comes back — data loss, and it defeats every offset decision `#007` made ([ADR-0003](../adr/0003-queue-based-decoupling.md)'s at-least-once dies here).

So `#009` changes the **interface's documented contract**, not just a branch. Update the doc comment; an unwritten contract is how the next issue becomes a debugging session.

### 4.1 Two error classes, one `error` value

`handle` returns a bare `error`. `Run` now has to make a decision it has no information for:

| Failure | Will retrying ever succeed? | Correct action |
|---|---|---|
| Message isn't valid JSON | **No** — the bytes will never change | log, **commit**, move on |
| `Validate()` fails (well-formed, wrong content) | **No** | log, **commit**, move on |
| Postgres is down / connection refused | **Yes**, once it's back | log, **don't commit**, retry |
| `NOT NULL` / type constraint violation on a row | **No** — this row is malformed for the schema | ...you decide |

The third row is new. The fourth is the interesting one: it's a poison pill wearing a database costume, and "don't commit" would wedge the partition on it forever.

**How does `Run` tell these apart from one `error`?** You already own the tool from `#007` — `errors.Is`. Three shapes to weigh:

- a **sentinel** error the store returns for retryable failures (`errors.Is(err, ErrRetryable)`)
- a **typed** error with a method (`var re RetryableError; errors.As(...)`)
- **two callbacks**, or a richer return from `handle`

Pick one and be able to say why the other two lose. Whichever you choose, `%w` wrapping has to be preserved all the way up or `errors.Is` quietly returns false — which is the `#007` bug where `errors.Is(ctx.Err(), io.EOF)` was always false while *looking* handled.

### 4.2 The consequence you must design for

Don't-commit-on-failure means: **if Postgres is down, the worker re-fetches the same message immediately, fails, and loops.** At full speed. That's a CPU spin and a log flood, and it looks like a crash loop to anyone watching.

Is that acceptable? Partly — refusing to advance *is* the correct back-pressure; the pipeline stalling beats the pipeline lying. But a tight loop is not the same as back-pressure. What's missing between "retry" and "retry immediately, forever"?

**Questions worth stopping on:**

1. Where does a delay belong — in the store, in `handle`, or in `Run`'s failure branch? (Which one still works if you later swap the store?)
2. Should retries be bounded, or is stalling forever on an unreachable database the honest behaviour for an at-least-once pipeline?
3. After a fetch fails to commit, does `FetchMessage` actually hand you the *same* message again, or the *next* one? Uncommitted is not the same as un-consumed. **Check what your reader does before you assume redelivery** — this is exactly the "check the artefact, not the proxy" rule, and it is the single most important thing to verify in Step 7.

### 4.3 Consolidate before you add

`#007`'s review already flagged it: there are **three near-duplicate log-and-commit blocks** in `Run` (`consumer.go:57`, `:69`, `:80`). You are about to add a fourth branch that behaves differently from all three. Restructure first, then add — otherwise the one branch that *must not* commit ends up visually identical to three that must.

### 4.4 The `handle` signature has no `ctx` ⚠️

`handle func(model.ClickEvent) error` — no context. But `Store` needs one. Your options are to capture the outer `ctx` in the closure in `main`, or to change the interface to `handle func(context.Context, model.ClickEvent) error`.

Think this through before choosing, because the captured `ctx` is the one from `signal.NotifyContext`:

- Ctrl+C cancels it → an **in-flight INSERT is cancelled** → the write fails → the offset isn't committed → the message is redelivered on next start. That is *not* data loss (at-least-once holds), but it is not "finish in-flight work" either.
- The same cancelled ctx is then passed to `CommitMessages`, so **even a successful write may fail to commit** during shutdown.

That's `#010`'s territory (`context.WithoutCancel` is the stdlib answer to the second bullet — Go 1.21+), so you are **not** required to solve it here. You *are* required to know it's there and to choose the signature deliberately: changing the interface costs one line today and a bigger diff once `#013` has fakes built against it.

---

## Step 5 — Startup ordering

`#008` gave Postgres a `pg_isready` healthcheck for exactly this. The worker isn't in Compose yet, so the ordering question is: what happens when you `docker compose up` and start the worker before Postgres finishes initialising?

Step 3's connectivity check turns that into a clean, loud failure — which may be all you want for local development. Ask whether "fail fast and let me re-run it" or "wait and retry" is the right behaviour for a worker, and whether that answer changes when it's a container in Compose with a `depends_on: service_healthy`.

Note this is the same shape as Step 4.2's retry question. If you solve them with two unrelated mechanisms, that's worth noticing.

---

## Step 6 — Skeleton

Signatures only — bodies are yours.

```go
// package and file location: your call in Step 2

type EventStore interface {
    // Store persists one event.  ← write the real doc comment, including:
    //   - what a duplicate event_id does (and that it is NOT an error)
    //   - which failures are retryable
    Store(ctx context.Context, e model.ClickEvent) error
}

type PostgresStore struct {
    db *sql.DB
}

func NewPostgresStore(dsn string) (*PostgresStore, error)   // ← why does this one return an error when NewKafkaConsumer doesn't?

func (s *PostgresStore) Store(ctx context.Context, e model.ClickEvent) error

func (s *PostgresStore) Close() error
```

The statement, in shape only:

```
INSERT INTO click_events (event_id, type, element_id, page_url, session_id, occurred_at, received_at)
VALUES ($1, …)                    ← placeholders, never string concatenation
ON CONFLICT (event_id) DO NOTHING
```

> `$1`-style placeholders are not a style preference. Building this string with `fmt.Sprintf` and a `page_url` from the internet is the textbook SQL-injection hole, and `page_url` is attacker-controlled by definition. `ExecContext` with arguments is also what makes `ON CONFLICT` cheap to keep correct.

The worker loop, in pseudocode — **the diff from `#007` is one branch**:

```
for {
    FetchMessage(ctx)
    if ctx cancelled              → return nil
    unmarshal
    if unmarshal fails            → log, COMMIT, continue      ← unchanged (never retryable)
    if handle(event) fails:
        if retryable (DB down)    → log, DO NOT COMMIT, back off, continue   ← NEW
        else                      → log, COMMIT, continue      ← poison pill
    COMMIT                                                     ← only now is it durable
}
```

**Build order:** `go get` the driver → skeleton with empty bodies → `go build ./...` green → `NewPostgresStore` + Step 3's connectivity check → `Store` → restructure `Run` (4.3) → wire `main`. Compiling first; a syntax error blinds every other Go tool ([runbook §9](kafka-testing-runbook.md)).

**Out of scope — do not build here:** graceful shutdown (`#010`), `slog` (`#011`), the health endpoint (`#012`), integration tests (`#013`), a dead-letter topic (`#D09`).

---

## Step 7 — Prove it

The discipline that has caught every bug in this project: **check the artefact, not the proxy.** A log line saying `[EVENT] ID=…` is the proxy. `SELECT` is the artefact.

1. `docker compose up` → API → worker. `curl` a batch of 3 events across 2 sessions ([runbook §5](kafka-testing-runbook.md)).
2. ```bash
   docker exec -it postgres psql -U app_user -d app_db -c 'SELECT event_id, type, element_id, session_id FROM click_events ORDER BY received_at;'
   ```
   Three rows, correct values.
3. **Dedup, and you have free fixtures.** `click-events` already holds duplicate `event_id`s from repeated curls across `#006`/`#007`, so a fresh consumer group replays them at you. Confirm `SELECT count(*)` counts **distinct events, not messages consumed**. Compare against the worker's log line count — they should differ, and you should be able to explain the gap exactly.
4. **Verify your Step 1 decision.** Post a `page_view` with no `element_id`, then:
   ```sql
   SELECT count(*) FROM click_events WHERE element_id IS NULL;
   SELECT count(*) FROM click_events WHERE element_id = '';
   ```
   One of these is 1 and the other is 0. Confirm it's the one you chose — not the one you assumed.
5. **The one that matters: kill the database mid-run.** `docker compose stop postgres`, `curl` a batch, watch the worker. Then `start` it again. **Does the event that arrived while Postgres was down end up in the table?** If yes, Step 4 works and at-least-once survived a real outage. If it's missing, you committed an offset you shouldn't have. This is the criterion nobody can infer from reading the code.
6. Restart the worker (`^C`, re-run). No duplicate rows, no missing rows.

⚠️ **Do not write exact-equality timestamp assertions.** `received_at` is nanoseconds in Go, milliseconds in the Kafka envelope, microseconds in `timestamptz` ([data-model.md §4.1](../data-model.md)). Round-tripped values will not match, and the mismatch is silent truncation, not a bug.

---

## Step 8 — Self-check

- [ ] `EventStore` interface + a Postgres implementation
- [ ] Worker inserts each consumed event
- [ ] `INSERT … ON CONFLICT (event_id) DO NOTHING`, **observed** deduping real duplicates
- [ ] DB errors logged; a single failure does not crash the worker
- [ ] **A failed DB write does not commit the offset** — proven by the Step 7.5 outage test
- [ ] Rows visible via `psql` after an end-to-end run

### Decision status

| # | Decision | State |
|---|---|---|
| 1 | `element_id`: NULL vs `''`, and where the conversion lives | ✅ **`''`**, enforced by `NOT NULL DEFAULT` — no Go conversion needed. [data-model.md §5.2](../data-model.md) |
| 2 | `EventStore` shape (single/batch, duplicate visibility) + package | ✅ single `Store(ctx, e) (inserted bool, err error)`, own `internal/store` package |
| 3 | How `Run` distinguishes retryable from permanent failures | ✅ sentinel `worker.ErrRetryable`; `store.IsRetryable` splits on whether Postgres answered |
| 4 | Back-off policy when the DB is unreachable | ✅ retry **in place**, exponential 500ms→30s cap, offset uncommitted |
| 5 | Does `handle` take a `ctx` now, or in `#010`? | ✅ now — `handle func(context.Context, model.ClickEvent) error` |

Bring the diff **plus your reasoning on all five**. That's where the review will be — the `INSERT` itself is the least interesting line in the issue.

**And the rule this project keeps re-learning:** a criterion is closed when you've *seen* it, not when the code that should cause it compiles.

# SDEV Guide — #008: Stand up PostgreSQL

**Role:** SDEV mentorship notes · **Issue:** [`#008`](../../TRACKER.md)
**Design ref:** [db-decision.md](../db-decision.md), [ADR-0005](../adr/0005-database-selection.md) (Accepted), [ADR-0007](../adr/0007-no-orm-database-sql-pgx.md) (no ORM), [data-model.md §5](../data-model.md)

> ## ✅ CLOSED — `#008` completed and graded **A** on 2026-08-10
>
> All four criteria met. Postgres ratified ([db-decision.md](../db-decision.md)), ADR-0005 Accepted, [ADR-0007](../adr/0007-no-orm-database-sql-pgx.md) added (no ORM), `postgres:16-alpine` in the existing compose file, `scripts/init.sql` creating `click_events`.
>
> **Verified against the live database, not the compose file:** 7 columns with correct types/nullability, `click_events_pkey` + both indexes and no extras; `ON CONFLICT DO NOTHING` proven by inserting the same `event_id` twice (`rows affected: 1`, then `0`, `count(*) = 1`); table survived `down` (no `-v`) → `up`.
>
> **Still open, for `#009`:** `element_id` is nullable in SQL but a plain `string` in Go — an element-less event inserts `''`, not `NULL`, unless converted. See `#008`'s changelog in [`TRACKER.md`](../../TRACKER.md).

---

> Scaffolding — disposable once the issue closes. **No Go code in this issue.** `EventStore` is `#009`. This is decision + infrastructure only, and the decision half is already done.

---

## Step 0 — Already done ✅

- Postgres **ratified**, recorded in [db-decision.md](../db-decision.md)
- [ADR-0005](../adr/0005-database-selection.md) flipped **Proposed → Accepted**
- `adr/README.md` index updated

Two acceptance criteria closed before any work. What's left is Compose and schema.

---

## Step 1 — Add Postgres to the *existing* `docker-compose.yml`

**The same file as the broker.** One `docker compose up` must bring up the whole stack — a second compose file means two commands to remember and two things to forget.

Fields you'll need on the service:

```
image:        pin a version, like the broker does — NOT `latest`
environment:  POSTGRES_USER / POSTGRES_PASSWORD / POSTGRES_DB
ports:        host:container
volumes:      named volume for the data + the init script (Step 2)
healthcheck:  so other services can wait on it
```

**Why pin the image:** `#005` pinned `apache/kafka:3.8.0` deliberately. `latest` means your machine and a teammate's silently run different database versions, and the difference shows up as a query behaving differently, not as an error.

### Questions to answer, not guess

1. **What port?** Postgres defaults to 5432. Is that free on your WSL host? Check before assuming — and recall `#005`'s lesson: the port you *publish* is the one your Go code will connect to.
2. **Where does the data live?** The broker got a named volume after `KAFKA_LOG_DIRS` turned out to point somewhere unexpected. Find where the Postgres image actually stores its data before you mount anything, or you'll get a volume that persists nothing and never errors.
3. **Healthcheck.** The broker has one so `init-kafka` can wait for it. What's the equivalent for Postgres? (There's a purpose-built CLI tool that answers "are you ready to accept connections?" — find it.) You'll want this in `#009` so the worker doesn't race the database on startup.

---

## Step 2 — The schema

`click_events`, exactly per [data-model.md §5](../data-model.md):

| Column | Type | Constraint |
|---|---|---|
| `event_id` | UUID | **PRIMARY KEY** |
| `type` | TEXT | NOT NULL |
| `element_id` | TEXT | NULL allowed |
| `page_url` | TEXT | NOT NULL |
| `session_id` | TEXT | NOT NULL, indexed |
| `occurred_at` | TIMESTAMPTZ | NOT NULL, indexed |
| `received_at` | TIMESTAMPTZ | NOT NULL |

§5.1 has indicative DDL. **It's a sketch you own, not a handout** — read it, don't paste it blind.

### How the script runs

The Postgres image runs any `.sql` or `.sh` file in one specific directory on **first startup only**. Find that path in the image's documentation.

⚠️ **"First startup only" is the trap.** It runs when the data directory is empty. Once the volume exists, edits to your script are **silently ignored** — no error, no warning, no table. If you change the schema you must `docker compose down -v` (destroying the volume) to make it re-run.

This is `#005`'s lesson wearing a new hat: a thing that looks applied and isn't. Expect to hit it at least once.

### The three that matter most

- **`event_id` as PRIMARY KEY** — this *is* the dedup mechanism. `#009` uses `INSERT ... ON CONFLICT DO NOTHING`, and it only works because of this constraint. Your topic already holds duplicate `event_id`s from repeated curls, so `#009` will exercise it immediately.
- **Index `occurred_at`** — time-range scans are the dominant analytics query.
- **Index `session_id`** — session reconstruction.

Don't add more. Every index slows inserts, and this is a write-heavy system ([data-model.md §5](../data-model.md)).

**Question worth pausing on:** `element_id` is `NULL allowed` in SQL, but your Go struct has it as a plain `string` where absent means `""`. Those aren't the same thing. Which one lands in the database when a `page_view` has no element? Decide now — `#009` will hit it, and `#013` will assert on it.

---

## Step 3 — Prove it

Follow the runbook's discipline: **check the artefact, not the exit code.**

1. `docker compose up` — broker *and* Postgres, one command
2. Connect and confirm the table exists:
   ```bash
   docker exec -it <pg-container> psql -U <user> -d <db> -c '\d click_events'
   ```
   `\d` describes the table. You're looking for: all 7 columns, correct types, `event_id` as primary key, **and both indexes listed at the bottom.**
3. **Prove dedup works** — the whole point of the PRIMARY KEY. Insert a row by hand, then insert it again with the same `event_id` and `ON CONFLICT DO NOTHING`. Confirm `SELECT count(*)` is **1**, not 2.
4. **Prove persistence** — `docker compose down` (**no `-v`**), then `up`, then `\d click_events` again. The table must survive. `#005` found a volume mounted on the wrong path that looked identical to a working one; this is the check that catches it.

Step 3 is the one people skip because "the compose file looks right." It's also the one that would have caught every infrastructure bug this project has had.

---

## Step 4 — Self-check

- [ ] Postgres confirmed and recorded in `docs/db-decision.md` ✅ *(done)*
- [ ] ADR-0005 flipped Proposed → Accepted ✅ *(done)*
- [ ] DB runs locally via the **existing** `docker-compose.yml`
- [ ] Init script creates `click_events` with `event_id` PRIMARY KEY + indexes on `occurred_at` and `session_id`

Then `PM:` closes it and `#009` gives the worker somewhere to write.

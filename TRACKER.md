# TRACKER.md — CustomerAnalytics Issue Tracker

> Managed by the PM role. Do not edit statuses manually — ask `PM:` to update them.
> Status: `[ ] Todo` → `[~] In Progress` → `[x] Done`

---

## Milestone 1: Project Foundation

| ID | Title | Status |
|---|---|---|
| #001 | Initialise Go module and project layout | [ ] Todo |
| #002 | Define the ClickEvent data model | [ ] Todo |
| #003 | Build the HTTP ingest endpoint (POST /events) | [ ] Todo |
| #004 | Add request validation to the ingest endpoint | [ ] Todo |

---

## Milestone 2: Message Queue Integration

| ID | Title | Status |
|---|---|---|
| #005 | Set up local Kafka with Docker Compose | [ ] Todo |
| #006 | Write a Kafka producer in the microservice | [ ] Todo |
| #007 | Write a Kafka consumer worker | [ ] Todo |

---

## Milestone 3: Storage

| ID | Title | Status |
|---|---|---|
| #008 | Choose and set up a database | [ ] Todo |
| #009 | Write the DB writer in the consumer worker | [ ] Todo |
| #010 | Add graceful shutdown to the worker | [ ] Todo |

---

## Milestone 4: Observability & Hardening

| ID | Title | Status |
|---|---|---|
| #011 | Add structured logging (slog) | [ ] Todo |
| #012 | Add basic health-check endpoint | [ ] Todo |
| #013 | Write integration tests for the ingest flow | [ ] Todo |

---

## Issue Detail

### #001 — Initialise Go module and project layout
- **Status:** [ ] Todo
- **Description:** Create the Go module and establish the folder structure for the project.
- **Acceptance Criteria:**
  - `go.mod` exists with module path `github.com/<user>/customeranalytics`
  - Folder structure follows standard Go project layout (`/cmd`, `/internal`)
  - `go build ./...` succeeds with no errors
- **Dependencies:** None

---

### #002 — Define the ClickEvent data model
- **Status:** [ ] Todo
- **Description:** Define the Go struct that represents a single click event received from the frontend.
- **Acceptance Criteria:**
  - Struct lives in `internal/model/event.go`
  - Fields cover: event type, element ID, page URL, user session ID, timestamp
  - JSON tags are defined on every field
  - A unit test validates JSON marshal/unmarshal round-trip
- **Dependencies:** #001

---

### #003 — Build the HTTP ingest endpoint (POST /events)
- **Status:** [ ] Todo
- **Description:** Expose a REST endpoint that accepts a batch of ClickEvents as JSON.
- **Acceptance Criteria:**
  - `POST /events` accepts `application/json` body containing an array of events
  - Returns `202 Accepted` on success
  - Returns `400 Bad Request` if the body cannot be decoded
  - Manually testable with `curl`
- **Dependencies:** #002

---

### #004 — Add request validation to the ingest endpoint
- **Status:** [ ] Todo
- **Description:** Reject malformed or incomplete events before they reach the queue.
- **Acceptance Criteria:**
  - Empty batch returns `400`
  - Missing required fields (event type, timestamp) returns `400` with a descriptive error message
  - Valid batch still returns `202`
- **Dependencies:** #003

---

### #005 — Set up local Kafka with Docker Compose
- **Status:** [ ] Todo
- **Description:** Run a single-broker Kafka instance locally for development.
- **Acceptance Criteria:**
  - `docker compose up` starts Kafka and Zookeeper (or KRaft)
  - Can produce and consume a test message using `kafka-console-producer` / `kafka-console-consumer`
  - Topic `click-events` is created on startup
- **Dependencies:** #001

---

### #006 — Write a Kafka producer in the microservice
- **Status:** [ ] Todo
- **Description:** After validation, publish the batch to the `click-events` Kafka topic.
- **Acceptance Criteria:**
  - Each event in the batch is published as a separate message
  - Producer errors are logged and return `500` to the caller
  - Messages are visible in `kafka-console-consumer` after a valid POST
- **Dependencies:** #004, #005

---

### #007 — Write a Kafka consumer worker
- **Status:** [ ] Todo
- **Description:** A separate Go binary that reads from `click-events` and prints each event (storage comes in #009).
- **Acceptance Criteria:**
  - Separate binary under `cmd/worker/`
  - Reads and deserialises each message into a `ClickEvent`
  - Logs each received event to stdout
  - Runs alongside the microservice without conflict
- **Dependencies:** #006

---

### #008 — Choose and set up a database
- **Status:** [ ] Todo
- **Description:** Decide on a database and add it to Docker Compose.
- **Acceptance Criteria:**
  - Database chosen and justified in `docs/db-decision.md`
  - Running locally via Docker Compose
  - Schema migration or init script creates the `click_events` table
- **Dependencies:** #005

---

### #009 — Write the DB writer in the consumer worker
- **Status:** [ ] Todo
- **Description:** Persist each consumed event to the database.
- **Acceptance Criteria:**
  - Worker inserts each `ClickEvent` into the database after consuming it
  - DB errors are logged; the worker does not crash on a single insert failure
  - Records are visible via a DB client after an end-to-end test
- **Dependencies:** #007, #008

---

### #010 — Add graceful shutdown to the worker
- **Status:** [ ] Todo
- **Description:** The worker should finish in-flight work before exiting on SIGINT/SIGTERM.
- **Acceptance Criteria:**
  - `CTRL+C` causes the worker to finish its current message, commit the offset, and exit cleanly
  - No messages are lost during shutdown
- **Dependencies:** #009

---

### #011 — Add structured logging (slog)
- **Status:** [ ] Todo
- **Description:** Replace any `fmt.Println` / `log.Print` with Go's `slog` package.
- **Acceptance Criteria:**
  - All log output is JSON-formatted
  - Each log line includes: `level`, `time`, `msg`, and relevant context fields
  - Both the microservice and worker use the same logger setup
- **Dependencies:** #009

---

### #012 — Add basic health-check endpoint
- **Status:** [ ] Todo
- **Description:** Expose `GET /healthz` so infrastructure can probe the microservice.
- **Acceptance Criteria:**
  - Returns `200 OK` with `{"status": "ok"}` when healthy
  - Returns `503` if the Kafka producer cannot be reached
- **Dependencies:** #006

---

### #013 — Write integration tests for the ingest flow
- **Status:** [ ] Todo
- **Description:** End-to-end test: POST events → confirm they appear in the DB.
- **Acceptance Criteria:**
  - Test spins up dependencies (or uses testcontainers)
  - POSTs a known batch and queries the DB to assert the rows exist
  - Runs with `go test ./...`
- **Dependencies:** #010

---

*Last updated: 2026-06-25*

// Package integration exercises the whole pipeline — HTTP → Kafka → worker →
// Postgres — against the local docker compose stack.
//
// These tests need the stack running (`docker compose up -d`). When Kafka or
// Postgres is unreachable they skip with an explanatory message rather than
// fail, so `go test ./...` stays green on a machine without Docker. A skip is
// not a pass: if you are verifying the pipeline, check that these ran.
package integration

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"testing"
	"time"

	"github.com/leedeen01/CustomerAnalytics/internal/ingest"
	"github.com/leedeen01/CustomerAnalytics/internal/model"
	"github.com/leedeen01/CustomerAnalytics/internal/store"
	"github.com/leedeen01/CustomerAnalytics/internal/worker"
)

const (
	defaultBroker = "localhost:9094"
	defaultDSN    = "postgres://app_user:app_password@localhost:5432/app_db?sslmode=disable"
	settleTimeout = 45 * time.Second
)

func brokerAddr() string {
	if v := os.Getenv("KAFKA_BROKERS"); v != "" {
		return v
	}
	return defaultBroker
}

func dsn() string {
	if v := os.Getenv("DATABASE_URL"); v != "" {
		return v
	}
	return defaultDSN
}

// TestPipelineEndToEnd posts a batch and asserts the rows arrive in Postgres,
// then posts the identical batch again and asserts the row count does not move.
// The second half is the dedup guarantee that makes at-least-once delivery safe
// (ADR-0003) — without it, every redelivery would double-count.
func TestPipelineEndToEnd(t *testing.T) {
	ctx := context.Background()

	eventStore, err := store.NewPostgresStore(ctx, dsn())
	if err != nil {
		t.Skipf("postgres unreachable, run `docker compose up -d`: %v", err)
	}
	t.Cleanup(func() { eventStore.Close() })

	publisher := ingest.NewKafkaPublisher([]string{brokerAddr()}, model.TopicEvents)
	t.Cleanup(func() { publisher.Close() })

	if err := publisher.Ping(ctx); err != nil {
		t.Skipf("kafka unreachable, run `docker compose up -d`: %v", err)
	}

	db, err := sql.Open("pgx", dsn())
	if err != nil {
		t.Fatalf("open verification connection: %v", err)
	}
	t.Cleanup(func() { db.Close() })

	// A run-scoped session id keeps assertions independent of whatever else is
	// already in the topic or the table.
	runID := time.Now().UnixNano()
	sessionID := fmt.Sprintf("sess_it_%d", runID)
	batch := makeBatch(runID, sessionID)

	t.Cleanup(func() {
		if _, err := db.Exec(`DELETE FROM click_events WHERE session_id = $1`, sessionID); err != nil {
			t.Logf("cleanup failed for %s: %v", sessionID, err)
		}
	})

	// A fresh group id means this consumer reads the topic from the beginning.
	// Pre-existing messages are deliberately tolerated: assertions are scoped to
	// this run's session id, and replaying old events only exercises dedup.
	consumer := worker.NewKafkaConsumer(
		[]string{brokerAddr()},
		model.TopicEvents,
		fmt.Sprintf("integration-test-%d", runID),
	)

	consumerCtx, stopConsumer := context.WithCancel(ctx)
	defer stopConsumer()

	consumerDone := make(chan error, 1)
	go func() {
		consumerDone <- consumer.Run(consumerCtx, func(ctx context.Context, e model.ClickEvent) error {
			if err := e.Validate(); err != nil {
				return fmt.Errorf("invalid event %q: %w", e.EventID, err)
			}
			_, err := eventStore.Store(ctx, e)
			if err != nil && store.IsRetryable(err) {
				return fmt.Errorf("%w: %w", worker.ErrRetryable, err)
			}
			return err
		})
	}()

	defer func() {
		stopConsumer()
		consumer.Close()
		select {
		case err := <-consumerDone:
			if err != nil {
				t.Errorf("consumer returned an error on shutdown: %v", err)
			}
		case <-time.After(10 * time.Second):
			t.Error("consumer did not shut down within 10s")
		}
	}()

	srv := httptest.NewServer(routes(publisher))
	defer srv.Close()

	// --- first delivery -----------------------------------------------------
	postBatch(t, srv.URL, batch)
	waitForCount(t, db, sessionID, len(batch))

	// --- redelivery: the dedup guarantee ------------------------------------
	postBatch(t, srv.URL, batch)

	// Give the worker time to consume and attempt the duplicate inserts, so the
	// assertion below observes a settled state rather than an unprocessed one.
	time.Sleep(5 * time.Second)

	got := countRows(t, db, sessionID)
	if got != len(batch) {
		t.Fatalf("after posting the same batch twice: got %d rows, want %d — dedup on event_id is not holding", got, len(batch))
	}

	// --- the element_id decision (data-model.md §5.2) -----------------------
	var nulls, empties int
	err = db.QueryRow(`
		SELECT count(*) FILTER (WHERE element_id IS NULL),
		       count(*) FILTER (WHERE element_id = '')
		FROM click_events WHERE session_id = $1`, sessionID).Scan(&nulls, &empties)
	if err != nil {
		t.Fatalf("element_id query: %v", err)
	}
	if nulls != 0 {
		t.Errorf("got %d NULL element_id rows, want 0 — an absent element must be stored as the empty string", nulls)
	}
	if empties != 1 {
		t.Errorf("got %d empty-string element_id rows, want 1 (the page_view)", empties)
	}
}

// routes mirrors cmd/api's wiring so the test exercises the real handler stack.
func routes(pub *ingest.KafkaPublisher) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /v1/events", ingest.NewHandler(pub).ServeEvents)
	mux.HandleFunc("GET /v1/healthz", ingest.NewHealthHandler(pub).ServeHealthz)
	return mux
}

func makeBatch(runID int64, sessionID string) []model.ClickEvent {
	occurred := time.Now().UTC().Truncate(time.Second)
	return []model.ClickEvent{
		{
			EventID:    fmt.Sprintf("%08x-0000-4000-8000-%012d", uint32(runID), 1),
			Type:       model.EventClick,
			ElementID:  "buy-now-button",
			PageURL:    "https://shop.example.com/product/42",
			SessionID:  sessionID,
			OccurredAt: occurred,
		},
		{
			// No element: exercises the empty-string decision.
			EventID:    fmt.Sprintf("%08x-0000-4000-8000-%012d", uint32(runID), 2),
			Type:       model.EventPageView,
			PageURL:    "https://shop.example.com/product/42",
			SessionID:  sessionID,
			OccurredAt: occurred.Add(time.Second),
		},
		{
			EventID:    fmt.Sprintf("%08x-0000-4000-8000-%012d", uint32(runID), 3),
			Type:       model.EventScroll,
			ElementID:  "footer",
			PageURL:    "https://shop.example.com/",
			SessionID:  sessionID,
			OccurredAt: occurred.Add(2 * time.Second),
		},
	}
}

func postBatch(t *testing.T, baseURL string, batch []model.ClickEvent) {
	t.Helper()

	body, err := json.Marshal(batch)
	if err != nil {
		t.Fatalf("marshal batch: %v", err)
	}

	resp, err := http.Post(baseURL+"/v1/events", "application/json", bytes.NewReader(body))
	if err != nil {
		t.Fatalf("POST /v1/events: %v", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusAccepted {
		t.Fatalf("POST /v1/events: got %d, want %d", resp.StatusCode, http.StatusAccepted)
	}

	var accepted struct {
		Accepted int `json:"accepted"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&accepted); err != nil {
		t.Fatalf("decode response: %v", err)
	}
	if accepted.Accepted != len(batch) {
		t.Fatalf(`got {"accepted":%d}, want %d`, accepted.Accepted, len(batch))
	}
}

func countRows(t *testing.T, db *sql.DB, sessionID string) int {
	t.Helper()

	var n int
	if err := db.QueryRow(`SELECT count(*) FROM click_events WHERE session_id = $1`, sessionID).Scan(&n); err != nil {
		t.Fatalf("count rows: %v", err)
	}
	return n
}

func waitForCount(t *testing.T, db *sql.DB, sessionID string, want int) {
	t.Helper()

	deadline := time.Now().Add(settleTimeout)
	for time.Now().Before(deadline) {
		if got := countRows(t, db, sessionID); got >= want {
			return
		}
		time.Sleep(500 * time.Millisecond)
	}

	t.Fatalf("timed out after %s waiting for %d rows in session %s (got %d)",
		settleTimeout, want, sessionID, countRows(t, db, sessionID))
}

// TestStoreDeduplicates asserts ON CONFLICT DO NOTHING semantics directly.
//
// TestPipelineEndToEnd's row count alone does not prove this: without the
// ON CONFLICT clause a duplicate insert would raise a unique-violation, which
// IsRetryable classifies as permanent, so the worker would log-and-skip it and
// the row count would still be correct. That would be the right outcome reached
// by the wrong mechanism — an error path standing in for a designed one. This
// test fails if the clause is removed.
func TestStoreDeduplicates(t *testing.T) {
	ctx := context.Background()

	eventStore, err := store.NewPostgresStore(ctx, dsn())
	if err != nil {
		t.Skipf("postgres unreachable, run `docker compose up -d`: %v", err)
	}
	t.Cleanup(func() { eventStore.Close() })

	runID := time.Now().UnixNano()
	sessionID := fmt.Sprintf("sess_dedup_%d", runID)
	event := makeBatch(runID, sessionID)[0]
	event.ReceivedAt = time.Now().UTC()

	db, err := sql.Open("pgx", dsn())
	if err != nil {
		t.Fatalf("open verification connection: %v", err)
	}
	t.Cleanup(func() {
		db.Exec(`DELETE FROM click_events WHERE session_id = $1`, sessionID)
		db.Close()
	})

	inserted, err := eventStore.Store(ctx, event)
	if err != nil {
		t.Fatalf("first Store: unexpected error: %v", err)
	}
	if !inserted {
		t.Fatal("first Store: got inserted=false, want true")
	}

	inserted, err = eventStore.Store(ctx, event)
	if err != nil {
		t.Fatalf("second Store: a duplicate must not be an error, got: %v", err)
	}
	if inserted {
		t.Error("second Store: got inserted=true, want false — the duplicate was not absorbed by ON CONFLICT")
	}

	if got := countRows(t, db, sessionID); got != 1 {
		t.Errorf("got %d rows for a twice-stored event, want 1", got)
	}
}

// Package store persists ClickEvents to PostgreSQL.
//
// All database access lives behind the EventStore interface (ADR-0007), using
// database/sql with the pgx stdlib adapter and no ORM. The single write path is
// an upsert keyed on event_id, which is what makes ADR-0003's at-least-once
// delivery safe: a redelivered message inserts nothing instead of duplicating.
package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	// Registers the "pgx" driver with database/sql. Imported for its init side
	// effect only — nothing in this package references it by name.
	_ "github.com/jackc/pgx/v5/stdlib"

	"github.com/leedeen01/CustomerAnalytics/internal/model"
)

// EventStore persists click events.
type EventStore interface {
	// Store writes one event, deduplicating on event_id.
	//
	// Contract:
	//   - inserted reports whether a new row was written. false with a nil error
	//     means the event was already present — that is the at-least-once design
	//     working as intended (ADR-0003), never an error.
	//   - A non-nil error may be transient (the database is unreachable) or
	//     permanent (the row violates the schema). Use IsRetryable to tell them
	//     apart; the caller must not commit a Kafka offset for a transient one.
	Store(ctx context.Context, e model.ClickEvent) (inserted bool, err error)
}

// insertEvent relies on the click_events primary key for deduplication.
// An absent element_id is written as the empty string, never NULL, and the
// column is NOT NULL DEFAULT to enforce it — see data-model.md §5.2.
const insertEvent = `
INSERT INTO click_events (event_id, type, element_id, page_url, session_id, occurred_at, received_at)
VALUES ($1, $2, $3, $4, $5, $6, $7)
ON CONFLICT (event_id) DO NOTHING`

const pingTimeout = 5 * time.Second

type PostgresStore struct {
	db *sql.DB
}

// NewPostgresStore opens the pool and verifies the database is actually
// reachable. sql.Open alone does not connect, so a bad DSN or a stopped
// database would otherwise stay invisible until the first event arrived.
func NewPostgresStore(ctx context.Context, dsn string) (*PostgresStore, error) {
	db, err := sql.Open("pgx", dsn)
	if err != nil {
		return nil, fmt.Errorf("open database: %w", err)
	}

	// One sequential worker needs very few connections; the default max is
	// unlimited, which Postgres would eventually refuse.
	db.SetMaxOpenConns(4)
	db.SetMaxIdleConns(2)
	db.SetConnMaxLifetime(30 * time.Minute)

	pingCtx, cancel := context.WithTimeout(ctx, pingTimeout)
	defer cancel()

	if err := db.PingContext(pingCtx); err != nil {
		db.Close()
		return nil, fmt.Errorf("ping database: %w", err)
	}

	return &PostgresStore{db: db}, nil
}

func (s *PostgresStore) Store(ctx context.Context, e model.ClickEvent) (bool, error) {
	res, err := s.db.ExecContext(ctx, insertEvent,
		e.EventID,
		string(e.Type),
		e.ElementID,
		e.PageURL,
		e.SessionID,
		e.OccurredAt,
		e.ReceivedAt,
	)
	if err != nil {
		return false, fmt.Errorf("insert click event %q: %w", e.EventID, err)
	}

	n, err := res.RowsAffected()
	if err != nil {
		return false, fmt.Errorf("rows affected for click event %q: %w", e.EventID, err)
	}

	return n > 0, nil
}

func (s *PostgresStore) Close() error {
	if s.db != nil {
		return s.db.Close()
	}
	return nil
}

// IsRetryable reports whether err is worth attempting again with the same event.
//
// The dividing line is whether Postgres answered. A PgError means the server
// received the statement and rejected it, so the same statement will be rejected
// again — a constraint violation or a typo is permanent. Anything else (dial
// failure, connection reset, cancelled context) means we never got an answer,
// and the event should be retried rather than dropped.
//
// The exceptions are server errors that describe a temporary condition:
// connection-exception (class 08), resource exhaustion, shutdown in progress,
// and serialization/deadlock failures.
func IsRetryable(err error) bool {
	if err == nil {
		return false
	}

	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) {
		switch pgErr.Code {
		case "40001", // serialization_failure
			"40P01", // deadlock_detected
			"53300", // too_many_connections
			"57P01", // admin_shutdown
			"57P03", // cannot_connect_now
			"55P03": // lock_not_available
			return true
		}
		return strings.HasPrefix(pgErr.Code, "08") // connection exception
	}

	return true
}

// RedactDSN returns dsn with any password replaced, so a startup config line can
// be logged without leaking the credential.
func RedactDSN(dsn string) string {
	at := strings.LastIndex(dsn, "@")
	if at < 0 {
		return dsn
	}
	scheme := strings.Index(dsn, "://")
	if scheme < 0 || scheme+3 > at {
		return dsn
	}
	userinfo := dsn[scheme+3 : at]
	colon := strings.Index(userinfo, ":")
	if colon < 0 {
		return dsn
	}
	return dsn[:scheme+3] + userinfo[:colon] + ":****" + dsn[at:]
}

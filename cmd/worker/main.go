package main

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/leedeen01/CustomerAnalytics/internal/logging"
	"github.com/leedeen01/CustomerAnalytics/internal/model"
	"github.com/leedeen01/CustomerAnalytics/internal/store"
	"github.com/leedeen01/CustomerAnalytics/internal/worker"
)

const defaultDSN = "postgres://app_user:app_password@localhost:5432/app_db?sslmode=disable"

func main() {
	logging.Setup("worker")

	if err := run(); err != nil {
		slog.Error("worker terminated unexpectedly", slog.Any("error", err))
		os.Exit(1)
	}
}

func run() error {
	brokerEnv := os.Getenv("KAFKA_BROKERS")
	if brokerEnv == "" {
		brokerEnv = "localhost:9094"
	}
	brokers := strings.Split(brokerEnv, ",")

	groupID := os.Getenv("KAFKA_GROUP_ID")
	if groupID == "" {
		groupID = "customer-analytics-worker-group"
	}

	dsn := os.Getenv("DATABASE_URL")
	if dsn == "" {
		dsn = defaultDSN
	}

	topic := model.TopicEvents

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	slog.Info("connecting to database", slog.String("dsn", store.RedactDSN(dsn)))
	eventStore, err := store.NewPostgresStore(ctx, dsn)
	if err != nil {
		return fmt.Errorf("database unavailable: %w", err)
	}
	defer func() {
		slog.Info("closing database pool")
		if err := eventStore.Close(); err != nil {
			slog.Error("failed to close database pool", slog.Any("error", err))
		}
	}()

	slog.Info("initializing kafka consumer",
		slog.Any("brokers", brokers),
		slog.String("topic", topic),
		slog.String("group_id", groupID))
	consumer := worker.NewKafkaConsumer(brokers, topic, groupID)
	defer func() {
		slog.Info("closing kafka consumer reader")
		if err := consumer.Close(); err != nil {
			slog.Error("failed to close kafka consumer", slog.Any("error", err))
		}
	}()

	slog.Info("starting worker loop, waiting for events")

	err = consumer.Run(ctx, func(ctx context.Context, event model.ClickEvent) error {
		// A well-formed message carrying content the model rejects can never
		// succeed, so it is deliberately not marked retryable.
		if err := event.Validate(); err != nil {
			return fmt.Errorf("data contract violation for event %q: %w", event.EventID, err)
		}

		inserted, err := eventStore.Store(ctx, event)
		if err != nil {
			if store.IsRetryable(err) {
				return fmt.Errorf("%w: %w", worker.ErrRetryable, err)
			}
			return err
		}

		if !inserted {
			slog.Info("event already stored, deduplicated",
				slog.String("event_id", event.EventID),
				slog.String("session_id", event.SessionID))
			return nil
		}

		slog.Info("event stored",
			slog.String("event_id", event.EventID),
			slog.String("type", string(event.Type)),
			slog.String("session_id", event.SessionID),
			slog.String("page_url", event.PageURL),
			slog.String("occurred_at", event.OccurredAt.Format(time.RFC3339)),
			slog.String("received_at", event.ReceivedAt.Format(time.RFC3339)))

		return nil
	})

	if err != nil {
		return fmt.Errorf("consumer runtime error: %w", err)
	}

	slog.Info("worker shut down cleanly")
	return nil
}

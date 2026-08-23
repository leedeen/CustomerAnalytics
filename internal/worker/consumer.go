package worker

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"time"

	"github.com/leedeen01/CustomerAnalytics/internal/model"
	"github.com/segmentio/kafka-go"
)

const maxLogRawBytes = 512

// Backoff bounds for retrying a message whose handler failed transiently.
const (
	retryBackoffMin = 500 * time.Millisecond
	retryBackoffMax = 30 * time.Second
)

// Grace periods for work that must survive shutdown. Once a handler or a commit
// has started, cancelling it would either lose the write or lose the record that
// the write happened, so both are detached from the shutdown signal and bounded
// by a timeout instead.
const (
	handleGrace = 15 * time.Second
	commitGrace = 5 * time.Second
)

// detach returns a context that ignores parent's cancellation but expires after
// timeout. Shutdown therefore stops new work from starting without aborting work
// already underway.
func detach(parent context.Context, timeout time.Duration) (context.Context, context.CancelFunc) {
	return context.WithTimeout(context.WithoutCancel(parent), timeout)
}

// ErrRetryable marks a handler failure that may succeed if the same event is
// processed again — a database outage being the motivating case. Run responds by
// retrying the same message with backoff and leaving its offset uncommitted, so
// the event is never marked done on the strength of a failure.
//
// Handlers signal it by wrapping:
//
//	return fmt.Errorf("%w: %w", worker.ErrRetryable, err)
//
// Anything not wrapped this way is treated as permanent: the message is logged
// and skipped, because retrying it forever would block the partition.
var ErrRetryable = errors.New("retryable handler failure")

type EventConsumer interface {
	// Run continuously polls messages from Kafka, unmarshals them into
	// model.ClickEvent, and invokes handle for processing.
	//
	// Contract:
	//   - Blocks until ctx is cancelled or the underlying reader is closed,
	//     returning nil in both cases.
	//   - An offset is committed only once its message is finished with. A
	//     message that cannot ever succeed (unparseable bytes, a permanent
	//     handler error) is logged and committed so the partition keeps moving.
	//     A message whose handler fails with ErrRetryable is retried in place and
	//     its offset is left uncommitted, so shutting down mid-retry redelivers
	//     it on the next run rather than losing it.
	//   - On shutdown, a message already being handled is allowed to finish and
	//     its offset is committed, both on contexts detached from ctx so the
	//     signal cannot abort a write or lose the record of one. Shutdown while
	//     waiting to retry stops instead, leaving the message for the next run.
	//   - Returns a non-nil error only on unrecoverable, non-shutdown reader
	//     failures.
	Run(ctx context.Context, handle func(context.Context, model.ClickEvent) error) error
}

type KafkaConsumer struct {
	reader *kafka.Reader
}

func NewKafkaConsumer(brokers []string, topic, groupID string) *KafkaConsumer {
	reader := kafka.NewReader(kafka.ReaderConfig{
		Brokers:  brokers,
		Topic:    topic,
		GroupID:  groupID,
		MaxBytes: 10e6, // 10MB
	})

	return &KafkaConsumer{
		reader: reader,
	}
}

func (c *KafkaConsumer) Run(ctx context.Context, handle func(context.Context, model.ClickEvent) error) error {
	for {
		msg, err := c.reader.FetchMessage(ctx)
		if err != nil {
			if errors.Is(err, context.Canceled) || errors.Is(ctx.Err(), context.Canceled) || errors.Is(err, io.EOF) {
				return nil
			}
			return fmt.Errorf("failed to fetch message from kafka: %w", err)
		}

		done, err := c.deliver(ctx, msg, handle)
		if err != nil {
			return err
		}
		if !done {
			// Shutdown interrupted a retry. The offset stays uncommitted so the
			// broker redelivers this message to the next run.
			return nil
		}

		c.commit(ctx, msg)
	}
}

// deliver decodes msg and runs handle against it, retrying transient failures in
// place. It reports whether the message is finished with — that is, whether its
// offset may now be committed.
//
// Retrying in place matters: FetchMessage advances the reader's own cursor, so
// simply declining to commit would move on to the next message rather than
// redelivering this one. Uncommitted is not the same as unconsumed.
func (c *KafkaConsumer) deliver(ctx context.Context, msg kafka.Message, handle func(context.Context, model.ClickEvent) error) (bool, error) {
	var event model.ClickEvent
	if err := json.Unmarshal(msg.Value, &event); err != nil {
		slog.Warn("skipping unparseable message",
			slog.Int("partition", msg.Partition),
			slog.Int64("offset", msg.Offset),
			slog.String("raw", truncateBytes(msg.Value, maxLogRawBytes)),
			slog.Any("error", err))
		return true, nil // never going to parse; commit and move on
	}

	backoff := retryBackoffMin
	for attempt := 1; ; attempt++ {
		// Detached: a shutdown arriving mid-write lets that write finish, which
		// is what "finish the current message" means. Between attempts we do
		// honour ctx and stop.
		handleCtx, cancel := detach(ctx, handleGrace)
		err := handle(handleCtx, event)
		cancel()

		if err == nil {
			return true, nil
		}

		if !errors.Is(err, ErrRetryable) {
			slog.Error("skipping message after permanent handler failure",
				slog.Int("partition", msg.Partition),
				slog.Int64("offset", msg.Offset),
				slog.Any("error", err))
			return true, nil // retrying cannot help; commit so the partition keeps moving
		}

		slog.Warn("retryable failure, offset left uncommitted",
			slog.Int("attempt", attempt),
			slog.Duration("retry_in", backoff),
			slog.Int("partition", msg.Partition),
			slog.Int64("offset", msg.Offset),
			slog.Any("error", err))

		select {
		case <-ctx.Done():
			return false, nil
		case <-time.After(backoff):
		}

		if backoff *= 2; backoff > retryBackoffMax {
			backoff = retryBackoffMax
		}
	}
}

// commit records that msg is finished with. It runs on a detached context: by
// the time we get here the event is already durable in Postgres, and losing the
// commit to a shutdown would replay an event we have provably stored.
func (c *KafkaConsumer) commit(ctx context.Context, msg kafka.Message) {
	commitCtx, cancel := detach(ctx, commitGrace)
	defer cancel()

	if err := c.reader.CommitMessages(commitCtx, msg); err != nil {
		slog.Error("failed to commit message offset",
			slog.Int("partition", msg.Partition),
			slog.Int64("offset", msg.Offset),
			slog.Any("error", err))
	}
}

func (c *KafkaConsumer) Close() error {
	if c.reader != nil {
		return c.reader.Close()
	}
	return nil
}

func truncateBytes(b []byte, limit int) string {
	if len(b) <= limit {
		return string(b)
	}
	return string(b[:limit]) + "...[truncated]"
}

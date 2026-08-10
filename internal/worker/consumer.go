package worker

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"

	"github.com/leedeen01/CustomerAnalytics/internal/model"
	"github.com/segmentio/kafka-go"
)

const maxLogRawBytes = 512

type EventConsumer interface {
	// Run continuously polls messages from Kafka, unmarshals them into model.ClickEvent,
	// and invokes handle for processing.
	//
	// Contract:
	// - Blocks until ctx is cancelled or Close() is called on the underlying reader, returning nil in both cases.
	// - If unmarshaling fails or handle returns an error, the error is logged, the message offset
	//   is committed to avoid partition blocking, and processing continues with the next message.
	// - Returns a non-nil error only on unrecoverable, non-shutdown reader failures.
	Run(ctx context.Context, handle func(model.ClickEvent) error) error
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

func (c *KafkaConsumer) Run(ctx context.Context, handle func(model.ClickEvent) error) error {
	for {
		msg, err := c.reader.FetchMessage(ctx)
		if err != nil {
			if errors.Is(err, context.Canceled) || errors.Is(ctx.Err(), context.Canceled) || errors.Is(err, io.EOF) {
				return nil
			}
			return fmt.Errorf("failed to fetch message from kafka: %w", err)
		}

		var event model.ClickEvent
		if err := json.Unmarshal(msg.Value, &event); err != nil {
			rawSnippet := truncateBytes(msg.Value, maxLogRawBytes)
			log.Printf("[WARN] Failed to unmarshal message (partition: %d, offset: %d, raw: %s): %v",
				msg.Partition, msg.Offset, rawSnippet, err)

			if commitErr := c.reader.CommitMessages(ctx, msg); commitErr != nil {
				log.Printf("[ERROR] Failed to commit offset after unmarshal error (partition: %d, offset: %d): %v",
					msg.Partition, msg.Offset, commitErr)
			}
			continue
		}

		if err := handle(event); err != nil {
			log.Printf("[ERROR] Handler returned error processing event (partition: %d, offset: %d): %v",
				msg.Partition, msg.Offset, err)

			if commitErr := c.reader.CommitMessages(ctx, msg); commitErr != nil {
				log.Printf("[ERROR] Failed to commit offset after handler error (partition: %d, offset: %d): %v",
					msg.Partition, msg.Offset, commitErr)
			}
			continue
		}

		if err := c.reader.CommitMessages(ctx, msg); err != nil {
			log.Printf("[ERROR] Failed to commit message offset (partition: %d, offset: %d): %v",
				msg.Partition, msg.Offset, err)
		}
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

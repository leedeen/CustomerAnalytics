package ingest

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/leedeen01/CustomerAnalytics/internal/model"
	"github.com/segmentio/kafka-go"
)

const TopicEvents = "click-events"

type EventPublisher interface {
	Publish(ctx context.Context, e model.ClickEvent) error
}

type KafkaPublisher struct {
	writer *kafka.Writer
}

func NewKafkaPublisher(brokers []string, topic string) *KafkaPublisher {
	writer := &kafka.Writer{
		Addr:         kafka.TCP(brokers...),
		Topic:        topic,
		Balancer:     &kafka.Hash{}, // Guarantees key-based partition routing
		BatchTimeout: 10 * time.Millisecond,
		Async:        false, // Synchronous by default for reliable delivery
		RequiredAcks: kafka.RequireAll,
	}

	return &KafkaPublisher{
		writer: writer,
	}
}

func (p *KafkaPublisher) Publish(ctx context.Context, e model.ClickEvent) error {
	payload, err := json.Marshal(e)
	if err != nil {
		return fmt.Errorf("failed to marshal click event: %w", err)
	}

	msg := kafka.Message{
		Key:   []byte(e.SessionID),
		Value: payload,
		Time:  e.ReceivedAt,
	}

	if err := p.writer.WriteMessages(ctx, msg); err != nil {
		return fmt.Errorf("failed to publish message to kafka: %w", err)
	}

	return nil
}

func (p *KafkaPublisher) Close() error {
	if p.writer != nil {
		return p.writer.Close()
	}
	return nil
}

type StubPublisher struct { /* maybe a *slog.Logger later */
}

func (p StubPublisher) Publish(ctx context.Context, e model.ClickEvent) error {
	fmt.Printf("StubPublisher: publishing event: %+v\n", e)
	return nil
}

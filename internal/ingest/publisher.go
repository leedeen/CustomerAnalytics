package ingest

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/leedeen01/CustomerAnalytics/internal/model"
	"github.com/segmentio/kafka-go"
)

type EventPublisher interface {
	Publish(ctx context.Context, e model.ClickEvent) error
}

type KafkaPublisher struct {
	writer  *kafka.Writer
	brokers []string
}

// pingTimeout bounds the health check's broker dial. It is deliberately short:
// a load balancer gives up on a probe long before Writer.MaxAttempts finishes
// its ~7s retry budget, so the health check must not share that path.
const pingTimeout = 2 * time.Second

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
		writer:  writer,
		brokers: brokers,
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

// Ping reports whether any broker is reachable, using a single short-lived dial
// rather than a write. It answers the question a health probe actually asks —
// "can this instance reach Kafka right now?" — without the retry budget that
// makes a failed publish take seconds to report.
func (p *KafkaPublisher) Ping(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, pingTimeout)
	defer cancel()

	var lastErr error
	for _, broker := range p.brokers {
		conn, err := kafka.DialContext(ctx, "tcp", broker)
		if err != nil {
			lastErr = err
			continue
		}
		defer conn.Close()

		// A dial alone only proves something is listening; asking for metadata
		// proves it is a broker that can answer.
		if _, err := conn.Brokers(); err != nil {
			lastErr = err
			continue
		}
		return nil
	}

	if lastErr == nil {
		lastErr = errors.New("no brokers configured")
	}
	return fmt.Errorf("kafka unreachable: %w", lastErr)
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

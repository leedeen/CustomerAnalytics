package main

import (
	"context"
	"fmt"
	"log"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/leedeen01/CustomerAnalytics/internal/model"
	"github.com/leedeen01/CustomerAnalytics/internal/worker"
)

func main() {
	if err := run(); err != nil {
		log.Printf("[FATAL] Worker terminated unexpectedly: %v", err)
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

	topic := model.TopicEvents

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	log.Printf("Initializing Kafka consumer... Brokers: %v, Topic: %s, GroupID: %s", brokers, topic, groupID)
	consumer := worker.NewKafkaConsumer(brokers, topic, groupID)
	defer func() {
		log.Println("Closing Kafka consumer reader...")
		if err := consumer.Close(); err != nil {
			log.Printf("[ERROR] Failed to close Kafka consumer: %v", err)
		}
	}()

	log.Println("Starting worker loop. Waiting for events...")

	err := consumer.Run(ctx, func(event model.ClickEvent) error {
		if err := event.Validate(); err != nil {
			return fmt.Errorf("data contract violation for event ID '%s': %w", event.EventID, err)
		}

		// Log business attributes including server-stamped ReceivedAt
		log.Printf("[EVENT] ID=%s Type=%s Session=%s URL=%s OccurredAt=%s ReceivedAt=%s",
			event.EventID,
			event.Type,
			event.SessionID,
			event.PageURL,
			event.OccurredAt.Format(time.RFC3339),
			event.ReceivedAt.Format(time.RFC3339),
		)

		return nil
	})

	if err != nil {
		return fmt.Errorf("consumer runtime error: %w", err)
	}

	log.Println("Worker shut down cleanly.")
	return nil
}

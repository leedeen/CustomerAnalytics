package main

import (
	"log"
	"net/http"
	"os"
	"strings"

	"github.com/leedeen01/CustomerAnalytics/internal/ingest"
	"github.com/leedeen01/CustomerAnalytics/internal/model"
)

func main() {
	brokerEnv := os.Getenv("KAFKA_BROKERS")
	if brokerEnv == "" {
		brokerEnv = "localhost:9094"
	}
	brokers := strings.Split(brokerEnv, ",")

	topic := model.TopicEvents

	log.Printf("Starting ingest server... Target brokers: %v, Topic: %s", brokers, topic)
	pub := ingest.NewKafkaPublisher(brokers, topic)
	defer func() {
		if err := pub.Close(); err != nil {
			log.Printf("failed to close Kafka publisher: %v", err)
		}
	}()
	h := ingest.NewHandler(pub) // inject it into the clerk

	mux := http.NewServeMux()
	mux.HandleFunc("POST /v1/events", h.ServeEvents) // Go 1.22+ method pattern
	log.Println("Starting server on :8080")
	err := http.ListenAndServe(":8080", mux)
	if err != nil {
		panic(err)
	}
}

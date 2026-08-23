package main

import (
	"log/slog"
	"net/http"
	"os"
	"strings"

	"github.com/leedeen01/CustomerAnalytics/internal/ingest"
	"github.com/leedeen01/CustomerAnalytics/internal/logging"
	"github.com/leedeen01/CustomerAnalytics/internal/model"
)

func main() {
	logging.Setup("api")

	if err := run(); err != nil {
		slog.Error("api terminated unexpectedly", slog.Any("error", err))
		os.Exit(1)
	}
}

func run() error {
	brokerEnv := os.Getenv("KAFKA_BROKERS")
	if brokerEnv == "" {
		brokerEnv = "localhost:9094"
	}
	brokers := strings.Split(brokerEnv, ",")

	topic := model.TopicEvents

	slog.Info("starting ingest server",
		slog.Any("brokers", brokers),
		slog.String("topic", topic))
	pub := ingest.NewKafkaPublisher(brokers, topic)
	defer func() {
		if err := pub.Close(); err != nil {
			slog.Error("failed to close kafka publisher", slog.Any("error", err))
		}
	}()
	h := ingest.NewHandler(pub) // inject it into the clerk

	health := ingest.NewHealthHandler(pub)

	mux := http.NewServeMux()
	mux.HandleFunc("POST /v1/events", h.ServeEvents) // Go 1.22+ method pattern
	mux.HandleFunc("GET /v1/healthz", health.ServeHealthz)

	addr := os.Getenv("API_ADDR")
	if addr == "" {
		addr = ":8080"
	}

	slog.Info("listening", slog.String("addr", addr))
	return http.ListenAndServe(addr, mux)
}

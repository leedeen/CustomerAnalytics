package ingest

import (
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
)

// BrokerPinger reports whether Kafka is currently reachable. The health handler
// depends on this rather than on *KafkaPublisher directly, so a test can report
// either state without a broker — the same interface-at-the-boundary pattern
// that EventPublisher uses.
type BrokerPinger interface {
	Ping(ctx context.Context) error
}

// HealthHandler answers GET /v1/healthz per api-contract.md §4.
type HealthHandler struct {
	broker BrokerPinger
}

func NewHealthHandler(broker BrokerPinger) *HealthHandler {
	if broker == nil {
		panic("ingest: BrokerPinger cannot be nil")
	}
	return &HealthHandler{broker: broker}
}

func (h *HealthHandler) ServeHealthz(w http.ResponseWriter, r *http.Request) {
	status := http.StatusOK
	body := map[string]string{"status": "ok"}

	if err := h.broker.Ping(r.Context()); err != nil {
		slog.Warn("health check degraded", slog.Any("error", err))
		status = http.StatusServiceUnavailable
		body = map[string]string{"status": "degraded"}
	}

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)

	if err := json.NewEncoder(w).Encode(body); err != nil {
		slog.Error("failed to encode health response", slog.Any("error", err))
	}
}

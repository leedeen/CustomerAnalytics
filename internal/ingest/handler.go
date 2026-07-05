package ingest

import (
	"encoding/json"
	"errors"
	"log"
	"mime"
	"net/http"
	"time"

	"github.com/leedeen01/CustomerAnalytics/internal/model"
)

// The clerk holds the contract, never a Kafka client.
type Handler struct {
	pub EventPublisher
}

func NewHandler(pub EventPublisher) *Handler {
	if pub == nil {
		panic("ingest: EventPublisher cannot be nil")
	}
	// return a *Handler with pub stored
	return &Handler{pub: pub}
}

func (h *Handler) ServeEvents(w http.ResponseWriter, r *http.Request) {
	// 1. Content-Type application/json?        else 415   (mime.ParseMediaType)
	ct := r.Header.Get("Content-Type")
	mediatype, _, err := mime.ParseMediaType(ct)

	if err != nil || mediatype != "application/json" {
		http.Error(w, "Unsupported Media Type: Content-Type must be application/json", http.StatusUnsupportedMediaType)
		return
	}

	// 2. r.Body = http.MaxBytesReader(...1MB)   then decode array; over cap → 413
	r.Body = http.MaxBytesReader(w, r.Body, 1<<20) // 1MB

	// 3. array non-empty and len <= 500?        else 400
	var payload []model.ClickEvent
	err = json.NewDecoder(r.Body).Decode(&payload)
	if err != nil {
		var maxBytesErr *http.MaxBytesError
		if errors.As(err, &maxBytesErr) {
			http.Error(w, "Payload too large: limit is 1MB", http.StatusRequestEntityTooLarge) // 413
			return
		}

		// Otherwise, it was just bad JSON (Step 3/4 context)
		http.Error(w, "Bad request: malformed JSON", http.StatusBadRequest) // 400
		return
	}
	if len(payload) == 0 || len(payload) > 500 {
		http.Error(w, "Bad request: payload must contain 1 to 500 events", http.StatusBadRequest) // 400
		return
	}

	// 4. (validation gap — #004)

	// 5. stamp received_at on each event        (server time, now)
	receivedAt := time.Now()
	for i := range payload {
		payload[i].ReceivedAt = &receivedAt

		// 6. for each event: h.pub.Publish(...)     any err → 503, stop
		err := h.pub.Publish(r.Context(), payload[i])
		if err != nil {
			log.Printf("error publishing event: %v", err)
			http.Error(w, "Service Unavailable", http.StatusServiceUnavailable)
			return
		}
	}

	// 7. respond 202 {"accepted": N}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusAccepted) // 202
	// Create an anonymous struct to represent {"accepted": N}
	response := struct {
		Accepted int `json:"accepted"`
	}{
		Accepted: len(payload),
	}

	// Encode the struct directly into the response writer
	if err := json.NewEncoder(w).Encode(response); err != nil {
		// This log handles the rare case where encoding fails after headers are sent
		log.Printf("failed to encode response payload: %v", err)
	}
}

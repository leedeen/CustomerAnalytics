package ingest

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/leedeen01/CustomerAnalytics/internal/model"
	// TODO(you): you'll need more — strings/bytes for bodies, encoding/json
	// decode the response, context + your model package for the fakes.
)

// --- Fake 1: records what it was handed (for the happy path + 503 assertions) ---
type recordingPublisher struct {
	// TODO(you): what do you need to remember to assert "N events arrived,
	// each stamped UTC"? A slice of the events it saw is a good start.
	saw []model.ClickEvent
}

func (p *recordingPublisher) Publish(ctx context.Context, e model.ClickEvent) error {
	// TODO(you): append the event, return nil
	p.saw = append(p.saw, e)
	return nil
}

// --- Fake 2: fails after k successful publishes (for the 503 / partial-batch row) ---
type failingPublisher struct {
	failAfter int
	saw       []model.ClickEvent
	// TODO(you): a counter, and probably embed/record like Fake 1 so you can
	//	assert "exactly failAfter events were published before the error"
}

func (p *failingPublisher) Publish(ctx context.Context, e model.ClickEvent) error {
	// TODO(you): count; once count > failAfter, return an error; else record + nil
	if len(p.saw) >= p.failAfter {
		return fmt.Errorf("simulated failure after %d events", p.failAfter)
	}
	p.saw = append(p.saw, e)
	return nil
}

func TestServeEvents(t *testing.T) {
	tests := []struct {
		name        string
		contentType string
		body        string         // raw request body; some rows want invalid JSON
		pub         EventPublisher // pick the right fake per row
		wantStatus  int
	}{
		{
			name:        "wrong content-type",
			contentType: "text/plain",
			body:        `[]`,
			pub:         &recordingPublisher{},
			wantStatus:  http.StatusUnsupportedMediaType, // 415
		},
		{
			name:        "malformed json",
			contentType: "application/json",
			body:        `{not json`,
			pub:         &recordingPublisher{},
			wantStatus:  http.StatusBadRequest, // 400
		},
		{
			name:        "empty array",
			contentType: "application/json",
			body:        `[]`,
			pub:         &recordingPublisher{},
			wantStatus:  http.StatusBadRequest, // 400
		},
		{
			name:        "valid batch",
			contentType: "application/json",
			body:        `[{"event_id":"5f9c2b7e-3a1d-4e8b-9c6a-2f0d4b8e1a37","type":"page_view","element_id":"button-123","page_url":"https://example.com/page","session_id":"session-456","occurred_at":"2026-07-15T00:00:00Z"}]`,
			pub:         &recordingPublisher{},
			wantStatus:  http.StatusAccepted, // 202
		},
		{
			name:        "failing publisher",
			contentType: "application/json",
			body:        `[{"event_id":"5f9c2b7e-3a1d-4e8b-9c6a-2f0d4b8e1a37","type":"page_view","element_id":"button-123","page_url":"https://example.com/page","session_id":"session-456","occurred_at":"2026-07-15T00:00:00Z"}]`,
			pub:         &failingPublisher{},
			wantStatus:  http.StatusServiceUnavailable, // 503
		},
		{
			name:        "too many events (501 items)",
			contentType: "application/json",
			body:        "[" + strings.Repeat(`{"event":"test"},`, 500) + `{"event":"test"}]`,
			pub:         &recordingPublisher{},
			wantStatus:  http.StatusBadRequest, // or 413 Payload Too Large depending on your requirement
		},
		{
			name:        "body exceeds 1MB",
			contentType: "application/json",
			body: `[{"page_url":"` + strings.Repeat(
				"A",
				1024*1024+1,
			) + `"}]`, // 1MB + 1 byte of junk data
			pub:        &recordingPublisher{},
			wantStatus: http.StatusRequestEntityTooLarge, // 413
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			req, err := http.NewRequest(http.MethodPost, "/events", bytes.NewBufferString(tt.body))
			if err != nil {
				t.Fatalf("Failed to create request: %v", err)
			}

			if tt.contentType != "" {
				req.Header.Set("Content-Type", tt.contentType)
			}

			rr := httptest.NewRecorder()

			handler := NewHandler(tt.pub)

			handler.ServeEvents(rr, req)

			if rr.Code != tt.wantStatus {
				t.Errorf(
					"Handler returned wrong status code: got %v want %v",
					rr.Code,
					tt.wantStatus,
				)
			}
		})
	}
}

func TestServeEvents_WholeBatchRejection(t *testing.T) {
	// 1. Arrange: JSON array of [valid event, invalid event (missing event_id)]
	bodyData := []map[string]interface{}{
		{
			"event_id":    "5f9c2b7e-3a1d-4e8b-9c6a-2f0d4b8e1a37",
			"type":        "page_view",
			"element_id":  "button-123",
			"page_url":    "https://example.com/page",
			"session_id":  "session-456",
			"occurred_at": "2026-07-15T00:00:00Z",
		},
		{
			// Invalid: missing 'event_id'
			"type":        "page_view",
			"element_id":  "button-123",
			"page_url":    "https://example.com/page",
			"session_id":  "session-456",
			"occurred_at": "2026-07-15T00:00:00Z",
		},
	}

	bodyBytes, err := json.Marshal(bodyData)
	if err != nil {
		t.Fatalf("failed to marshal request body: %v", err)
	}

	req, err := http.NewRequest(http.MethodPost, "/events", bytes.NewReader(bodyBytes))
	if err != nil {
		t.Fatalf("failed to create request: %v", err)
	}
	req.Header.Set("Content-Type", "application/json")

	pub := &recordingPublisher{}
	rr := httptest.NewRecorder()

	// 2. Act: Execute handler
	NewHandler(pub).ServeEvents(rr, req)

	// 3. Assert: Verify the outer envelope and the transactional "all-or-nothing" safety
	if rr.Code != http.StatusBadRequest {
		t.Errorf("expected status %d, got %d", http.StatusBadRequest, rr.Code)
	}

	gotContentType := rr.Header().Get("Content-Type")
	if gotContentType != "application/json" {
		t.Errorf("expected Content-Type 'application/json', got '%s'", gotContentType)
	}

	// The central assertion: No events hit downstream because of the invalid 2nd item
	if len(pub.saw) != 0 {
		t.Errorf("expected 0 events to be published (atomic rollback), but published %d", len(pub.saw))
	}

	// 4. Assert: Inspect the machine-readable error payload
	var resp struct {
		Error   string `json:"error"`
		Message string `json:"message"`
		Index   *int   `json:"index"`
	}

	if err := json.NewDecoder(rr.Body).Decode(&resp); err != nil {
		t.Fatalf("failed to parse error response JSON: %v", err)
	}

	if resp.Error != "validation_failed" {
		t.Errorf("expected error code 'validation_failed', got '%s'", resp.Error)
	}

	if resp.Index == nil {
		t.Error("expected index pointer to be non-nil")
	} else if *resp.Index != 1 {
		t.Errorf("expected error index to point to 1 (second item), got %d", *resp.Index)
	}
}

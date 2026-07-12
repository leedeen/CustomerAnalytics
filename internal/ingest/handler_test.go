package ingest

import (
	"bytes"
	"context"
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
			body:        `[{"event": "test"}]`,
			pub:         &recordingPublisher{},
			wantStatus:  http.StatusAccepted, // 202
		},
		{
			name:        "failing publisher",
			contentType: "application/json",
			body:        `[{"event": "test"}]`,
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
			// TODO(you):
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
			//   req := httptest.NewRequest(http.MethodPost, "/v1/events", <reader over tt.body>)
			//   set the Content-Type header from tt.contentType
			//   rec := httptest.NewRecorder()
			//   h := NewHandler(tt.pub)
			//   h.ServeEvents(rec, req)
			//   if rec.Code != tt.wantStatus { t.Errorf(...) }
		})
	}
}

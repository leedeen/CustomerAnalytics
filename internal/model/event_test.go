package model

import (
	"encoding/json"
	"reflect"
	"testing"
	"time"
)

func TestClickEvent_RoundTrip(t *testing.T) {
	// 1. construct a full ClickEvent (all fields, ReceivedAt set)
	now := time.Now().Truncate(0)
	want := ClickEvent{
		EventID:    "5f9c2b7e-3a1d-4e8b-9c6a-2f0d4b8e1a37",
		Type:       EventClick,
		ElementID:  "button-123",
		PageURL:    "https://example.com/page",
		SessionID:  "session-456",
		OccurredAt: time.Now().Truncate(0),
		ReceivedAt: now,
	}
	// 2. json.Marshal it -> bytes
	data, err := json.Marshal(want)
	if err != nil {
		t.Fatalf("marshalling ClickEvent: %v", err)
		return
	}
	// 3. json.Unmarshal bytes -> a second ClickEvent
	var ce ClickEvent
	err = json.Unmarshal(data, &ce)
	if err != nil {
		t.Errorf("Error: %v", err)
	}
	// 4. assert the two are equal  (t.Errorf if not)
	if !reflect.DeepEqual(want, ce) {
		t.Errorf("round-trip mismatch:\n got  %+v\n want %+v", ce, want)
	}
}

func TestClickEvent_DecodeWithoutReceivedAt(t *testing.T) {
	// decode the data-model.md §3 sample (NO received_at field)
	input := `{
    "event_id": "5f9c2b7e-...",
    "type": "click",
    "page_url": "https://example.com/page",
    "session_id": "session-456",
    "occurred_at": "2026-06-25T14:03:09Z"
	}`
	var ce ClickEvent
	err := json.Unmarshal([]byte(input), &ce)
	if err != nil {
		t.Errorf("Error: %v", err)
	}
	if !ce.ReceivedAt.IsZero() {
		t.Errorf("expected ReceivedAt to be zero/unset, got %v", ce.ReceivedAt)
	}
	if ce.Type != EventClick {
		t.Errorf("expected Type %q, got %q", EventClick, ce.Type)
	}
}

func TestEventTypeValid(t *testing.T) {
	if !EventClick.Valid() {
		t.Error("click should be valid")
	}
	if EventType("nope").Valid() {
		t.Error("nope should be invalid")
	}
}

func TestClickEvent_Validate(t *testing.T) {
	now := time.Now().Truncate(0)
	testCase := ClickEvent{
		EventID:    "5f9c2b7e-3a1d-4e8b-9c6a-2f0d4b8e1a37",
		Type:       EventPageView,
		ElementID:  "button-123",
		PageURL:    "https://example.com/page",
		SessionID:  "session-456",
		OccurredAt: time.Now().Truncate(0),
		ReceivedAt: now,
	}
	emptyElementID := ""
	missingEventID := ""
	whitespaceEventID := "   "
	missingSessionID := ""
	whitespaceSessionID := "   "
	missingPageURL := ""
	unknownEventType := EventType("unknown")
	missingOccurredAt := time.Time{}

	tests := []struct {
		name    string
		event   ClickEvent
		wantErr bool
	}{
		{"valid click", ClickEvent{EventID: testCase.EventID, Type: testCase.Type, ElementID: testCase.ElementID, PageURL: testCase.PageURL, SessionID: testCase.SessionID, OccurredAt: testCase.OccurredAt, ReceivedAt: testCase.ReceivedAt}, false},
		{"valid page_view, no element_id", ClickEvent{EventID: testCase.EventID, Type: EventPageView, ElementID: emptyElementID, PageURL: testCase.PageURL, SessionID: testCase.SessionID, OccurredAt: testCase.OccurredAt, ReceivedAt: testCase.ReceivedAt}, false},
		{"missing event_id", ClickEvent{EventID: missingEventID, Type: testCase.Type, ElementID: testCase.ElementID, PageURL: testCase.PageURL, SessionID: testCase.SessionID, OccurredAt: testCase.OccurredAt, ReceivedAt: testCase.ReceivedAt}, true},
		{"whitespace-only event_id", ClickEvent{EventID: whitespaceEventID, Type: testCase.Type, ElementID: testCase.ElementID, PageURL: testCase.PageURL, SessionID: testCase.SessionID, OccurredAt: testCase.OccurredAt, ReceivedAt: testCase.ReceivedAt}, true},
		{"missing session_id", ClickEvent{EventID: testCase.EventID, Type: testCase.Type, ElementID: testCase.ElementID, PageURL: testCase.PageURL, SessionID: missingSessionID, OccurredAt: testCase.OccurredAt, ReceivedAt: testCase.ReceivedAt}, true},
		{"whitespace-only session_id", ClickEvent{EventID: testCase.EventID, Type: testCase.Type, ElementID: testCase.ElementID, PageURL: testCase.PageURL, SessionID: whitespaceSessionID, OccurredAt: testCase.OccurredAt, ReceivedAt: testCase.ReceivedAt}, true},
		{"missing PageURL", ClickEvent{EventID: testCase.EventID, Type: testCase.Type, ElementID: testCase.ElementID, PageURL: missingPageURL, SessionID: testCase.SessionID, OccurredAt: testCase.OccurredAt, ReceivedAt: testCase.ReceivedAt}, true},
		{"unknown Event Type", ClickEvent{EventID: testCase.EventID, Type: unknownEventType, ElementID: testCase.ElementID, PageURL: testCase.PageURL, SessionID: testCase.SessionID, OccurredAt: testCase.OccurredAt, ReceivedAt: testCase.ReceivedAt}, true},
		{"missing OccurredAt", ClickEvent{EventID: testCase.EventID, Type: testCase.Type, ElementID: testCase.ElementID, PageURL: testCase.PageURL, SessionID: testCase.SessionID, OccurredAt: missingOccurredAt, ReceivedAt: testCase.ReceivedAt}, true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if err := tt.event.Validate(); (err != nil) != tt.wantErr {
				t.Errorf("Validate() error = %v, wantErr %v", err, tt.wantErr)
			}
		})
	}
}
func TestClickEvent_MarshalOmitsZeroReceivedAt(t *testing.T) {
	// 1. Build a ClickEvent with every field set EXCEPT ReceivedAt (leave it zero/nil)
	ce := ClickEvent{
		EventID:    "5f9c2b7e-3a1d-4e8b-9c6a-2f0d4b8e1a37",
		Type:       EventClick,
		ElementID:  "button-123",
		PageURL:    "https://example.com/page",
		SessionID:  "session-456",
		OccurredAt: time.Now().Truncate(0),
		// ReceivedAt is omitted / zero
	}

	// 2. Marshal to JSON
	data, err := json.Marshal(ce)
	if err != nil {
		t.Fatalf("marshalling ClickEvent: %v", err)
	}

	// 3. Unmarshal into map[string]any to verify key absence
	var raw map[string]any
	if err := json.Unmarshal(data, &raw); err != nil {
		t.Fatalf("unmarshalling into map: %v", err)
	}

	if _, exists := raw["received_at"]; exists {
		t.Errorf("expected received_at key to be omitted from JSON, but key was present in payload: %s", string(data))
	}
}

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
		ReceivedAt: &now,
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
	// assert ReceivedAt is what your type choice says absence looks like
	if ce.ReceivedAt != nil {
		t.Errorf("expected ReceivedAt to be nil when absent, got %v", ce.ReceivedAt)
	}

	if ce.Type != EventClick {
		t.Errorf("expected Type %q, got %q", EventClick, ce.Type)
	}
}

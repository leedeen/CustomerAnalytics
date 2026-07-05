package model

import (
	"time"
)

type EventType string

const (
	EventClick EventType = "click"
)

type ClickEvent struct {
	EventID    string     `json:"event_id"`
	Type       EventType  `json:"type"`
	ElementID  string     `json:"element_id,omitempty"`
	PageURL    string     `json:"page_url"`
	SessionID  string     `json:"session_id"`
	OccurredAt time.Time  `json:"occurred_at"`
	ReceivedAt *time.Time `json:"received_at,omitempty"`
}

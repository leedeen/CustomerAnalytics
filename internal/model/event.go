package model

import (
	"errors"
	"strings"
	"time"
)

const TopicEvents = "click-events"

type EventType string

const (
	EventClick    EventType = "click"
	EventPageView EventType = "page_view"
	EventScroll   EventType = "scroll"
)

type ClickEvent struct {
	EventID    string    `json:"event_id"`
	Type       EventType `json:"type"`
	ElementID  string    `json:"element_id,omitempty"`
	PageURL    string    `json:"page_url"`
	SessionID  string    `json:"session_id"`
	OccurredAt time.Time `json:"occurred_at"`
	ReceivedAt time.Time `json:"received_at,omitzero"` //omitzero checks for zero time. omitempty does not
}

func (t EventType) Valid() bool {
	if t == EventClick || t == EventPageView || t == EventScroll {
		return true
	}
	return false
}

func (e ClickEvent) Validate() error {
	// 1. Required string fields must be non-empty
	if strings.TrimSpace(e.EventID) == "" {
		return errors.New("event_id cannot be empty")
	}
	if strings.TrimSpace(e.PageURL) == "" {
		return errors.New("page_url cannot be empty")
	}
	if strings.TrimSpace(e.SessionID) == "" {
		return errors.New("session_id cannot be empty")
	}

	// 2. Validate the event type using the existing check
	if !e.Type.Valid() {
		return errors.New("invalid event type: " + string(e.Type))
	}

	// 3. occurred_at must be non-zero (already decoded per D5)
	if e.OccurredAt.IsZero() {
		return errors.New("occurred_at must be a non-zero time")
	}

	// Note: element_id is optional with no validation rules, so it is skipped.

	return nil
}

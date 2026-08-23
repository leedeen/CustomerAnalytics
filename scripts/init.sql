CREATE TABLE IF NOT EXISTS click_events (
    event_id    UUID PRIMARY KEY,
    type        TEXT NOT NULL,
    -- Never NULL: the Go model carries element_id as a plain string, so an
    -- absent element is written as ''. See data-model.md §5.
    element_id  TEXT NOT NULL DEFAULT '',
    page_url    TEXT NOT NULL,
    session_id  TEXT NOT NULL,
    occurred_at TIMESTAMPTZ NOT NULL,
    received_at TIMESTAMPTZ NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_click_events_session_id
    ON click_events (session_id);

CREATE INDEX IF NOT EXISTS idx_click_events_occurred_at
    ON click_events (occurred_at);

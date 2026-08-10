CREATE TABLE IF NOT EXISTS click_events (
    event_id    UUID PRIMARY KEY,
    type        TEXT NOT NULL,
    element_id  TEXT,
    page_url    TEXT NOT NULL,
    session_id  TEXT NOT NULL,
    occurred_at TIMESTAMPTZ NOT NULL,
    received_at TIMESTAMPTZ NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_click_events_session_id
    ON click_events (session_id);

CREATE INDEX IF NOT EXISTS idx_click_events_occurred_at
    ON click_events (occurred_at);

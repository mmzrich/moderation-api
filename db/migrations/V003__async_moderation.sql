CREATE TABLE moderation_results (
    task_id UUID PRIMARY KEY,
    item_id INTEGER NOT NULL REFERENCES advertisements(id) ON DELETE CASCADE,
    status TEXT NOT NULL DEFAULT 'pending',
    has_violations BOOLEAN,
    error TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    CHECK (
        (status = 'pending' AND has_violations IS NULL AND error IS NULL)
        OR (status = 'completed' AND has_violations IS NOT NULL AND error IS NULL)
        OR (status = 'failed' AND has_violations IS NULL AND error IS NOT NULL)
    )
);

CREATE INDEX moderation_results_item_idx ON moderation_results (item_id);
CREATE INDEX moderation_results_pending_idx ON moderation_results (created_at)
    WHERE status = 'pending';

CREATE TABLE outbox (
    event_id UUID PRIMARY KEY,
    task_id UUID NOT NULL REFERENCES moderation_results(task_id) ON DELETE CASCADE,
    kind TEXT NOT NULL CHECK (kind IN ('moderation_requested', 'moderation_failed')),
    payload JSONB NOT NULL,
    trace_id TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    published_at TIMESTAMPTZ
);

CREATE INDEX outbox_task_idx ON outbox (task_id);
CREATE INDEX outbox_pending_idx ON outbox (created_at) WHERE published_at IS NULL;
CREATE INDEX outbox_published_idx ON outbox (published_at) WHERE published_at IS NOT NULL;

CREATE TABLE processed_events (
    event_id UUID PRIMARY KEY,
    task_id UUID NOT NULL REFERENCES moderation_results(task_id) ON DELETE CASCADE,
    processed_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX processed_events_task_idx ON processed_events (task_id);
CREATE INDEX processed_events_age_idx ON processed_events (processed_at);

CREATE TABLE moderation_audit (
    task_id UUID NOT NULL REFERENCES moderation_results(task_id) ON DELETE CASCADE,
    action TEXT NOT NULL CHECK (action IN ('submitted', 'completed', 'failed')),
    has_violations BOOLEAN,
    trace_id TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (task_id, action)
);

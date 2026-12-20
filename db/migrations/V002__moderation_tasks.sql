CREATE TABLE moderation_results (
 id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
 item_id BIGINT NOT NULL,
 status TEXT NOT NULL DEFAULT 'pending' CHECK(status IN ('pending','completed','failed')),
 is_violation BOOLEAN,
 error_message TEXT,
 created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
 processed_at TIMESTAMPTZ,
 CHECK ((status='completed')=(is_violation IS NOT NULL)),
 CHECK ((status='failed')=(error_message IS NOT NULL)),
 CHECK ((status='pending')=(processed_at IS NULL))
);
-- Preserve the task ID even after physical deletion of the item.
CREATE INDEX moderation_item ON moderation_results(item_id);
CREATE INDEX moderation_watch ON moderation_results(status,created_at);
CREATE TABLE outbox (
 event_id UUID PRIMARY KEY, topic TEXT NOT NULL, key TEXT NOT NULL, payload JSONB NOT NULL,
 created_at TIMESTAMPTZ NOT NULL DEFAULT now(), published_at TIMESTAMPTZ
);
CREATE INDEX outbox_wait ON outbox(created_at) WHERE published_at IS NULL;
CREATE TABLE processed_events (event_id UUID PRIMARY KEY, processed_at TIMESTAMPTZ NOT NULL DEFAULT now());

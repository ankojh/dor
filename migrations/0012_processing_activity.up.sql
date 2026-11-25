-- Durable per-report processing evidence. One row is one observed attempt or
-- one observed semantic stage result. The table is bounded by a retention
-- pruner in internal/activity; nothing here is a business-state write.
CREATE TABLE IF NOT EXISTS processing_events (
    seq                 bigserial PRIMARY KEY,
    id                  text NOT NULL UNIQUE,
    schema_version      integer NOT NULL DEFAULT 1,
    instance_id         text NOT NULL,
    stage               text NOT NULL,
    kind                text NOT NULL,
    outcome             text NOT NULL,
    occurred_at         timestamptz NOT NULL,
    committed_at        timestamptz NOT NULL DEFAULT now(),
    input_message_id    text NOT NULL DEFAULT '',
    input_subject       text NOT NULL DEFAULT '',
    stream_domain       text NOT NULL DEFAULT '',
    stream_sequence     bigint NOT NULL DEFAULT 0,
    delivery            bigint NOT NULL DEFAULT 0,
    attempt             integer NOT NULL DEFAULT 0,
    raw_article_id      text NOT NULL DEFAULT '',
    canonical_article_id text NOT NULL DEFAULT '',
    story_id            text NOT NULL DEFAULT '',
    related_story_id    text NOT NULL DEFAULT '',
    pair_generation     bigint NOT NULL DEFAULT 0,
    duration_ms         bigint,
    source_id           text NOT NULL DEFAULT '',
    source_name         text NOT NULL DEFAULT '',
    title               text NOT NULL DEFAULT '',
    url                 text NOT NULL DEFAULT '',
    backend             text NOT NULL DEFAULT '',
    model               text NOT NULL DEFAULT '',
    reason_code         text NOT NULL DEFAULT '',
    summary             jsonb NOT NULL DEFAULT '{}'::jsonb
);

CREATE INDEX IF NOT EXISTS processing_events_committed_idx
    ON processing_events (committed_at, id);
CREATE INDEX IF NOT EXISTS processing_events_occurred_idx
    ON processing_events (occurred_at DESC);
CREATE INDEX IF NOT EXISTS processing_events_article_idx
    ON processing_events (canonical_article_id, occurred_at)
    WHERE canonical_article_id <> '';
CREATE INDEX IF NOT EXISTS processing_events_raw_article_idx
    ON processing_events (raw_article_id, occurred_at)
    WHERE raw_article_id <> '';
CREATE INDEX IF NOT EXISTS processing_events_story_idx
    ON processing_events (story_id, occurred_at)
    WHERE story_id <> '';
CREATE INDEX IF NOT EXISTS processing_events_stage_outcome_idx
    ON processing_events (stage, outcome, occurred_at DESC);

-- Immutable story history. Snapshots are self-contained bounded JSON; they
-- contain no article bodies, prompts, vectors or private fields. Relationship
-- events are separate so a removal remains visible after the current links row
-- disappears.
CREATE TABLE IF NOT EXISTS story_revision_heads (
    story_id      text PRIMARY KEY,
    last_revision bigint NOT NULL DEFAULT 0,
    created_at    timestamptz NOT NULL DEFAULT now(),
    updated_at    timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS story_revisions (
    seq            bigserial PRIMARY KEY,
    story_id       text NOT NULL,
    revision       bigint NOT NULL,
    id             text NOT NULL UNIQUE,
    schema_version integer NOT NULL DEFAULT 1,
    kind           text NOT NULL,
    baseline       boolean NOT NULL DEFAULT false,
    recorded_at    timestamptz NOT NULL DEFAULT now(),
    observed_at    timestamptz,
    content_hash   text NOT NULL,
    summary        jsonb NOT NULL,
    snapshot       jsonb NOT NULL,
    partial        boolean NOT NULL DEFAULT false,
    partial_reason text NOT NULL DEFAULT '',
    UNIQUE (story_id, revision)
);
CREATE INDEX IF NOT EXISTS story_revisions_story_idx
    ON story_revisions (story_id, revision);
CREATE INDEX IF NOT EXISTS story_revisions_recorded_idx
    ON story_revisions (recorded_at);
CREATE INDEX IF NOT EXISTS story_revisions_story_recorded_idx
    ON story_revisions (story_id, recorded_at);

CREATE TABLE IF NOT EXISTS story_relation_events (
    seq            bigserial PRIMARY KEY,
    id             text NOT NULL UNIQUE,
    schema_version integer NOT NULL DEFAULT 1,
    story_a        text NOT NULL,
    story_b        text NOT NULL,
    action         text NOT NULL,
    generation     bigint NOT NULL DEFAULT 0,
    type           smallint NOT NULL DEFAULT 0,
    direction      smallint NOT NULL DEFAULT 2,
    confidence     real NOT NULL DEFAULT 0,
    strength       real NOT NULL DEFAULT 0,
    unverified     boolean NOT NULL DEFAULT false,
    observed_at    timestamptz,
    recorded_at    timestamptz NOT NULL DEFAULT now(),
    story_a_title  text NOT NULL DEFAULT '',
    story_b_title  text NOT NULL DEFAULT '',
    labels_partial boolean NOT NULL DEFAULT false,
    CHECK (story_a < story_b)
);
CREATE INDEX IF NOT EXISTS story_relation_events_a_idx
    ON story_relation_events (story_a, recorded_at);
CREATE INDEX IF NOT EXISTS story_relation_events_b_idx
    ON story_relation_events (story_b, recorded_at);
CREATE INDEX IF NOT EXISTS story_relation_events_recorded_idx
    ON story_relation_events (recorded_at);

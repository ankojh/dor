-- Serving-time suppression needs the source membership of each historical
-- revision without loading its full snapshot. Persisted history stays
-- immutable; this indexable membership column lets reads apply current policy.
ALTER TABLE story_revisions
    ADD COLUMN IF NOT EXISTS article_ids text[] NOT NULL DEFAULT '{}';

UPDATE story_revisions sr
SET article_ids = COALESCE((
    SELECT array_agg(article->>'id')
    FROM jsonb_array_elements(sr.snapshot->'articles') AS article
    WHERE article->>'id' <> ''
), '{}')
WHERE cardinality(sr.article_ids) = 0
  AND jsonb_typeof(sr.snapshot->'articles') = 'array';

CREATE INDEX IF NOT EXISTS story_revisions_article_ids_idx
    ON story_revisions USING gin (article_ids);

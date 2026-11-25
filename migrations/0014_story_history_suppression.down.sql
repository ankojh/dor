DROP INDEX IF EXISTS story_revisions_article_ids_idx;
ALTER TABLE story_revisions DROP COLUMN IF EXISTS article_ids;

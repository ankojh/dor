package store

import (
	"testing"
)

func TestClearNewsTruncatesNewsInventoryAndPreservesUserConfiguration(t *testing.T) {
	s := testStore(t)
	ctx := testContext(t)
	if err := s.Migrate(ctx); err != nil {
		t.Fatalf("migrate scratch schema: %v", err)
	}

	seed := []string{
		`INSERT INTO sources (id, kind, url) VALUES ('source-keep', 'rss', 'https://example.test/feed')`,
		`INSERT INTO alerts (id, prompt) VALUES ('alert-keep', 'keep this alert')`,
		`INSERT INTO alert_mutes (alert_id, story_id) VALUES ('alert-keep', 'muted-story')`,
		`INSERT INTO push_subscriptions (id, endpoint) VALUES ('subscription-keep', 'https://push.example.test/sub')`,
		`INSERT INTO stories (id, title, first_seen, updated_at, expires_at) VALUES ('story-a', 'A', now(), now(), now() + interval '1 day')`,
		`INSERT INTO stories (id, title, first_seen, updated_at, expires_at) VALUES ('story-b', 'B', now(), now(), now() + interval '1 day')`,
		`INSERT INTO links (a, b, type, updated_at, decays_at) VALUES ('story-a', 'story-b', 0, now(), now() + interval '1 day')`,
		`INSERT INTO link_generations (a, b, generation) VALUES ('story-a', 'story-b', 4)`,
		`INSERT INTO story_locations (story_id, place_id) VALUES ('story-a', 'place-a')`,
		`INSERT INTO alert_hits (alert_id, story_id, fired_at) VALUES ('alert-keep', 'story-a', now())`,
		`INSERT INTO processing_events (id, instance_id, stage, kind, outcome, occurred_at) VALUES ('event-1', 'test', 'fetch', 'attempt', 'ok', now())`,
		`INSERT INTO story_revision_heads (story_id, last_revision) VALUES ('story-a', 1)`,
		`INSERT INTO story_revisions (story_id, revision, id, kind, content_hash, summary, snapshot) VALUES ('story-a', 1, 'revision-1', 'baseline', 'hash', '{}', '{}')`,
		`INSERT INTO story_relation_events (id, story_a, story_b, action) VALUES ('relation-1', 'story-a', 'story-b', 'added')`,
		`INSERT INTO wire_time_suppression (article_id, observed_published_at, reason, audited_at) VALUES ('article-old', now(), 'test', now())`,
		`SELECT ensure_article_partition('2026-01-02')`,
		`INSERT INTO articles (id, source_id, url, title, published_at, created_at) VALUES ('article-1', 'source-keep', 'https://example.test/article', 'article', '2026-01-02', '2026-01-02')`,
		`INSERT INTO article_locations (article_id, place_id) VALUES ('article-1', 'place-a')`,
	}
	for _, statement := range seed {
		if _, err := s.pool.Exec(ctx, statement); err != nil {
			t.Fatalf("seed scratch reset fixture with %q: %v", statement, err)
		}
	}

	if err := s.ClearNews(ctx); err != nil {
		t.Fatalf("ClearNews: %v", err)
	}

	for _, table := range []string{
		"article_locations", "articles", "story_locations", "stories", "links", "link_generations",
		"alert_hits", "processing_events", "story_revision_heads", "story_revisions",
		"story_relation_events", "wire_time_suppression",
	} {
		if got := scalarInt(t, s, ctx, "SELECT count(*) FROM "+table); got != 0 {
			t.Errorf("%s contains %d rows after ClearNews, want empty", table, got)
		}
	}
	for _, table := range []string{"sources", "alerts", "alert_mutes", "push_subscriptions"} {
		if got := scalarInt(t, s, ctx, "SELECT count(*) FROM "+table); got != 1 {
			t.Errorf("%s contains %d rows after ClearNews, want the retained configuration row", table, got)
		}
	}
}

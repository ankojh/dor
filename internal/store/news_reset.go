package store

import "context"

func (s *Store) ClearNews(ctx context.Context) error {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	_, err = tx.Exec(ctx, `TRUNCATE TABLE
article_locations, articles, story_locations, stories, links, link_generations,
alert_hits, processing_events, story_revision_heads, story_revisions,
story_relation_events, wire_time_suppression`)
	if err != nil {
		return err
	}
	return tx.Commit(ctx)
}

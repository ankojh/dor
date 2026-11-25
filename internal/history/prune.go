package history

import (
	"context"
	"log/slog"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

// RunPruner removes history older than retention on a ten-minute cadence. It
// keeps one anchor revision per story and one anchor event per relationship so
// the retained interval still has a usable starting state. Only one process
// performs a pass at a time.
func RunPruner(ctx context.Context, pool *pgxpool.Pool, retention time.Duration, log *slog.Logger) {
	if pool == nil || retention <= 0 {
		return
	}
	if log == nil {
		log = slog.Default()
	}
	ticker := time.NewTicker(10 * time.Minute)
	defer ticker.Stop()
	prune := func() {
		n, err := Prune(ctx, pool, retention)
		if err != nil {
			log.Warn("story history prune failed", "err", err)
			return
		}
		if n > 0 {
			log.Info("story history pruned", "rows", n)
		}
	}
	prune()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			prune()
		}
	}
}

// Prune deletes bounded batches outside retention while keeping one anchor
// revision per story and one anchor relation event per pair.
func Prune(ctx context.Context, pool *pgxpool.Pool, retention time.Duration) (int64, error) {
	if pool == nil || retention <= 0 {
		return 0, nil
	}
	conn, err := pool.Acquire(ctx)
	if err != nil {
		return 0, err
	}
	defer conn.Release()
	var locked bool
	if err := conn.QueryRow(ctx,
		`SELECT pg_try_advisory_lock(hashtext('dor:history:prune')::bigint)`).Scan(&locked); err != nil {
		return 0, err
	}
	if !locked {
		return 0, nil
	}
	defer func() {
		_, _ = conn.Exec(context.Background(),
			`SELECT pg_advisory_unlock(hashtext('dor:history:prune')::bigint)`)
	}()
	cutoff := time.Now().UTC().Add(-retention)
	var total int64
	for pass := 0; pass < 20; pass++ {
		tag, err := conn.Exec(ctx, `
DELETE FROM story_revisions
WHERE seq IN (
    SELECT sr.seq FROM story_revisions sr
    WHERE sr.recorded_at < $1
      AND (
          NOT EXISTS (SELECT 1 FROM stories s WHERE s.id = sr.story_id)
          OR (
              NOT sr.baseline
              AND sr.revision < (
                  SELECT max(older.revision) FROM story_revisions older
                  WHERE older.story_id = sr.story_id AND older.recorded_at < $1
              )
          )
      )
    ORDER BY sr.seq
    LIMIT 5000
)`, cutoff)
		if err != nil {
			return total, err
		}
		total += tag.RowsAffected()
		if tag.RowsAffected() < 5000 {
			break
		}
	}
	for pass := 0; pass < 20; pass++ {
		tag, err := conn.Exec(ctx, `
DELETE FROM story_relation_events
WHERE seq IN (
    SELECT e.seq FROM story_relation_events e
    WHERE e.recorded_at < $1
      AND (
          NOT EXISTS (SELECT 1 FROM stories s WHERE s.id = e.story_a)
          OR NOT EXISTS (SELECT 1 FROM stories s WHERE s.id = e.story_b)
          OR (
              e.action <> 'baseline'
              AND e.seq < (
                  SELECT max(older.seq) FROM story_relation_events older
                  WHERE older.story_a = e.story_a AND older.story_b = e.story_b
                    AND older.recorded_at < $1
              )
          )
      )
    ORDER BY e.seq
    LIMIT 5000
)`, cutoff)
		if err != nil {
			return total, err
		}
		total += tag.RowsAffected()
		if tag.RowsAffected() < 5000 {
			break
		}
	}
	if _, err := conn.Exec(ctx, `
DELETE FROM story_revision_heads h
WHERE NOT EXISTS (SELECT 1 FROM story_revisions r WHERE r.story_id = h.story_id)
  AND NOT EXISTS (SELECT 1 FROM stories s WHERE s.id = h.story_id)`); err != nil {
		return total, err
	}
	return total, nil
}

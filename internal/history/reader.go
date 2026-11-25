package history

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Reader reads the shared history tables. It remains usable from a
// gateway-only process that does not run pipeline agents.
type Reader struct {
	pool      *pgxpool.Pool
	retention time.Duration
}

// NewReader builds a history reader. Retention defaults to seven days.
func NewReader(pool *pgxpool.Pool, retention time.Duration) *Reader {
	if retention <= 0 {
		retention = 7 * 24 * time.Hour
	}
	return &Reader{pool: pool, retention: retention}
}

type cursor struct {
	at   time.Time
	kind string
	seq  int64
}

func encodeCursor(at time.Time, kind string, seq int64) string {
	raw := fmt.Sprintf("%d|%s|%d", at.UTC().UnixMicro(), kind, seq)
	return base64.RawURLEncoding.EncodeToString([]byte(raw))
}

func decodeCursor(raw string) (cursor, error) {
	if strings.TrimSpace(raw) == "" {
		return cursor{}, nil
	}
	decoded, err := base64.RawURLEncoding.DecodeString(raw)
	if err != nil {
		return cursor{}, ErrInvalidCursor
	}
	parts := strings.Split(string(decoded), "|")
	if len(parts) != 3 || (parts[1] != "relation" && parts[1] != "revision") {
		return cursor{}, ErrInvalidCursor
	}
	micro, err := strconv.ParseInt(parts[0], 10, 64)
	if err != nil || micro <= 0 {
		return cursor{}, ErrInvalidCursor
	}
	seq, err := strconv.ParseInt(parts[2], 10, 64)
	if err != nil || seq < 0 {
		return cursor{}, ErrInvalidCursor
	}
	return cursor{at: time.UnixMicro(micro).UTC(), kind: parts[1], seq: seq}, nil
}

// List returns retained revisions and relationship events in recorded order.
func (r *Reader) List(ctx context.Context, storyID, rawCursor string, limit int) (Page, error) {
	page := Page{
		StoryID:    storyID,
		ServerTime: time.Now().UTC().Unix(),
		Coverage:   Coverage{RetentionHours: int(r.retention.Hours())},
		Items:      make([]TimelineItem, 0),
	}
	if r == nil || r.pool == nil {
		page.Reason = "durable story history is not configured"
		page.Coverage.Reason = page.Reason
		return page, nil
	}
	if limit <= 0 {
		limit = 50
	}
	if limit > 200 {
		limit = 200
	}
	cur, err := decodeCursor(rawCursor)
	if err != nil {
		return page, err
	}
	storyPresent, hasHistory, err := r.storyState(ctx, storyID)
	if err != nil {
		return unavailablePage(page, err), nil
	}
	if !hasHistory {
		if !storyPresent {
			return page, ErrStoryNotFound
		}
		if err := r.ensureBaseline(ctx, storyID); err != nil {
			return unavailablePage(page, err), nil
		}
	}
	page.Coverage = r.coverage(ctx, storyID, storyPresent)
	if !cur.at.IsZero() && cur.at.Before(time.Now().UTC().Add(-r.retention)) {
		page.CursorExpired = true
		page.Reason = "cursor is older than the retained history window"
		return page, ErrCursorExpired
	}
	// The pruner keeps one baseline snapshot per story and one anchor event per
	// relationship. Those anchors may be older than retention; they are still
	// returned so the advertised interval has a usable starting state.
	rows, err := r.pool.Query(ctx, `
SELECT kind, seq, id, recorded_at, summary
FROM (
    SELECT 'revision'::text AS kind, seq, id, recorded_at, summary
    FROM story_revisions
    WHERE story_id=$1
    UNION ALL
    SELECT 'relation'::text AS kind, seq, id, recorded_at,
           jsonb_build_object(
               'id', id, 'action', action, 'story_a', story_a, 'story_b', story_b,
               'story_a_title', story_a_title, 'story_b_title', story_b_title,
               'labels_partial', labels_partial, 'generation', generation,
               'type', type, 'direction', direction, 'confidence', confidence,
               'strength', strength, 'unverified', unverified,
               'observed_at', observed_at, 'recorded_at', recorded_at
           ) AS summary
    FROM story_relation_events
    WHERE (story_a=$1 OR story_b=$1)
) timeline
WHERE (recorded_at, kind, seq) > ($2, $3, $4)
ORDER BY recorded_at, kind, seq
LIMIT $5`, storyID, cur.at, cur.kind, cur.seq, limit+1)
	if err != nil {
		return unavailablePage(page, err), nil
	}
	defer rows.Close()
	type row struct {
		kind       string
		seq        int64
		id         string
		recordedAt time.Time
		summary    []byte
	}
	items := make([]TimelineItem, 0, limit+1)
	pos := make([]row, 0, limit+1)
	for rows.Next() {
		var item row
		if err := rows.Scan(&item.kind, &item.seq, &item.id, &item.recordedAt, &item.summary); err != nil {
			return page, err
		}
		pos = append(pos, item)
	}
	if err := rows.Err(); err != nil {
		return page, err
	}
	if len(pos) > limit {
		pos = pos[:limit]
		page.HasMore = true
	}
	for _, item := range pos {
		switch item.kind {
		case "revision":
			var revision RevisionSummary
			if err := json.Unmarshal(item.summary, &revision); err != nil {
				return page, err
			}
			if revision.ID == "" {
				revision.ID = strconv.FormatInt(revision.Revision, 10)
			}
			items = append(items, TimelineItem{Kind: "revision", Revision: &revision})
		case "relation":
			var event RelationEvent
			if err := json.Unmarshal(item.summary, &event); err != nil {
				return page, err
			}
			items = append(items, TimelineItem{Kind: "relation", Relation: &event})
		}
	}
	if len(pos) > 0 {
		last := pos[len(pos)-1]
		// An anchor older than retention is useful to display, but a cursor
		// starting before the retained window would be rejected next time.
		// Only hand it back when another page actually exists.
		if page.HasMore || !last.recordedAt.Before(time.Now().UTC().Add(-r.retention)) {
			page.NextCursor = encodeCursor(last.recordedAt, last.kind, last.seq)
		}
	}
	page.Available = true
	page.Items = items
	return page, nil
}

// Detail returns one immutable revision, its snapshot and relationship state
// as of that revision's recorded time.
func (r *Reader) Detail(ctx context.Context, storyID, revisionRaw string) (Detail, error) {
	detail := Detail{
		StoryID:    storyID,
		ServerTime: time.Now().UTC().Unix(),
		Coverage:   Coverage{RetentionHours: int(r.retention.Hours())},
	}
	if r == nil || r.pool == nil {
		detail.Reason = "durable story history is not configured"
		detail.Coverage.Reason = detail.Reason
		return detail, nil
	}
	revision, err := strconv.ParseInt(strings.TrimSpace(revisionRaw), 10, 64)
	if err != nil || revision <= 0 {
		return detail, ErrInvalidRevision
	}
	storyPresent, hasHistory, err := r.storyState(ctx, storyID)
	if err != nil {
		return unavailableDetail(detail, err), nil
	}
	if !hasHistory && !storyPresent {
		return detail, ErrStoryNotFound
	}
	if !hasHistory {
		if err := r.ensureBaseline(ctx, storyID); err != nil {
			return unavailableDetail(detail, err), nil
		}
	}
	summary, snapshot, recordedAt, partial, partialReason, err := r.loadRevision(ctx, storyID, revision)
	if errors.Is(err, pgx.ErrNoRows) {
		if revision == 1 && storyPresent {
			if baselineErr := r.ensureBaseline(ctx, storyID); baselineErr == nil {
				summary, snapshot, recordedAt, partial, partialReason, err = r.loadRevision(ctx, storyID, revision)
			}
		}
		if errors.Is(err, pgx.ErrNoRows) {
			if !storyPresent {
				exists, existsErr := r.anyHistory(ctx, storyID)
				if existsErr != nil {
					return unavailableDetail(detail, existsErr), nil
				}
				if !exists {
					return detail, ErrStoryNotFound
				}
			}
			return detail, ErrRevisionNotFound
		}
	}
	if err != nil {
		return unavailableDetail(detail, err), nil
	}
	suppressed, err := r.suppressedArticles(ctx, snapshot.Articles)
	if err != nil {
		return unavailableDetail(detail, err), nil
	}
	if len(suppressed) > 0 {
		filtered := snapshot.Articles[:0]
		for _, article := range snapshot.Articles {
			if suppressed[article.ID] {
				continue
			}
			filtered = append(filtered, article)
		}
		snapshot.Articles = filtered
	}
	relationships, relationsTruncated, err := r.relationshipsAsOf(ctx, storyID, recordedAt)
	if err != nil {
		return unavailableDetail(detail, err), nil
	}
	storyPresent = r.storyExists(ctx, storyID)
	detail.Available = true
	detail.Revision = summary
	detail.Snapshot = snapshot
	detail.Relationships = relationships
	detail.RelationshipsTruncated = relationsTruncated
	detail.SuppressedArticles = len(suppressed)
	detail.Partial = partial || relationsTruncated
	detail.PartialReason = partialReason
	if relationsTruncated {
		if detail.PartialReason != "" {
			detail.PartialReason += "; "
		}
		detail.PartialReason += "relationship state truncated at the query bound"
	}
	detail.StoryPresent = storyPresent
	detail.Coverage = r.coverage(ctx, storyID, storyPresent)
	return detail, nil
}

func (r *Reader) loadRevision(ctx context.Context, storyID string, revision int64) (RevisionSummary, Snapshot, time.Time, bool, string, error) {
	var summaryJSON, snapshotJSON []byte
	var recordedAt time.Time
	var partial bool
	var partialReason string
	err := r.pool.QueryRow(ctx, `
SELECT summary, snapshot, recorded_at, partial, partial_reason
FROM story_revisions
WHERE story_id=$1 AND revision=$2`, storyID, revision).Scan(
		&summaryJSON, &snapshotJSON, &recordedAt, &partial, &partialReason)
	if err != nil {
		return RevisionSummary{}, Snapshot{}, time.Time{}, false, "", err
	}
	var summary RevisionSummary
	if err := json.Unmarshal(summaryJSON, &summary); err != nil {
		return RevisionSummary{}, Snapshot{}, time.Time{}, false, "", err
	}
	var snapshot Snapshot
	if err := json.Unmarshal(snapshotJSON, &snapshot); err != nil {
		return RevisionSummary{}, Snapshot{}, time.Time{}, false, "", err
	}
	return summary, snapshot, recordedAt, partial, partialReason, nil
}

func (r *Reader) relationshipsAsOf(ctx context.Context, storyID string, at time.Time) ([]Relationship, bool, error) {
	rows, err := r.pool.Query(ctx, `
SELECT story_a, story_b, action, story_a_title, story_b_title, labels_partial,
       generation, type, direction, confidence, strength, unverified,
       observed_at, recorded_at
FROM story_relation_events
WHERE (story_a=$1 OR story_b=$1) AND recorded_at <= $2
ORDER BY recorded_at, seq
LIMIT 1001`, storyID, at)
	if err != nil {
		return nil, false, err
	}
	defer rows.Close()
	type pairState struct {
		event RelationEvent
	}
	states := make(map[string]pairState)
	eventCount := 0
	for rows.Next() {
		eventCount++
		var event RelationEvent
		var generation int64
		if err := rows.Scan(&event.StoryA, &event.StoryB, &event.Action,
			&event.StoryATitle, &event.StoryBTitle, &event.LabelsPartial,
			&generation, &event.Type, &event.Direction, &event.Confidence,
			&event.Strength, &event.Unverified, &event.ObservedAt,
			&event.RecordedAt); err != nil {
			return nil, false, err
		}
		if generation > 0 {
			event.Generation = uint64(generation)
		}
		states[event.StoryA+"\x00"+event.StoryB] = pairState{event: event}
	}
	if err := rows.Err(); err != nil {
		return nil, false, err
	}
	out := make([]Relationship, 0, len(states))
	for _, state := range states {
		event := state.event
		if event.Action == "removed" {
			continue
		}
		relatedID := event.StoryB
		relatedTitle := event.StoryBTitle
		labelAvailable := !event.LabelsPartial && relatedTitle != ""
		if event.StoryA != storyID {
			relatedID = event.StoryA
			relatedTitle = event.StoryATitle
			labelAvailable = !event.LabelsPartial && relatedTitle != ""
		}
		out = append(out, Relationship{
			StoryA: event.StoryA, StoryB: event.StoryB,
			RelatedID: relatedID, RelatedTitle: relatedTitle,
			LabelAvailable: labelAvailable, Generation: event.Generation,
			Type: event.Type, Direction: event.Direction, Confidence: event.Confidence,
			Strength: event.Strength, Unverified: event.Unverified,
			ObservedAt: event.ObservedAt, RecordedAt: event.RecordedAt,
		})
	}
	truncated := eventCount >= 1001 || len(out) > 500
	if len(out) > 500 {
		out = out[:500]
	}
	return out, truncated, nil
}

func (r *Reader) suppressedArticles(ctx context.Context, articles []SnapshotArticle) (map[string]bool, error) {
	if len(articles) == 0 {
		return nil, nil
	}
	ids := make([]string, 0, len(articles))
	for _, article := range articles {
		ids = append(ids, article.ID)
	}
	rows, err := r.pool.Query(ctx, `SELECT article_id FROM wire_time_suppression WHERE article_id = ANY($1)`, ids)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make(map[string]bool)
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return nil, err
		}
		out[id] = true
	}
	return out, rows.Err()
}

func (r *Reader) coverage(ctx context.Context, storyID string, storyPresent bool) Coverage {
	coverage := Coverage{
		RetentionHours: int(r.retention.Hours()),
		StoryPresent:   storyPresent,
	}
	var earliest *time.Time
	var hasBaseline bool
	err := r.pool.QueryRow(ctx, `
SELECT min(recorded_at), COALESCE(bool_or(kind='baseline'), false)
FROM story_revisions WHERE story_id=$1`, storyID).Scan(&earliest, &hasBaseline)
	if err != nil {
		coverage.Reason = "story history storage is unavailable"
		return coverage
	}
	coverage.Available = true
	coverage.Baseline = hasBaseline
	if earliest != nil {
		coverage.CaptureStart = earliest.Unix()
	}
	if !hasBaseline {
		coverage.Partial = true
		coverage.PartialReason = "the first captured baseline is no longer retained"
	}
	return coverage
}

func (r *Reader) storyState(ctx context.Context, storyID string) (storyPresent, hasHistory bool, err error) {
	if r == nil || r.pool == nil {
		return false, false, errors.New("history: durable story history is not configured")
	}
	err = r.pool.QueryRow(ctx, `
SELECT EXISTS(SELECT 1 FROM stories WHERE id=$1),
       EXISTS(SELECT 1 FROM story_revisions WHERE story_id=$1)`, storyID).Scan(&storyPresent, &hasHistory)
	return
}

func (r *Reader) storyExists(ctx context.Context, storyID string) bool {
	var exists bool
	if err := r.pool.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM stories WHERE id=$1)`, storyID).Scan(&exists); err != nil {
		return false
	}
	return exists
}

func (r *Reader) anyHistory(ctx context.Context, storyID string) (bool, error) {
	var exists bool
	err := r.pool.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM story_revisions WHERE story_id=$1)`, storyID).Scan(&exists)
	return exists, err
}

func (r *Reader) ensureBaseline(ctx context.Context, storyID string) error {
	tx, err := r.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	if err := CaptureStory(ctx, tx, storyID, "baseline", nil); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

func unavailablePage(page Page, err error) Page {
	page.Available = false
	page.Reason = "story history storage is unavailable"
	page.Coverage.Available = false
	page.Coverage.Reason = page.Reason
	return page
}

func unavailableDetail(detail Detail, err error) Detail {
	detail.Available = false
	detail.Reason = "story history storage is unavailable"
	detail.Coverage.Available = false
	detail.Coverage.Reason = detail.Reason
	return detail
}

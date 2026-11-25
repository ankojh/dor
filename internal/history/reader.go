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

const (
	// historyOverlap/historyRecheck bound the late-commit tolerance for
	// paginated history. This is explicitly not lossless for arbitrarily late
	// concurrent commits.
	historyOverlap = 5 * time.Second
	historyRecheck = 10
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
	const timelineBase = `
SELECT kind, seq, id, recorded_at, summary, article_ids
FROM (
    SELECT 'revision'::text AS kind, seq, id, recorded_at, summary, article_ids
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
           ) AS summary,
           ARRAY[]::text[] AS article_ids
    FROM story_relation_events
    WHERE (story_a=$1 OR story_b=$1)
) timeline`
	type row struct {
		kind       string
		seq        int64
		id         string
		recordedAt time.Time
		summary    []byte
		articleIDs []string
	}
	queryTimeline := func(sql string, args ...any) ([]row, error) {
		rows, err := r.pool.Query(ctx, sql, args...)
		if err != nil {
			return nil, err
		}
		defer rows.Close()
		out := make([]row, 0, limit+1)
		for rows.Next() {
			var item row
			if err := rows.Scan(&item.kind, &item.seq, &item.id, &item.recordedAt,
				&item.summary, &item.articleIDs); err != nil {
				return nil, err
			}
			out = append(out, item)
		}
		return out, rows.Err()
	}

	recheckLimit := 0
	if !cur.at.IsZero() && limit > 10 {
		recheckLimit = historyRecheck
		if tenth := limit / 10; tenth < recheckLimit {
			recheckLimit = tenth
		}
		if recheckLimit < 1 {
			recheckLimit = 1
		}
	}
	page.RecheckLimit = recheckLimit
	page.OverlapMS = historyOverlap.Milliseconds()
	progressLimit := limit - recheckLimit
	var progress []row
	if cur.at.IsZero() {
		progress, err = queryTimeline(timelineBase+" ORDER BY recorded_at, kind, seq LIMIT $2",
			storyID, progressLimit+1)
	} else {
		progress, err = queryTimeline(timelineBase+
			" WHERE (recorded_at, kind, seq) > ($2, $3, $4) ORDER BY recorded_at, kind, seq LIMIT $5",
			storyID, cur.at, cur.kind, cur.seq, progressLimit+1)
	}
	if err != nil {
		return unavailablePage(page, err), nil
	}
	if len(progress) > progressLimit {
		progress = progress[:progressLimit]
		page.HasMore = true
	}
	var recheck []row
	if recheckLimit > 0 {
		recheck, err = queryTimeline(timelineBase+`
WHERE (recorded_at, kind, seq) < ($2, $3, $4)
  AND recorded_at >= $5
ORDER BY recorded_at DESC, kind DESC, seq DESC
LIMIT $6`, storyID, cur.at, cur.kind, cur.seq,
			cur.at.Add(-historyOverlap), recheckLimit)
		if err != nil {
			return unavailablePage(page, err), nil
		}
	}
	for i, j := 0, len(recheck)-1; i < j; i, j = i+1, j-1 {
		recheck[i], recheck[j] = recheck[j], recheck[i]
	}
	rows := make([]row, 0, len(recheck)+len(progress))
	rows = append(rows, recheck...)
	rows = append(rows, progress...)

	// Decode first so serving-time suppression can be applied to list summaries
	// and relation labels, not only to the source list.
	type decoded struct {
		item       TimelineItem
		articleIDs []string
	}
	decodedRows := make([]decoded, 0, len(rows))
	articleIDs := make(map[string]bool)
	storyIDs := make(map[string]bool)
	for _, item := range rows {
		switch item.kind {
		case "revision":
			var revision RevisionSummary
			if err := json.Unmarshal(item.summary, &revision); err != nil {
				return page, err
			}
			if revision.ID == "" {
				revision.ID = strconv.FormatInt(revision.Revision, 10)
			}
			for _, id := range item.articleIDs {
				if id != "" {
					articleIDs[id] = true
				}
			}
			decodedRows = append(decodedRows, decoded{
				item: TimelineItem{Kind: "revision", Revision: &revision}, articleIDs: item.articleIDs,
			})
		case "relation":
			var event RelationEvent
			if err := json.Unmarshal(item.summary, &event); err != nil {
				return page, err
			}
			if event.StoryA != "" {
				storyIDs[event.StoryA] = true
			}
			if event.StoryB != "" {
				storyIDs[event.StoryB] = true
			}
			decodedRows = append(decodedRows, decoded{
				item: TimelineItem{Kind: "relation", Relation: &event},
			})
		}
	}
	suppressedArticles, err := r.suppressedIDs(ctx, keys(articleIDs))
	if err != nil {
		return unavailablePage(page, err), nil
	}
	suppressedStories, err := r.allSuppressedStories(ctx, keys(storyIDs))
	if err != nil {
		return unavailablePage(page, err), nil
	}
	items := make([]TimelineItem, 0, len(decodedRows))
	for i := range decodedRows {
		switch decodedRows[i].item.Kind {
		case "revision":
			redactSummary(decodedRows[i].item.Revision, decodedRows[i].articleIDs, suppressedArticles)
			items = append(items, decodedRows[i].item)
		case "relation":
			redactRelationEvent(decodedRows[i].item.Relation, suppressedStories)
			items = append(items, decodedRows[i].item)
		}
	}
	if len(progress) > 0 {
		last := progress[len(progress)-1]
		// An anchor older than retention is useful to display, but a cursor
		// starting before the retained window would be rejected next time.
		// Only hand it back when another page actually exists.
		if page.HasMore || !last.recordedAt.Before(time.Now().UTC().Add(-r.retention)) {
			page.NextCursor = encodeCursor(last.recordedAt, last.kind, last.seq)
		}
	} else if !cur.at.IsZero() {
		page.NextCursor = encodeCursor(cur.at, cur.kind, cur.seq)
	}
	page.Available = true
	page.Items = items
	return page, nil
}

func keys(set map[string]bool) []string {
	out := make([]string, 0, len(set))
	for value := range set {
		out = append(out, value)
	}
	return out
}

func (r *Reader) suppressedIDs(ctx context.Context, ids []string) (map[string]bool, error) {
	if len(ids) == 0 {
		return nil, nil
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

// allSuppressedStories returns stories whose current retained source articles
// are all suppressed. A story without article rows is not treated as
// suppressed because there is no source evidence to evaluate.
func (r *Reader) allSuppressedStories(ctx context.Context, ids []string) (map[string]bool, error) {
	if len(ids) == 0 {
		return nil, nil
	}
	rows, err := r.pool.Query(ctx, `
SELECT a.story_id,
       count(*) AS total,
       count(*) FILTER (WHERE sup.article_id IS NOT NULL) AS suppressed
FROM articles a
LEFT JOIN wire_time_suppression sup ON sup.article_id = a.id
WHERE a.story_id = ANY($1)
GROUP BY a.story_id`, ids)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make(map[string]bool)
	for rows.Next() {
		var id string
		var total, suppressed int64
		if err := rows.Scan(&id, &total, &suppressed); err != nil {
			return nil, err
		}
		if total > 0 && total == suppressed {
			out[id] = true
		}
	}
	return out, rows.Err()
}

func redactSummary(summary *RevisionSummary, articleIDs []string, suppressed map[string]bool) {
	if summary == nil || len(articleIDs) == 0 {
		return
	}
	count := 0
	for _, id := range articleIDs {
		if suppressed[id] {
			count++
		}
	}
	if count == 0 {
		return
	}
	summary.Redacted = true
	if count == len(articleIDs) {
		summary.RedactionReason = "all captured sources are currently suppressed"
		summary.Title = ""
		summary.TitleSource = "suppressed"
		summary.BriefSource = "suppressed"
		summary.PrimaryPlace = ""
		summary.Changes = Changes{Redacted: true, Truncated: true}
		return
	}
	summary.RedactionReason = "some sources are currently suppressed; content derived from them is withheld"
	summary.Title = ""
	summary.TitleSource = "suppressed"
	if summary.BriefSource != "" && summary.BriefSource != "none" {
		summary.BriefSource = "suppressed"
	}
	summary.Changes.Redacted = true
	added := summary.Changes.SourcesAdded[:0]
	for _, article := range summary.Changes.SourcesAdded {
		if !suppressed[article.ID] {
			added = append(added, article)
		}
	}
	summary.Changes.SourcesAdded = added
	removed := summary.Changes.SourcesRemoved[:0]
	for _, article := range summary.Changes.SourcesRemoved {
		if !suppressed[article.ID] {
			removed = append(removed, article)
		}
	}
	summary.Changes.SourcesRemoved = removed
}

func redactRelationEvent(event *RelationEvent, suppressedStories map[string]bool) {
	if event == nil {
		return
	}
	if suppressedStories[event.StoryA] || suppressedStories[event.StoryB] {
		event.StoryATitle = ""
		event.StoryBTitle = ""
		event.LabelsPartial = true
		event.Redacted = true
	}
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
	articleIDs := make([]string, 0, len(snapshot.Articles))
	for _, article := range snapshot.Articles {
		articleIDs = append(articleIDs, article.ID)
	}
	suppressed, err := r.suppressedIDs(ctx, articleIDs)
	if err != nil {
		return unavailableDetail(detail, err), nil
	}
	allSuppressed := len(articleIDs) > 0 && len(suppressed) == len(articleIDs)
	anySuppressed := len(suppressed) > 0
	redactSummary(&summary, articleIDs, suppressed)
	if anySuppressed {
		detail.Redacted = true
		detail.RedactionReason = "current source suppression applies to this retained revision"
		filtered := snapshot.Articles[:0]
		for _, article := range snapshot.Articles {
			if suppressed[article.ID] {
				continue
			}
			filtered = append(filtered, article)
		}
		snapshot.Articles = filtered
		if allSuppressed {
			detail.RedactionReason = "all captured sources are currently suppressed; title, brief and derived evidence are withheld"
			snapshot.Title = ""
			snapshot.TitleSource = "suppressed"
			snapshot.Brief = ""
			snapshot.BriefSource = "suppressed"
			snapshot.Category = 0
			snapshot.CategoryBackend = ""
			snapshot.CategoryConfidence = 0
			snapshot.PrimaryLoc = ""
			snapshot.PlaceBackend = ""
			snapshot.Locations = nil
		} else {
			detail.RedactionReason = "some sources are currently suppressed; content derived from them is withheld"
			snapshot.Title = ""
			snapshot.TitleSource = "suppressed"
			snapshot.Brief = ""
			snapshot.BriefSource = "suppressed"
		}
	}
	relationships, relationsTruncated, err := r.relationshipsAsOf(ctx, storyID, recordedAt)
	if err != nil {
		return unavailableDetail(detail, err), nil
	}
	relationshipStories := map[string]bool{storyID: true}
	for _, relationship := range relationships {
		if relationship.StoryA != "" {
			relationshipStories[relationship.StoryA] = true
		}
		if relationship.StoryB != "" {
			relationshipStories[relationship.StoryB] = true
		}
	}
	suppressedStories, err := r.allSuppressedStories(ctx, keys(relationshipStories))
	if err != nil {
		return unavailableDetail(detail, err), nil
	}
	for i := range relationships {
		relationship := &relationships[i]
		if suppressedStories[relationship.StoryA] || suppressedStories[relationship.StoryB] {
			relationship.RelatedTitle = ""
			relationship.LabelAvailable = false
			relationship.Redacted = true
			detail.Redacted = true
			if detail.RedactionReason == "" {
				detail.RedactionReason = "a related story is currently suppressed; its captured label is withheld"
			}
		}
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

func (r *Reader) coverage(ctx context.Context, storyID string, storyPresent bool) Coverage {
	coverage := Coverage{
		RetentionHours:        int(r.retention.Hours()),
		StoryPresent:          storyPresent,
		ReadConsistency:       "bounded",
		ReadConsistencyReason: "pages use a strict recorded-time keyset plus a bounded five-second/ten-event late-commit recheck; concurrent commits outside that window are not claimed as complete",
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

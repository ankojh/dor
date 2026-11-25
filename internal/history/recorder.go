package history

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
)

const (
	maxSnapshotArticles  = 200
	maxSnapshotLocations = 100
	maxBaselineRelations = 100
	maxChangeIDs         = 20
)

// CaptureStory snapshots the current authoritative story row inside tx. It
// writes only when the bounded snapshot changed, so heat ticks, retries and
// no-op updates do not create narrative revisions. The first captured state
// for a story is always labelled baseline.
func CaptureStory(ctx context.Context, tx pgx.Tx, storyID, kind string, observedAt *time.Time) error {
	if strings.TrimSpace(storyID) == "" {
		return nil
	}
	if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock(hashtext($1)::bigint)`, "dor:story:"+storyID); err != nil {
		return fmt.Errorf("history: lock story %s: %w", storyID, err)
	}
	snapshot, err := loadSnapshot(ctx, tx, storyID)
	if errors.Is(err, pgx.ErrNoRows) {
		return ErrStoryNotFound
	}
	if err != nil {
		return err
	}
	hashable := snapshot
	// UpdatedAt changes on every heat tick and is not narrative knowledge.
	hashable.UpdatedAt = time.Time{}
	hash, err := snapshotHash(hashable)
	if err != nil {
		return err
	}

	var previousHash string
	var previousSnapshot []byte
	err = tx.QueryRow(ctx, `
SELECT content_hash, snapshot
FROM story_revisions
WHERE story_id=$1
ORDER BY revision DESC
LIMIT 1`, storyID).Scan(&previousHash, &previousSnapshot)
	first := errors.Is(err, pgx.ErrNoRows)
	if err != nil && !first {
		return fmt.Errorf("history: read latest revision %s: %w", storyID, err)
	}
	if !first && previousHash == hash {
		return nil
	}
	if first {
		kind = "baseline"
	}
	if strings.TrimSpace(kind) == "" {
		kind = "story"
	}
	baselineRelationsTruncated := false
	if first {
		truncated, relationErr := captureBaselineRelations(ctx, tx, storyID)
		if relationErr != nil {
			return relationErr
		}
		baselineRelationsTruncated = truncated
	}
	// Record the revision after any baseline relationship rows so an as-of
	// revision query includes the state captured with it. Use the database
	// clock so relation and revision ordering is shared across processes.
	recordedAt, err := databaseNow(ctx, tx)
	if err != nil {
		return err
	}

	var revision int64
	if err := tx.QueryRow(ctx, `
INSERT INTO story_revision_heads (story_id, last_revision, updated_at)
VALUES ($1, 1, now())
ON CONFLICT (story_id) DO UPDATE SET
    last_revision = story_revision_heads.last_revision + 1,
    updated_at = now()
RETURNING last_revision`, storyID).Scan(&revision); err != nil {
		return fmt.Errorf("history: allocate revision %s: %w", storyID, err)
	}

	changes := Changes{}
	if !first {
		var previous Snapshot
		if json.Unmarshal(previousSnapshot, &previous) == nil {
			changes = compareSnapshots(previous, snapshot)
		}
	}
	revisionID := fmt.Sprintf("%s:%d", storyID, revision)
	summary := RevisionSummary{
		ID:              revisionID,
		Revision:        revision,
		Kind:            kind,
		Baseline:        first || kind == "baseline",
		RecordedAt:      recordedAt,
		ObservedAt:      observedAt,
		Title:           snapshot.Title,
		TitleSource:     snapshot.TitleSource,
		BriefSource:     snapshot.BriefSource,
		BriefModel:      snapshot.BriefModel,
		Category:        snapshot.Category,
		CategoryBackend: snapshot.CategoryBackend,
		SourceCount:     snapshot.SourceCount,
		PrimaryPlace:    primaryPlace(snapshot),
		Changes:         changes,
	}
	membershipIncomplete := !snapshot.ArticlesTruncated &&
		snapshot.SourceCount > distinctSources(snapshot.Articles)
	partial := snapshot.ArticlesTruncated || snapshot.LocationsTruncated ||
		baselineRelationsTruncated || membershipIncomplete
	partialReason := ""
	switch {
	case snapshot.ArticlesTruncated:
		partialReason = "source membership truncated at the snapshot bound"
	case membershipIncomplete:
		partialReason = "source membership was incomplete when captured"
	case snapshot.LocationsTruncated:
		partialReason = "place membership truncated at the snapshot bound"
	case baselineRelationsTruncated:
		partialReason = "baseline relationship list truncated at the snapshot bound"
	}
	summaryJSON, err := json.Marshal(summary)
	if err != nil {
		return fmt.Errorf("history: encode summary %s: %w", storyID, err)
	}
	snapshotJSON, err := json.Marshal(snapshot)
	if err != nil {
		return fmt.Errorf("history: encode snapshot %s: %w", storyID, err)
	}
	articleIDs := make([]string, 0, len(snapshot.Articles))
	for _, article := range snapshot.Articles {
		articleIDs = append(articleIDs, article.ID)
	}
	if _, err := tx.Exec(ctx, `
INSERT INTO story_revisions (
    story_id, revision, id, schema_version, kind, baseline, recorded_at,
    observed_at, content_hash, summary, snapshot, article_ids, partial, partial_reason
) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10::jsonb,$11::jsonb,$12,$13,$14)
ON CONFLICT (story_id, revision) DO NOTHING`,
		storyID, revision, revisionID, SchemaVersion, kind,
		summary.Baseline, recordedAt, observedAt, hash, string(summaryJSON),
		string(snapshotJSON), articleIDs, partial, partialReason,
	); err != nil {
		return fmt.Errorf("history: insert revision %s/%d: %w", storyID, revision, err)
	}
	return nil
}

func loadSnapshot(ctx context.Context, tx pgx.Tx, storyID string) (Snapshot, error) {
	var snapshot Snapshot
	snapshot.StoryID = storyID
	err := tx.QueryRow(ctx, `
SELECT title, title_source, brief, brief_source, brief_model, category,
       category_backend, cat_conf, degraded, fallback, place_backend,
       place_degraded, place_fallback, primary_loc, source_count,
       first_seen, updated_at
FROM stories WHERE id=$1`, storyID).Scan(
		&snapshot.Title, &snapshot.TitleSource, &snapshot.Brief, &snapshot.BriefSource,
		&snapshot.BriefModel, &snapshot.Category, &snapshot.CategoryBackend,
		&snapshot.CategoryConfidence, &snapshot.Degraded, &snapshot.Fallback,
		&snapshot.PlaceBackend, &snapshot.PlaceDegraded, &snapshot.PlaceFallback,
		&snapshot.PrimaryLoc, &snapshot.SourceCount, &snapshot.FirstSeen, &snapshot.UpdatedAt,
	)
	if err != nil {
		return Snapshot{}, err
	}
	snapshot.Locations = make([]SnapshotLocation, 0, 8)
	rows, err := tx.Query(ctx, `
SELECT place_id, name, lat, lon, precision, role, weight, country
FROM story_locations WHERE story_id=$1
ORDER BY role, weight DESC, place_id
LIMIT $2`, storyID, maxSnapshotLocations+1)
	if err != nil {
		return Snapshot{}, fmt.Errorf("history: snapshot locations %s: %w", storyID, err)
	}
	for rows.Next() {
		var location SnapshotLocation
		if err := rows.Scan(&location.PlaceID, &location.Name, &location.Lat, &location.Lon,
			&location.Precision, &location.Role, &location.Weight, &location.Country); err != nil {
			rows.Close()
			return Snapshot{}, err
		}
		snapshot.Locations = append(snapshot.Locations, location)
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return Snapshot{}, err
	}
	rows.Close()
	if len(snapshot.Locations) > maxSnapshotLocations {
		snapshot.Locations = snapshot.Locations[:maxSnapshotLocations]
		snapshot.LocationsTruncated = true
	}

	snapshot.Articles = make([]SnapshotArticle, 0, 16)
	articleRows, err := tx.Query(ctx, `
SELECT a.id, a.source_id, COALESCE(s.name, ''), a.title, a.url, a.published_at, a.lang
FROM articles a
LEFT JOIN sources s ON s.id = a.source_id
WHERE a.story_id=$1
  AND NOT EXISTS (SELECT 1 FROM wire_time_suppression sup WHERE sup.article_id = a.id)
ORDER BY a.published_at DESC, a.id
LIMIT $2`, storyID, maxSnapshotArticles+1)
	if err != nil {
		return Snapshot{}, fmt.Errorf("history: snapshot articles %s: %w", storyID, err)
	}
	for articleRows.Next() {
		var article SnapshotArticle
		if err := articleRows.Scan(&article.ID, &article.SourceID, &article.SourceName,
			&article.Title, &article.URL, &article.PublishedAt, &article.Lang); err != nil {
			articleRows.Close()
			return Snapshot{}, err
		}
		snapshot.Articles = append(snapshot.Articles, article)
	}
	if err := articleRows.Err(); err != nil {
		articleRows.Close()
		return Snapshot{}, err
	}
	articleRows.Close()
	if len(snapshot.Articles) > maxSnapshotArticles {
		snapshot.Articles = snapshot.Articles[:maxSnapshotArticles]
		snapshot.ArticlesTruncated = true
	}
	return snapshot, nil
}

func snapshotHash(snapshot Snapshot) (string, error) {
	raw, err := json.Marshal(snapshot)
	if err != nil {
		return "", fmt.Errorf("history: hash snapshot: %w", err)
	}
	sum := sha256.Sum256(raw)
	return "sh:" + hex.EncodeToString(sum[:]), nil
}

func distinctSources(articles []SnapshotArticle) int {
	seen := make(map[string]bool)
	for _, article := range articles {
		seen[article.SourceID] = true
	}
	return len(seen)
}

func primaryPlace(snapshot Snapshot) string {
	for _, location := range snapshot.Locations {
		if location.PlaceID == snapshot.PrimaryLoc && location.Name != "" {
			return location.Name
		}
	}
	if len(snapshot.Locations) > 0 {
		return snapshot.Locations[0].Name
	}
	return ""
}

func compareSnapshots(previous, current Snapshot) Changes {
	changes := Changes{
		TitleChanged:       previous.Title != current.Title,
		BriefChanged:       previous.Brief != current.Brief,
		CategoryChanged:    previous.Category != current.Category,
		PlaceChanged:       previous.PrimaryLoc != current.PrimaryLoc || !sameLocations(previous.Locations, current.Locations),
		SourceCountChanged: previous.SourceCount != current.SourceCount,
	}
	before := make(map[string]SnapshotArticle, len(previous.Articles))
	for _, article := range previous.Articles {
		before[article.ID] = article
	}
	after := make(map[string]SnapshotArticle, len(current.Articles))
	for _, article := range current.Articles {
		after[article.ID] = article
	}
	for id, article := range after {
		if _, exists := before[id]; !exists {
			changes.MembershipChanged = true
			if len(changes.SourcesAdded) < maxChangeIDs {
				changes.SourcesAdded = append(changes.SourcesAdded, article)
			} else {
				changes.Truncated = true
			}
		}
	}
	for id, article := range before {
		if _, exists := after[id]; !exists {
			changes.MembershipChanged = true
			if len(changes.SourcesRemoved) < maxChangeIDs {
				changes.SourcesRemoved = append(changes.SourcesRemoved, article)
			} else {
				changes.Truncated = true
			}
		}
	}
	sort.Slice(changes.SourcesAdded, func(i, j int) bool {
		return changes.SourcesAdded[i].ID < changes.SourcesAdded[j].ID
	})
	sort.Slice(changes.SourcesRemoved, func(i, j int) bool {
		return changes.SourcesRemoved[i].ID < changes.SourcesRemoved[j].ID
	})
	return changes
}

func sameLocations(a, b []SnapshotLocation) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

// RelationInput is one applied link projection change. The caller must have
// already applied the generation authority check in the same transaction.
type RelationInput struct {
	A          string
	B          string
	Remove     bool
	Type       int16
	Direction  int16
	Confidence float32
	Strength   float32
	Unverified bool
	Generation uint64
	ObservedAt *time.Time
	Baseline   bool
}

// RecordRelation stores one immutable relationship event when the applied
// projection actually changes. Same-generation redelivery is idempotent.
func RecordRelation(ctx context.Context, tx pgx.Tx, input RelationInput) error {
	a, b := input.A, input.B
	if a == "" || b == "" || a == b {
		return nil
	}
	if a > b {
		a, b = b, a
	}
	if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock(hashtext($1)::bigint)`, "dor:relation:"+a+"|"+b); err != nil {
		return fmt.Errorf("history: lock relation %s/%s: %w", a, b, err)
	}
	var last struct {
		action     string
		linkType   int16
		direction  int16
		confidence float32
		strength   float32
		unverified bool
		generation uint64
	}
	err := tx.QueryRow(ctx, `
SELECT action, type, direction, confidence, strength, unverified, generation
FROM story_relation_events
WHERE story_a=$1 AND story_b=$2
ORDER BY seq DESC
LIMIT 1`, a, b).Scan(&last.action, &last.linkType, &last.direction,
		&last.confidence, &last.strength, &last.unverified, &last.generation)
	hasLast := err == nil
	if err != nil && !errors.Is(err, pgx.ErrNoRows) {
		return fmt.Errorf("history: read relation %s/%s: %w", a, b, err)
	}

	action := ""
	switch {
	case input.Baseline:
		if hasLast {
			return nil
		}
		action = "baseline"
	case input.Remove:
		if hasLast && last.action == "removed" {
			return nil
		}
		action = "removed"
	default:
		if hasLast && last.action != "removed" &&
			last.linkType == input.Type && last.direction == input.Direction &&
			last.confidence == input.Confidence && last.strength == input.Strength &&
			last.unverified == input.Unverified {
			return nil
		}
		if hasLast && last.action != "removed" {
			action = "updated"
		} else {
			action = "added"
		}
	}
	if action == "removed" && input.Remove {
		// A removal has no current link fields; keep the historical generation.
		input.Type, input.Direction, input.Confidence, input.Strength, input.Unverified = 0, 2, 0, 0, false
	}
	recordedAt, err := databaseNow(ctx, tx)
	if err != nil {
		return err
	}
	aTitle, bTitle, labelsPartial := relationLabels(ctx, tx, a, b)
	id := relationEventID(a, b, input.Generation, action, input)
	if _, err := tx.Exec(ctx, `
INSERT INTO story_relation_events (
    id, schema_version, story_a, story_b, action, generation, type, direction,
    confidence, strength, unverified, observed_at, recorded_at,
    story_a_title, story_b_title, labels_partial
) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16)
ON CONFLICT (id) DO NOTHING`,
		id, SchemaVersion, a, b, action, int64(input.Generation), input.Type,
		input.Direction, input.Confidence, input.Strength, input.Unverified,
		input.ObservedAt, recordedAt, aTitle, bTitle, labelsPartial,
	); err != nil {
		return fmt.Errorf("history: insert relation %s/%s: %w", a, b, err)
	}
	return nil
}

func databaseNow(ctx context.Context, tx pgx.Tx) (time.Time, error) {
	var at time.Time
	if err := tx.QueryRow(ctx, `SELECT clock_timestamp()`).Scan(&at); err != nil {
		return time.Time{}, fmt.Errorf("history: database clock: %w", err)
	}
	return at.UTC(), nil
}

func relationLabels(ctx context.Context, tx pgx.Tx, a, b string) (string, string, bool) {
	titles := map[string]string{}
	rows, err := tx.Query(ctx, `SELECT id, title FROM stories WHERE id = ANY($1)`, []string{a, b})
	if err == nil {
		for rows.Next() {
			var id, title string
			if rows.Scan(&id, &title) == nil {
				titles[id] = title
			}
		}
		rows.Close()
	}
	aTitle, bTitle := titles[a], titles[b]
	return aTitle, bTitle, aTitle == "" || bTitle == ""
}

func relationEventID(a, b string, generation uint64, action string, input RelationInput) string {
	raw := fmt.Sprintf("%s|%s|%d|%s|%d|%d|%f|%f|%t", a, b, generation, action,
		input.Type, input.Direction, input.Confidence, input.Strength, input.Unverified)
	sum := sha256.Sum256([]byte(raw))
	return "se:" + hex.EncodeToString(sum[:16])
}

// captureBaselineRelations records the current link projection once for a new
// story baseline. It never fabricates a historical creation time for a link.
func captureBaselineRelations(ctx context.Context, tx pgx.Tx, storyID string) (bool, error) {
	rows, err := tx.Query(ctx, `
SELECT l.a, l.b, l.type, l.direction, l.confidence, l.strength, l.unverified,
       l.updated_at, COALESCE(g.generation, 0)
FROM links l
LEFT JOIN link_generations g ON g.a=l.a AND g.b=l.b
WHERE l.a=$1 OR l.b=$1
ORDER BY l.updated_at DESC, l.a, l.b
LIMIT $2`, storyID, maxBaselineRelations+1)
	if err != nil {
		return false, fmt.Errorf("history: baseline relations %s: %w", storyID, err)
	}
	type baselineLink struct {
		a, b       string
		linkType   int16
		direction  int16
		confidence float32
		strength   float32
		unverified bool
		updatedAt  time.Time
		generation uint64
	}
	links := make([]baselineLink, 0, maxBaselineRelations+1)
	for rows.Next() {
		var link baselineLink
		var generation int64
		if err := rows.Scan(&link.a, &link.b, &link.linkType, &link.direction,
			&link.confidence, &link.strength, &link.unverified, &link.updatedAt,
			&generation); err != nil {
			rows.Close()
			return false, err
		}
		if generation > 0 {
			link.generation = uint64(generation)
		}
		links = append(links, link)
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return false, err
	}
	rows.Close()
	truncated := len(links) > maxBaselineRelations
	if truncated {
		links = links[:maxBaselineRelations]
	}
	for _, link := range links {
		observed := link.updatedAt
		if err := RecordRelation(ctx, tx, RelationInput{
			A: link.a, B: link.b, Type: link.linkType, Direction: link.direction,
			Confidence: link.confidence, Strength: link.strength,
			Unverified: link.unverified, Generation: link.generation,
			ObservedAt: &observed, Baseline: true,
		}); err != nil {
			return false, err
		}
	}
	return truncated, nil
}

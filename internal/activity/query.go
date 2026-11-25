package activity

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// ErrCursorExpired means the client cursor predates the retained window.
var ErrCursorExpired = errors.New("activity: cursor is outside retention")

// ErrInvalidCursor means the cursor is malformed.
var ErrInvalidCursor = errors.New("activity: malformed cursor")

// ListParams are bounded filters for the activity list.
type ListParams struct {
	// Tail asks for the newest events in ascending display order. It is used
	// for the first page; subsequent polls advance with Cursor.
	Tail    bool
	Cursor  string
	Limit   int
	Stage   string
	Outcome string
	Article string
	Story   string
	Query   string
	Since   time.Time
	Until   time.Time
}

// Coverage describes what the durable store can and cannot explain.
type Coverage struct {
	Available       bool   `json:"available"`
	Reason          string `json:"reason,omitempty"`
	CaptureStart    int64  `json:"capture_start,omitempty"`
	RetentionHours  int    `json:"retention_hours"`
	RecorderEnabled bool   `json:"recorder_enabled"`
	RecorderReason  string `json:"recorder_reason,omitempty"`
	QueueDepth      int    `json:"queue_depth"`
	Dropped         int64  `json:"dropped"`
	WriteErrors     int64  `json:"write_errors"`
	Partial         bool   `json:"partial"`
	PartialReason   string `json:"partial_reason,omitempty"`
}

// Page is one bounded activity page. Events are ordered by commit time;
// a bounded late-commit recheck may repeat a few already-seen ids, so clients
// still deduplicate by id. The recheck never blocks forward progress.
type Page struct {
	Available     bool     `json:"available"`
	Reason        string   `json:"reason,omitempty"`
	ServerTime    int64    `json:"server_time"`
	Events        []Event  `json:"events"`
	NextCursor    string   `json:"next_cursor,omitempty"`
	HasMore       bool     `json:"has_more"`
	OverlapMS     int64    `json:"overlap_ms"`
	RecheckLimit  int      `json:"late_recheck_limit"`
	CursorExpired bool     `json:"cursor_expired,omitempty"`
	Coverage      Coverage `json:"coverage"`
}

// ArticleActivity is one report's observed attempts, ascending.
type ArticleActivity struct {
	Available  bool     `json:"available"`
	Reason     string   `json:"reason,omitempty"`
	ServerTime int64    `json:"server_time"`
	ArticleID  string   `json:"article_id"`
	Aliases    []string `json:"aliases"`
	Title      string   `json:"title,omitempty"`
	URL        string   `json:"url,omitempty"`
	SourceID   string   `json:"source_id,omitempty"`
	SourceName string   `json:"source_name,omitempty"`
	StoryID    string   `json:"story_id,omitempty"`
	Events     []Event  `json:"events"`
	Truncated  bool     `json:"truncated"`
	Coverage   Coverage `json:"coverage"`
}

// StoryActivity is one story's related processing events.
type StoryActivity struct {
	Available  bool     `json:"available"`
	Reason     string   `json:"reason,omitempty"`
	ServerTime int64    `json:"server_time"`
	StoryID    string   `json:"story_id"`
	Events     []Event  `json:"events"`
	Truncated  bool     `json:"truncated"`
	Coverage   Coverage `json:"coverage"`
}

// Reader reads the shared processing-event table. It is safe to use from a
// gateway-only process: it does not require a recorder or running agents.
type Reader struct {
	pool      *pgxpool.Pool
	retention time.Duration
	recorder  Recorder
}

// NewReader builds a reader. A nil recorder means this process does not
// capture events; the shared table may still be queryable.
func NewReader(pool *pgxpool.Pool, retention time.Duration, recorder Recorder) *Reader {
	if retention <= 0 {
		retention = 7 * 24 * time.Hour
	}
	return &Reader{pool: pool, retention: retention, recorder: recorder}
}

const (
	cursorOverlap = 5 * time.Second
	// cursorRecheck bounds how many already-seen late-commit candidates are
	// re-read per page. It is a tolerance, not proof of complete delivery.
	cursorRecheck = 10
)

type cursor struct {
	at time.Time
	id string
}

func encodeCursor(at time.Time, id string) string {
	raw := fmt.Sprintf("%d|%s", at.UTC().UnixMicro(), id)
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
	parts := strings.SplitN(string(decoded), "|", 2)
	if len(parts) != 2 {
		return cursor{}, ErrInvalidCursor
	}
	var micro int64
	if _, err := fmt.Sscanf(parts[0], "%d", &micro); err != nil || micro <= 0 || parts[1] == "" || len(parts[1]) > 200 {
		return cursor{}, ErrInvalidCursor
	}
	return cursor{at: time.UnixMicro(micro).UTC(), id: parts[1]}, nil
}

var allowedOutcomes = map[string]bool{
	string(OutcomeRunning): true, string(OutcomeCompleted): true,
	string(OutcomeCompletedWithFallback): true, string(OutcomeRetrying): true,
	string(OutcomeDiscarded): true, string(OutcomeTerminalFailure): true,
	string(OutcomeInterrupted): true, string(OutcomeSkipped): true,
	string(OutcomeUnknown): true,
}

// allowedStages is the documented set of consumer stages that can emit
// per-report activity. Producer/poll agents are intentionally absent: their
// work is aggregate and not attributed to individual reports.
var allowedStages = map[string]bool{
	StageNormalize: true, StageClassify: true, StagePlot: true, StageEmbed: true,
	StageCluster: true, StageRelation: true, StageEditor: true,
	"publisher-enrich": true, "publisher-story": true, "publisher-alert": true,
	"matcher-articles": true, "matcher-stories": true, "notifier": true,
	"echo": true,
}

func validFilter(value string, allow map[string]bool) bool {
	return value == "" || allow[value]
}

func boundedID(value string) bool {
	return len(value) <= 200 && !strings.ContainsAny(value, "\x00\n\r\t")
}

// List returns a bounded ascending page of observed activity.
func (r *Reader) List(ctx context.Context, params ListParams) (Page, error) {
	page := Page{ServerTime: time.Now().UTC().Unix(), OverlapMS: cursorOverlap.Milliseconds()}
	if r == nil || r.pool == nil {
		page.Reason = "durable activity storage is not configured"
		return page, nil
	}
	if !validFilter(params.Stage, allowedStages) {
		return page, fmt.Errorf("activity: unknown stage filter")
	}
	if !validFilter(params.Outcome, allowedOutcomes) {
		return page, fmt.Errorf("activity: unknown outcome filter")
	}
	if !boundedID(params.Article) || !boundedID(params.Story) {
		return page, fmt.Errorf("activity: invalid entity filter")
	}
	if len(params.Query) > 80 {
		return page, fmt.Errorf("activity: search query is too long")
	}
	limit := params.Limit
	if limit <= 0 {
		limit = 50
	}
	if limit > 200 {
		limit = 200
	}
	cur, err := decodeCursor(params.Cursor)
	if err != nil {
		return page, err
	}
	page.Coverage = r.coverage(ctx)
	if !cur.at.IsZero() && cur.at.Before(time.Now().UTC().Add(-r.retention)) {
		page.CursorExpired = true
		page.Reason = "cursor is older than the retained activity window"
		return page, ErrCursorExpired
	}

	args := []any{}
	where := []string{"TRUE"}
	addOne := func(column string, value any) {
		args = append(args, value)
		where = append(where, fmt.Sprintf("%s = $%d", column, len(args)))
	}
	addCompare := func(column, operator string, value any) {
		args = append(args, value)
		where = append(where, fmt.Sprintf("%s %s $%d", column, operator, len(args)))
	}
	addPair := func(clause string, value string) {
		args = append(args, value, value)
		where = append(where, fmt.Sprintf(clause, len(args)-1, len(args)))
	}
	if !params.Since.IsZero() {
		addCompare("committed_at", ">=", params.Since.UTC())
	}
	if !params.Until.IsZero() {
		addCompare("committed_at", "<=", params.Until.UTC())
	}
	if params.Stage != "" {
		addOne("stage", params.Stage)
	}
	if params.Outcome != "" {
		addOne("outcome", params.Outcome)
	}
	if params.Article != "" {
		addPair("(canonical_article_id = $%d OR raw_article_id = $%d)", params.Article)
	}
	if params.Story != "" {
		addPair("(story_id = $%d OR related_story_id = $%d)", params.Story)
	}
	if q := strings.TrimSpace(params.Query); q != "" {
		addPair("(title ILIKE $%d OR source_name ILIKE $%d)", "%"+escapeLike(q)+"%")
	}
	baseArgs, baseWhere := args, where

	queryEvents := func(order string, fetch int, extra func([]any, []string) ([]any, []string)) ([]Event, []time.Time, error) {
		args := append([]any(nil), baseArgs...)
		where := append([]string(nil), baseWhere...)
		if extra != nil {
			args, where = extra(args, where)
		}
		args = append(args, fetch)
		query := fmt.Sprintf(`
SELECT id, schema_version, instance_id, stage, kind, outcome, occurred_at,
       input_message_id, input_subject, stream_domain, stream_sequence, delivery,
       attempt, raw_article_id, canonical_article_id, story_id, related_story_id,
       pair_generation, duration_ms, source_id, source_name, title, url, backend,
       model, reason_code, summary, committed_at
FROM processing_events
WHERE %s
ORDER BY %s
LIMIT $%d`, strings.Join(where, " AND "), order, len(args))
		rows, err := r.pool.Query(ctx, query, args...)
		if err != nil {
			return nil, nil, err
		}
		defer rows.Close()
		events := make([]Event, 0, fetch)
		commits := make([]time.Time, 0, fetch)
		for rows.Next() {
			event, commit, err := scanEvent(rows)
			if err != nil {
				return nil, nil, err
			}
			events = append(events, event)
			commits = append(commits, commit)
		}
		if err := rows.Err(); err != nil {
			return nil, nil, err
		}
		return events, commits, nil
	}
	unavailable := func() (Page, error) {
		page.Available = false
		page.Reason = "activity storage is unavailable"
		page.Coverage.Available = false
		page.Coverage.Reason = page.Reason
		return page, nil
	}

	// The first page can tail the newest retained events. Everything after
	// that advances by the commit-time keyset below.
	if cur.at.IsZero() && params.Tail {
		events, commits, err := queryEvents("committed_at DESC, id DESC", limit+1, nil)
		if err != nil {
			return unavailable()
		}
		if len(events) > limit {
			// The extra row is older than the tail we return.
			events = events[:limit]
			commits = commits[:limit]
		}
		for i, j := 0, len(events)-1; i < j; i, j = i+1, j-1 {
			events[i], events[j] = events[j], events[i]
			commits[i], commits[j] = commits[j], commits[i]
		}
		if len(events) > 0 && !commits[len(commits)-1].IsZero() {
			page.NextCursor = encodeCursor(commits[len(commits)-1], events[len(events)-1].ID)
		}
		page.Available = true
		page.Events = r.enrich(ctx, events)
		return page, nil
	}

	// Forward paging always advances on a strict (committed_at, id) keyset,
	// so a dense overlap window cannot pin the cursor. A bounded recheck reads
	// recent rows just before the cursor to tolerate late commits; repeated
	// ids are expected and clients deduplicate them.
	recheckLimit := 0
	if !cur.at.IsZero() && limit > 10 {
		recheckLimit = cursorRecheck
		if tenth := limit / 10; tenth < recheckLimit {
			recheckLimit = tenth
		}
		if recheckLimit < 1 {
			recheckLimit = 1
		}
	}
	page.RecheckLimit = recheckLimit
	progressLimit := limit - recheckLimit

	var progress []Event
	var progressCommits []time.Time
	extra := func(args []any, where []string) ([]any, []string) {
		if cur.at.IsZero() {
			return args, where
		}
		args = append(args, cur.at, cur.id)
		where = append(where, fmt.Sprintf("(committed_at, id) > ($%d, $%d)", len(args)-1, len(args)))
		return args, where
	}
	progress, progressCommits, err = queryEvents("committed_at ASC, id ASC", progressLimit+1, extra)
	if err != nil {
		return unavailable()
	}
	if len(progress) > progressLimit {
		progress = progress[:progressLimit]
		progressCommits = progressCommits[:progressLimit]
		page.HasMore = true
	}

	var recheck []Event
	if recheckLimit > 0 {
		recheck, _, err = queryEvents("committed_at DESC, id DESC", recheckLimit,
			func(args []any, where []string) ([]any, []string) {
				args = append(args, cur.at.Add(-cursorOverlap), cur.at, cur.id)
				where = append(where, fmt.Sprintf(
					"committed_at >= $%d AND (committed_at, id) < ($%d, $%d)",
					len(args)-2, len(args)-1, len(args)))
				return args, where
			})
		if err != nil {
			return unavailable()
		}
	}

	events := make([]Event, 0, len(recheck)+len(progress))
	commits := make([]time.Time, 0, len(recheck)+len(progress))
	for i := len(recheck) - 1; i >= 0; i-- {
		events = append(events, recheck[i])
	}
	for i := range progress {
		events = append(events, progress[i])
		commits = append(commits, progressCommits[i])
	}
	if len(progress) > 0 && !commits[len(commits)-1].IsZero() {
		page.NextCursor = encodeCursor(commits[len(commits)-1], events[len(events)-1].ID)
	} else if !cur.at.IsZero() {
		// No forward rows: keep the cursor so the bounded recheck can run
		// again without moving backwards.
		page.NextCursor = encodeCursor(cur.at, cur.id)
	}
	page.Available = true
	page.Events = r.enrich(ctx, events)
	return page, nil
}

func scanEvent(rows pgx.Rows) (Event, time.Time, error) {
	var event Event
	var kind, outcome string
	var summary []byte
	var duration *int64
	var committed time.Time
	var streamSequence, delivery, pairGeneration int64
	err := rows.Scan(
		&event.ID, &event.SchemaVersion, &event.InstanceID, &event.Stage, &kind, &outcome,
		&event.OccurredAt, &event.InputMessageID, &event.InputSubject, &event.StreamDomain,
		&streamSequence, &delivery, &event.Attempt, &event.RawArticleID, &event.CanonicalArticleID,
		&event.StoryID, &event.RelatedStoryID, &pairGeneration, &duration, &event.SourceID,
		&event.SourceName, &event.Title, &event.URL, &event.Backend, &event.Model,
		&event.ReasonCode, &summary, &committed,
	)
	if err != nil {
		return Event{}, time.Time{}, err
	}
	event.Kind = Kind(kind)
	event.Outcome = Outcome(outcome)
	event.StreamSequence = uint64(streamSequence)
	event.Delivery = uint64(delivery)
	event.PairGeneration = uint64(pairGeneration)
	event.DurationMS = duration
	if len(summary) > 0 {
		_ = json.Unmarshal(summary, &event.Summary)
	}
	return event, committed, nil
}

// Article returns one report's observed attempts, oldest first.
func (r *Reader) Article(ctx context.Context, id string, limit int) (ArticleActivity, error) {
	out := ArticleActivity{ServerTime: time.Now().UTC().Unix(), ArticleID: id}
	if r == nil || r.pool == nil {
		out.Reason = "durable activity storage is not configured"
		return out, nil
	}
	if !boundedID(id) || strings.TrimSpace(id) == "" {
		return out, fmt.Errorf("activity: invalid article id")
	}
	if limit <= 0 || limit > 500 {
		limit = 200
	}
	out.Coverage = r.coverage(ctx)
	rows, err := r.pool.Query(ctx, `
SELECT id, schema_version, instance_id, stage, kind, outcome, occurred_at,
       input_message_id, input_subject, stream_domain, stream_sequence, delivery,
       attempt, raw_article_id, canonical_article_id, story_id, related_story_id,
       pair_generation, duration_ms, source_id, source_name, title, url, backend,
       model, reason_code, summary, committed_at
FROM processing_events
WHERE canonical_article_id = $1 OR raw_article_id = $1
ORDER BY occurred_at ASC, id ASC
LIMIT $2`, id, limit+1)
	if err != nil {
		out.Reason = "activity storage is unavailable"
		out.Coverage.Available = false
		out.Coverage.Reason = out.Reason
		return out, nil
	}
	defer rows.Close()
	var events []Event
	for rows.Next() {
		event, _, err := scanEvent(rows)
		if err != nil {
			return out, err
		}
		events = append(events, event)
	}
	if err := rows.Err(); err != nil {
		return out, err
	}
	if len(events) > limit {
		events = events[:limit]
		out.Truncated = true
	}
	out.Events = r.enrich(ctx, events)
	out.Available = true
	aliases := make(map[string]bool)
	for _, event := range events {
		if event.RawArticleID != "" && event.RawArticleID != id {
			aliases[event.RawArticleID] = true
		}
		if event.CanonicalArticleID != "" && event.CanonicalArticleID != id {
			aliases[event.CanonicalArticleID] = true
		}
		if out.StoryID == "" && event.StoryID != "" {
			out.StoryID = event.StoryID
		}
	}
	out.Aliases = make([]string, 0, len(aliases))
	for alias := range aliases {
		out.Aliases = append(out.Aliases, alias)
	}
	return out, nil
}

// Story returns processing events that mention one story.
func (r *Reader) Story(ctx context.Context, id string, limit int) (StoryActivity, error) {
	out := StoryActivity{ServerTime: time.Now().UTC().Unix(), StoryID: id}
	if r == nil || r.pool == nil {
		out.Reason = "durable activity storage is not configured"
		return out, nil
	}
	if !boundedID(id) || strings.TrimSpace(id) == "" {
		return out, fmt.Errorf("activity: invalid story id")
	}
	if limit <= 0 || limit > 500 {
		limit = 300
	}
	out.Coverage = r.coverage(ctx)
	rows, err := r.pool.Query(ctx, `
SELECT id, schema_version, instance_id, stage, kind, outcome, occurred_at,
       input_message_id, input_subject, stream_domain, stream_sequence, delivery,
       attempt, raw_article_id, canonical_article_id, story_id, related_story_id,
       pair_generation, duration_ms, source_id, source_name, title, url, backend,
       model, reason_code, summary, committed_at
FROM processing_events
WHERE story_id = $1 OR related_story_id = $1
ORDER BY occurred_at ASC, id ASC
LIMIT $2`, id, limit+1)
	if err != nil {
		out.Reason = "activity storage is unavailable"
		out.Coverage.Available = false
		out.Coverage.Reason = out.Reason
		return out, nil
	}
	defer rows.Close()
	var events []Event
	for rows.Next() {
		event, _, err := scanEvent(rows)
		if err != nil {
			return out, err
		}
		events = append(events, event)
	}
	if err := rows.Err(); err != nil {
		return out, err
	}
	if len(events) > limit {
		events = events[:limit]
		out.Truncated = true
	}
	out.Events = r.enrich(ctx, events)
	out.Available = true
	return out, nil
}

// coverage reports the retained window and this process's capture health.
func (r *Reader) coverage(ctx context.Context) Coverage {
	coverage := Coverage{RetentionHours: int(r.retention.Hours())}
	if r == nil || r.pool == nil {
		coverage.Reason = "durable activity storage is not configured"
		return coverage
	}
	if r.recorder != nil {
		stats := r.recorder.Stats()
		coverage.RecorderEnabled = stats.Enabled
		coverage.RecorderReason = stats.Reason
		coverage.QueueDepth = stats.QueueDepth
		coverage.Dropped = stats.Dropped
		coverage.WriteErrors = stats.WriteErrors
	} else {
		coverage.RecorderReason = "this process does not run pipeline agents"
	}
	var earliest *time.Time
	err := r.pool.QueryRow(ctx, `
SELECT min(committed_at) FROM processing_events
WHERE committed_at >= now() - $1::interval`, fmt.Sprintf("%d seconds", int(r.retention.Seconds()))).Scan(&earliest)
	if err != nil {
		coverage.Reason = "activity storage is unavailable; run migrations"
		return coverage
	}
	coverage.Available = true
	if earliest != nil {
		coverage.CaptureStart = earliest.Unix()
	}
	if coverage.Dropped > 0 || coverage.WriteErrors > 0 {
		coverage.Partial = true
		coverage.PartialReason = "this process dropped or failed to write some events"
	}
	return coverage
}

// enrich fills empty title/source/url fields from the durable article mirror.
// It never reads article bodies or private columns.
func (r *Reader) enrich(ctx context.Context, events []Event) []Event {
	if len(events) == 0 || r.pool == nil {
		return events
	}
	ids := make(map[string]bool)
	for _, event := range events {
		if event.CanonicalArticleID != "" && (event.Title == "" || event.SourceName == "") {
			ids[event.CanonicalArticleID] = true
		}
	}
	if len(ids) == 0 {
		return events
	}
	args := make([]string, 0, len(ids))
	for id := range ids {
		args = append(args, id)
	}
	type meta struct {
		sourceID, title, url string
	}
	byID := make(map[string]meta, len(args))
	rows, err := r.pool.Query(ctx, `
SELECT id, source_id, title, url FROM articles
WHERE id = ANY($1)
  AND NOT EXISTS (SELECT 1 FROM wire_time_suppression s WHERE s.article_id = articles.id)`, args)
	if err != nil {
		return events
	}
	for rows.Next() {
		var id string
		var item meta
		if err := rows.Scan(&id, &item.sourceID, &item.title, &item.url); err == nil {
			byID[id] = item
		}
	}
	rows.Close()
	if len(byID) == 0 {
		return events
	}
	sourceIDs := make(map[string]bool)
	for _, item := range byID {
		if item.sourceID != "" {
			sourceIDs[item.sourceID] = true
		}
	}
	sourceArgs := make([]string, 0, len(sourceIDs))
	for id := range sourceIDs {
		sourceArgs = append(sourceArgs, id)
	}
	sourceNames := make(map[string]string, len(sourceArgs))
	if len(sourceArgs) > 0 {
		rows, err := r.pool.Query(ctx, `SELECT id, name FROM sources WHERE id = ANY($1)`, sourceArgs)
		if err == nil {
			for rows.Next() {
				var id, name string
				if rows.Scan(&id, &name) == nil {
					sourceNames[id] = name
				}
			}
			rows.Close()
		}
	}
	for i := range events {
		item, ok := byID[events[i].CanonicalArticleID]
		if !ok {
			continue
		}
		if events[i].Title == "" {
			events[i].Title = item.title
		}
		if events[i].URL == "" {
			events[i].URL = item.url
		}
		if events[i].SourceID == "" {
			events[i].SourceID = item.sourceID
		}
		if events[i].SourceName == "" {
			events[i].SourceName = sourceNames[item.sourceID]
		}
	}
	return events
}

func escapeLike(value string) string {
	replacer := strings.NewReplacer(`\`, `\\`, `%`, `\%`, `_`, `\_`)
	return replacer.Replace(value)
}

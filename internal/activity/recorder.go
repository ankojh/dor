package activity

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

func processPID() int { return os.Getpid() }

// RecorderOptions configure the durable recorder.
type RecorderOptions struct {
	// QueueSize bounds accepted-but-unwritten events. Default 4096.
	QueueSize int
	// BatchSize is the maximum rows per insert. Default 100.
	BatchSize int
	// FlushInterval bounds how long an event waits. Default 500ms.
	FlushInterval time.Duration
	// Retention bounds stored events. Default 7 days.
	Retention time.Duration
	// WriteTimeout bounds one flush or prune statement. Default 5s.
	WriteTimeout time.Duration
	// InstanceID identifies this process in every event. Default derived
	// from host and pid.
	InstanceID string
	Logger     *slog.Logger
}

// DefaultRecorderOptions returns the documented defaults.
func DefaultRecorderOptions() RecorderOptions {
	host, _ := os.Hostname()
	return RecorderOptions{
		QueueSize:     4096,
		BatchSize:     100,
		FlushInterval: 500 * time.Millisecond,
		Retention:     7 * 24 * time.Hour,
		WriteTimeout:  5 * time.Second,
		InstanceID:    NewInstanceID(host),
	}
}

// PostgresRecorder is the bounded asynchronous writer. It owns its own pool
// handle through the store's pool and never touches business tables.
type PostgresRecorder struct {
	pool *pgxpool.Pool
	opts RecorderOptions
	log  *slog.Logger

	queue chan Event
	done  chan struct{}
	once  sync.Once

	accepted    atomic.Int64
	dropped     atomic.Int64
	flushed     atomic.Int64
	writeErrors atomic.Int64
	pruned      atomic.Int64
}

// NewPostgresRecorder starts the batch loop. A nil pool returns a disabled
// recorder rather than pretending capture is available.
func NewPostgresRecorder(pool *pgxpool.Pool, opts RecorderOptions) Recorder {
	if pool == nil {
		return Disabled{ReasonText: "Postgres is not configured for this process"}
	}
	def := DefaultRecorderOptions()
	if opts.QueueSize <= 0 {
		opts.QueueSize = def.QueueSize
	}
	if opts.BatchSize <= 0 {
		opts.BatchSize = def.BatchSize
	}
	if opts.FlushInterval <= 0 {
		opts.FlushInterval = def.FlushInterval
	}
	if opts.Retention <= 0 {
		opts.Retention = def.Retention
	}
	if opts.WriteTimeout <= 0 {
		opts.WriteTimeout = def.WriteTimeout
	}
	if opts.InstanceID == "" {
		opts.InstanceID = def.InstanceID
	}
	if opts.Logger == nil {
		opts.Logger = slog.Default()
	}
	r := &PostgresRecorder{
		pool:  pool,
		opts:  opts,
		log:   opts.Logger,
		queue: make(chan Event, opts.QueueSize),
		done:  make(chan struct{}),
	}
	go r.loop()
	return r
}

// InstanceID returns the recorder's process identity.
func (r *PostgresRecorder) InstanceID() string {
	if r == nil {
		return ""
	}
	return r.opts.InstanceID
}

// Record implements Recorder. A full buffer drops the event and increments
// the drop counter; it never blocks the pipeline.
func (r *PostgresRecorder) Record(event Event) bool {
	if r == nil {
		return false
	}
	if event.ID == "" {
		if event.InputMessageID != "" {
			event.ID = DeterministicID(r.opts.InstanceID, event.Stage, event.InputMessageID, event.Attempt, event.Delivery, event.Kind)
		} else {
			event.ID = RandomID()
		}
	}
	if event.InstanceID == "" {
		event.InstanceID = r.opts.InstanceID
	}
	if event.SchemaVersion == 0 {
		event.SchemaVersion = SchemaVersion
	}
	if event.OccurredAt.IsZero() {
		event.OccurredAt = time.Now().UTC()
	}
	select {
	case r.queue <- event:
		r.accepted.Add(1)
		return true
	default:
		r.dropped.Add(1)
		return false
	}
}

// Stats implements Recorder.
func (r *PostgresRecorder) Stats() Stats {
	if r == nil {
		return Disabled{}.Stats()
	}
	return Stats{
		Enabled:        true,
		QueueDepth:     len(r.queue),
		QueueCapacity:  cap(r.queue),
		Accepted:       r.accepted.Load(),
		Dropped:        r.dropped.Load(),
		Flushed:        r.flushed.Load(),
		WriteErrors:    r.writeErrors.Load(),
		Pruned:         r.pruned.Load(),
		RetentionHours: int(r.opts.Retention / time.Hour),
	}
}

func (r *PostgresRecorder) loop() {
	defer close(r.done)
	ticker := time.NewTicker(r.opts.FlushInterval)
	defer ticker.Stop()
	pruneTicker := time.NewTicker(10 * time.Minute)
	defer pruneTicker.Stop()
	batch := make([]Event, 0, r.opts.BatchSize)
	flush := func() {
		if len(batch) == 0 {
			return
		}
		r.flush(batch)
		batch = batch[:0]
	}
	for {
		select {
		case event, ok := <-r.queue:
			if !ok {
				flush()
				return
			}
			batch = append(batch, event)
			if len(batch) >= r.opts.BatchSize {
				flush()
			}
		case <-ticker.C:
			flush()
		case <-pruneTicker.C:
			r.prune()
		}
	}
}

// Close stops accepting events, flushes the remaining batch and prunes once.
func (r *PostgresRecorder) Close(ctx context.Context) error {
	if r == nil {
		return nil
	}
	r.once.Do(func() { close(r.queue) })
	select {
	case <-r.done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

type eventRow struct {
	event Event
	json  []byte
}

// allowedSummaryKeys is the privacy allowlist for structured output notes.
// Values are scalar observations (counts, flags, category/provenance names),
// never free-form article text, prompts, responses or paths.
var allowedSummaryKeys = map[string]bool{
	"disposition": true, "store_queue_full": true,
	"category": true, "accepted": true, "fallback": true, "degraded": true,
	"confidence": true, "join": true, "source_count": true,
	"available": true, "provenance": true, "cache": true,
	"remove": true, "type": true, "direction": true, "strength": true,
	"unverified": true, "locations": true, "primary": true, "place": true,
	"precision": true,
}

func sanitize(event Event) Event {
	event.Stage = truncate(event.Stage, 80)
	event.InputSubject = truncate(event.InputSubject, 160)
	event.StreamDomain = truncate(event.StreamDomain, 80)
	event.RawArticleID = truncate(event.RawArticleID, 200)
	event.CanonicalArticleID = truncate(event.CanonicalArticleID, 200)
	event.StoryID = truncate(event.StoryID, 200)
	event.RelatedStoryID = truncate(event.RelatedStoryID, 200)
	event.SourceID = truncate(event.SourceID, 200)
	event.SourceName = truncate(event.SourceName, 200)
	event.Title = truncate(event.Title, 400)
	event.URL = truncate(event.URL, 1000)
	event.Backend = truncate(event.Backend, 80)
	event.Model = truncate(event.Model, 120)
	event.ReasonCode = truncate(event.ReasonCode, 80)
	event.Summary = sanitizeSummary(event.Summary)
	return event
}

// sanitizeSummary keeps only allowlisted scalar keys. Unknown keys and
// non-scalar values are dropped rather than stored.
func sanitizeSummary(summary map[string]any) map[string]any {
	if len(summary) == 0 {
		return map[string]any{}
	}
	out := make(map[string]any, len(summary))
	for key, value := range summary {
		if !allowedSummaryKeys[key] {
			continue
		}
		switch v := value.(type) {
		case bool:
			out[key] = v
		case string:
			out[key] = truncate(v, 200)
		case int:
			out[key] = v
		case int32:
			out[key] = int64(v)
		case int64:
			out[key] = v
		case uint32:
			out[key] = int64(v)
		case uint64:
			if v <= uint64(^uint64(0)>>1) {
				out[key] = int64(v)
			}
		case float32:
			out[key] = float64(v)
		case float64:
			out[key] = v
		}
	}
	return out
}

func (r *PostgresRecorder) flush(batch []Event) {
	rows := make([]eventRow, 0, len(batch))
	for _, event := range batch {
		event = sanitize(event)
		raw, err := json.Marshal(event.Summary)
		if err != nil || len(raw) > 8192 {
			raw = []byte(`{"truncated":true}`)
		}
		rows = append(rows, eventRow{event: event, json: raw})
	}
	ctx, cancel := context.WithTimeout(context.Background(), r.opts.WriteTimeout)
	defer cancel()
	if err := r.insert(ctx, rows); err != nil {
		r.writeErrors.Add(1)
		r.dropped.Add(int64(len(rows)))
		r.log.Warn("activity: event batch write failed; capture is partial", "rows", len(rows), "err", err)
		return
	}
	r.flushed.Add(int64(len(rows)))
}

const insertEventSQL = `
INSERT INTO processing_events (
    id, schema_version, instance_id, stage, kind, outcome, occurred_at,
    input_message_id, input_subject, stream_domain, stream_sequence, delivery,
    attempt, raw_article_id, canonical_article_id, story_id, related_story_id,
    pair_generation, duration_ms, source_id, source_name, title, url, backend,
    model, reason_code, summary
) VALUES (
    $1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17,$18,$19,
    $20,$21,$22,$23,$24,$25,$26,$27
) ON CONFLICT (id) DO NOTHING`

func (r *PostgresRecorder) insert(ctx context.Context, rows []eventRow) error {
	batch := &pgx.Batch{}
	for _, row := range rows {
		event := row.event
		var duration *int64
		if event.DurationMS != nil {
			value := *event.DurationMS
			duration = &value
		}
		batch.Queue(insertEventSQL,
			event.ID, event.SchemaVersion, event.InstanceID, event.Stage, string(event.Kind),
			string(event.Outcome), event.OccurredAt, event.InputMessageID, event.InputSubject,
			event.StreamDomain, int64(event.StreamSequence), int64(event.Delivery), event.Attempt,
			event.RawArticleID, event.CanonicalArticleID, event.StoryID, event.RelatedStoryID,
			int64(event.PairGeneration), duration, event.SourceID, event.SourceName,
			event.Title, event.URL, event.Backend, event.Model, event.ReasonCode, string(row.json),
		)
	}
	br := r.pool.SendBatch(ctx, batch)
	return br.Close()
}

// prune deletes at most 20 bounded batches per tick.
func (r *PostgresRecorder) prune() {
	cutoff := time.Now().UTC().Add(-r.opts.Retention)
	for i := 0; i < 20; i++ {
		ctx, cancel := context.WithTimeout(context.Background(), r.opts.WriteTimeout)
		tag, err := r.pool.Exec(ctx, `
DELETE FROM processing_events
WHERE seq IN (
    SELECT seq FROM processing_events WHERE committed_at < $1 ORDER BY seq LIMIT 5000
)`, cutoff)
		cancel()
		if err != nil {
			r.log.Warn("activity: retention prune failed", "err", err)
			return
		}
		r.pruned.Add(tag.RowsAffected())
		if tag.RowsAffected() < 5000 {
			return
		}
	}
}

func truncate(value string, max int) string {
	value = strings.TrimSpace(value)
	if len(value) <= max {
		return value
	}
	return value[:max]
}

// RetentionFromEnv parses a Go duration with a fallback.
func RetentionFromEnv(raw string, fallback time.Duration) time.Duration {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return fallback
	}
	parsed, err := time.ParseDuration(raw)
	if err != nil || parsed <= 0 {
		return fallback
	}
	return parsed
}

// FormatCoverage returns a short operator-facing retention description.
func FormatCoverage(retention time.Duration) string {
	return fmt.Sprintf("%.0f days", retention.Hours()/24)
}

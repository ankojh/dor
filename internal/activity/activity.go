// Package activity records and reads per-report processing evidence.
//
// It is deliberately separate from internal/ops (aggregate, process-local
// telemetry). An Event describes one observed attempt or one observed semantic
// stage result for a concrete report. Events are written to the shared
// Postgres backend by every pipeline process and read by the gateway, so a
// gateway-only process can explain what other processes observed.
//
// Missing or unknown values stay empty; nothing here infers a stage result
// from configuration, a timer, or a healthy agent process.
package activity

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"strings"
	"sync"
	"time"
)

// SchemaVersion is the event schema written by this build.
const SchemaVersion = 1

// Kind is the event's place in an attempt lifecycle.
type Kind string

const (
	// KindAttemptStarted is written when a handler attempt begins.
	KindAttemptStarted Kind = "attempt_started"
	// KindAttemptFinished is written when a handler attempt returns.
	KindAttemptFinished Kind = "attempt_finished"
	// KindSemantic is an observed asynchronous semantic result (for example
	// an embedding batch result, a story assignment, or a relation commit).
	KindSemantic Kind = "stage_observed"
)

// Outcome is the observed state. Running is only ever written by a start
// event; an attempt whose process died before its finish event stays running
// until it is outside retention, never silently completed.
type Outcome string

const (
	OutcomeRunning               Outcome = "running"
	OutcomeCompleted             Outcome = "completed"
	OutcomeCompletedWithFallback Outcome = "completed_with_fallback"
	OutcomeRetrying              Outcome = "retrying"
	OutcomeDiscarded             Outcome = "discarded"
	OutcomeTerminalFailure       Outcome = "terminal_failure"
	OutcomeInterrupted           Outcome = "interrupted"
	OutcomeSkipped               Outcome = "skipped"
	OutcomeUnknown               Outcome = "unknown"
)

// Stage names used by the pipeline. Capture records the agent name verbatim;
// the read API's stage filter accepts the documented consumer stages only.
const (
	StageNormalize = "normalize"
	StageClassify  = "classify"
	StagePlot      = "plot"
	StageEmbed     = "embed"
	StageCluster   = "cluster"
	StageRelation  = "relation"
	StageEditor    = "editor"
	StagePublisher = "publisher"
)

// Event is one durable observation. All timestamps are UTC. Duration is nil
// when the path did not measure it.
type Event struct {
	ID                 string         `json:"id"`
	SchemaVersion      int            `json:"schema_version"`
	InstanceID         string         `json:"instance_id"`
	Stage              string         `json:"stage"`
	Kind               Kind           `json:"kind"`
	Outcome            Outcome        `json:"outcome"`
	OccurredAt         time.Time      `json:"occurred_at"`
	InputMessageID     string         `json:"input_message_id,omitempty"`
	InputSubject       string         `json:"input_subject,omitempty"`
	StreamDomain       string         `json:"stream_domain,omitempty"`
	StreamSequence     uint64         `json:"stream_sequence,omitempty"`
	Delivery           uint64         `json:"delivery,omitempty"`
	Attempt            int            `json:"attempt,omitempty"`
	RawArticleID       string         `json:"raw_article_id,omitempty"`
	CanonicalArticleID string         `json:"canonical_article_id,omitempty"`
	StoryID            string         `json:"story_id,omitempty"`
	RelatedStoryID     string         `json:"related_story_id,omitempty"`
	PairGeneration     uint64         `json:"pair_generation,omitempty"`
	DurationMS         *int64         `json:"duration_ms,omitempty"`
	SourceID           string         `json:"source_id,omitempty"`
	SourceName         string         `json:"source_name,omitempty"`
	Title              string         `json:"title,omitempty"`
	URL                string         `json:"url,omitempty"`
	Backend            string         `json:"backend,omitempty"`
	Model              string         `json:"model,omitempty"`
	ReasonCode         string         `json:"reason_code,omitempty"`
	Summary            map[string]any `json:"summary,omitempty"`
}

// Recorder accepts events without blocking the message handler. A nil
// Recorder is a valid disabled recorder.
type Recorder interface {
	// Record offers one event. It must never block the caller and must never
	// panic. It reports whether the event was accepted into the buffer.
	Record(Event) bool
	// InstanceID identifies the process writing events.
	InstanceID() string
	// Stats reports capture health for this process.
	Stats() Stats
	// Close flushes buffered events, bounded by ctx.
	Close(ctx context.Context) error
}

// Stats is a process-local capture snapshot. Dropped counts explain partial
// coverage; they never mean the event was observed successfully.
type Stats struct {
	Enabled        bool   `json:"enabled"`
	Reason         string `json:"reason,omitempty"`
	QueueDepth     int    `json:"queue_depth"`
	QueueCapacity  int    `json:"queue_capacity"`
	Accepted       int64  `json:"accepted"`
	Dropped        int64  `json:"dropped"`
	Flushed        int64  `json:"flushed"`
	WriteErrors    int64  `json:"write_errors"`
	Pruned         int64  `json:"pruned"`
	RetentionHours int    `json:"retention_hours"`
}

// Disabled is a recorder that captures nothing and reports why.
type Disabled struct{ ReasonText string }

// Record implements Recorder.
func (d Disabled) Record(Event) bool { return false }

// InstanceID implements Recorder.
func (d Disabled) InstanceID() string { return "" }

// Stats implements Recorder.
func (d Disabled) Stats() Stats {
	reason := strings.TrimSpace(d.ReasonText)
	if reason == "" {
		reason = "durable capture is not configured"
	}
	return Stats{Enabled: false, Reason: reason}
}

// Close implements Recorder.
func (d Disabled) Close(context.Context) error { return nil }

// NewInstanceID returns a process identity. The random suffix keeps two
// processes with the same pid on different hosts from colliding.
func NewInstanceID(host string) string {
	host = strings.TrimSpace(host)
	if host == "" {
		host = "unknown-host"
	}
	var b [6]byte
	_, _ = rand.Read(b[:])
	return fmt.Sprintf("%s-%d-%s", host, processPID(), hex.EncodeToString(b[:]))
}

// DeterministicID returns a stable event identity for an attempt lifecycle
// event. A redelivery or an in-place retry has a different delivery/attempt
// pair, so each observed attempt keeps its own identity; repeating the same
// observation within one process is idempotent.
func DeterministicID(instance, stage, messageID string, attempt int, delivery uint64, kind Kind) string {
	sum := sha256.Sum256([]byte(fmt.Sprintf("%s\x00%s\x00%s\x00%d\x00%d\x00%s", instance, stage, messageID, attempt, delivery, kind)))
	return "pe:" + hex.EncodeToString(sum[:16])
}

// EntityID returns a stable identity for an observed semantic result that is
// not tied to one input attempt. The discriminator should include the result
// version that makes the observation distinct (for example a story assignment
// or a link generation), so a crash recovery republishes the same identity and
// does not duplicate a completion.
func EntityID(stage, entity, discriminator string) string {
	sum := sha256.Sum256([]byte(stage + "\x00" + entity + "\x00" + discriminator))
	return "pe:" + hex.EncodeToString(sum[:16])
}

// RandomID returns a fresh event identity for semantic events that are not
// tied to one input message attempt.
func RandomID() string {
	var b [16]byte
	_, _ = rand.Read(b[:])
	return "pe:" + hex.EncodeToString(b[:])
}

// Observation collects semantic notes from inside a handler. The generic
// agent framework starts one per attempt and turns the final notes into the
// finish event. It is safe for concurrent use by one handler's goroutines.
type Observation struct {
	mu      sync.Mutex
	fields  Event
	outcome Outcome
	notes   map[string]any
}

type observationKey struct{}

// WithObservation attaches a fresh observation to ctx.
func WithObservation(ctx context.Context) (context.Context, *Observation) {
	obs := &Observation{}
	return context.WithValue(ctx, observationKey{}, obs), obs
}

// Observe returns the observation attached to ctx, or nil.
func Observe(ctx context.Context) *Observation {
	if ctx == nil {
		return nil
	}
	obs, _ := ctx.Value(observationKey{}).(*Observation)
	return obs
}

// Annotate applies semantic fields to the observation attached to ctx.
// Unknown or absent fields stay empty.
func Annotate(ctx context.Context, event Event) {
	if obs := Observe(ctx); obs != nil {
		obs.Merge(event)
	}
}

// Merge applies non-zero semantic fields. Literal outcome/kind are never
// accepted from a handler except through SetOutcome/SetSkipped.
func (o *Observation) Merge(event Event) {
	if o == nil {
		return
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	if event.RawArticleID != "" {
		o.fields.RawArticleID = event.RawArticleID
	}
	if event.CanonicalArticleID != "" {
		o.fields.CanonicalArticleID = event.CanonicalArticleID
	}
	if event.StoryID != "" {
		o.fields.StoryID = event.StoryID
	}
	if event.RelatedStoryID != "" {
		o.fields.RelatedStoryID = event.RelatedStoryID
	}
	if event.PairGeneration != 0 {
		o.fields.PairGeneration = event.PairGeneration
	}
	if event.SourceID != "" {
		o.fields.SourceID = event.SourceID
	}
	if event.SourceName != "" {
		o.fields.SourceName = event.SourceName
	}
	if event.Title != "" {
		o.fields.Title = event.Title
	}
	if event.URL != "" {
		o.fields.URL = event.URL
	}
	if event.Backend != "" {
		o.fields.Backend = event.Backend
	}
	if event.Model != "" {
		o.fields.Model = event.Model
	}
	if event.ReasonCode != "" {
		o.fields.ReasonCode = event.ReasonCode
	}
	if event.DurationMS != nil {
		o.fields.DurationMS = event.DurationMS
	}
	for key, value := range event.Summary {
		if o.notes == nil {
			o.notes = make(map[string]any, len(event.Summary))
		}
		o.notes[key] = value
	}
}

// SetOutcome overrides the framework outcome for a completed handler, for
// example when a normalization path actually discarded a duplicate.
func (o *Observation) SetOutcome(outcome Outcome) {
	if o == nil {
		return
	}
	o.mu.Lock()
	o.outcome = outcome
	o.mu.Unlock()
}

// Snapshot copies the observation for the finish event.
func (o *Observation) Snapshot() (Event, Outcome) {
	if o == nil {
		return Event{}, ""
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	fields := o.fields
	if len(o.notes) > 0 {
		fields.Summary = make(map[string]any, len(o.notes))
		for key, value := range o.notes {
			fields.Summary[key] = value
		}
	}
	return fields, o.outcome
}

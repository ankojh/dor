// Package history stores immutable story revisions and relationship lifecycle
// events. It is a read model of Dor's recorded knowledge, not a claim that a
// source event happened when an agent ran.
package history

import (
	"errors"
	"time"
)

// SchemaVersion is the history payload schema written by this build.
const SchemaVersion = 1

var (
	// ErrStoryNotFound means neither the current story nor retained history
	// exists for the requested id.
	ErrStoryNotFound = errors.New("history: story not found")
	// ErrRevisionNotFound means the story exists but the requested retained
	// revision does not.
	ErrRevisionNotFound = errors.New("history: revision not found")
	// ErrInvalidRevision means the revision path segment is malformed.
	ErrInvalidRevision = errors.New("history: invalid revision")
	// ErrInvalidCursor means the opaque history cursor is malformed.
	ErrInvalidCursor = errors.New("history: malformed cursor")
	// ErrCursorExpired means the cursor predates the retained history window.
	ErrCursorExpired = errors.New("history: cursor is outside retention")
)

// Coverage explains what retained history can and cannot answer.
type Coverage struct {
	Available             bool   `json:"available"`
	Reason                string `json:"reason,omitempty"`
	CaptureStart          int64  `json:"capture_start,omitempty"`
	RetentionHours        int    `json:"retention_hours"`
	Baseline              bool   `json:"baseline"`
	StoryPresent          bool   `json:"story_present"`
	Partial               bool   `json:"partial"`
	PartialReason         string `json:"partial_reason,omitempty"`
	ReadConsistency       string `json:"read_consistency"`
	ReadConsistencyReason string `json:"read_consistency_reason,omitempty"`
}

// SnapshotArticle is bounded source membership captured at revision time. It
// contains public metadata only: no article bodies or private fields.
type SnapshotArticle struct {
	ID          string    `json:"id"`
	SourceID    string    `json:"source_id,omitempty"`
	SourceName  string    `json:"source_name,omitempty"`
	Title       string    `json:"title"`
	URL         string    `json:"url,omitempty"`
	PublishedAt time.Time `json:"published_at"`
	Lang        string    `json:"lang,omitempty"`
}

// SnapshotLocation is one place vote captured at revision time.
type SnapshotLocation struct {
	PlaceID   string  `json:"place_id"`
	Name      string  `json:"name"`
	Lat       float64 `json:"lat"`
	Lon       float64 `json:"lon"`
	Precision int16   `json:"precision"`
	Role      int16   `json:"role"`
	Weight    float32 `json:"weight"`
	Country   string  `json:"country,omitempty"`
}

// Snapshot is self-contained story knowledge at one revision. It never
// includes embedding vectors or full article bodies.
type Snapshot struct {
	StoryID            string             `json:"story_id"`
	Title              string             `json:"title"`
	TitleSource        string             `json:"title_source,omitempty"`
	Brief              string             `json:"brief,omitempty"`
	BriefSource        string             `json:"brief_source,omitempty"`
	BriefModel         string             `json:"brief_model,omitempty"`
	Category           int16              `json:"category"`
	CategoryBackend    string             `json:"category_backend,omitempty"`
	CategoryConfidence float32            `json:"category_confidence,omitempty"`
	Degraded           bool               `json:"degraded,omitempty"`
	Fallback           bool               `json:"fallback,omitempty"`
	PlaceBackend       string             `json:"place_backend,omitempty"`
	PlaceDegraded      bool               `json:"place_degraded,omitempty"`
	PlaceFallback      bool               `json:"place_fallback,omitempty"`
	PrimaryLoc         string             `json:"primary_loc,omitempty"`
	SourceCount        int                `json:"source_count"`
	FirstSeen          time.Time          `json:"first_seen"`
	UpdatedAt          time.Time          `json:"updated_at"`
	Locations          []SnapshotLocation `json:"locations"`
	Articles           []SnapshotArticle  `json:"articles"`
	LocationsTruncated bool               `json:"locations_truncated,omitempty"`
	ArticlesTruncated  bool               `json:"articles_truncated,omitempty"`
}

// Changes is a bounded comparison with the previous retained revision.
type Changes struct {
	TitleChanged       bool              `json:"title_changed,omitempty"`
	BriefChanged       bool              `json:"brief_changed,omitempty"`
	CategoryChanged    bool              `json:"category_changed,omitempty"`
	PlaceChanged       bool              `json:"place_changed,omitempty"`
	SourceCountChanged bool              `json:"source_count_changed,omitempty"`
	MembershipChanged  bool              `json:"membership_changed,omitempty"`
	SourcesAdded       []SnapshotArticle `json:"sources_added,omitempty"`
	SourcesRemoved     []SnapshotArticle `json:"sources_removed,omitempty"`
	Truncated          bool              `json:"truncated,omitempty"`
	Redacted           bool              `json:"redacted,omitempty"`
}

// RevisionSummary is the bounded list representation of one revision.
type RevisionSummary struct {
	ID              string     `json:"id"`
	Revision        int64      `json:"revision"`
	Kind            string     `json:"kind"`
	Baseline        bool       `json:"baseline"`
	RecordedAt      time.Time  `json:"recorded_at"`
	ObservedAt      *time.Time `json:"observed_at,omitempty"`
	Title           string     `json:"title"`
	TitleSource     string     `json:"title_source,omitempty"`
	BriefSource     string     `json:"brief_source,omitempty"`
	BriefModel      string     `json:"brief_model,omitempty"`
	Category        int16      `json:"category"`
	CategoryBackend string     `json:"category_backend,omitempty"`
	SourceCount     int        `json:"source_count"`
	PrimaryPlace    string     `json:"primary_place,omitempty"`
	Changes         Changes    `json:"changes"`
	Redacted        bool       `json:"redacted,omitempty"`
	RedactionReason string     `json:"redaction_reason,omitempty"`
}

// TimelineItem is either a story revision or a relationship lifecycle event.
type TimelineItem struct {
	Kind     string           `json:"kind"`
	Revision *RevisionSummary `json:"revision,omitempty"`
	Relation *RelationEvent   `json:"relation,omitempty"`
}

// RelationEvent is one immutable relationship lifecycle observation.
type RelationEvent struct {
	ID            string     `json:"id"`
	Action        string     `json:"action"`
	StoryA        string     `json:"story_a"`
	StoryB        string     `json:"story_b"`
	StoryATitle   string     `json:"story_a_title,omitempty"`
	StoryBTitle   string     `json:"story_b_title,omitempty"`
	LabelsPartial bool       `json:"labels_partial,omitempty"`
	Generation    uint64     `json:"generation"`
	Type          int16      `json:"type"`
	Direction     int16      `json:"direction"`
	Confidence    float32    `json:"confidence"`
	Strength      float32    `json:"strength"`
	Unverified    bool       `json:"unverified"`
	ObservedAt    *time.Time `json:"observed_at,omitempty"`
	RecordedAt    time.Time  `json:"recorded_at"`
	Redacted      bool       `json:"redacted,omitempty"`
}

// Relationship is the relationship state as of one selected revision.
type Relationship struct {
	StoryA         string     `json:"story_a"`
	StoryB         string     `json:"story_b"`
	RelatedID      string     `json:"related_story_id"`
	RelatedTitle   string     `json:"related_title,omitempty"`
	LabelAvailable bool       `json:"label_available"`
	Generation     uint64     `json:"generation"`
	Type           int16      `json:"type"`
	Direction      int16      `json:"direction"`
	Confidence     float32    `json:"confidence"`
	Strength       float32    `json:"strength"`
	Unverified     bool       `json:"unverified"`
	ObservedAt     *time.Time `json:"observed_at,omitempty"`
	RecordedAt     time.Time  `json:"recorded_at"`
	Redacted       bool       `json:"redacted,omitempty"`
}

// Page is one retained history page in ascending recorded order.
type Page struct {
	Available     bool           `json:"available"`
	Reason        string         `json:"reason,omitempty"`
	StoryID       string         `json:"story_id"`
	ServerTime    int64          `json:"server_time"`
	Coverage      Coverage       `json:"coverage"`
	Items         []TimelineItem `json:"items"`
	NextCursor    string         `json:"next_cursor,omitempty"`
	HasMore       bool           `json:"has_more"`
	OverlapMS     int64          `json:"overlap_ms"`
	RecheckLimit  int            `json:"late_recheck_limit"`
	CursorExpired bool           `json:"cursor_expired,omitempty"`
}

// Detail is an immutable historical story view.
type Detail struct {
	Available              bool            `json:"available"`
	Reason                 string          `json:"reason,omitempty"`
	StoryID                string          `json:"story_id"`
	ServerTime             int64           `json:"server_time"`
	Coverage               Coverage        `json:"coverage"`
	Revision               RevisionSummary `json:"revision"`
	Snapshot               Snapshot        `json:"snapshot"`
	Relationships          []Relationship  `json:"relationships"`
	RelationshipsTruncated bool            `json:"relationships_truncated"`
	SuppressedArticles     int             `json:"suppressed_articles,omitempty"`
	Partial                bool            `json:"partial"`
	PartialReason          string          `json:"partial_reason,omitempty"`
	StoryPresent           bool            `json:"story_present"`
	Redacted               bool            `json:"redacted,omitempty"`
	RedactionReason        string          `json:"redaction_reason,omitempty"`
}

package gateway

import (
	"context"
	"errors"
	"net/http"
	"strings"
	"time"

	"github.com/ankojh/dor/internal/history"
)

// StoryHistoryStore is the optional immutable story-history read surface. It
// is separate from StoryStore so existing story implementations do not need to
// gain history methods and a gateway without Postgres still serves stories.
type StoryHistoryStore interface {
	List(ctx context.Context, storyID, cursor string, limit int) (history.Page, error)
	Detail(ctx context.Context, storyID, revision string) (history.Detail, error)
}

func (s *Server) handleStoryHistory(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	id := strings.TrimSpace(r.PathValue("id"))
	if !validActivityID(id) {
		writeAPI(w, http.StatusBadRequest, map[string]any{"error": "invalid story id"})
		return
	}
	limit, err := activityLimit(r.URL.Query().Get("limit"), 50, 200)
	if err != nil {
		writeAPI(w, http.StatusBadRequest, map[string]any{"error": "invalid limit", "max": 200})
		return
	}
	cursor := strings.TrimSpace(r.URL.Query().Get("cursor"))
	ctx, cancel := context.WithTimeout(r.Context(), 3*time.Second)
	defer cancel()
	if s.cfg.History == nil {
		writeAPI(w, http.StatusOK, history.Page{
			Available:  false,
			Reason:     "durable story history is not configured for this gateway",
			StoryID:    id,
			ServerTime: time.Now().UTC().Unix(),
			Coverage:   history.Coverage{Reason: "durable story history is not configured for this gateway"},
		})
		return
	}
	page, err := s.cfg.History.List(ctx, id, cursor, limit)
	switch {
	case errors.Is(err, history.ErrStoryNotFound):
		writeAPI(w, http.StatusNotFound, map[string]any{
			"error": "story_not_found", "message": "no current story or retained history for this id",
		})
	case errors.Is(err, history.ErrCursorExpired):
		writeAPI(w, http.StatusGone, page)
	case errors.Is(err, history.ErrInvalidCursor):
		writeAPI(w, http.StatusBadRequest, map[string]any{"error": "invalid cursor"})
	case err != nil:
		writeAPI(w, http.StatusBadRequest, map[string]any{"error": err.Error()})
	default:
		writeAPI(w, http.StatusOK, page)
	}
}

func (s *Server) handleStoryHistoryRevision(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	id := strings.TrimSpace(r.PathValue("id"))
	revision := strings.TrimSpace(r.PathValue("revision"))
	if !validActivityID(id) {
		writeAPI(w, http.StatusBadRequest, map[string]any{"error": "invalid story id"})
		return
	}
	if revision == "" {
		writeAPI(w, http.StatusBadRequest, map[string]any{"error": "invalid revision"})
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 3*time.Second)
	defer cancel()
	if s.cfg.History == nil {
		writeAPI(w, http.StatusOK, history.Detail{
			Available:  false,
			Reason:     "durable story history is not configured for this gateway",
			StoryID:    id,
			ServerTime: time.Now().UTC().Unix(),
			Coverage:   history.Coverage{Reason: "durable story history is not configured for this gateway"},
		})
		return
	}
	detail, err := s.cfg.History.Detail(ctx, id, revision)
	switch {
	case errors.Is(err, history.ErrStoryNotFound):
		writeAPI(w, http.StatusNotFound, map[string]any{
			"error": "story_not_found", "message": "no current story or retained history for this id",
		})
	case errors.Is(err, history.ErrRevisionNotFound):
		writeAPI(w, http.StatusNotFound, map[string]any{
			"error": "revision_not_found", "message": "the requested revision is not retained",
		})
	case errors.Is(err, history.ErrInvalidRevision):
		writeAPI(w, http.StatusBadRequest, map[string]any{"error": "invalid revision"})
	case err != nil:
		writeAPI(w, http.StatusBadRequest, map[string]any{"error": err.Error()})
	default:
		writeAPI(w, http.StatusOK, detail)
	}
}

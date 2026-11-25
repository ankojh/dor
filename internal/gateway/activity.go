package gateway

import (
	"context"
	"errors"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/ankojh/dor/internal/activity"
)

// ActivityStore is the optional durable processing-activity read surface. It
// is separate from StoryStore so existing story implementations do not need to
// gain telemetry methods and a gateway without Postgres still serves stories.
type ActivityStore interface {
	List(ctx context.Context, params activity.ListParams) (activity.Page, error)
	Article(ctx context.Context, id string, limit int) (activity.ArticleActivity, error)
	Story(ctx context.Context, id string, limit int) (activity.StoryActivity, error)
}

const (
	activityDefaultLimit = 50
	activityMaxLimit     = 200
)

func (s *Server) handleActivityList(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	ctx, cancel := context.WithTimeout(r.Context(), 3*time.Second)
	defer cancel()

	params := activity.ListParams{
		Tail:    r.URL.Query().Get("tail") == "1",
		Stage:   strings.TrimSpace(r.URL.Query().Get("stage")),
		Outcome: strings.TrimSpace(r.URL.Query().Get("outcome")),
		Article: strings.TrimSpace(r.URL.Query().Get("article")),
		Story:   strings.TrimSpace(r.URL.Query().Get("story")),
		Query:   strings.TrimSpace(r.URL.Query().Get("q")),
		Cursor:  strings.TrimSpace(r.URL.Query().Get("cursor")),
	}
	limit, err := activityLimit(r.URL.Query().Get("limit"), activityDefaultLimit, activityMaxLimit)
	if err != nil {
		writeAPI(w, http.StatusBadRequest, map[string]any{"error": "invalid limit", "max": activityMaxLimit})
		return
	}
	params.Limit = limit
	if raw := r.URL.Query().Get("since"); raw != "" {
		parsed, err := time.Parse(time.RFC3339, raw)
		if err != nil {
			writeAPI(w, http.StatusBadRequest, map[string]any{"error": "invalid since; expected RFC3339"})
			return
		}
		params.Since = parsed.UTC()
	}
	if raw := r.URL.Query().Get("until"); raw != "" {
		parsed, err := time.Parse(time.RFC3339, raw)
		if err != nil {
			writeAPI(w, http.StatusBadRequest, map[string]any{"error": "invalid until; expected RFC3339"})
			return
		}
		params.Until = parsed.UTC()
	}
	if s.cfg.Activity == nil {
		writeAPI(w, http.StatusOK, activity.Page{
			Available:  false,
			Reason:     "durable activity storage is not configured for this gateway",
			ServerTime: time.Now().UTC().Unix(),
			Coverage: activity.Coverage{
				Reason: "durable activity storage is not configured for this gateway",
			},
		})
		return
	}
	page, err := s.cfg.Activity.List(ctx, params)
	switch {
	case errors.Is(err, activity.ErrCursorExpired):
		writeAPI(w, http.StatusGone, page)
		return
	case errors.Is(err, activity.ErrInvalidCursor):
		writeAPI(w, http.StatusBadRequest, map[string]any{"error": "invalid cursor"})
		return
	case err != nil:
		writeAPI(w, http.StatusBadRequest, map[string]any{"error": err.Error()})
		return
	}
	writeAPI(w, http.StatusOK, page)
}

func (s *Server) handleActivityArticle(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	id := strings.TrimSpace(r.PathValue("id"))
	if !validActivityID(id) {
		writeAPI(w, http.StatusBadRequest, map[string]any{"error": "invalid article id"})
		return
	}
	limit, err := activityLimit(r.URL.Query().Get("limit"), 200, 500)
	if err != nil {
		writeAPI(w, http.StatusBadRequest, map[string]any{"error": "invalid limit", "max": 500})
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 3*time.Second)
	defer cancel()
	if s.cfg.Activity == nil {
		writeAPI(w, http.StatusOK, activity.ArticleActivity{
			Available:  false,
			Reason:     "durable activity storage is not configured for this gateway",
			ServerTime: time.Now().UTC().Unix(),
			ArticleID:  id,
			Coverage: activity.Coverage{
				Reason: "durable activity storage is not configured for this gateway",
			},
		})
		return
	}
	out, err := s.cfg.Activity.Article(ctx, id, limit)
	if err != nil {
		writeAPI(w, http.StatusBadRequest, map[string]any{"error": err.Error()})
		return
	}
	writeAPI(w, http.StatusOK, out)
}

func (s *Server) handleActivityStory(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	id := strings.TrimSpace(r.PathValue("id"))
	if !validActivityID(id) {
		writeAPI(w, http.StatusBadRequest, map[string]any{"error": "invalid story id"})
		return
	}
	limit, err := activityLimit(r.URL.Query().Get("limit"), 300, 500)
	if err != nil {
		writeAPI(w, http.StatusBadRequest, map[string]any{"error": "invalid limit", "max": 500})
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 3*time.Second)
	defer cancel()
	if s.cfg.Activity == nil {
		writeAPI(w, http.StatusOK, activity.StoryActivity{
			Available:  false,
			Reason:     "durable activity storage is not configured for this gateway",
			ServerTime: time.Now().UTC().Unix(),
			StoryID:    id,
			Coverage: activity.Coverage{
				Reason: "durable activity storage is not configured for this gateway",
			},
		})
		return
	}
	out, err := s.cfg.Activity.Story(ctx, id, limit)
	if err != nil {
		writeAPI(w, http.StatusBadRequest, map[string]any{"error": err.Error()})
		return
	}
	writeAPI(w, http.StatusOK, out)
}

func activityLimit(raw string, def, max int) (int, error) {
	if strings.TrimSpace(raw) == "" {
		return def, nil
	}
	n, err := strconv.Atoi(raw)
	if err != nil || n < 1 || n > max {
		return 0, errors.New("limit out of range")
	}
	return n, nil
}

func validActivityID(id string) bool {
	if id == "" || len(id) > 200 {
		return false
	}
	for _, r := range id {
		if r < 0x20 || r == 0x7f || r == ' ' || r == '/' || r == '\\' {
			return false
		}
	}
	return true
}

package ops

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/ankojh/dor/internal/newsreset"
)

func resetRequest(t *testing.T, h *HTTP, token string) *httptest.ResponseRecorder {
	t.Helper()
	mux := http.NewServeMux()
	h.Mount(mux)
	request := httptest.NewRequest(http.MethodPost, "/api/ops/control", strings.NewReader(`{"action":"news.reset"}`))
	request.Header.Set("Content-Type", "application/json")
	if token != "" {
		request.AddCookie(&http.Cookie{Name: opsCSRFCookie, Value: token})
		request.Header.Set(opsCSRFHeader, token)
	}
	response := httptest.NewRecorder()
	mux.ServeHTTP(response, request)
	return response
}

func TestNewsResetControlRequiresCSRFBeforeCallback(t *testing.T) {
	h := NewHTTP(nil, nil, nil)
	calls := 0
	h.NewsReset = func(context.Context) (any, error) {
		calls++
		return newsreset.Journal{ID: "reset-1", Cutoff: 10, State: "pending"}, nil
	}

	response := resetRequest(t, h, "")
	if response.Code != http.StatusForbidden {
		t.Fatalf("status = %d, want %d (body %s)", response.Code, http.StatusForbidden, response.Body.String())
	}
	if calls != 0 {
		t.Fatalf("NewsReset callback called %d times without CSRF", calls)
	}
}

func TestNewsResetControlReturnsAcceptedJournal(t *testing.T) {
	h := NewHTTP(nil, nil, nil)
	token, err := h.newOpsToken()
	if err != nil {
		t.Fatal(err)
	}
	want := newsreset.Journal{ID: "reset-1", Cutoff: 10, State: "pending"}
	calls := 0
	h.NewsReset = func(ctx context.Context) (any, error) {
		calls++
		if _, ok := ctx.Deadline(); !ok {
			t.Fatal("NewsReset callback has no request deadline")
		}
		return want, nil
	}

	response := resetRequest(t, h, token)
	if response.Code != http.StatusAccepted {
		t.Fatalf("status = %d, want %d (body %s)", response.Code, http.StatusAccepted, response.Body.String())
	}
	var body struct {
		OK        bool              `json:"ok"`
		NewsReset newsreset.Journal `json:"news_reset"`
	}
	if err := json.Unmarshal(response.Body.Bytes(), &body); err != nil {
		t.Fatalf("decode response: %v", err)
	}
	if !body.OK || body.NewsReset != want || calls != 1 {
		t.Fatalf("response=%+v callback calls=%d, want ok journal %+v and one callback", body, calls, want)
	}
}

func TestNewsResetControlReturnsUnsupportedModeCallbackError(t *testing.T) {
	h := NewHTTP(nil, nil, nil)
	token, err := h.newOpsToken()
	if err != nil {
		t.Fatal(err)
	}
	const unsupported = "Start fresh is only available when Dor runs as a single process"
	calls := 0
	h.NewsReset = func(context.Context) (any, error) {
		calls++
		return nil, errors.New(unsupported)
	}

	response := resetRequest(t, h, token)
	if response.Code != http.StatusConflict {
		t.Fatalf("status = %d, want %d (body %s)", response.Code, http.StatusConflict, response.Body.String())
	}
	var body struct {
		OK    bool   `json:"ok"`
		Error string `json:"error"`
	}
	if err := json.Unmarshal(response.Body.Bytes(), &body); err != nil {
		t.Fatalf("decode response: %v", err)
	}
	if body.OK || body.Error != unsupported || calls != 1 {
		t.Fatalf("response=%+v callback calls=%d, want unsupported-mode conflict and one callback", body, calls)
	}
}

func TestNewsResetControlUsesControlRateLimit(t *testing.T) {
	h := NewHTTP(nil, nil, nil)
	token, err := h.newOpsToken()
	if err != nil {
		t.Fatal(err)
	}
	calls := 0
	h.NewsReset = func(context.Context) (any, error) {
		calls++
		return newsreset.Journal{ID: "reset-limited", Cutoff: 10, State: "pending"}, nil
	}

	for attempt := 1; attempt <= 4; attempt++ {
		response := resetRequest(t, h, token)
		want := http.StatusAccepted
		if attempt == 4 {
			want = http.StatusTooManyRequests
		}
		if response.Code != want {
			t.Fatalf("attempt %d status = %d, want %d (body %s)", attempt, response.Code, want, response.Body.String())
		}
	}
	if calls != 3 {
		t.Fatalf("NewsReset callback calls = %d, want 3 admitted requests", calls)
	}
}

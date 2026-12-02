// Command democheck runs a read-only preflight check against a running Dor
// stack and prints a plain GO / WARN / NO-GO verdict for each demo requirement.
//
// Usage:
//
//	go run ./tools/democheck
//	go run ./tools/democheck -gateway http://127.0.0.1:8080 -admin http://127.0.0.1:8091 -web http://127.0.0.1:5173
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

type status string

const (
	statusGo   status = "GO"
	statusWarn status = "WARN"
	statusNoGo status = "NO-GO"
)

type checkResult struct {
	Name   string
	Status status
	Detail string
	Hint   string
}

type config struct {
	gatewayURL      string
	adminURL        string
	webURL          string
	maxAge          time.Duration
	minStories      int
	minCategories   int
	budgetWarnRatio float64
	timeout         time.Duration
}

const (
	maxBodyBytes   = 2 << 20 // 2 MiB safety cap on read-only JSON responses
	overallTimeout = 12 * time.Second
)

func main() {
	os.Exit(run(os.Args[1:], os.Stdout, os.Stderr))
}

func run(args []string, stdout, stderr io.Writer) int {
	cfg := config{
		gatewayURL:      "http://127.0.0.1:8080",
		adminURL:        "http://127.0.0.1:8091",
		webURL:          "http://127.0.0.1:5173",
		maxAge:          10 * time.Minute,
		minStories:      5,
		minCategories:   3,
		budgetWarnRatio: 0.70,
		timeout:         3 * time.Second,
	}

	fs := flag.NewFlagSet("democheck", flag.ContinueOnError)
	fs.SetOutput(stderr)
	fs.StringVar(&cfg.gatewayURL, "gateway", cfg.gatewayURL, "gateway base URL")
	fs.StringVar(&cfg.adminURL, "admin", cfg.adminURL, "admin listener base URL")
	fs.StringVar(&cfg.webURL, "web", cfg.webURL, "web UI base URL")
	fs.DurationVar(&cfg.maxAge, "max-age", cfg.maxAge, "maximum age for newest completed publisher activity")
	fs.IntVar(&cfg.minStories, "min-stories", cfg.minStories, "minimum located stories required for tour")
	fs.IntVar(&cfg.minCategories, "min-categories", cfg.minCategories, "minimum distinct categories among located stories")
	fs.Float64Var(&cfg.budgetWarnRatio, "budget-warn-ratio", cfg.budgetWarnRatio, "daily model budget usage ratio (0-1) that triggers a low-headroom WARN")
	fs.DurationVar(&cfg.timeout, "timeout", cfg.timeout, "per-request HTTP timeout")
	if err := fs.Parse(args); err != nil {
		if err == flag.ErrHelp {
			return 0
		}
		return 2
	}
	if fs.NArg() > 0 {
		fmt.Fprintf(stderr, "democheck: unexpected arguments: %s\n", strings.Join(fs.Args(), " "))
		return 2
	}
	if cfg.timeout <= 0 {
		cfg.timeout = 3 * time.Second
	}
	if cfg.maxAge <= 0 {
		cfg.maxAge = 10 * time.Minute
	}
	if cfg.minStories < 0 {
		cfg.minStories = 0
	}
	if cfg.minCategories < 0 {
		cfg.minCategories = 0
	}
	if cfg.budgetWarnRatio <= 0 || cfg.budgetWarnRatio >= 1 {
		cfg.budgetWarnRatio = 0.70
	}

	cfg.gatewayURL = strings.TrimRight(strings.TrimSpace(cfg.gatewayURL), "/")
	cfg.adminURL = strings.TrimRight(strings.TrimSpace(cfg.adminURL), "/")
	cfg.webURL = strings.TrimRight(strings.TrimSpace(cfg.webURL), "/")

	client := &http.Client{
		Timeout: cfg.timeout,
	}

	ctx, cancel := context.WithTimeout(context.Background(), overallTimeout)
	defer cancel()

	// Run independent read-only HTTP checks concurrently so even a completely
	// unresponsive stack finishes well under 15 s.
	results := make([]checkResult, 7)
	var wg sync.WaitGroup

	wg.Add(1)
	go func() {
		defer wg.Done()
		results[0] = checkAgents(ctx, client, cfg.adminURL)
	}()

	wg.Add(1)
	go func() {
		defer wg.Done()
		results[1] = checkGateway(ctx, client, cfg.gatewayURL)
	}()

	wg.Add(1)
	go func() {
		defer wg.Done()
		fresh, capture := checkActivity(ctx, client, cfg.gatewayURL, cfg.maxAge)
		results[2] = fresh
		results[3] = capture
	}()

	wg.Add(1)
	go func() {
		defer wg.Done()
		results[4] = checkTourMaterial(ctx, client, cfg.gatewayURL, cfg.minStories, cfg.minCategories)
	}()

	wg.Add(1)
	go func() {
		defer wg.Done()
		results[5] = checkBudget(ctx, client, cfg.gatewayURL, cfg.adminURL, cfg.budgetWarnRatio)
	}()

	wg.Add(1)
	go func() {
		defer wg.Done()
		results[6] = checkWeb(ctx, client, cfg.webURL)
	}()

	wg.Wait()

	// Paused intake is a deliberate demo mode: stale arrivals are expected and
	// Follow next has nothing to follow, so it is a warning, not a NO-GO.
	if intakePaused.Load() {
		results[2] = checkResult{
			Name:   "fresh arrivals",
			Status: statusWarn,
			Detail: "news intake paused: showing stored stories, no jev spend",
			Hint:   "Follow next is disabled; run 'make resume' for live arrivals",
		}
	}

	var goCount, warnCount, noGoCount int
	for _, r := range results {
		switch r.Status {
		case statusGo:
			goCount++
		case statusWarn:
			warnCount++
		case statusNoGo:
			noGoCount++
		}
		line := fmt.Sprintf("%-7s %-18s %s", "["+string(r.Status)+"]", r.Name, r.Detail)
		if r.Hint != "" {
			line += " — " + r.Hint
		}
		fmt.Fprintln(stdout, line)
	}

	if noGoCount > 0 {
		fmt.Fprintf(stdout, "\nNO-GO: %d failed, %d warnings, %d passed\n", noGoCount, warnCount, goCount)
		return 1
	}
	if warnCount > 0 {
		fmt.Fprintf(stdout, "\nGO (with warnings): %d passed, %d warnings\n", goCount, warnCount)
		return 0
	}
	fmt.Fprintf(stdout, "\nGO: all %d checks passed\n", goCount)
	return 0
}

func getBytes(ctx context.Context, client *http.Client, rawURL string) (int, []byte, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, rawURL, nil)
	if err != nil {
		return 0, nil, err
	}
	req.Header.Set("Accept", "application/json, text/html;q=0.9, */*;q=0.8")
	resp, err := client.Do(req)
	if err != nil {
		return 0, nil, err
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(io.LimitReader(resp.Body, maxBodyBytes))
	if err != nil {
		return resp.StatusCode, nil, err
	}
	return resp.StatusCode, body, nil
}

// --- 1. Agents healthy: GET :8091/healthz ---

type adminHealthzResp struct {
	Status string            `json:"status"`
	Bus    string            `json:"bus"`
	Agents map[string]string `json:"agents"`
}

func checkAgents(ctx context.Context, client *http.Client, adminURL string) checkResult {
	name := "agents healthy"
	endpoint := adminURL + "/healthz"
	code, body, err := getBytes(ctx, client, endpoint)
	if err != nil {
		return checkResult{
			Name:   name,
			Status: statusNoGo,
			Detail: fmt.Sprintf("unreachable (%s)", shortErr(err)),
			Hint:   "start the stack with 'make run' (and Postgres/TEI via 'make dev')",
		}
	}
	var payload adminHealthzResp
	parsed := json.Unmarshal(body, &payload) == nil

	if code == http.StatusOK {
		running := 0
		for _, st := range payload.Agents {
			if st == "running" {
				running++
			}
		}
		if parsed && len(payload.Agents) > 0 {
			return checkResult{
				Name:   name,
				Status: statusGo,
				Detail: fmt.Sprintf("%d/%d agents running (bus %s)", running, len(payload.Agents), payload.Bus),
			}
		}
		return checkResult{
			Name:   name,
			Status: statusGo,
			Detail: fmt.Sprintf("%s returned 200", endpoint),
		}
	}

	var problems []string
	if parsed {
		if payload.Bus != "" && payload.Bus != "connected" {
			problems = append(problems, "bus="+payload.Bus)
		}
		var badAgents []string
		for agent, st := range payload.Agents {
			if st != "running" {
				badAgents = append(badAgents, fmt.Sprintf("%s=%s", agent, st))
			}
		}
		sort.Strings(badAgents)
		problems = append(problems, badAgents...)
	}
	detail := fmt.Sprintf("HTTP %d", code)
	if len(problems) > 0 {
		detail = fmt.Sprintf("HTTP %d (%s)", code, strings.Join(problems, ", "))
	} else if snippet := compactSnippet(body, 160); snippet != "" {
		detail = fmt.Sprintf("HTTP %d (%s)", code, snippet)
	}
	return checkResult{
		Name:   name,
		Status: statusNoGo,
		Detail: detail,
		Hint:   "inspect failing agents in /ops or restart with 'make run'",
	}
}

// --- 2. Gateway up: GET :8080/api/health ---

type gatewayHealthResp struct {
	Gateway struct {
		Clients     int    `json:"clients"`
		Seq         uint64 `json:"seq"`
		Ring        int    `json:"ring"`
		SnapshotSeq uint64 `json:"snapshot_seq"`
	} `json:"gateway"`
	Intake struct {
		Paused bool `json:"paused"`
	} `json:"intake"`
	Count int    `json:"count"`
	Error string `json:"error"`
}

// intakePaused is set by checkGateway when /api/health reports paused intake.
var intakePaused atomic.Bool

func checkGateway(ctx context.Context, client *http.Client, gatewayURL string) checkResult {
	name := "gateway up"
	endpoint := gatewayURL + "/api/health"
	code, body, err := getBytes(ctx, client, endpoint)
	if err != nil {
		return checkResult{
			Name:   name,
			Status: statusNoGo,
			Detail: fmt.Sprintf("unreachable (%s)", shortErr(err)),
			Hint:   "check 'make run' and gateway listener at " + gatewayURL,
		}
	}
	var payload gatewayHealthResp
	parsed := json.Unmarshal(body, &payload) == nil
	if code != http.StatusOK {
		detail := fmt.Sprintf("HTTP %d", code)
		if parsed && payload.Error != "" {
			detail += " (" + payload.Error + ")"
		}
		return checkResult{
			Name:   name,
			Status: statusNoGo,
			Detail: detail,
			Hint:   "check gateway logs and NATS/source health in /ops",
		}
	}
	if parsed {
		intakePaused.Store(payload.Intake.Paused)
		return checkResult{
			Name:   name,
			Status: statusGo,
			Detail: fmt.Sprintf("200 OK (seq=%d, %d sources)", payload.Gateway.Seq, payload.Count),
		}
	}
	return checkResult{
		Name:   name,
		Status: statusGo,
		Detail: "200 OK",
	}
}

// --- 3 & 4. Fresh arrivals & Activity capture: GET :8080/api/activity ---

type activityCoverage struct {
	Available       bool   `json:"available"`
	Reason          string `json:"reason"`
	CaptureStart    int64  `json:"capture_start"`
	RecorderEnabled bool   `json:"recorder_enabled"`
	RecorderReason  string `json:"recorder_reason"`
	Dropped         int64  `json:"dropped"`
	WriteErrors     int64  `json:"write_errors"`
	Partial         bool   `json:"partial"`
	PartialReason   string `json:"partial_reason"`
}

type activityEvent struct {
	ID           string    `json:"id"`
	Stage        string    `json:"stage"`
	Outcome      string    `json:"outcome"`
	InputSubject string    `json:"input_subject"`
	OccurredAt   time.Time `json:"occurred_at"`
}

type activityPageResp struct {
	Available bool             `json:"available"`
	Reason    string           `json:"reason"`
	Events    []activityEvent  `json:"events"`
	Coverage  activityCoverage `json:"coverage"`
	Error     string           `json:"error"`
}

func fetchLatestPublisherActivity(ctx context.Context, client *http.Client, gatewayURL, stage string, limit int) (int, activityPageResp, error) {
	q := url.Values{}
	q.Set("tail", "1")
	q.Set("stage", stage)
	q.Set("outcome", "completed")
	q.Set("limit", strconv.Itoa(limit))
	endpoint := gatewayURL + "/api/activity?" + q.Encode()
	code, body, err := getBytes(ctx, client, endpoint)
	if err != nil {
		return 0, activityPageResp{}, err
	}
	var page activityPageResp
	if err := json.Unmarshal(body, &page); err != nil {
		return code, activityPageResp{}, fmt.Errorf("invalid JSON: %w", err)
	}
	return code, page, nil
}

func freshFromStoriesFallback(ctx context.Context, client *http.Client, gatewayURL string, maxAge time.Duration, fallbackReason string) checkResult {
	name := "fresh arrivals"
	endpoint := gatewayURL + "/api/stories?limit=50"
	code, body, err := getBytes(ctx, client, endpoint)
	if err != nil {
		return checkResult{
			Name:   name,
			Status: statusWarn,
			Detail: fmt.Sprintf("cannot verify (%s; /api/stories unreachable: %s)", fallbackReason, shortErr(err)),
			Hint:   "enable activity capture or verify gateway /api/stories",
		}
	}
	if code != http.StatusOK {
		return checkResult{
			Name:   name,
			Status: statusWarn,
			Detail: fmt.Sprintf("cannot verify (%s; /api/stories HTTP %d)", fallbackReason, code),
			Hint:   "enable activity capture or verify gateway /api/stories",
		}
	}
	var payload storiesResp
	if err := json.Unmarshal(body, &payload); err != nil {
		return checkResult{
			Name:   name,
			Status: statusWarn,
			Detail: fmt.Sprintf("cannot verify (%s; invalid /api/stories JSON)", fallbackReason),
			Hint:   "enable activity capture or verify gateway URL " + gatewayURL,
		}
	}
	if !payload.HistoryAvailable {
		return checkResult{
			Name:   name,
			Status: statusWarn,
			Detail: fmt.Sprintf("cannot verify (%s; durable story store unavailable)", fallbackReason),
			Hint:   "start Postgres with 'make dev' and restart 'make run'",
		}
	}

	var newestUnix int64
	for _, st := range payload.Stories {
		if st.UpdatedAt > newestUnix {
			newestUnix = st.UpdatedAt
		}
	}
	if newestUnix <= 0 {
		return checkResult{
			Name:   name,
			Status: statusWarn,
			Detail: fmt.Sprintf("cannot verify (%s; no story timestamps in /api/stories)", fallbackReason),
			Hint:   "wait for stories to ingest or enable activity capture",
		}
	}

	age := time.Since(time.Unix(newestUnix, 0)).Round(time.Second)
	if age < 0 {
		age = 0
	}
	if age > maxAge {
		return checkResult{
			Name:   name,
			Status: statusNoGo,
			Detail: fmt.Sprintf("last story update %s ago via /api/stories (limit %s; %s)", age, maxAge, fallbackReason),
			Hint:   "check fetchers, GDELT backpressure, and queue lag in /ops",
		}
	}
	return checkResult{
		Name:   name,
		Status: statusGo,
		Detail: fmt.Sprintf("last story update %s ago via /api/stories (%s)", age, fallbackReason),
	}
}

func checkActivity(ctx context.Context, client *http.Client, gatewayURL string, maxAge time.Duration) (checkResult, checkResult) {
	// internal/activity/query.go accepts "publisher-enrich" and "publisher-story"
	// (not bare "publisher"). For publisher-enrich, fetch the newest 20 completed
	// events and keep only post-cluster "article.placed" publishes (ignoring
	// pre-cluster "article.clean"); for publisher-story, limit=1 suffices.
	type stageQuery struct {
		stage string
		limit int
	}
	queries := []stageQuery{
		{stage: "publisher-enrich", limit: 20},
		{stage: "publisher-story", limit: 1},
	}
	type stageFetch struct {
		stage string
		code  int
		page  activityPageResp
		err   error
	}
	fetches := make([]stageFetch, len(queries))
	var wg sync.WaitGroup
	for i, q := range queries {
		wg.Add(1)
		go func(idx int, sq stageQuery) {
			defer wg.Done()
			code, page, err := fetchLatestPublisherActivity(ctx, client, gatewayURL, sq.stage, sq.limit)
			fetches[idx] = stageFetch{stage: sq.stage, code: code, page: page, err: err}
		}(i, q)
	}
	wg.Wait()

	var (
		samplePage    *activityPageResp
		newest        *activityEvent
		sawAnyEvent   bool
		firstErr      error
		firstBadCode  int
		firstBadError string
	)
	for i := range fetches {
		f := &fetches[i]
		if f.err != nil {
			if firstErr == nil {
				firstErr = f.err
			}
			continue
		}
		if f.code != http.StatusOK {
			if firstBadCode == 0 {
				firstBadCode = f.code
				firstBadError = f.page.Error
			}
			continue
		}
		if samplePage == nil {
			samplePage = &f.page
		}
		for j := range f.page.Events {
			ev := &f.page.Events[j]
			if ev.OccurredAt.IsZero() {
				continue
			}
			sawAnyEvent = true
			if f.stage == "publisher-enrich" && ev.InputSubject != "article.placed" {
				continue
			}
			if newest == nil || ev.OccurredAt.After(newest.OccurredAt) {
				newest = ev
			}
		}
	}

	// Build check 4: activity capture on (WARN, never NO-GO).
	var capture checkResult
	switch {
	case samplePage == nil:
		detail := "unreachable"
		if firstErr != nil {
			detail = fmt.Sprintf("unreachable (%s)", shortErr(firstErr))
		} else if firstBadCode != 0 {
			detail = fmt.Sprintf("HTTP %d", firstBadCode)
		}
		capture = checkResult{
			Name:   "activity capture",
			Status: statusWarn,
			Detail: detail,
			Hint:   "Follow an arrival will be disabled until /api/activity is reachable",
		}
	case !samplePage.Available || !samplePage.Coverage.Available:
		reason := firstNonEmpty(samplePage.Reason, samplePage.Coverage.Reason, "activity storage unavailable")
		capture = checkResult{
			Name:   "activity capture",
			Status: statusWarn,
			Detail: reason,
			Hint:   "Follow an arrival will be disabled; start Postgres ('make dev') and restart 'make run'",
		}
	case !samplePage.Coverage.RecorderEnabled:
		recReason := strings.TrimSpace(samplePage.Coverage.RecorderReason)
		lower := strings.ToLower(recReason)
		if strings.Contains(lower, "disabled") || strings.Contains(lower, "not configured") {
			capture = checkResult{
				Name:   "activity capture",
				Status: statusWarn,
				Detail: recReason,
				Hint:   "Follow an arrival will be disabled; set DOR_ACTIVITY_ENABLED=true",
			}
		} else if samplePage.Coverage.CaptureStart > 0 || sawAnyEvent {
			// Split gateway-only process reads the shared Postgres table written by agent processes.
			capture = checkResult{
				Name:   "activity capture",
				Status: statusGo,
				Detail: "shared table active (gateway-only process)",
			}
		} else {
			capture = checkResult{
				Name:   "activity capture",
				Status: statusWarn,
				Detail: firstNonEmpty(recReason, "recorder inactive and no captured events"),
				Hint:   "Follow an arrival will be disabled unless pipeline agents write activity to Postgres",
			}
		}
	default:
		detail := "enabled"
		if samplePage.Coverage.Partial {
			detail = fmt.Sprintf("enabled (partial: dropped=%d, write_errors=%d)", samplePage.Coverage.Dropped, samplePage.Coverage.WriteErrors)
		}
		capture = checkResult{
			Name:   "activity capture",
			Status: statusGo,
			Detail: detail,
		}
	}

	// Build check 3: fresh arrivals.
	var fresh checkResult
	switch {
	case samplePage == nil:
		detail := "unreachable"
		if firstErr != nil {
			detail = fmt.Sprintf("unreachable (%s)", shortErr(firstErr))
		} else if firstBadCode != 0 {
			detail = fmt.Sprintf("HTTP %d", firstBadCode)
			if firstBadError != "" {
				detail += " (" + firstBadError + ")"
			}
		}
		fresh = checkResult{
			Name:   "fresh arrivals",
			Status: statusNoGo,
			Detail: detail,
			Hint:   "check gateway and Postgres activity table",
		}
	case capture.Status != statusGo:
		// Recorder disabled or activity storage unavailable: fall back to newest
		// story updated_at from /api/stories instead of false NO-GO.
		fresh = freshFromStoriesFallback(ctx, client, gatewayURL, maxAge, capture.Detail)
	case newest == nil:
		fresh = checkResult{
			Name:   "fresh arrivals",
			Status: statusNoGo,
			Detail: "no completed post-cluster publisher activity recorded yet",
			Hint:   "wait a minute for fetchers to ingest or check source health in /ops",
		}
	default:
		age := time.Since(newest.OccurredAt).Round(time.Second)
		if age < 0 {
			age = 0
		}
		if age > maxAge {
			fresh = checkResult{
				Name:   "fresh arrivals",
				Status: statusNoGo,
				Detail: fmt.Sprintf("last publish %s ago via %s (limit %s)", age, newest.Stage, maxAge),
				Hint:   "check fetchers, GDELT backpressure, and queue lag in /ops",
			}
		} else {
			fresh = checkResult{
				Name:   "fresh arrivals",
				Status: statusGo,
				Detail: fmt.Sprintf("last publish %s ago via %s", age, newest.Stage),
			}
		}
	}

	return fresh, capture
}

// --- 5. Tour material: GET :8080/api/stories ---

type storiesResp struct {
	Stories []struct {
		ID           string `json:"id"`
		Category     string `json:"category"`
		PrimaryPlace string `json:"primary_place"`
		UpdatedAt    int64  `json:"updated_at"`
	} `json:"stories"`
	Count            int  `json:"count"`
	HistoryAvailable bool `json:"history_available"`
}

func checkTourMaterial(ctx context.Context, client *http.Client, gatewayURL string, minStories, minCategories int) checkResult {
	name := "tour material"
	endpoint := gatewayURL + "/api/stories?limit=50"
	code, body, err := getBytes(ctx, client, endpoint)
	if err != nil {
		return checkResult{
			Name:   name,
			Status: statusNoGo,
			Detail: fmt.Sprintf("unreachable (%s)", shortErr(err)),
			Hint:   "check gateway at " + gatewayURL,
		}
	}
	if code != http.StatusOK {
		return checkResult{
			Name:   name,
			Status: statusNoGo,
			Detail: fmt.Sprintf("HTTP %d", code),
			Hint:   "check gateway /api/stories handler and Postgres",
		}
	}
	var payload storiesResp
	if err := json.Unmarshal(body, &payload); err != nil {
		return checkResult{
			Name:   name,
			Status: statusNoGo,
			Detail: "invalid JSON response",
			Hint:   "verify gateway URL " + gatewayURL,
		}
	}
	if !payload.HistoryAvailable {
		return checkResult{
			Name:   name,
			Status: statusNoGo,
			Detail: "durable story store unavailable",
			Hint:   "start Postgres with 'make dev' and restart 'make run'",
		}
	}

	located := 0
	cats := make(map[string]struct{})
	for _, st := range payload.Stories {
		if strings.TrimSpace(st.PrimaryPlace) == "" {
			continue
		}
		located++
		if c := strings.ToLower(strings.TrimSpace(st.Category)); c != "" {
			cats[c] = struct{}{}
		}
	}

	if located < minStories || len(cats) < minCategories {
		return checkResult{
			Name:   name,
			Status: statusNoGo,
			Detail: fmt.Sprintf("%d located stories across %d categories (need >=%d across >=%d)", located, len(cats), minStories, minCategories),
			Hint:   "let fetchers ingest more coverage or check plot/classify agents in /ops",
		}
	}
	return checkResult{
		Name:   name,
		Status: statusGo,
		Detail: fmt.Sprintf("%d located stories across %d categories", located, len(cats)),
	}
}

// --- 6. Model budget: GET :8080/api/ops (fallback :8091/api/ops) ---

type opsResp struct {
	Supervisor *struct {
		Budget struct {
			Available  bool     `json:"available"`
			Error      string   `json:"error"`
			Day        string   `json:"day"`
			SpendUSD   float64  `json:"spend_usd"`
			CapUSD     float64  `json:"cap_usd"`
			Ratio      float64  `json:"ratio"`
			ShedLevel  int      `json:"shed_level"`
			Shedding   []string `json:"shedding"`
			BriefAt    float64  `json:"shed_brief_at"`
			WhyAt      float64  `json:"shed_why_at"`
			ThematicAt float64  `json:"shed_thematic_at"`
		} `json:"budget"`
	} `json:"supervisor"`
	SupervisorUnavailable string `json:"supervisor_unavailable"`
}

func checkBudget(ctx context.Context, client *http.Client, gatewayURL, adminURL string, warnRatio float64) checkResult {
	name := "model budget"
	urls := []string{gatewayURL + "/api/ops"}
	if adminURL != "" && adminURL != gatewayURL {
		urls = append(urls, adminURL+"/api/ops")
	}

	var (
		lastErr  error
		lastCode int
		resp     opsResp
		gotResp  bool
	)
	for _, endpoint := range urls {
		code, body, err := getBytes(ctx, client, endpoint)
		if err != nil {
			lastErr = err
			continue
		}
		lastCode = code
		if code != http.StatusOK {
			continue
		}
		var parsed opsResp
		if err := json.Unmarshal(body, &parsed); err != nil {
			lastErr = err
			continue
		}
		resp = parsed
		gotResp = true
		if parsed.Supervisor != nil {
			break
		}
	}

	if !gotResp {
		detail := "unreachable"
		if lastCode != 0 {
			detail = fmt.Sprintf("HTTP %d", lastCode)
		} else if lastErr != nil {
			detail = fmt.Sprintf("unreachable (%s)", shortErr(lastErr))
		}
		return checkResult{
			Name:   name,
			Status: statusNoGo,
			Detail: detail,
			Hint:   "check /api/ops on gateway or admin listener",
		}
	}

	if resp.Supervisor == nil {
		return checkResult{
			Name:   name,
			Status: statusWarn,
			Detail: firstNonEmpty(resp.SupervisorUnavailable, "supervisor not running in gateway/admin process"),
			Hint:   "enable DOR_SUPERVISOR=true to monitor model budget headroom",
		}
	}

	b := resp.Supervisor.Budget
	if !b.Available {
		return checkResult{
			Name:   name,
			Status: statusWarn,
			Detail: firstNonEmpty(b.Error, "budget telemetry unavailable"),
			Hint:   "verify config/budget.yaml and NATS KV budget state in /ops",
		}
	}

	usedPct := b.Ratio * 100
	headroomPct := (1 - b.Ratio) * 100
	if headroomPct < 0 {
		headroomPct = 0
	}

	summary := fmt.Sprintf("$%.2f/$%.2f (%.0f%% used, %.0f%% headroom)", b.SpendUSD, b.CapUSD, usedPct, headroomPct)
	if b.CapUSD <= 0 {
		summary = fmt.Sprintf("$%.2f spent (no daily cap)", b.SpendUSD)
	}

	if b.ShedLevel > 0 || len(b.Shedding) > 0 || (b.CapUSD > 0 && b.Ratio >= 1.0) {
		shedList := strings.Join(b.Shedding, ", ")
		if shedList == "" {
			shedList = fmt.Sprintf("level %d", b.ShedLevel)
		}
		return checkResult{
			Name:   name,
			Status: statusNoGo,
			Detail: fmt.Sprintf("shedding [%s] — %s", shedList, summary),
			Hint:   "raise daily cap in config/budget.yaml or wait for UTC day rollover",
		}
	}

	if b.CapUSD > 0 && b.Ratio >= warnRatio {
		return checkResult{
			Name:   name,
			Status: statusWarn,
			Detail: fmt.Sprintf("low headroom — %s", summary),
			Hint:   "approaching shed threshold; consider raising daily cap in config/budget.yaml",
		}
	}

	return checkResult{
		Name:   name,
		Status: statusGo,
		Detail: summary,
	}
}

// --- 7. Web reachable: GET :5173/ ---

func checkWeb(ctx context.Context, client *http.Client, webURL string) checkResult {
	name := "web reachable"
	endpoint := webURL + "/"
	code, _, err := getBytes(ctx, client, endpoint)
	if err != nil {
		return checkResult{
			Name:   name,
			Status: statusNoGo,
			Detail: fmt.Sprintf("unreachable (%s)", shortErr(err)),
			Hint:   "start the frontend with 'make web-dev' or pass -web <url>",
		}
	}
	if code != http.StatusOK {
		return checkResult{
			Name:   name,
			Status: statusNoGo,
			Detail: fmt.Sprintf("%s returned HTTP %d", endpoint, code),
			Hint:   "check Vite dev server ('make web-dev') or reverse proxy",
		}
	}
	return checkResult{
		Name:   name,
		Status: statusGo,
		Detail: fmt.Sprintf("%s returned 200", endpoint),
	}
}

func firstNonEmpty(values ...string) string {
	for _, v := range values {
		if trimmed := strings.TrimSpace(v); trimmed != "" {
			return trimmed
		}
	}
	return ""
}

func shortErr(err error) string {
	if err == nil {
		return ""
	}
	msg := err.Error()
	if idx := strings.LastIndex(msg, ": "); idx >= 0 && idx+2 < len(msg) {
		return msg[idx+2:]
	}
	return msg
}

func compactSnippet(body []byte, max int) string {
	s := strings.Join(strings.Fields(string(body)), " ")
	if len(s) > max {
		return s[:max] + "..."
	}
	return s
}

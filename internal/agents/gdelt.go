package agents

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"

	"github.com/ankojh/dor/internal/bus"
	"github.com/ankojh/dor/internal/fetch"
	"github.com/ankojh/dor/internal/pb/dorv1"
	"github.com/ankojh/dor/internal/sources"
)

// GDELTAgentName is the registry name of the GDELT 2.0 fetcher.
const GDELTAgentName = "gdelt"

// gdeltMaxCSVBytes bounds the uncompressed CSV so a malformed or hostile zip
// cannot exhaust memory.
const gdeltMaxCSVBytes = 128 << 20

const (
	// gdeltSlotDuration is the cadence at which GDELT 2.0 publishes new files.
	gdeltSlotDuration = 15 * time.Minute
	// gdeltPaceMargin leaves headroom before the next 15-minute file arrives
	// so drip-pacing does not drift across file boundaries.
	gdeltPaceMargin = 30 * time.Second
)

// NewGDELTFetcher builds the GDELT 2.0 fetcher agent. It is a separate agent
// with its own goroutine and HTTP client path, so a GDELT outage can never
// block RSS.
func newGDELTFetcher(rt *fetcherRuntime) (Agent, error) {
	base, err := NewBase(rt.bus, rt.metrics, rt.log, Spec{
		Name:     GDELTAgentName,
		Producer: true,
		Produce:  rt.produceGDELT,
	})
	if err != nil {
		return nil, err
	}
	return &gdeltAgent{Base: base, rt: rt}, nil
}

// gdeltAgent exposes the narrow backpressure control the Supervisor uses
// under pipeline backlog. It never touches plotting or the wire.
type gdeltAgent struct {
	*Base
	rt *fetcherRuntime
}

func (g *gdeltAgent) SetBackpressure(level int) { g.rt.gdelt.setLevel(level) }
func (g *gdeltAgent) Backpressure() int         { return g.rt.gdelt.level() }

// gdeltGate is deliberately small: level 0 is normal, level 1 caps a file at
// gdeltReducedItems, and level 2 pauses new files until the pipeline drains.
// A paused GDELT producer stays healthy; only its fetching stops.
type gdeltGate struct {
	mu    sync.Mutex
	n     int
	drain chan struct{}
}

const gdeltReducedItems = 50

func newGDELTGate() *gdeltGate { return &gdeltGate{drain: make(chan struct{}, 1)} }

func (g *gdeltGate) setLevel(n int) {
	if n < 0 {
		n = 0
	}
	if n > 2 {
		n = 2
	}
	g.mu.Lock()
	changed := g.n != n
	g.n = n
	g.mu.Unlock()
	if changed && n < 2 {
		select {
		case g.drain <- struct{}{}:
		default:
		}
	}
}

func (g *gdeltGate) level() int {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.n
}

func (g *gdeltGate) capItems(base int) int {
	switch g.level() {
	case 0:
		return base
	case 1:
		if base > gdeltReducedItems {
			return gdeltReducedItems
		}
		return base
	default:
		return 0
	}
}

// wait blocks while the gate is paused and returns false when ctx ends.
func (g *gdeltGate) wait(ctx context.Context) bool {
	for {
		if g.level() < 2 {
			return true
		}
		select {
		case <-ctx.Done():
			return false
		case <-g.drain:
		case <-time.After(500 * time.Millisecond):
		}
	}
}

func (r *fetcherRuntime) produceGDELT(ctx context.Context, out *Emitter) error {
	file, err := r.loadSources()
	if err != nil {
		return err
	}
	all := file.ForKind(sources.KindGDELT)
	if len(all) == 0 {
		return fmt.Errorf("gdelt: no enabled gdelt source in %s", r.cfg.SourcesFile)
	}
	src := all[0]
	state := fetch.NewFeedState(fetch.FeedStateOptions{Interval: src.Interval()})
	lastFile := ""
	if rec, ok := r.restoreHealth(ctx, src.ID); ok {
		lastFile = rec.LastFile
	}
	seen := newSeenSet(8192, 48*time.Hour)
	cond := fetch.Conditional{}
	first := true
	wasQuarantined := false

	for ctx.Err() == nil {
		now := r.now().UTC()
		if first {
			first = false
		} else if !waitUntil(ctx, r.now, state.Next()) {
			return nil
		}
		// The Supervisor pauses new GDELT files when the pipeline is
		// backlogged. The producer keeps its health and resumes here.
		if !r.gdelt.wait(ctx) {
			return nil
		}
		now = r.now().UTC()
		state.Begin(now)
		state.ResetQuarantine(now)
		capItems := r.gdelt.capItems(r.cfg.GDELTMaxItems)

		var (
			newFile    string
			items      int
			attemptErr error
			blocked    bool
			etag       string
			lastMod    string
		)
		resp, err := r.client.Get(ctx, src.URL, cond, fetch.WithMaxBytes(1<<20))
		switch {
		case err != nil:
			attemptErr = err
			blocked = !fetch.IsRetryable(err)
		case resp.NotModified:
			// Nothing new since the last check.
		default:
			etag, lastMod = resp.ETag, resp.LastModified
			newFile, err = fetch.GDELTLastFile(resp.Body, r.cfg.GDELTFile)
			if err != nil {
				attemptErr = err
				break
			}
			if newFile == lastFile {
				newFile = ""
				break
			}
			if capItems == 0 {
				// Paused between the lastupdate check and processing. Leave
				// lastFile unchanged so the same file is picked up on resume.
				newFile = ""
				break
			}
			items, err = r.processGDELTFile(ctx, out, src, newFile, seen, now, capItems)
			if err != nil {
				if ctx.Err() != nil {
					// Shutdown interrupted mid-drip. Leave lastFile unchanged
					// so a restart finishes only unpublished items (seenKV
					// prevents re-publishing rows already emitted).
					return nil
				}
				// GDELT lists a file in lastupdate.txt before it finishes
				// uploading, so a 404 (or a partial zip) is transient. Never
				// quarantine a file download; back off and read lastupdate
				// again. Only a robots denial is a policy block.
				attemptErr = err
				blocked = errors.Is(err, fetch.ErrRobotsDisallowed)
				break
			}
			lastFile = newFile
		}

		endNow := r.now().UTC()
		switch {
		case attemptErr == nil:
			state.OnSuccess(endNow, 0)
			state.WithNext(endNow.Add(src.Interval()))
		case blocked:
			state.OnBlocked(endNow)
		default:
			// GDELT publishes a name before the bytes are available, and a
			// corrupt zip is transient too: back off, never quarantine the
			// whole source. Its separate agent keeps RSS unaffected.
			state.OnFailure(endNow, false)
		}
		if attemptErr == nil {
			// Clear stale validators when the server stops sending them.
			cond.ETag = etag
			cond.LastModified = lastMod
		}

		rec := r.health.Record(ctx, fetch.Update{
			SourceID:            src.ID,
			Kind:                string(src.Kind),
			State:               state.State(),
			Success:             attemptErr == nil,
			Items:               items,
			Interval:            state.Interval(),
			Err:                 errorString(attemptErr),
			ETag:                cond.ETag,
			LastModified:        cond.LastModified,
			LastFile:            lastFile,
			NextAttempt:         state.Next(),
			QuarantinedUntil:    state.QuarantinedUntil(),
			ConsecutiveFailures: state.Failures(),
			ParseFailures:       state.ParseFailures(),
		})
		quarantined := state.State() == fetch.StateQuarantined
		switch {
		case attemptErr != nil:
			r.log.Warn("gdelt fetch failed", "source", src.ID, "state", state.State().String(),
				"next", state.Next().Format(time.RFC3339), "err", attemptErr)
		case items > 0:
			r.log.Info("gdelt file published", "source", src.ID, "file", lastFile, "items", items)
		}
		if quarantined && !wasQuarantined {
			r.log.Warn("gdelt quarantined", "reason", rec.LastError,
				"until", state.QuarantinedUntil().Format(time.RFC3339))
		}
		wasQuarantined = quarantined
	}
	return nil
}

func (r *fetcherRuntime) processGDELTFile(ctx context.Context, out *Emitter, src sources.Source, fileURL string, seen *seenSet, now time.Time, capItems int) (int, error) {
	resp, err := r.client.Get(ctx, fileURL, fetch.Conditional{}, fetch.WithMaxBytes(64<<20))
	if err != nil {
		var statusErr *fetch.StatusError
		if errors.As(err, &statusErr) && statusErr.Status == http.StatusNotFound {
			if fallbackURL, ok := gdeltGCSFallbackURL(fileURL); ok {
				if fbResp, fbErr := r.client.Get(ctx, fallbackURL, fetch.Conditional{}, fetch.WithMaxBytes(64<<20)); fbErr == nil {
					r.log.Info("gdelt download fell back to gcs", "file", fileURL, "fallback", fallbackURL)
					resp, err = fbResp, nil
				}
			}
		}
	}
	if err != nil {
		return 0, fmt.Errorf("gdelt: download %s: %w", fileURL, err)
	}
	csvData, err := fetch.UnzipCSV(resp.Body, gdeltMaxCSVBytes)
	if err != nil {
		return 0, fmt.Errorf("gdelt: %s: %w", fileURL, err)
	}
	var parsed []fetch.GDELTItem
	if strings.EqualFold(r.cfg.GDELTFile, "export") {
		parsed, err = fetch.ParseGDELTExport(bytes.NewReader(csvData))
	} else {
		parsed, err = fetch.ParseGDELTGKG(bytes.NewReader(csvData))
	}
	if err != nil {
		return 0, err
	}

	var allowDomains []string
	if r.cfg.GDELTDomainMode == GDELTDomainModeAllowlist {
		allowDomains = append(append([]string(nil), defaultGDELTDomains...), r.cfg.GDELTExtraDomains...)
	}
	seen.Grow(len(parsed))

	candidates := make([]fetch.GDELTItem, 0, len(parsed))
	intraSeen := make(map[string]struct{}, len(parsed))
	skippedNotLocated, skippedDomain, skippedTheme, skippedSeen, skippedCap := 0, 0, 0, 0, 0
	for _, item := range parsed {
		if r.cfg.GDELTRequireLocation && !item.Located {
			skippedNotLocated++
			continue
		}
		if !r.gdeltDomainAllowed(item.Domain, allowDomains) {
			skippedDomain++
			continue
		}
		if !r.cfg.GDELTAllowAllThemes && !gdeltThemeAllowed(item.Themes) {
			skippedTheme++
			continue
		}
		if _, dup := intraSeen[item.URL]; dup || seen.Has(item.URL, now) {
			skippedSeen++
			continue
		}
		rawID := RawArticleID("gdelt", item.URL)
		if r.seenKV.Has(ctx, rawID) {
			seen.Add(item.URL, now)
			intraSeen[item.URL] = struct{}{}
			skippedSeen++
			continue
		}
		intraSeen[item.URL] = struct{}{}
		candidates = append(candidates, item)
	}

	// Interleave by domain before capping and pacing so the live wire rotates
	// through diverse outlets instead of bunching one prolific domain.
	candidates = interleaveGDELTByDomain(candidates)
	if capItems < len(candidates) {
		skippedCap = len(candidates) - capItems
		candidates = candidates[:capItems]
	}

	paceStart := r.now()
	paceWindow := effectiveGDELTPaceWindow(r.cfg.GDELTPaceWindow, fileURL, paceStart)
	var step time.Duration
	if paceWindow > 0 && len(candidates) > 1 {
		step = paceWindow / time.Duration(len(candidates)-1)
		r.log.Info("gdelt file pacing", "file", fileURL, "candidates", len(candidates),
			"window", paceWindow.Round(time.Second).String(), "step", step.Round(time.Millisecond).String())
	}

	published := 0
	for i, item := range candidates {
		if i > 0 && step > 0 {
			target := paceStart.Add(step * time.Duration(i))
			if !waitUntil(ctx, r.now, target) {
				return published, ctx.Err()
			}
		}
		// Re-check Supervisor backpressure before each emitted item so a
		// backlog detected mid-drip pauses or trims the remaining batch.
		if !r.gdelt.wait(ctx) {
			return published, ctx.Err()
		}
		effectiveCap := capItems
		if liveCap := r.gdelt.capItems(r.cfg.GDELTMaxItems); liveCap < effectiveCap {
			effectiveCap = liveCap
		}
		if published >= effectiveCap {
			skippedCap += len(candidates) - i
			break
		}

		publishNow := now
		if step > 0 {
			publishNow = r.now().UTC()
		}
		rawID := RawArticleID("gdelt", item.URL)
		hints := &dorv1.RawHints{
			Located: item.Located,
			Themes:  item.Themes,
			Place:   item.Place,
			EventId: item.RecordID,
		}
		if item.Located {
			hints.Lat = item.Lat
			hints.Lon = item.Lon
			hints.Precision = precision(item.Precision)
		}
		raw := &dorv1.RawArticle{
			Id:          rawID,
			SourceId:    src.ID,
			Kind:        dorv1.SourceKind_SOURCE_KIND_GDELT,
			Url:         item.URL,
			Title:       gdeltTitle(item),
			Summary:     gdeltSummary(item),
			PublishedAt: unixOrZero(item.Published),
			FetchedAt:   publishNow.Unix(),
			Hints:       hints,
			Burst:       true,
		}
		if !isEnglishArticle("", raw.Title, raw.Summary) {
			seen.Add(item.URL, publishNow)
			continue
		}
		accepted, err := r.publishRaw(ctx, out, bus.SubjectArticleRaw, raw)
		if err != nil {
			return published, fmt.Errorf("publish %s: %w", item.URL, err)
		}
		seen.Add(item.URL, publishNow)
		if accepted {
			r.seenKV.Add(ctx, rawID)
			published++
		}
	}
	r.log.Info("gdelt file filtered", "file", fileURL, "rows", len(parsed),
		"candidates", len(candidates), "published", published,
		"not_located", skippedNotLocated, "domain", skippedDomain,
		"theme", skippedTheme, "seen", skippedSeen, "capped", skippedCap,
		"domain_mode", r.cfg.GDELTDomainMode, "pace_window", paceWindow.Round(time.Second).String(),
		"cap", capItems, "configured_cap", r.cfg.GDELTMaxItems, "backpressure", r.gdelt.level())
	return published, nil
}

// gdeltGCSFallbackURL rewrites a data.gdeltproject.org URL to its backing
// Google Cloud Storage path. Google's CDN edge in front of
// data.gdeltproject.org can cache negative 404 responses for up to an hour
// when a file is probed before upload finishes; reading directly from
// storage.googleapis.com bypasses the stale negative cache.
func gdeltGCSFallbackURL(rawURL string) (string, bool) {
	u, err := url.Parse(rawURL)
	if err != nil || !strings.EqualFold(u.Hostname(), "data.gdeltproject.org") {
		return "", false
	}
	u.Scheme = "https"
	u.Host = "storage.googleapis.com"
	u.Path = "/data.gdeltproject.org" + u.Path
	return u.String(), true
}

func (r *fetcherRuntime) gdeltDomainAllowed(domain string, allowDomains []string) bool {
	domain = strings.ToLower(strings.TrimSpace(domain))
	if domain == "" {
		return false
	}
	if r.cfg.GDELTDomainMode == GDELTDomainModeAllowlist {
		return fetch.DomainAllowed(domain, allowDomains)
	}
	// Open mode: allow any domain except low-signal blocklisted sites, while
	// letting explicit GDELTExtraDomains override the blocklist.
	if len(r.cfg.GDELTExtraDomains) > 0 && fetch.DomainAllowed(domain, r.cfg.GDELTExtraDomains) {
		return true
	}
	return !fetch.DomainAllowed(domain, defaultGDELTBlockedDomains)
}

// interleaveGDELTByDomain reorders items round-robin by domain while
// preserving original order within each domain and first-seen domain order.
func interleaveGDELTByDomain(items []fetch.GDELTItem) []fetch.GDELTItem {
	if len(items) <= 1 {
		return items
	}
	type bucket struct {
		items []fetch.GDELTItem
		idx   int
	}
	byDomain := make(map[string]*bucket)
	active := make([]*bucket, 0, len(items))
	for _, item := range items {
		key := strings.ToLower(strings.TrimSpace(item.Domain))
		b, ok := byDomain[key]
		if !ok {
			b = &bucket{}
			byDomain[key] = b
			active = append(active, b)
		}
		b.items = append(b.items, item)
	}
	out := make([]fetch.GDELTItem, 0, len(items))
	for len(active) > 0 {
		next := active[:0]
		for _, b := range active {
			out = append(out, b.items[b.idx])
			b.idx++
			if b.idx < len(b.items) {
				next = append(next, b)
			}
		}
		active = next
	}
	return out
}

// gdeltFileTimestamp extracts the UTC publication timestamp from a standard
// GDELT 2.0 filename like ".../20261130001500.gkg.csv.zip".
func gdeltFileTimestamp(fileURL string) (time.Time, bool) {
	base := fileURL
	if i := strings.LastIndex(base, "/"); i >= 0 {
		base = base[i+1:]
	}
	if i := strings.IndexAny(base, "?#"); i >= 0 {
		base = base[:i]
	}
	if len(base) < 14 {
		return time.Time{}, false
	}
	prefix := base[:14]
	for i := 0; i < len(prefix); i++ {
		if prefix[i] < '0' || prefix[i] > '9' {
			return time.Time{}, false
		}
	}
	ts, err := time.Parse("20060102150405", prefix)
	if err != nil {
		return time.Time{}, false
	}
	return ts.UTC(), true
}

// effectiveGDELTPaceWindow clamps the configured pacing window to the
// remaining time before the next 15-minute GDELT slot (minus gdeltPaceMargin)
// when fileURL carries a recent GDELT timestamp. Overdue live files flush
// immediately (0) so the agent does not drift across file boundaries.
func effectiveGDELTPaceWindow(configured time.Duration, fileURL string, now time.Time) time.Duration {
	if configured <= 0 {
		return 0
	}
	fileTime, ok := gdeltFileTimestamp(fileURL)
	if !ok {
		return configured
	}
	age := now.UTC().Sub(fileTime)
	// Ignore clearly historical/synthetic timestamps far outside a live window.
	if age < -5*time.Minute || age > 2*time.Hour {
		return configured
	}
	remaining := fileTime.Add(gdeltSlotDuration).Sub(now.UTC()) - gdeltPaceMargin
	if remaining <= 0 {
		return 0
	}
	if remaining < configured {
		return remaining
	}
	return configured
}

// defaultGDELTThemes is the relevant-theme allowlist. A row is kept when any
// theme starts with one of these prefixes, so "ECON_" keeps ECON_INFLATION and
// "PROTEST" keeps PROTEST. It spans hard news across conflict, disasters,
// governance, diplomacy, law, economy, health, science/tech, and climate while
// still dropping generic taxonomy-only noise (such as TAX_FNCACT alone).
var defaultGDELTThemes = []string{
	// Conflict, security, defence, terrorism, unrest.
	"ARMEDCONFLICT", "TERROR", "PROTEST", "REBELLION", "MILITARY", "SECURITY_SERVICES",
	"KILL", "WOUND", "KIDNAP", "ARREST", "TRIAL", "CRIME", "VIOLENT_UNREST",
	"CEASEFIRE", "PEACEKEEPING", "BORDER", "INSURGENCY", "COUP", "ASSASSINATION",
	"WMD", "NUCLEAR", "CYBER", "ESPIONAGE", "MARITIME", "PIRACY",

	// Disasters, weather, hazards, humanitarian crises.
	"NATURAL_DISASTER", "MANMADE_DISASTER", "WILDFIRE", "FLOOD", "EARTHQUAKE",
	"DROUGHT", "CYCLONE", "HURRICANE", "TSUNAMI", "VOLCANO", "LANDSLIDE",
	"FAMINE", "EVACUATION", "POWER_OUTAGE", "CRISISLEX", "UNGP_",
	"REFUGEE", "MIGRATION", "IMMIGRATION", "HUMANITARIAN", "AID_",

	// Health, science, technology, space.
	"EPIDEMIC", "PANDEMIC", "DISEASE", "HEALTH_", "MEDICAL", "VACCINE",
	"SCIENCE", "TECH_", "AI_", "SPACE", "TELECOM", "SEMICONDUCTOR",

	// Politics, governance, diplomacy, law, rights.
	"ELECTION", "GENERAL_GOVERNMENT", "LEGISLATION", "LEADER", "DIPLOMACY",
	"TREATY", "SANCTIONS", "HUMAN_RIGHTS", "CORRUPTION", "DEMOCRACY",
	"CONSTITUTIONAL", "SOVEREIGNTY", "COURT", "JUSTICE", "REGULATION",
	"POLICY", "FOREIGN_POLICY", "NATO", "EU_", "UN_",

	// Economy, finance, energy, trade, infrastructure, transport.
	"ECON_", "ENERGY", "OIL", "GAS", "TRADE", "TARIFF", "INFLATION",
	"CENTRAL_BANK", "DEBT", "BANKRUPTCY", "STRIKE", "LABOR", "UNEMPLOYMENT",
	"INFRASTRUCTURE", "AVIATION", "RAIL", "SHIPPING", "SUPPLY_CHAIN",
	"FOOD_SECURITY", "AGRICULTURE", "WATER_SECURITY", "HOUSING",

	// Climate, environment, society, education, media.
	"CLIMATE", "ENV_", "POLLUTION", "DEFORESTATION", "BIODIVERSITY",
	"EDUCATION", "MEDIA_", "FREEDOM_OF_SPEECH", "CENSORSHIP",
}

func gdeltThemeAllowed(themes []string) bool {
	for _, theme := range themes {
		for _, prefix := range defaultGDELTThemes {
			if strings.HasPrefix(theme, prefix) {
				return true
			}
		}
	}
	return false
}

// gdeltDisplayThemes are the themes worth naming in a fallback headline. They
// are the accepted set, in priority order.
var gdeltDisplayThemes = []string{
	"ARMEDCONFLICT", "TERROR", "NATURAL_DISASTER", "FLOOD", "EARTHQUAKE",
	"CYCLONE", "HURRICANE", "WILDFIRE", "VOLCANO", "PROTEST", "REBELLION",
	"EPIDEMIC", "REFUGEE", "SANCTIONS", "ELECTION",
}

func gdeltTitle(item fetch.GDELTItem) string {
	if item.Title != "" {
		return item.Title
	}
	if title := fetch.TitleFromURL(item.URL); title != "" {
		return title
	}
	theme := ""
	for _, want := range gdeltDisplayThemes {
		for _, have := range item.Themes {
			if strings.HasPrefix(have, want) {
				theme = want
				break
			}
		}
		if theme != "" {
			break
		}
	}
	where := item.Place
	if where == "" {
		where = item.Country
	}
	switch {
	case theme != "" && where != "":
		return humanizeTheme(theme) + " in " + where
	case theme != "":
		return humanizeTheme(theme)
	case where != "":
		return "GDELT event in " + where
	default:
		return "GDELT event"
	}
}

func gdeltSummary(item fetch.GDELTItem) string {
	var parts []string
	if item.Place != "" {
		parts = append(parts, item.Place)
	}
	if len(item.Themes) > 0 {
		themes := item.Themes
		if len(themes) > 6 {
			themes = themes[:6]
		}
		parts = append(parts, strings.Join(themes, ", "))
	}
	if item.Actor1 != "" || item.Actor2 != "" {
		parts = append(parts, strings.TrimSpace(item.Actor1+" / "+item.Actor2))
	}
	return truncate(strings.Join(parts, " · "), 400)
}

func humanizeTheme(theme string) string {
	theme = strings.TrimSuffix(theme, "_")
	theme = strings.ToLower(strings.ReplaceAll(theme, "_", " "))
	if theme == "" {
		return "Event"
	}
	r := []rune(theme)
	r[0] = []rune(strings.ToUpper(string(r[0])))[0]
	return string(r)
}

func truncate(s string, max int) string {
	r := []rune(s)
	if len(r) <= max {
		return s
	}
	return string(r[:max])
}

// precision maps an adapter precision to the wire enum.
func precision(p fetch.PlacePrecision) dorv1.Precision {
	switch p {
	case fetch.PrecisionPoint:
		return dorv1.Precision_PRECISION_POINT
	case fetch.PrecisionCity:
		return dorv1.Precision_PRECISION_CITY
	case fetch.PrecisionRegion:
		return dorv1.Precision_PRECISION_REGION
	default:
		return dorv1.Precision_PRECISION_COUNTRY
	}
}

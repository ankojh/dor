package agents

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"regexp"
	"strings"
	"time"
	"unicode"

	"google.golang.org/protobuf/proto"

	"github.com/ankojh/dor/config"
	"github.com/ankojh/dor/internal/activity"
	"github.com/ankojh/dor/internal/bus"
	"github.com/ankojh/dor/internal/decide"
	"github.com/ankojh/dor/internal/geo"
	"github.com/ankojh/dor/internal/llm"
	"github.com/ankojh/dor/internal/pb/dorv1"
)

// PlotDurable is the plotter consumer name.
const PlotDurable = "plot"

// NewPlotter builds the place agent. It always starts: without jev, Claude,
// Photon or a loaded gazetteer it emits an explicitly degraded deterministic
// result (or no dot for global).
func NewPlotter(b *bus.Bus, metrics *Metrics, log *slog.Logger, deps Deps) (Agent, error) {
	p := &plotter{deps: deps, log: log}
	return NewBase(b, metrics, log, Spec{
		Name:           PlotDurable,
		Durable:        PlotDurable,
		FilterSubjects: []string{bus.SubjectArticleClean},
		MaxAckPending:  512,
		AckWait:        30 * time.Second,
		Concurrency:    4,
		Handle:         p.handle,
	})
}

type plotter struct {
	deps Deps
	log  *slog.Logger
}

func (p *plotter) handle(ctx context.Context, msg *Message, out *Emitter) error {
	var article dorv1.Article
	if err := proto.Unmarshal(msg.Data, &article); err != nil {
		return Terminal(fmt.Errorf("plot: decode article: %w", err))
	}
	if article.Id == "" {
		return Terminal(fmt.Errorf("plot: article has no id"))
	}
	placed := p.place(ctx, &article)
	activity.Annotate(ctx, activity.Event{
		CanonicalArticleID: article.Id,
		Title:              article.Title,
		URL:                article.Url,
		SourceID:           article.SourceId,
		Backend:            placed.GetBackend(),
		ReasonCode:         placeReason(placed),
		Summary:            placeSummary(placed),
	})
	if placed.GetFallback() || placed.GetDegraded() {
		activity.Observe(ctx).SetOutcome(activity.OutcomeCompletedWithFallback)
	}
	data, err := proto.Marshal(placed)
	if err != nil {
		return fmt.Errorf("plot: marshal: %w", err)
	}
	if err := out.Publish(ctx, bus.SubjectArticlePlace, data, bus.WithMsgID("place:"+article.Id)); err != nil {
		return fmt.Errorf("plot: publish article.place: %w", err)
	}
	return nil
}

func (p *plotter) place(ctx context.Context, article *dorv1.Article) (res *dorv1.PlacedArticle) {
	res = &dorv1.PlacedArticle{Article: article, Primary: 0}
	hints := article.GetHints()
	countryHint := ""
	if hints != nil {
		countryHint = strings.TrimSpace(hints.GetCountry())
		if countryHint == "" {
			countryHint = strings.TrimSpace(hints.GetPlace())
		}
	}
	// Every path, including upstream hints and model fallbacks, crosses this
	// boundary before it can publish a dot.
	defer func() { p.validateLocations(res, countryHint) }()
	// A hazard or GDELT item with coordinates is already the event location;
	// use it first and never spend a model call just to move the dot.
	if hints != nil && hints.GetLocated() && hints.GetHazard() != "" && geo.ValidCoordinates(hints.GetLat(), hints.GetLon()) {
		res.Locations = []*dorv1.Location{{
			PlaceId:   "hint:" + firstNonEmpty(hints.GetEventId(), article.GetId()),
			Name:      firstNonEmpty(hints.GetPlace(), article.GetDateline(), countryHint, "Hazard location"),
			Lat:       float32(hints.GetLat()),
			Lon:       float32(hints.GetLon()),
			Precision: hints.GetPrecision(),
			Role:      dorv1.Role_ROLE_VENUE,
			Weight:    1,
			Country:   p.countryCode(hints.GetCountry(), countryHint),
		}}
		res.Backend = "hints"
		res.Fallback = true
		res.Degraded = true
		return res
	}

	candidates := p.candidates(article, countryHint, 8)
	if p.deps.Decider != nil && len(candidates) > 0 {
		decideCtx, cancel := context.WithTimeout(ctx, 1500*time.Millisecond)
		resp, err := p.deps.Decider.Decide(decideCtx, decide.PlotRequest(decideArticle(article), toDecideCandidates(candidates)))
		cancel()
		if err == nil {
			combined := decide.CombinePlot(resp, toDecideCandidates(candidates), p.thresholds())
			if combined.Accepted {
				return p.fromJev(ctx, article, candidates, combined)
			}
		} else {
			p.log.Warn("plot: jev unavailable; trying fallback", "article_id", article.Id, "err", err)
		}
	}
	if p.deps.Enricher != nil {
		if placed, ok := p.fromClaude(ctx, article, candidates, countryHint); ok {
			return placed
		}
	}
	if hints != nil && hints.GetLocated() && geo.ValidCoordinates(hints.GetLat(), hints.GetLon()) {
		res.Locations = []*dorv1.Location{{
			PlaceId:   "hint:" + firstNonEmpty(hints.GetEventId(), article.GetId()),
			Name:      firstNonEmpty(hints.GetPlace(), article.GetDateline(), countryHint, "Hinted location"),
			Lat:       float32(hints.GetLat()),
			Lon:       float32(hints.GetLon()),
			Precision: hints.GetPrecision(),
			Role:      dorv1.Role_ROLE_ORIGIN,
			Weight:    0.8,
			Country:   p.countryCode(hints.GetCountry(), countryHint),
		}}
		res.Backend = "hints"
		res.Fallback = true
		res.Degraded = true
		return res
	}
	return p.deterministic(article, candidates, countryHint)
}

func placeReason(placed *dorv1.PlacedArticle) string {
	switch {
	case placed == nil:
		return ""
	case placed.GetDegraded():
		return "degraded_fallback"
	case placed.GetFallback():
		return "fallback"
	default:
		return ""
	}
}

func placeSummary(placed *dorv1.PlacedArticle) map[string]any {
	if placed == nil {
		return nil
	}
	summary := map[string]any{
		"locations": len(placed.GetLocations()),
		"primary":   placed.GetPrimary(),
		"fallback":  placed.GetFallback(),
		"degraded":  placed.GetDegraded(),
	}
	if primary := int(placed.GetPrimary()); primary >= 0 && primary < len(placed.GetLocations()) {
		loc := placed.GetLocations()[primary]
		summary["place"] = loc.GetName()
		summary["precision"] = loc.GetPrecision().String()
	}
	return summary
}

func (p *plotter) candidates(article *dorv1.Article, countryHint string, max int) []geo.Place {
	if p.deps.Gazetteer == nil || !p.deps.Gazetteer.Loaded() {
		return nil
	}
	title := article.GetTitle()
	if hints := article.GetHints(); hints != nil && hints.GetPlace() != "" {
		title += " " + hints.GetPlace()
	}
	return p.deps.Gazetteer.Candidates(article.GetLede(), title, article.GetDateline(), countryHint, max)
}

func (p *plotter) fromJev(ctx context.Context, article *dorv1.Article, candidates []geo.Place, result decide.PlotResult) *dorv1.PlacedArticle {
	if result.PrimaryIndex < 0 || result.PrimaryIndex >= len(candidates) {
		return p.deterministic(article, candidates, "")
	}
	primary := candidates[result.PrimaryIndex]
	prec := precisionFromString(result.Precision)
	if !result.PrecisionOK {
		prec = dorv1.Precision_PRECISION_CITY
	}
	role := dorv1.Role_ROLE_ORIGIN
	if p.datelineMatches(article.GetDateline(), primary) {
		role = dorv1.Role_ROLE_VENUE
	}
	loc := placeLocation(primary, prec, role, 1)
	if prec == dorv1.Precision_PRECISION_STREET || prec == dorv1.Precision_PRECISION_POINT {
		loc = p.geocodePrecise(ctx, article, primary, prec, role)
	}
	locations := []*dorv1.Location{loc}
	partyIDs := make(map[string]bool, len(result.Parties))
	for _, id := range result.Parties {
		partyIDs[id] = true
	}
	for _, c := range candidates {
		if c.ID == primary.ID || !partyIDs[c.ID] {
			continue
		}
		w := result.PartyP[c.ID]
		if w <= 0 {
			w = 0.7
		}
		locations = append(locations, placeLocation(c, dorv1.Precision(geo.PrecisionOf(c)), dorv1.Role_ROLE_PARTY, float32(w)))
	}
	return &dorv1.PlacedArticle{
		Article:     article,
		Locations:   capLocations(locations),
		Primary:     0,
		MultiRegion: multiCountry(candidates, locations),
		Fallback:    false,
		Degraded:    false,
		Backend:     "jev",
	}
}

func (p *plotter) fromClaude(ctx context.Context, article *dorv1.Article, candidates []geo.Place, countryHint string) (*dorv1.PlacedArticle, bool) {
	callCtx, cancel := context.WithTimeout(ctx, 1800*time.Millisecond)
	defer cancel()
	job := llm.EnricherJob(llm.Article{
		Title:    article.GetTitle(),
		Lede:     article.GetLede(),
		Dateline: article.GetDateline(),
		Source:   article.GetSourceId(),
	})
	res, err := p.deps.Enricher.Complete(callCtx, job)
	if err != nil {
		// A subscription CLI cannot answer inside this deadline and declines
		// before starting; that is the configured setup, not a failure.
		if !errors.Is(err, llm.ErrCLITooSlow) {
			p.log.Warn("plot: claude fallback failed", "article_id", article.Id, "err", err)
		}
		return nil, false
	}
	var enrichment llm.Enrichment
	if err := res.Decode(&enrichment); err != nil {
		p.log.Warn("plot: claude output invalid", "article_id", article.Id, "err", err)
		return nil, false
	}
	placeName := strings.TrimSpace(enrichment.PlaceName)
	country := strings.TrimSpace(enrichment.Country)
	if placeName == "" && country == "" {
		return nil, false
	}
	var chosen geo.Place
	var ok bool
	if placeName != "" && p.deps.Gazetteer != nil {
		chosen, ok = p.deps.Gazetteer.Lookup(placeName, country)
	}
	if !ok && placeName != "" && p.deps.Photon != nil {
		places, gerr := p.deps.Photon.Geocode(ctx, strings.TrimSpace(placeName+", "+country), 0, 0, 1)
		if gerr == nil && len(places) > 0 && p.validPhotonPlace(places[0], country, article) {
			chosen, ok = places[0], true
		}
	}
	if !ok && country != "" && p.deps.Gazetteer != nil {
		chosen, ok = p.deps.Gazetteer.CountryCentroid(country)
	}
	if !ok || !geo.ValidCoordinates(chosen.Lat, chosen.Lon) {
		return nil, false
	}
	prec := dorv1.Precision(geo.PrecisionOf(chosen))
	if placeName == "" || strings.EqualFold(placeName, country) || chosen.CountryID {
		prec = dorv1.Precision_PRECISION_COUNTRY
	}
	role := dorv1.Role_ROLE_ORIGIN
	if p.datelineMatches(article.GetDateline(), chosen) {
		role = dorv1.Role_ROLE_VENUE
	}
	loc := placeLocation(chosen, prec, role, 1)
	return &dorv1.PlacedArticle{
		Article:   article,
		Locations: []*dorv1.Location{loc},
		Primary:   0,
		Fallback:  true,
		Degraded:  false,
		Backend:   "claude",
	}, true
}

func (p *plotter) deterministic(article *dorv1.Article, candidates []geo.Place, countryHint string) *dorv1.PlacedArticle {
	res := &dorv1.PlacedArticle{Article: article, Fallback: true, Degraded: true, Backend: "gazetteer"}
	if c, ok := geo.DeterministicPrimary(candidates); ok {
		// Only accept a deterministic candidate when the text itself is a
		// strong signal (title/dateline). Otherwise a country centroid is more
		// honest than a confident-looking city guess.
		if c.Score >= 10 {
			prec := dorv1.Precision(geo.PrecisionOf(c))
			if c.CountryID {
				prec = dorv1.Precision_PRECISION_COUNTRY
			}
			role := dorv1.Role_ROLE_ORIGIN
			if p.datelineMatches(article.GetDateline(), c) {
				role = dorv1.Role_ROLE_VENUE
			}
			res.Locations = []*dorv1.Location{placeLocation(c, prec, role, 0.6)}
			listed := geo.CommaListedCities(article.GetTitle(), candidates)
			primaryListed := false
			for _, place := range listed {
				primaryListed = primaryListed || place.ID == c.ID
			}
			if primaryListed {
				for _, place := range listed {
					if place.ID != c.ID {
						res.Locations = append(res.Locations, placeLocation(place, dorv1.Precision(geo.PrecisionOf(place)), dorv1.Role_ROLE_PARTY, 0.6))
					}
				}
				res.Locations = capLocations(res.Locations)
				res.MultiRegion = multiCountry(candidates, res.Locations)
			}
			return res
		}
	}
	if countryHint != "" && p.deps.Gazetteer != nil {
		if c, ok := p.deps.Gazetteer.CountryCentroid(countryHint); ok {
			res.Locations = []*dorv1.Location{placeLocation(c, dorv1.Precision_PRECISION_COUNTRY, dorv1.Role_ROLE_ORIGIN, 0.5)}
			return res
		}
	}

	res.Backend = "none"
	return res
}

func (p *plotter) geocodePrecise(ctx context.Context, article *dorv1.Article, c geo.Place, prec dorv1.Precision, role dorv1.Role) *dorv1.Location {
	fallback := placeLocation(c, dorv1.Precision(geo.PrecisionOf(c)), role, 1)
	if prec < dorv1.Precision_PRECISION_STREET || p.deps.Photon == nil || geo.PrecisionOf(c) < geo.CityResolution {
		return fallback
	}
	feature := extractedFeature(article.GetTitle() + ". " + article.GetLede())
	if feature == "" {
		return fallback
	}
	query := strings.TrimSpace(feature + ", " + c.Name + ", " + c.Country)
	places, err := p.deps.Photon.Geocode(ctx, query, c.Lat, c.Lon, 1)
	if err != nil || len(places) == 0 {
		return fallback
	}
	g := places[0]
	if !geo.ValidCoordinates(g.Lat, g.Lon) ||
		c.CountryCode != "" && c.CountryCode != g.CountryCode ||
		geo.DistanceKM(c.Lat, c.Lon, g.Lat, g.Lon) > 100 {
		return fallback
	}
	return placeLocation(g, prec, role, 1)
}

func (p *plotter) thresholds() config.Thresholds {
	t := p.deps.Thresholds
	if t.Classify.Accept == 0 && t.Plot.Primary == 0 && t.Relate.Accept == 0 {
		return decide.DefaultThresholds()
	}
	return t
}

func decideArticle(a *dorv1.Article) decide.Article {
	return decide.Article{
		ID:       a.GetId(),
		Title:    a.GetTitle(),
		Lede:     a.GetLede(),
		Dateline: a.GetDateline(),
		Source:   a.GetSourceId(),
	}
}

func toDecideCandidates(in []geo.Place) []decide.Candidate {
	out := make([]decide.Candidate, 0, len(in))
	for _, c := range in {
		out = append(out, decide.Candidate{
			ID: c.ID, Name: c.Name, Admin: c.Admin, Country: c.Country, Population: c.Population,
		})
	}
	return out
}

func placeLocation(c geo.Place, prec dorv1.Precision, role dorv1.Role, weight float32) *dorv1.Location {
	if !geo.ValidCoordinates(c.Lat, c.Lon) {
		return nil
	}
	if supported := dorv1.Precision(geo.PrecisionOf(c)); prec > supported {
		prec = supported
	}
	return &dorv1.Location{
		PlaceId:   c.ID,
		Name:      c.Name,
		Lat:       float32(c.Lat),
		Lon:       float32(c.Lon),
		Precision: prec,
		Role:      role,
		Weight:    weight,
		Country:   c.CountryCode,
	}
}

// countryCode resolves a hint or gazetteer country to ISO alpha-2. Hint
// countries are usually already codes; names go through the gazetteer index.
func (p *plotter) countryCode(hint, countryHint string) string {
	code := strings.ToUpper(strings.TrimSpace(hint))
	if len(code) == 2 {
		return code
	}
	if p.deps.Gazetteer != nil {
		if c := p.deps.Gazetteer.CountryCode(firstNonEmpty(hint, countryHint)); c != "" {
			return c
		}
	}
	return ""
}

func precisionFromString(s string) dorv1.Precision {
	switch strings.ToLower(strings.TrimSpace(s)) {
	case "country":
		return dorv1.Precision_PRECISION_COUNTRY
	case "region":
		return dorv1.Precision_PRECISION_REGION
	case "street":
		return dorv1.Precision_PRECISION_STREET
	case "point":
		return dorv1.Precision_PRECISION_POINT
	default:
		return dorv1.Precision_PRECISION_CITY
	}
}

func datelineMatches(dateline string, c geo.Place) bool {
	d := normalizeWords(dateline)
	if d == "" {
		return false
	}
	n := normalizeWords(c.Name)
	if n == "" {
		return false
	}
	return d == n || strings.HasPrefix(n, d+" ") || strings.HasPrefix(d, n+" ")
}

func normalizeWords(s string) string {
	s = strings.ToLower(strings.TrimSpace(s))
	s = strings.Map(func(r rune) rune {
		if unicode.IsLetter(r) || unicode.IsDigit(r) || unicode.IsSpace(r) {
			return r
		}
		return ' '
	}, s)
	return strings.Join(strings.Fields(s), " ")
}

// maxStoryLocations bounds one story's place list. The primary is first and
// six party tethers are drawn; the remainder stay available to the panel so a
// multi-region story can list more than six parties without extra tethers.
const maxStoryLocations = 12

// capLocations collapses repeated place rows produced by different source
// articles, keeps the most decisive role and most precise coordinate, and
// bounds the list. It never moves the first (primary) location.
func capLocations(in []*dorv1.Location) []*dorv1.Location {
	if len(in) == 0 {
		return in
	}
	out := make([]*dorv1.Location, 0, len(in))
	seen := make(map[string]int, len(in))
	for _, location := range in {
		if location == nil || !geo.ValidCoordinates(float64(location.Lat), float64(location.Lon)) {
			continue
		}
		key := locationKey(location)
		if at, ok := seen[key]; ok {
			previous := out[at]
			if rolePriority(location.Role) < rolePriority(previous.Role) {
				previous.Role = location.Role
			}
			if location.Precision > previous.Precision {
				previous.Precision = location.Precision
				previous.Lat = location.Lat
				previous.Lon = location.Lon
				previous.PlaceId = location.PlaceId
				if location.Country != "" {
					previous.Country = location.Country
				}
			}
			if previous.Country == "" {
				previous.Country = location.Country
			}
			if previous.PlaceId == "" {
				previous.PlaceId = location.PlaceId
			}
			previous.Weight += location.Weight
			continue
		}
		seen[key] = len(out)
		out = append(out, proto.Clone(location).(*dorv1.Location))
	}
	if len(out) > maxStoryLocations {
		out = out[:maxStoryLocations]
	}
	return out
}

func locationKey(location *dorv1.Location) string {
	name := location.Name
	if at := strings.IndexByte(name, ','); at >= 0 {
		name = name[:at]
	}
	name = strings.ToLower(strings.TrimSpace(name))
	// ~1 km rounding: the gazetteer centroid and Photon's result for the same
	// city collapse without changing where the dot sits.
	return name + "|" + fmt.Sprintf("%.2f,%.2f", location.Lat, location.Lon)
}

func rolePriority(role dorv1.Role) int {
	switch role {
	case dorv1.Role_ROLE_VENUE:
		return 0
	case dorv1.Role_ROLE_ORIGIN:
		return 1
	case dorv1.Role_ROLE_PARTY:
		return 2
	case dorv1.Role_ROLE_AFFECTED:
		return 3
	default:
		return 4
	}
}

func multiCountry(candidates []geo.Place, locations []*dorv1.Location) bool {
	seen := make(map[string]bool, len(locations))
	for i, l := range locations {
		if i == 0 {
			continue
		}
		if l == nil || l.Role != dorv1.Role_ROLE_PARTY {
			continue
		}
		for _, c := range candidates {
			if c.ID == l.PlaceId && c.CountryCode != "" {
				seen[c.CountryCode] = true
			}
		}
	}
	return len(seen) > 1
}

// A conservative extractor: only named street/address and landmark phrases
// actually present in the snippet can request a more precise coordinate.
var preciseFeature = regexp.MustCompile(`\b(?:[0-9]+[A-Za-z]? +)?(?:[A-Z][\p{L}0-9'’.-]* +){1,5}(?:Street|St|Road|Rd|Avenue|Ave|Boulevard|Lane|Drive|Square|Bridge|Tower|Museum|Palace|Cathedral|Airport|Station)\b\.?`)

func extractedFeature(text string) string {
	return strings.TrimSpace(preciseFeature.FindString(text))
}

func (p *plotter) validateLocations(res *dorv1.PlacedArticle, countryHint string) {
	if res == nil {
		return
	}
	res.Locations = capLocations(res.Locations)
	res.Primary = 0
	if len(res.Locations) == 0 {
		if c, ok := p.deps.Gazetteer.CountryCentroid(countryHint); ok {
			res.Locations = []*dorv1.Location{placeLocation(c, dorv1.Precision_PRECISION_COUNTRY, dorv1.Role_ROLE_ORIGIN, 0.5)}
			res.Fallback, res.Degraded, res.Backend = true, true, "gazetteer"
		} else {
			res.Backend = "none"
		}
	}
}

func (p *plotter) datelineMatches(dateline string, c geo.Place) bool {
	if datelineMatches(dateline, c) {
		return true
	}
	if p.deps.Gazetteer != nil {
		for _, match := range p.deps.Gazetteer.Candidates("", "", dateline, c.CountryCode, 100) {
			if match.ID == c.ID {
				return true
			}
		}
		return false
	}
	return datelineMatches(dateline, c)
}

// Claude's extracted country and any supported dateline/hint location are
// independent bounds on a Photon answer. Unknown country identity cannot
// justify a precise foreign result.
func (p *plotter) validPhotonPlace(g geo.Place, country string, article *dorv1.Article) bool {
	if !geo.ValidCoordinates(g.Lat, g.Lon) {
		return false
	}
	if country != "" {
		code := p.deps.Gazetteer.CountryCode(country)
		if code != "" && g.CountryCode != code {
			return false
		}
		if code == "" && !strings.EqualFold(g.Country, country) {
			return false
		}
	}
	if p.deps.Gazetteer != nil && article.GetDateline() != "" {
		for _, anchor := range p.deps.Gazetteer.Candidates("", "", article.GetDateline(), country, 1) {
			if geo.PrecisionOf(anchor) >= geo.CityResolution && geo.DistanceKM(anchor.Lat, anchor.Lon, g.Lat, g.Lon) > 100 {
				return false
			}
		}
	}
	if h := article.GetHints(); h != nil && h.GetLocated() && geo.ValidCoordinates(h.GetLat(), h.GetLon()) && geo.DistanceKM(h.GetLat(), h.GetLon(), g.Lat, g.Lon) > 100 {
		return false
	}
	return true
}

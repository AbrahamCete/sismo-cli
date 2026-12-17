package sismo

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode/utf8"
)

const (
	defaultHTTPTimeout = 25 * time.Second
	defaultRetryDelay  = 400 * time.Millisecond
	maxRetryAfterSecs  = 5
	maxRetryAfterDelay = time.Duration(maxRetryAfterSecs) * time.Second
	maxRedirects       = 4
	maxResponseBytes   = 16 << 20 // 16 MiB decompressed cap (live JS is ~560 KiB, XML ~10 KiB)
	defaultCacheTTL    = 60 * time.Second
	userAgent          = "sismo-cli/0.1 (+https://github.com/AbrahamCete/sismo-cli)"
)

type nonRetryableError struct {
	err error
}

func (e *nonRetryableError) Error() string { return e.err.Error() }
func (e *nonRetryableError) Unwrap() error { return e.err }

// ClientOption configures a Client.
type ClientOption func(*Client)

// WithBaseURL overrides the upstream origin (loopback-only when coming from SISMO_BASE_URL).
func WithBaseURL(raw string) ClientOption {
	return func(c *Client) {
		trimmed := strings.TrimRight(strings.TrimSpace(raw), "/")
		if canonical, err := ValidateLoopbackBaseURL(trimmed); err == nil {
			c.baseURL = canonical
			c.loopbackOnly = true
			return
		}
		c.baseURL = trimmed
	}
}

// WithHTTPClient injects a custom *http.Client (tests/custom transport).
func WithHTTPClient(hc *http.Client) ClientOption {
	return func(c *Client) {
		if hc != nil {
			c.httpClient = hc
		}
	}
}

// WithRetryDelay overrides transient retry backoff (0 disables sleep in tests).
func WithRetryDelay(d time.Duration) ClientOption {
	return func(c *Client) {
		if d >= 0 {
			c.retryDelay = d
		}
	}
}

// WithNowFunc overrides the current clock for deterministic tests.
func WithNowFunc(fn func() time.Time) ClientOption {
	return func(c *Client) {
		if fn != nil {
			c.nowFunc = fn
		}
	}
}

// WithCacheTTL overrides the in-memory validated viewer snapshot TTL (0 disables caching).
func WithCacheTTL(d time.Duration) ClientOption {
	return func(c *Client) {
		if d >= 0 {
			c.cacheTTL = d
		}
	}
}

func equalFoldASCII(a, b string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := 0; i < len(a); i++ {
		ca, cb := a[i], b[i]
		if ca >= 'A' && ca <= 'Z' {
			ca += 'a' - 'A'
		}
		if cb >= 'A' && cb <= 'Z' {
			cb += 'a' - 'A'
		}
		if ca != cb {
			return false
		}
	}
	return true
}

// ValidateLoopbackBaseURL strictly validates and canonicalizes a SISMO_BASE_URL override
// for local testing only (H01). Rejects empty/whitespace, non-loopback hosts, Unicode
// lookalikes, unbracketed IPv6 authorities, userinfo, queries, ForceQuery, fragments,
// IPv6 zone IDs, and empty ports, and lowercases scheme and host.
func ValidateLoopbackBaseURL(raw string) (string, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return "", &ValidationError{Message: "SISMO_BASE_URL must not be empty"}
	}
	if strings.Contains(trimmed, "#") {
		return "", &ValidationError{Message: "SISMO_BASE_URL must not contain a fragment"}
	}
	u, err := url.Parse(trimmed)
	if err != nil {
		return "", &ValidationError{Message: "SISMO_BASE_URL is not a valid URL"}
	}
	scheme := strings.ToLower(u.Scheme)
	if scheme != "http" && scheme != "https" {
		return "", &ValidationError{Message: "SISMO_BASE_URL must use http or https"}
	}
	if u.User != nil {
		return "", &ValidationError{Message: "SISMO_BASE_URL must not include credentials"}
	}
	if u.RawQuery != "" || u.ForceQuery {
		return "", &ValidationError{Message: "SISMO_BASE_URL must not include query parameters"}
	}
	if u.Fragment != "" {
		return "", &ValidationError{Message: "SISMO_BASE_URL must not include a fragment"}
	}
	if u.Host == "" {
		return "", &ValidationError{Message: "SISMO_BASE_URL must include a loopback host"}
	}
	if strings.HasSuffix(u.Host, ":") {
		return "", &ValidationError{Message: "SISMO_BASE_URL must not contain an empty port"}
	}
	if strings.Count(u.Host, ":") > 1 && !strings.HasPrefix(u.Host, "[") {
		return "", &ValidationError{Message: "SISMO_BASE_URL IPv6 addresses must be enclosed in brackets"}
	}
	host := u.Hostname()
	port := u.Port()
	if port != "" {
		p, err := ParseStrictBase10Int(port)
		if err != nil || p < 1 || p > 65535 {
			return "", &ValidationError{Message: "SISMO_BASE_URL has an invalid port"}
		}
	}
	if !isLoopbackHost(host) {
		return "", &ValidationError{Message: "SISMO_BASE_URL is restricted to loopback hosts (localhost, 127.0.0.1, ::1)"}
	}
	// Canonicalize scheme and host to lowercase so mixed-case LOCALHOST never bypasses
	// loopback transport policy or proxy checks (H01).
	u.Scheme = scheme
	canonHost := strings.ToLower(host)
	if port != "" {
		u.Host = net.JoinHostPort(canonHost, port)
	} else if strings.Contains(canonHost, ":") {
		u.Host = "[" + canonHost + "]"
	} else {
		u.Host = canonHost
	}
	return strings.TrimRight(u.String(), "/"), nil
}

func isLoopbackHost(host string) bool {
	if equalFoldASCII(host, "localhost") {
		return true
	}
	if strings.Contains(host, "%") {
		return false
	}
	ip := net.ParseIP(host)
	return ip != nil && ip.IsLoopback()
}

type cachedViewerSnapshot struct {
	fetchedAt time.Time
	datasets  map[string]parsedDatasetResult
}

// Client is a hardened read-only HTTP client for IGN Sismología.
type Client struct {
	baseURL      string
	loopbackOnly bool
	httpClient   *http.Client
	retryDelay   time.Duration
	nowFunc      func() time.Time
	cacheTTL     time.Duration

	cacheMu           sync.Mutex
	cachedSnapshot    *cachedViewerSnapshot
	cacheExpiry       time.Time
	cacheGen          uint64
	cacheCommittedGen uint64
}

// NewClient constructs a hardened read-only IGN Sismología client.
func NewClient(opts ...ClientOption) *Client {
	c := &Client{
		baseURL:    DefaultBaseURL,
		retryDelay: defaultRetryDelay,
		nowFunc:    time.Now,
		cacheTTL:   defaultCacheTTL,
	}
	for _, opt := range opts {
		if opt != nil {
			opt(c)
		}
	}
	if c.httpClient == nil {
		tr := http.DefaultTransport.(*http.Transport).Clone()
		if c.loopbackOnly {
			// H01: Disable proxy selection completely on loopback overrides and enforce
			// loopback-only resolved dial targets across the entire redirect chain.
			tr.Proxy = nil
			tr.DialContext = makeLoopbackDialContext()
		}
		c.httpClient = &http.Client{
			Transport:     tr,
			CheckRedirect: makeRedirectChecker(c.baseURL),
		}
	} else {
		cloned := *c.httpClient
		cloned.CheckRedirect = makeRedirectChecker(c.baseURL)
		if c.loopbackOnly {
			if tr, ok := cloned.Transport.(*http.Transport); ok && tr != nil {
				trCopy := tr.Clone()
				trCopy.Proxy = nil
				trCopy.DialContext = makeLoopbackDialContext()
				cloned.Transport = trCopy
			}
		}
		c.httpClient = &cloned
	}
	return c
}

func makeLoopbackDialContext() func(ctx context.Context, network, addr string) (net.Conn, error) {
	dialer := &net.Dialer{
		Timeout:   15 * time.Second,
		KeepAlive: 30 * time.Second,
	}
	return func(ctx context.Context, network, addr string) (net.Conn, error) {
		host, port, err := net.SplitHostPort(addr)
		if err != nil {
			return nil, &nonRetryableError{err: &UpstreamError{Message: "loopback override blocked invalid dial address"}}
		}
		if !isLoopbackHost(host) {
			return nil, &nonRetryableError{err: &UpstreamError{Message: "loopback override blocked non-loopback dial target"}}
		}
		if ip := net.ParseIP(host); ip != nil {
			if !ip.IsLoopback() {
				return nil, &nonRetryableError{err: &UpstreamError{Message: "loopback override blocked non-loopback IP"}}
			}
			return dialer.DialContext(ctx, network, net.JoinHostPort(ip.String(), port))
		}
		ips, err := net.DefaultResolver.LookupIPAddr(ctx, host)
		if err != nil || len(ips) == 0 {
			return nil, &UpstreamError{Message: "failed to resolve loopback host"}
		}
		var firstErr error
		for _, ipAddr := range ips {
			if !ipAddr.IP.IsLoopback() {
				return nil, &nonRetryableError{err: &UpstreamError{Message: "loopback host resolved to non-loopback IP (blocked)"}}
			}
			conn, derr := dialer.DialContext(ctx, network, net.JoinHostPort(ipAddr.IP.String(), port))
			if derr == nil {
				return conn, nil
			}
			if firstErr == nil {
				firstErr = derr
			}
		}
		if firstErr != nil {
			return nil, firstErr
		}
		return nil, &nonRetryableError{err: &UpstreamError{Message: "no loopback address available"}}
	}
}

func canonicalPort(u *url.URL) string {
	if p := u.Port(); p != "" {
		return p
	}
	if equalFoldASCII(u.Scheme, "https") {
		return "443"
	}
	return "80"
}

// makeRedirectChecker enforces strict 3-tuple RFC 6454 origin parity (scheme, host, port)
// without leaking redirect destination URLs in error messages.
func makeRedirectChecker(baseRaw string) func(req *http.Request, via []*http.Request) error {
	baseU, _ := url.Parse(baseRaw)
	return func(req *http.Request, via []*http.Request) error {
		if len(via) > maxRedirects {
			return &nonRetryableError{err: &UpstreamError{Message: "upstream exceeded redirect limit"}}
		}
		orig := baseU
		if orig == nil && len(via) > 0 {
			orig = via[0].URL
		}
		if orig == nil || req.URL == nil {
			return &nonRetryableError{err: &UpstreamError{Message: "upstream redirect target could not be verified"}}
		}
		if !equalFoldASCII(orig.Scheme, req.URL.Scheme) {
			return &nonRetryableError{err: &UpstreamError{Message: "upstream attempted cross-scheme redirect (blocked)"}}
		}
		if !equalFoldASCII(orig.Hostname(), req.URL.Hostname()) || canonicalPort(orig) != canonicalPort(req.URL) {
			return &nonRetryableError{err: &UpstreamError{Message: "upstream attempted cross-origin redirect (blocked)"}}
		}
		if req.URL.User != nil {
			return &nonRetryableError{err: &UpstreamError{Message: "upstream redirect contained credentials (blocked)"}}
		}
		return nil
	}
}

// Recent returns recent seismic events from one IGN viewer dataset (default: spain).
func (c *Client) Recent(ctx context.Context, opts RecentOptions) (*EventListResult, error) {
	opts, err := ValidateRecentOptions(opts)
	if err != nil {
		return nil, err
	}
	parsed, fetchedAt, err := c.fetchViewerDataset(ctx, opts.Dataset)
	if err != nil {
		return nil, err
	}
	queryNow := c.nowFunc().UTC()
	filtered := filterEvents(parsed.events, queryNow, opts.Days, opts.MinMag, opts.Search, opts.Limit)
	warnings := cloneStrings(parsed.warnings)
	if w := daysCoverageWarning(opts.Dataset, opts.Days); w != "" {
		warnings = append(warnings, w)
	}
	warnings, err = applyMinMagFilterDiagnostics(opts.MinMag, filtered.excludedMissingMagnitude, filtered.inWindowWithMagnitude, "in-window", warnings)
	if err != nil {
		return nil, err
	}

	notes := []string{ViewerCacheNote}
	if opts.Dataset == DatasetCanarias {
		notes = append([]string{CanariasVolcanicNote}, notes...)
	}

	var applied *AppliedFilter
	if opts.Days > 0 || opts.MinMag != nil || strings.TrimSpace(opts.Search) != "" {
		applied = &AppliedFilter{
			Days:   opts.Days,
			MinMag: opts.MinMag,
			Search: strings.TrimSpace(opts.Search),
		}
	}

	return &EventListResult{
		Dataset:       opts.Dataset,
		Coverage:      datasetCoverage(opts.Dataset),
		RetrievedAt:   fetchedAt.Format(time.RFC3339),
		Filters:       applied,
		TotalDataset:  len(parsed.events),
		TotalMatching: filtered.totalMatching,
		Count:         len(filtered.events),
		Events:        filtered.events,
		Notes:         notes,
		Warnings:      warnings,
		Source:        SourceIGNViewer,
	}, nil
}

// Canarias returns recent Canary Islands seismic surveillance events (~90-day window).
func (c *Client) Canarias(ctx context.Context, opts RecentOptions) (*EventListResult, error) {
	opts.Dataset = DatasetCanarias
	return c.Recent(ctx, opts)
}

// Near returns seismic events within radius_km of a WGS84 point, sorted by full-precision distance ascending.
func (c *Client) Near(ctx context.Context, opts NearOptions) (*EventListResult, error) {
	opts, err := ValidateNearOptions(opts)
	if err != nil {
		return nil, err
	}
	parsed, fetchedAt, err := c.fetchViewerDataset(ctx, opts.Dataset)
	if err != nil {
		return nil, err
	}

	queryNow := c.nowFunc().UTC()
	matched := make([]Event, 0)
	inWindowTotal := 0
	inWindowWithMag := 0
	inRadiusExcludedMissingMag := 0
	inRadiusWithMag := 0
	for _, ev := range parsed.events {
		if !inRollingDaysWindow(ev.parsedUTC, queryNow, opts.Days) {
			continue
		}
		inWindowTotal++
		if ev.Magnitude != nil {
			inWindowWithMag++
		}
		dist := HaversineKm(opts.Lat, opts.Lon, ev.Latitude, ev.Longitude)
		if dist > opts.RadiusKm {
			continue
		}
		if opts.MinMag != nil {
			if ev.Magnitude == nil {
				inRadiusExcludedMissingMag++
				continue
			}
			inRadiusWithMag++
			if *ev.Magnitude < *opts.MinMag {
				continue
			}
		}
		ev.distanceKmRaw = dist
		ev.hasDistance = true
		matched = append(matched, ev)
	}

	warnings := cloneStrings(parsed.warnings)
	if w := daysCoverageWarning(opts.Dataset, opts.Days); w != "" {
		warnings = append(warnings, w)
	}
	if opts.MinMag != nil && inWindowTotal > 0 && inWindowWithMag == 0 {
		return nil, &UpstreamError{Message: fmt.Sprintf("cannot apply --min-mag filter: all %d in-window event(s) had missing or unparseable magnitude", inWindowTotal)}
	}
	warnings, err = applyMinMagFilterDiagnostics(opts.MinMag, inRadiusExcludedMissingMag, inRadiusWithMag, "in-radius", warnings)
	if err != nil {
		return nil, err
	}

	// M06: Sort and slice top-N using full float64 precision BEFORE rounding for serialization.
	sortEventsByDistanceAsc(matched)
	total := len(matched)
	if opts.Limit > 0 && len(matched) > opts.Limit {
		matched = matched[:opts.Limit]
	}
	for i := range matched {
		rounded := round2(matched[i].distanceKmRaw)
		matched[i].DistanceKm = &rounded
	}

	notes := []string{ViewerCacheNote}
	if opts.Dataset == DatasetCanarias {
		notes = append([]string{CanariasVolcanicNote}, notes...)
	}

	var applied *AppliedFilter
	if opts.Days > 0 || opts.MinMag != nil {
		applied = &AppliedFilter{
			Days:   opts.Days,
			MinMag: opts.MinMag,
		}
	}
	radius := opts.RadiusKm
	return &EventListResult{
		Dataset:       opts.Dataset,
		Coverage:      datasetCoverage(opts.Dataset),
		RetrievedAt:   fetchedAt.Format(time.RFC3339),
		Center:        &GeoPoint{Latitude: opts.Lat, Longitude: opts.Lon},
		RadiusKm:      &radius,
		Filters:       applied,
		TotalDataset:  len(parsed.events),
		TotalMatching: total,
		Count:         len(matched),
		Events:        matched,
		Notes:         notes,
		Warnings:      warnings,
		Source:        SourceIGNViewer,
	}, nil
}

// Feed returns seismic events from IGN's official 10-day GeoRSS XML feed.
func (c *Client) Feed(ctx context.Context, opts FeedOptions) (*EventListResult, error) {
	opts, err := ValidateFeedOptions(opts)
	if err != nil {
		return nil, err
	}
	parsed, fetchedAt, err := c.fetchFeedEvents(ctx)
	if err != nil {
		return nil, err
	}
	queryNow := c.nowFunc().UTC()
	filtered := filterEvents(parsed.events, queryNow, 0, opts.MinMag, opts.Search, opts.Limit)
	warnings, err := applyMinMagFilterDiagnostics(opts.MinMag, filtered.excludedMissingMagnitude, filtered.inWindowWithMagnitude, "in-window", cloneStrings(parsed.warnings))
	if err != nil {
		return nil, err
	}

	var applied *AppliedFilter
	if opts.MinMag != nil || strings.TrimSpace(opts.Search) != "" {
		applied = &AppliedFilter{
			MinMag: opts.MinMag,
			Search: strings.TrimSpace(opts.Search),
		}
	}

	return &EventListResult{
		Dataset:       DatasetFeed,
		Coverage:      datasetCoverage(DatasetFeed),
		RetrievedAt:   fetchedAt.Format(time.RFC3339),
		Filters:       applied,
		TotalDataset:  len(parsed.events),
		TotalMatching: filtered.totalMatching,
		Count:         len(filtered.events),
		Events:        filtered.events,
		Warnings:      warnings,
		Source:        SourceIGNFeed,
	}, nil
}

// Event looks up a single seismic event by evid across all IGN viewer datasets,
// merging correlated metadata atomically when an event appears in multiple datasets,
// and falling back to the official 10-day GeoRSS XML feed.
// H02: Returns NotFoundError ONLY after a conclusive miss across all sources; preserves
// cancellation, deadline, rate-limit, and upstream/malformed errors.
func (c *Client) Event(ctx context.Context, evid string) (*EventDetailResult, error) {
	id, err := ValidateEventID(evid)
	if err != nil {
		return nil, err
	}
	idKey := strings.ToLower(id)

	var (
		matched         []Event
		datasets        []string
		failedSources   []string
		firstSourceErr  error
		skippedRelevant bool
		fetchedAt       time.Time
	)

	snap, rawBundle, bundleFetchedAt, bundleErr := c.loadViewerForLookup(ctx)
	if bundleErr != nil {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		// Never hit another endpoint on a host that already blocked/rate-limited us (403/429).
		var upErr *UpstreamError
		if errors.As(bundleErr, &upErr) && upErr.Blocked {
			return nil, bundleErr
		}
		firstSourceErr = bundleErr
		failedSources = append(failedSources, "viewer")
	} else {
		fetchedAt = bundleFetchedAt
		if snap != nil {
			for _, ds := range ValidDatasets {
				parsed := snap.datasets[ds]
				if _, wasSkipped := parsed.skippedEvIDs[idKey]; wasSkipped {
					skippedRelevant = true
				}
				for _, ev := range parsed.events {
					if strings.ToLower(ev.EventID) == idKey {
						matched = append(matched, ev)
						datasets = append(datasets, ds)
						break
					}
				}
			}
		} else {
			// Partial bundle (some viewer variable failed validation, so snapshot was not cached).
			for _, ds := range ValidDatasets {
				varName, _ := datasetJSVariable(ds)
				rawJSON, exErr := ExtractJSGeoJSON(rawBundle, varName)
				if exErr != nil {
					if firstSourceErr == nil {
						firstSourceErr = exErr
					}
					failedSources = append(failedSources, ds)
					continue
				}
				parsed, pErr := parseGeoJSONDatasetDetailed(rawJSON, ds)
				if pErr != nil {
					if firstSourceErr == nil {
						firstSourceErr = pErr
					}
					failedSources = append(failedSources, ds)
					continue
				}
				if _, wasSkipped := parsed.skippedEvIDs[idKey]; wasSkipped {
					skippedRelevant = true
				}
				for _, ev := range parsed.events {
					if strings.ToLower(ev.EventID) == idKey {
						matched = append(matched, ev)
						datasets = append(datasets, ds)
						break
					}
				}
			}
		}
	}

	if len(matched) > 0 {
		best, mergeWarnings := mergeMatchedEventsDetailed(matched)
		var notes []string
		if len(failedSources) > 0 {
			notes = append(notes, fmt.Sprintf("partial_source_lookup: matched event in %s, but source(s) %s could not be read",
				strings.Join(datasets, ", "), strings.Join(failedSources, ", ")))
		}
		for _, ds := range datasets {
			if ds == DatasetCanarias {
				notes = append(notes, CanariasVolcanicNote)
				break
			}
		}
		notes = append(notes, ViewerCacheNote)
		return &EventDetailResult{
			RetrievedAt: fetchedAt.Format(time.RFC3339),
			Datasets:    datasets,
			Event:       best,
			Notes:       notes,
			Warnings:    mergeWarnings,
			Source:      SourceIGNViewer,
		}, nil
	}

	// Fallback to official 10-day GeoRSS XML feed.
	feedParsed, feedFetchedAt, feedErr := c.fetchFeedEvents(ctx)
	if feedErr != nil {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		// H02: Never report not_found when the XML fallback failed (403/429/503/timeout/malformed).
		return nil, feedErr
	}
	if _, wasSkipped := feedParsed.skippedEvIDs[idKey]; wasSkipped {
		skippedRelevant = true
	}
	for _, ev := range feedParsed.events {
		if strings.ToLower(ev.EventID) == idKey {
			var notes []string
			if len(failedSources) > 0 {
				notes = append(notes, fmt.Sprintf("partial_source_lookup: matched event in GeoRSS feed fallback while source(s) %s could not be read",
					strings.Join(failedSources, ", ")))
			}
			return &EventDetailResult{
				RetrievedAt: feedFetchedAt.Format(time.RFC3339),
				Datasets:    []string{DatasetFeed},
				Event:       ev,
				Notes:       notes,
				Source:      SourceIGNFeed,
			}, nil
		}
	}

	// H02: Do not return NotFoundError if any source failed or if a matching record was skipped as malformed.
	if firstSourceErr != nil {
		return nil, firstSourceErr
	}
	if skippedRelevant {
		return nil, &UpstreamError{Message: fmt.Sprintf("seismic event %q was present in IGN data but malformed and could not be normalized", id)}
	}

	return nil, &NotFoundError{Message: fmt.Sprintf("seismic event %q not found in IGN current datasets (spain 30d, canarias 90d, antarctica 1y, world, or 10d feed)", id)}
}

// mergeMatchedEvents merges correlated fields atomically across datasets (M08)
// and records discrepancy notes on differing non-empty fields.
func mergeMatchedEvents(events []Event) Event {
	best, _ := mergeMatchedEventsDetailed(events)
	return best
}

func mergeMatchedEventsDetailed(events []Event) (Event, []string) {
	best := events[0]
	best.QualityNotes = cloneStrings(events[0].QualityNotes)
	if best.DepthKm != nil {
		v := *best.DepthKm
		best.DepthKm = &v
	}
	if best.Magnitude != nil {
		v := *best.Magnitude
		best.Magnitude = &v
	}
	if best.TypePlot != nil {
		v := *best.TypePlot
		best.TypePlot = &v
	}

	discrepancySeen := make(map[string]bool)
	var discrepancyFields []string
	recordDiscrepancy := func(field string) {
		if discrepancySeen[field] {
			return
		}
		discrepancySeen[field] = true
		discrepancyFields = append(discrepancyFields, field)
		note := "cross_dataset_discrepancy_" + field
		if !hasQualityNote(best.QualityNotes, note) {
			best.QualityNotes = append(best.QualityNotes, note)
		}
	}

	for _, ev := range events[1:] {
		if best.TimeUTC != "" && ev.TimeUTC != "" && best.TimeUTC != ev.TimeUTC {
			recordDiscrepancy("time_utc")
		}
		if best.Latitude != ev.Latitude || best.Longitude != ev.Longitude {
			recordDiscrepancy("coordinates")
		}

		// Correlated (Magnitude, MagnitudeType) unit: never attach a magnitude_type to a nil or different magnitude.
		if best.Magnitude == nil && ev.Magnitude != nil {
			v := *ev.Magnitude
			best.Magnitude = &v
			best.MagnitudeType = ev.MagnitudeType
			best.QualityNotes = removeQualityNote(best.QualityNotes, "invalid_magnitude_omitted")
		} else if best.Magnitude != nil && ev.Magnitude != nil {
			if *best.Magnitude != *ev.Magnitude {
				recordDiscrepancy("magnitude")
				if best.MagnitudeType != "" && ev.MagnitudeType != "" && best.MagnitudeType != ev.MagnitudeType {
					recordDiscrepancy("magnitude_type")
				}
			} else if best.MagnitudeType == "" && ev.MagnitudeType != "" {
				best.MagnitudeType = ev.MagnitudeType
			} else if best.MagnitudeType != "" && ev.MagnitudeType != "" && best.MagnitudeType != ev.MagnitudeType {
				recordDiscrepancy("magnitude_type")
			}
		}

		// Correlated (DepthKm, invalid_depth_omitted) unit.
		if best.DepthKm == nil && ev.DepthKm != nil {
			v := *ev.DepthKm
			best.DepthKm = &v
			best.QualityNotes = removeQualityNote(best.QualityNotes, "invalid_depth_omitted")
		} else if best.DepthKm != nil && ev.DepthKm != nil && *best.DepthKm != *ev.DepthKm {
			recordDiscrepancy("depth_km")
		}

		if best.Location == "" && ev.Location != "" {
			best.Location = ev.Location
		} else if best.Location != "" && ev.Location != "" && best.Location != ev.Location {
			recordDiscrepancy("location")
		}

		// Correlated (Intensity, IntensityType) unit.
		if best.Intensity == "" && ev.Intensity != "" {
			best.Intensity = ev.Intensity
			best.IntensityType = ev.IntensityType
		} else if best.Intensity != "" && ev.Intensity != "" {
			if best.Intensity != ev.Intensity {
				recordDiscrepancy("intensity")
				if best.IntensityType != "" && ev.IntensityType != "" && best.IntensityType != ev.IntensityType {
					recordDiscrepancy("intensity_type")
				}
			} else if best.IntensityType == "" && ev.IntensityType != "" {
				best.IntensityType = ev.IntensityType
			} else if best.IntensityType != "" && ev.IntensityType != "" && best.IntensityType != ev.IntensityType {
				recordDiscrepancy("intensity_type")
			}
		}

		if best.Zone == "" && ev.Zone != "" {
			best.Zone = ev.Zone
		} else if best.Zone != "" && ev.Zone != "" && best.Zone != ev.Zone {
			recordDiscrepancy("zone")
		}

		// Correlated (SignalURL, invalid_signal_url_omitted) unit.
		if best.SignalURL == "" && ev.SignalURL != "" {
			best.SignalURL = ev.SignalURL
			best.QualityNotes = removeQualityNote(best.QualityNotes, "invalid_signal_url_omitted")
		} else if best.SignalURL != "" && ev.SignalURL != "" && best.SignalURL != ev.SignalURL {
			recordDiscrepancy("signal_url")
		}

		// Correlated (DetailURL, invalid_detail_url_omitted) unit.
		if best.DetailURL == "" && ev.DetailURL != "" {
			best.DetailURL = ev.DetailURL
			best.QualityNotes = removeQualityNote(best.QualityNotes, "invalid_detail_url_omitted")
		} else if best.DetailURL != "" && ev.DetailURL != "" && best.DetailURL != ev.DetailURL {
			recordDiscrepancy("detail_url")
		}
	}

	var warnings []string
	if len(discrepancyFields) > 0 {
		warnings = append(warnings, fmt.Sprintf("merged event across %d datasets with conflicting field(s): %s (kept first dataset's values)", len(events), strings.Join(discrepancyFields, ", ")))
	}
	return best, warnings
}

func removeQualityNote(notes []string, target string) []string {
	if len(notes) == 0 {
		return nil
	}
	out := make([]string, 0, len(notes))
	for _, n := range notes {
		if n != target {
			out = append(out, n)
		}
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

func cloneStrings(in []string) []string {
	if len(in) == 0 {
		return nil
	}
	out := make([]string, len(in))
	copy(out, in)
	return out
}

// fetchViewerDataset returns a validated parsed dataset plus the actual HTTP fetch time (M04).
// Only fully validated snapshots (all 4 viewer variables valid) are committed to the in-process cache.
func (c *Client) fetchViewerDataset(ctx context.Context, dataset string) (parsedDatasetResult, time.Time, error) {
	varName, ok := datasetJSVariable(dataset)
	if !ok {
		return parsedDatasetResult{}, time.Time{}, &ValidationError{Message: fmt.Sprintf("invalid dataset %q", dataset)}
	}
	snap, rawBundle, fetchedAt, err := c.loadViewerForLookup(ctx)
	if err != nil {
		return parsedDatasetResult{}, time.Time{}, err
	}
	if snap != nil {
		return snap.datasets[dataset], snap.fetchedAt, nil
	}
	// Bundle was not fully valid across all 4 variables (therefore not cached); try the requested dataset directly.
	rawJSON, err := ExtractJSGeoJSON(rawBundle, varName)
	if err != nil {
		return parsedDatasetResult{}, time.Time{}, err
	}
	parsed, err := parseGeoJSONDatasetDetailed(rawJSON, dataset)
	if err != nil {
		return parsedDatasetResult{}, time.Time{}, err
	}
	return parsed, fetchedAt, nil
}

// loadViewerForLookup returns either a validated cached/fresh snapshot (all 4 datasets valid),
// or rawBundle when only a subset of datasets parsed cleanly (never cached so transient glitches don't stick, M04).
func (c *Client) loadViewerForLookup(ctx context.Context) (*cachedViewerSnapshot, []byte, time.Time, error) {
	if err := ctx.Err(); err != nil {
		return nil, nil, time.Time{}, err
	}
	now := c.nowFunc()
	c.cacheMu.Lock()
	if c.cacheTTL > 0 && c.cachedSnapshot != nil && now.Before(c.cacheExpiry) {
		snap := c.cachedSnapshot
		c.cacheMu.Unlock()
		return snap, nil, snap.fetchedAt, nil
	}
	c.cacheGen++
	gen := c.cacheGen
	c.cacheMu.Unlock()

	body, err := c.getBytes(ctx, c.baseURL+PathVisualizadoresJS, "application/javascript, text/javascript, */*", "ign_visualizadores_js")
	if err != nil {
		return nil, nil, time.Time{}, err
	}
	fetchedAt := c.nowFunc().UTC()

	// Validate & parse all 4 datasets BEFORE caching (M04).
	parsedAll := make(map[string]parsedDatasetResult, len(ValidDatasets))
	allValid := true
	for _, ds := range ValidDatasets {
		varName, _ := datasetJSVariable(ds)
		rawJSON, exErr := ExtractJSGeoJSON(body, varName)
		if exErr != nil {
			allValid = false
			break
		}
		parsed, pErr := parseGeoJSONDatasetDetailed(rawJSON, ds)
		if pErr != nil {
			allValid = false
			break
		}
		parsedAll[ds] = parsed
	}

	if allValid {
		snap := &cachedViewerSnapshot{
			fetchedAt: fetchedAt,
			datasets:  parsedAll,
		}
		if c.cacheTTL > 0 {
			c.cacheMu.Lock()
			if gen > c.cacheCommittedGen {
				c.cachedSnapshot = snap
				c.cacheExpiry = c.nowFunc().Add(c.cacheTTL)
				c.cacheCommittedGen = gen
			}
			c.cacheMu.Unlock()
		}
		return snap, nil, fetchedAt, nil
	}

	return nil, body, fetchedAt, nil
}

func (c *Client) fetchFeedEvents(ctx context.Context) (parsedDatasetResult, time.Time, error) {
	body, err := c.getBytes(ctx, c.baseURL+PathGeoRSSXML, "application/xml, application/rss+xml, text/xml", "ign_georss_xml")
	if err != nil {
		return parsedDatasetResult{}, time.Time{}, err
	}
	fetchedAt := c.nowFunc().UTC()
	parsed, err := parseGeoRSSDetailed(body)
	if err != nil {
		return parsedDatasetResult{}, time.Time{}, err
	}
	return parsed, fetchedAt, nil
}

func (c *Client) getBytes(ctx context.Context, endpoint, accept, routeLabel string) ([]byte, error) {
	if _, hasDeadline := ctx.Deadline(); !hasDeadline {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, defaultHTTPTimeout)
		defer cancel()
	}

	var lastErr error
	for attempt := 0; attempt < 2; attempt++ {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		body, retryWait, err := c.doSingleGET(ctx, endpoint, accept, routeLabel)
		if err == nil {
			return body, nil
		}
		lastErr = err

		var nr *nonRetryableError
		if errors.As(err, &nr) {
			return nil, nr.err
		}
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		if attempt == 0 {
			wait := retryWait
			if wait < 0 {
				return nil, err
			}
			if wait == 0 {
				wait = c.retryDelay
			}
			if wait > 0 {
				if dl, ok := ctx.Deadline(); ok && time.Until(dl) <= wait {
					return nil, err
				}
				timer := time.NewTimer(wait)
				select {
				case <-timer.C:
				case <-ctx.Done():
					timer.Stop()
					return nil, ctx.Err()
				}
			}
		}
	}
	return nil, lastErr
}

func (c *Client) doSingleGET(ctx context.Context, endpoint, accept, routeLabel string) ([]byte, time.Duration, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return nil, -1, &nonRetryableError{err: &UpstreamError{Message: fmt.Sprintf("failed to build request for %s", routeLabel)}}
	}
	req.Header.Set("Accept", accept)
	req.Header.Set("User-Agent", userAgent)

	resp, err := c.httpClient.Do(req)
	if err != nil {
		if ctx.Err() != nil {
			return nil, -1, ctx.Err()
		}
		var nr *nonRetryableError
		if errors.As(err, &nr) {
			return nil, -1, nr
		}
		if isMalformedRedirectError(err) {
			return nil, -1, &nonRetryableError{err: &UpstreamError{Message: fmt.Sprintf("upstream returned malformed redirect target on %s", routeLabel)}}
		}
		var netErr net.Error
		if errors.As(err, &netErr) && netErr.Timeout() {
			return nil, 0, context.DeadlineExceeded
		}
		return nil, 0, &UpstreamError{Message: fmt.Sprintf("network error fetching %s", routeLabel)}
	}
	defer resp.Body.Close()

	// Classify 403/429 immediately at headers without reading body or retrying.
	if resp.StatusCode == http.StatusForbidden || resp.StatusCode == http.StatusTooManyRequests {
		ra := normalizeRetryAfterHeader(resp.Header.Get("Retry-After"))
		return nil, -1, &nonRetryableError{err: &UpstreamError{
			StatusCode: resp.StatusCode,
			Blocked:    true,
			RetryAfter: ra,
			Message:    fmt.Sprintf("IGN blocked or rate-limited %s (HTTP %d)", routeLabel, resp.StatusCode),
		}}
	}

	if resp.StatusCode == http.StatusServiceUnavailable {
		rawRA := strings.TrimSpace(resp.Header.Get("Retry-After"))
		normRA := normalizeRetryAfterHeader(rawRA)
		wait, ok := parseBoundedRetryAfter(rawRA, c.nowFunc())
		if !ok {
			return nil, -1, &nonRetryableError{err: &UpstreamError{
				StatusCode: resp.StatusCode,
				RetryAfter: normRA,
				Message:    fmt.Sprintf("IGN service unavailable on %s (HTTP 503)", routeLabel),
			}}
		}
		return nil, wait, &UpstreamError{
			StatusCode: resp.StatusCode,
			RetryAfter: normRA,
			Message:    fmt.Sprintf("IGN service unavailable on %s (HTTP 503)", routeLabel),
		}
	}

	if resp.StatusCode == http.StatusInternalServerError || resp.StatusCode == http.StatusBadGateway || resp.StatusCode == http.StatusGatewayTimeout {
		return nil, 0, &UpstreamError{
			StatusCode: resp.StatusCode,
			Message:    fmt.Sprintf("IGN upstream server error on %s (HTTP %d)", routeLabel, resp.StatusCode),
		}
	}

	if resp.StatusCode != http.StatusOK {
		return nil, -1, &nonRetryableError{err: &UpstreamError{
			StatusCode: resp.StatusCode,
			Message:    fmt.Sprintf("IGN returned unexpected HTTP %d on %s", resp.StatusCode, routeLabel),
		}}
	}

	limited := io.LimitReader(resp.Body, maxResponseBytes+1)
	body, err := io.ReadAll(limited)
	if err != nil {
		if ctx.Err() != nil {
			return nil, -1, ctx.Err()
		}
		return nil, 0, &UpstreamError{Message: fmt.Sprintf("interrupted response reading %s", routeLabel)}
	}
	if len(body) > maxResponseBytes {
		return nil, -1, &nonRetryableError{err: &UpstreamError{Message: fmt.Sprintf("IGN response for %s exceeded %d-byte safety limit", routeLabel, maxResponseBytes)}}
	}
	if !utf8.Valid(body) {
		return nil, -1, &nonRetryableError{err: &UpstreamError{Message: fmt.Sprintf("IGN response for %s contained invalid UTF-8", routeLabel)}}
	}
	return body, 0, nil
}

func trimJSONWhitespace(b []byte) []byte {
	start := 0
	for start < len(b) && (b[start] == ' ' || b[start] == '\t' || b[start] == '\r' || b[start] == '\n') {
		start++
	}
	end := len(b)
	for end > start && (b[end-1] == ' ' || b[end-1] == '\t' || b[end-1] == '\r' || b[end-1] == '\n') {
		end--
	}
	return b[start:end]
}

func isMalformedRedirectError(err error) bool {
	var urlErr *url.Error
	if errors.As(err, &urlErr) {
		msg := strings.ToLower(urlErr.Err.Error())
		if strings.Contains(msg, "location") || strings.Contains(msg, "invalid url escape") || strings.Contains(msg, "missing protocol scheme") || strings.Contains(msg, "invalid port") {
			return true
		}
	}
	return false
}

// normalizeRetryAfterHeader returns a short normalized Retry-After value (unsigned seconds
// or RFC 9110 UTC HTTP-date) and omits arbitrary or oversized untrusted header text (L09).
func normalizeRetryAfterHeader(raw string) string {
	val := strings.TrimSpace(raw)
	if val == "" || len(val) > 64 {
		return ""
	}
	allDigits := true
	for i := 0; i < len(val); i++ {
		if val[i] < '0' || val[i] > '9' {
			allDigits = false
			break
		}
	}
	if allDigits {
		if len(val) > 10 {
			return ""
		}
		secs, err := strconv.ParseUint(val, 10, 64)
		if err != nil {
			return ""
		}
		return strconv.FormatUint(secs, 10)
	}
	if t, err := http.ParseTime(val); err == nil {
		return t.UTC().Format(http.TimeFormat)
	}
	return ""
}

// parseBoundedRetryAfter parses RFC 9110 Retry-After (unsigned delay-seconds or HTTP-date).
func parseBoundedRetryAfter(val string, now time.Time) (time.Duration, bool) {
	if val == "" {
		return 0, true
	}
	if len(val) > 64 {
		return -1, false
	}
	allDigits := true
	for i := 0; i < len(val); i++ {
		if val[i] < '0' || val[i] > '9' {
			allDigits = false
			break
		}
	}
	if allDigits {
		secs, err := strconv.ParseUint(val, 10, 64)
		if err != nil || secs > maxRetryAfterSecs {
			return -1, false
		}
		return time.Duration(secs) * time.Second, true
	}
	if t, err := http.ParseTime(val); err == nil {
		d := t.Sub(now)
		if d < 0 {
			return 0, true
		}
		if d > maxRetryAfterDelay {
			return -1, false
		}
		return d, true
	}
	return -1, false
}

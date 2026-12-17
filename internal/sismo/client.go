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
		c.baseURL = strings.TrimRight(strings.TrimSpace(raw), "/")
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

// WithCacheTTL overrides the in-memory viewer JS snapshot TTL (0 disables caching).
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

// ValidateLoopbackBaseURL strictly validates a SISMO_BASE_URL override for local testing only.
// Rejects non-loopback hosts, Unicode lookalikes, unbracketed IPv6 authorities,
// userinfo, queries, ForceQuery, fragments, IPv6 zone IDs, and empty ports.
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
	if u.Scheme != "http" && u.Scheme != "https" {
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
		p, err := strconv.Atoi(port)
		if err != nil || p < 1 || p > 65535 {
			return "", &ValidationError{Message: "SISMO_BASE_URL has an invalid port"}
		}
	}
	if !isLoopbackHost(host) {
		return "", &ValidationError{Message: "SISMO_BASE_URL is restricted to loopback hosts (localhost, 127.0.0.1, ::1)"}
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

type cachedViewerBundle struct {
	raw []byte
}

// Client is a hardened read-only HTTP client for IGN Sismología.
type Client struct {
	baseURL    string
	httpClient *http.Client
	retryDelay time.Duration
	nowFunc    func() time.Time
	cacheTTL   time.Duration

	cacheMu           sync.Mutex
	cachedBundle      *cachedViewerBundle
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
		c.httpClient = &http.Client{
			Transport:     tr,
			CheckRedirect: makeRedirectChecker(c.baseURL),
		}
	} else {
		cloned := *c.httpClient
		cloned.CheckRedirect = makeRedirectChecker(c.baseURL)
		c.httpClient = &cloned
	}
	return c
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
	all, warnings, err := c.fetchViewerDataset(ctx, opts.Dataset)
	if err != nil {
		return nil, err
	}
	now := c.nowFunc().UTC()
	total, filtered := filterEvents(all, now, opts.Days, opts.MinMag, opts.Search, opts.Limit)
	if filtered == nil {
		filtered = []Event{}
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
		RetrievedAt:   now.Format(time.RFC3339),
		Filters:       applied,
		TotalDataset:  len(all),
		TotalMatching: total,
		Count:         len(filtered),
		Events:        filtered,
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

// Near returns seismic events within radius_km of a WGS84 point, sorted by distance ascending.
func (c *Client) Near(ctx context.Context, opts NearOptions) (*EventListResult, error) {
	opts, err := ValidateNearOptions(opts)
	if err != nil {
		return nil, err
	}
	all, warnings, err := c.fetchViewerDataset(ctx, opts.Dataset)
	if err != nil {
		return nil, err
	}

	now := c.nowFunc().UTC()
	var cutoff time.Time
	if opts.Days > 0 {
		cutoff = now.Add(-time.Duration(opts.Days) * 24 * time.Hour)
	}

	matched := make([]Event, 0)
	for _, ev := range all {
		if opts.Days > 0 && ev.parsedUTC.Before(cutoff) {
			continue
		}
		if opts.MinMag != nil {
			if ev.Magnitude == nil || *ev.Magnitude < *opts.MinMag {
				continue
			}
		}
		dist := HaversineKm(opts.Lat, opts.Lon, ev.Latitude, ev.Longitude)
		if dist > opts.RadiusKm {
			continue
		}
		rounded := round2(dist)
		ev.DistanceKm = &rounded
		matched = append(matched, ev)
	}

	sortEventsByDistanceAsc(matched)
	total := len(matched)
	if opts.Limit > 0 && len(matched) > opts.Limit {
		matched = matched[:opts.Limit]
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
		RetrievedAt:   now.Format(time.RFC3339),
		Center:        &GeoPoint{Latitude: opts.Lat, Longitude: opts.Lon},
		RadiusKm:      &radius,
		Filters:       applied,
		TotalDataset:  len(all),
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
	all, warnings, err := c.fetchFeedEvents(ctx)
	if err != nil {
		return nil, err
	}
	now := c.nowFunc().UTC()
	total, filtered := filterEvents(all, now, 0, opts.MinMag, opts.Search, opts.Limit)
	if filtered == nil {
		filtered = []Event{}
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
		RetrievedAt:   now.Format(time.RFC3339),
		Filters:       applied,
		TotalDataset:  len(all),
		TotalMatching: total,
		Count:         len(filtered),
		Events:        filtered,
		Warnings:      warnings,
		Source:        SourceIGNFeed,
	}, nil
}

// Event looks up a single seismic event by evid across all IGN viewer datasets,
// merging metadata when an event appears in multiple datasets (e.g. spain + canarias),
// and falling back to the official 10-day GeoRSS XML feed if absent from viewer datasets.
func (c *Client) Event(ctx context.Context, evid string) (*EventDetailResult, error) {
	id, err := ValidateEventID(evid)
	if err != nil {
		return nil, err
	}
	bundle, err := c.fetchViewerBundle(ctx)
	if err != nil {
		return nil, err
	}

	now := c.nowFunc().UTC()
	var matched []Event
	var datasets []string

	for _, ds := range ValidDatasets {
		varName, _ := datasetJSVariable(ds)
		rawJSON, err := ExtractJSGeoJSON(bundle, varName)
		if err != nil {
			continue
		}
		events, _, err := ParseGeoJSONDataset(rawJSON, ds)
		if err != nil {
			continue
		}
		for _, ev := range events {
			if strings.EqualFold(ev.EventID, id) {
				matched = append(matched, ev)
				datasets = append(datasets, ds)
				break
			}
		}
	}

	if len(matched) > 0 {
		best := mergeMatchedEvents(matched)
		var notes []string
		for _, ds := range datasets {
			if ds == DatasetCanarias {
				notes = append(notes, CanariasVolcanicNote)
				break
			}
		}
		notes = append(notes, ViewerCacheNote)
		return &EventDetailResult{
			RetrievedAt: now.Format(time.RFC3339),
			Datasets:    datasets,
			Event:       best,
			Notes:       notes,
			Source:      SourceIGNViewer,
		}, nil
	}

	// Fallback to official 10-day GeoRSS XML feed.
	feedEvents, _, feedErr := c.fetchFeedEvents(ctx)
	if feedErr == nil {
		for _, ev := range feedEvents {
			if strings.EqualFold(ev.EventID, id) {
				return &EventDetailResult{
					RetrievedAt: now.Format(time.RFC3339),
					Datasets:    []string{DatasetFeed},
					Event:       ev,
					Source:      SourceIGNFeed,
				}, nil
			}
		}
	}

	return nil, &NotFoundError{Message: fmt.Sprintf("seismic event %q not found in IGN current datasets (spain 30d, canarias 90d, antarctica 1y, world, or 10d feed)", id)}
}

func mergeMatchedEvents(events []Event) Event {
	best := events[0]
	for _, ev := range events[1:] {
		if best.SignalURL == "" && ev.SignalURL != "" {
			best.SignalURL = ev.SignalURL
		}
		if best.DetailURL == "" && ev.DetailURL != "" {
			best.DetailURL = ev.DetailURL
		}
		if best.Intensity == "" && ev.Intensity != "" {
			best.Intensity = ev.Intensity
		}
		if best.IntensityType == "" && ev.IntensityType != "" {
			best.IntensityType = ev.IntensityType
		}
		if best.DepthKm == nil && ev.DepthKm != nil {
			best.DepthKm = ev.DepthKm
		}
		if best.MagnitudeType == "" && ev.MagnitudeType != "" {
			best.MagnitudeType = ev.MagnitudeType
		}
		if best.Zone == "" && ev.Zone != "" {
			best.Zone = ev.Zone
		}
	}
	return best
}

func (c *Client) fetchViewerDataset(ctx context.Context, dataset string) ([]Event, []string, error) {
	varName, ok := datasetJSVariable(dataset)
	if !ok {
		return nil, nil, &ValidationError{Message: fmt.Sprintf("invalid dataset %q", dataset)}
	}
	bundle, err := c.fetchViewerBundle(ctx)
	if err != nil {
		return nil, nil, err
	}
	rawJSON, err := ExtractJSGeoJSON(bundle, varName)
	if err != nil {
		return nil, nil, err
	}
	return ParseGeoJSONDataset(rawJSON, dataset)
}

func (c *Client) fetchViewerBundle(ctx context.Context) ([]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	now := c.nowFunc()
	c.cacheMu.Lock()
	if c.cacheTTL > 0 && c.cachedBundle != nil && now.Before(c.cacheExpiry) {
		raw := c.cachedBundle.raw
		c.cacheMu.Unlock()
		return raw, nil
	}
	c.cacheGen++
	gen := c.cacheGen
	c.cacheMu.Unlock()

	body, err := c.getBytes(ctx, c.baseURL+PathVisualizadoresJS, "application/javascript, text/javascript, */*", "ign_visualizadores_js")
	if err != nil {
		return nil, err
	}

	if c.cacheTTL > 0 {
		c.cacheMu.Lock()
		if gen > c.cacheCommittedGen {
			cp := append([]byte(nil), body...)
			c.cachedBundle = &cachedViewerBundle{raw: cp}
			c.cacheExpiry = c.nowFunc().Add(c.cacheTTL)
			c.cacheCommittedGen = gen
		}
		c.cacheMu.Unlock()
	}
	return body, nil
}

func (c *Client) fetchFeedEvents(ctx context.Context) ([]Event, []string, error) {
	body, err := c.getBytes(ctx, c.baseURL+PathGeoRSSXML, "application/xml, application/rss+xml, text/xml", "ign_georss_xml")
	if err != nil {
		return nil, nil, err
	}
	return ParseGeoRSS(body)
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
		ra := strings.TrimSpace(resp.Header.Get("Retry-After"))
		return nil, -1, &nonRetryableError{err: &UpstreamError{
			StatusCode: resp.StatusCode,
			Blocked:    true,
			RetryAfter: ra,
			Message:    fmt.Sprintf("IGN blocked or rate-limited %s (HTTP %d)", routeLabel, resp.StatusCode),
		}}
	}

	if resp.StatusCode == http.StatusServiceUnavailable {
		ra := strings.TrimSpace(resp.Header.Get("Retry-After"))
		wait, ok := parseBoundedRetryAfter(ra, c.nowFunc())
		if !ok {
			return nil, -1, &nonRetryableError{err: &UpstreamError{
				StatusCode: resp.StatusCode,
				RetryAfter: ra,
				Message:    fmt.Sprintf("IGN service unavailable on %s (HTTP 503)", routeLabel),
			}}
		}
		return nil, wait, &UpstreamError{
			StatusCode: resp.StatusCode,
			RetryAfter: ra,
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

// parseBoundedRetryAfter parses RFC 9110 Retry-After (unsigned delay-seconds or HTTP-date).
func parseBoundedRetryAfter(val string, now time.Time) (time.Duration, bool) {
	if val == "" {
		return 0, true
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

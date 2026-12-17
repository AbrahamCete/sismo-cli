package sismo

import (
	"bytes"
	"encoding/json"
	"encoding/xml"
	"fmt"
	"math"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"time"
	_ "time/tzdata"
	"unicode"
)

const (
	tzMadrid = "Europe/Madrid"
	tzCanary = "Atlantic/Canary"

	earthMeanRadiusKm = 6371.0088
	maxLimit          = 5000
	maxDays           = 3650
	maxRadiusKm       = 20000.0
)

var (
	locMadrid *time.Location
	locCanary *time.Location
)

func init() {
	var err error
	locMadrid, err = time.LoadLocation(tzMadrid)
	if err != nil {
		panic("failed to load Europe/Madrid timezone: " + err.Error())
	}
	locCanary, err = time.LoadLocation(tzCanary)
	if err != nil {
		panic("failed to load Atlantic/Canary timezone: " + err.Error())
	}
}

func datasetJSVariable(dataset string) (string, bool) {
	switch dataset {
	case DatasetSpain:
		return "tproximos", true
	case DatasetCanarias:
		return "tproximos_canarias", true
	case DatasetAntarctica:
		return "tproximos_antartida", true
	case DatasetWorld:
		return "tmundiales", true
	default:
		return "", false
	}
}

func datasetCoverage(dataset string) string {
	switch dataset {
	case DatasetSpain:
		return "rolling_30d_spain_and_surroundings"
	case DatasetCanarias:
		return "rolling_90d_canary_islands_seismic_surveillance"
	case DatasetAntarctica:
		return "rolling_1y_antarctica_seismic_surveillance"
	case DatasetWorld:
		return "recent_notable_worldwide_events"
	case DatasetFeed:
		return "official_10d_georss_xml_feed"
	default:
		return "unknown"
	}
}

// ValidateDataset verifies a viewer dataset name.
func ValidateDataset(dataset string) (string, error) {
	d := strings.ToLower(strings.TrimSpace(dataset))
	if d == "" {
		return DatasetSpain, nil
	}
	if _, ok := datasetJSVariable(d); !ok {
		return "", &ValidationError{Message: fmt.Sprintf("invalid dataset %q: must be one of %s", dataset, strings.Join(ValidDatasets, ", "))}
	}
	return d, nil
}

// ValidateEventID verifies a seismic event ID query.
func ValidateEventID(evid string) (string, error) {
	id := strings.TrimSpace(evid)
	if id == "" {
		return "", &ValidationError{Message: "event id must not be blank"}
	}
	if len(id) > 64 {
		return "", &ValidationError{Message: "event id is too long"}
	}
	for _, r := range id {
		if unicode.IsSpace(r) || r < 0x20 || r == 0x7f {
			return "", &ValidationError{Message: fmt.Sprintf("invalid event id %q: must not contain whitespace or control characters", evid)}
		}
	}
	return id, nil
}

// ValidateRecentOptions validates options for Recent and Canarias queries.
func ValidateRecentOptions(opts RecentOptions) (RecentOptions, error) {
	ds, err := ValidateDataset(opts.Dataset)
	if err != nil {
		return opts, err
	}
	opts.Dataset = ds
	if opts.Days < 0 || opts.Days > maxDays {
		return opts, &ValidationError{Message: fmt.Sprintf("days must be between 1 and %d", maxDays)}
	}
	if opts.MinMag != nil {
		if math.IsNaN(*opts.MinMag) || math.IsInf(*opts.MinMag, 0) || *opts.MinMag < -2 || *opts.MinMag > 10 {
			return opts, &ValidationError{Message: "min_mag must be a finite number between -2 and 10"}
		}
	}
	if opts.Search != "" && foldText(opts.Search) == "" {
		return opts, &ValidationError{Message: fmt.Sprintf("invalid search %q: must contain letters or digits", opts.Search)}
	}
	if opts.Limit < 0 || opts.Limit > maxLimit {
		return opts, &ValidationError{Message: fmt.Sprintf("limit must be between 0 and %d", maxLimit)}
	}
	return opts, nil
}

// ValidateNearOptions validates options for Near radius searches.
func ValidateNearOptions(opts NearOptions) (NearOptions, error) {
	if math.IsNaN(opts.Lat) || math.IsInf(opts.Lat, 0) || opts.Lat < -90 || opts.Lat > 90 {
		return opts, &ValidationError{Message: "lat must be a finite number between -90 and 90"}
	}
	if math.IsNaN(opts.Lon) || math.IsInf(opts.Lon, 0) || opts.Lon < -180 || opts.Lon > 180 {
		return opts, &ValidationError{Message: "lon must be a finite number between -180 and 180"}
	}
	if opts.RadiusKm == 0 {
		opts.RadiusKm = 100
	}
	if math.IsNaN(opts.RadiusKm) || math.IsInf(opts.RadiusKm, 0) || opts.RadiusKm <= 0 || opts.RadiusKm > maxRadiusKm {
		return opts, &ValidationError{Message: fmt.Sprintf("radius_km must be a finite number > 0 and <= %.0f", maxRadiusKm)}
	}
	ds, err := ValidateDataset(opts.Dataset)
	if err != nil {
		return opts, err
	}
	opts.Dataset = ds
	if opts.Days < 0 || opts.Days > maxDays {
		return opts, &ValidationError{Message: fmt.Sprintf("days must be between 1 and %d", maxDays)}
	}
	if opts.MinMag != nil {
		if math.IsNaN(*opts.MinMag) || math.IsInf(*opts.MinMag, 0) || *opts.MinMag < -2 || *opts.MinMag > 10 {
			return opts, &ValidationError{Message: "min_mag must be a finite number between -2 and 10"}
		}
	}
	if opts.Limit < 0 || opts.Limit > maxLimit {
		return opts, &ValidationError{Message: fmt.Sprintf("limit must be between 0 and %d", maxLimit)}
	}
	return opts, nil
}

// ValidateFeedOptions validates options for GeoRSS feed queries.
func ValidateFeedOptions(opts FeedOptions) (FeedOptions, error) {
	if opts.MinMag != nil {
		if math.IsNaN(*opts.MinMag) || math.IsInf(*opts.MinMag, 0) || *opts.MinMag < -2 || *opts.MinMag > 10 {
			return opts, &ValidationError{Message: "min_mag must be a finite number between -2 and 10"}
		}
	}
	if opts.Search != "" && foldText(opts.Search) == "" {
		return opts, &ValidationError{Message: fmt.Sprintf("invalid search %q: must contain letters or digits", opts.Search)}
	}
	if opts.Limit < 0 || opts.Limit > maxLimit {
		return opts, &ValidationError{Message: fmt.Sprintf("limit must be between 0 and %d", maxLimit)}
	}
	return opts, nil
}

// ExtractJSGeoJSON locates a JavaScript variable assignment (`var|let|const <varName> = { ... }`)
// while properly skipping JS comments, string literals, and template literals, then extracts
// the balanced JSON object and verifies it with json.Valid.
func ExtractJSGeoJSON(src []byte, varName string) ([]byte, error) {
	n := len(src)
	i := 0
	for i < n {
		c := src[i]

		// Skip single-line comments.
		if c == '/' && i+1 < n && src[i+1] == '/' {
			i += 2
			for i < n && src[i] != '\n' {
				i++
			}
			continue
		}
		// Skip block comments.
		if c == '/' && i+1 < n && src[i+1] == '*' {
			i += 2
			closed := false
			for i+1 < n {
				if src[i] == '*' && src[i+1] == '/' {
					i += 2
					closed = true
					break
				}
				i++
			}
			if !closed {
				return nil, &UpstreamError{Message: fmt.Sprintf("IGN viewer JS ended with unterminated block comment while searching for %s", varName)}
			}
			continue
		}
		// Skip JS string and template literals outside target JSON extraction.
		if c == '"' || c == '\'' || c == '`' {
			end, ok := skipJSString(src, i)
			if !ok {
				return nil, &UpstreamError{Message: fmt.Sprintf("IGN viewer JS contained unterminated string literal while searching for %s", varName)}
			}
			i = end
			continue
		}

		// Match declaration keyword at identifier boundary: var, let, const.
		if isIdentStart(c) {
			start := i
			i++
			for i < n && isIdentPart(src[i]) {
				i++
			}
			word := string(src[start:i])
			if word != "var" && word != "let" && word != "const" {
				continue
			}

			j := skipWSAndComments(src, i)
			if j >= n || !isIdentStart(src[j]) {
				continue
			}
			nameStart := j
			j++
			for j < n && isIdentPart(src[j]) {
				j++
			}
			if string(src[nameStart:j]) != varName {
				i = j
				continue
			}

			j = skipWSAndComments(src, j)
			if j >= n || src[j] != '=' {
				i = j
				continue
			}
			j++
			j = skipWSAndComments(src, j)
			if j >= n || src[j] != '{' {
				return nil, &UpstreamError{Message: fmt.Sprintf("IGN viewer variable %s is not assigned a JSON object", varName)}
			}

			objEnd, ok := scanBalancedJSONObject(src, j)
			if !ok {
				return nil, &UpstreamError{Message: fmt.Sprintf("IGN viewer variable %s contains an unterminated JSON object", varName)}
			}
			raw := bytes.TrimSpace(src[j:objEnd])
			if !json.Valid(raw) {
				return nil, &UpstreamError{Message: fmt.Sprintf("IGN viewer variable %s does not contain valid JSON", varName)}
			}
			return raw, nil
		}

		i++
	}
	return nil, &UpstreamError{Message: fmt.Sprintf("IGN viewer JS did not contain variable %s", varName)}
}

func isIdentStart(c byte) bool {
	return (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || c == '_' || c == '$'
}

func isIdentPart(c byte) bool {
	return isIdentStart(c) || (c >= '0' && c <= '9')
}

func skipJSString(src []byte, start int) (int, bool) {
	quote := src[start]
	i := start + 1
	n := len(src)
	for i < n {
		c := src[i]
		if c == '\\' {
			i += 2
			continue
		}
		if c == quote {
			return i + 1, true
		}
		i++
	}
	return n, false
}

func skipWSAndComments(src []byte, i int) int {
	n := len(src)
	for i < n {
		c := src[i]
		if c == ' ' || c == '\t' || c == '\r' || c == '\n' {
			i++
			continue
		}
		if c == '/' && i+1 < n && src[i+1] == '/' {
			i += 2
			for i < n && src[i] != '\n' {
				i++
			}
			continue
		}
		if c == '/' && i+1 < n && src[i+1] == '*' {
			i += 2
			for i+1 < n {
				if src[i] == '*' && src[i+1] == '/' {
					i += 2
					break
				}
				i++
			}
			continue
		}
		break
	}
	return i
}

// scanBalancedJSONObject scans from '{' at start to the matching '}' (exclusive index),
// respecting JSON double-quoted strings and backslash escapes.
func scanBalancedJSONObject(src []byte, start int) (int, bool) {
	n := len(src)
	depth := 0
	inStr := false
	escaped := false

	for i := start; i < n; i++ {
		c := src[i]
		if inStr {
			if escaped {
				escaped = false
				continue
			}
			if c == '\\' {
				escaped = true
				continue
			}
			if c == '"' {
				inStr = false
			}
			continue
		}
		switch c {
		case '"':
			inStr = true
		case '{':
			depth++
		case '}':
			depth--
			if depth == 0 {
				return i + 1, true
			}
		}
	}
	return n, false
}

// Raw GeoJSON structures emitted by IGN todos_visualizadores.js.
type rawFeatureCollection struct {
	Type     string       `json:"type"`
	Features []rawFeature `json:"features"`
}

type rawFeature struct {
	Type       string        `json:"type"`
	Geometry   rawGeometry   `json:"geometry"`
	Properties rawProperties `json:"properties"`
}

type rawGeometry struct {
	Type        string    `json:"type"`
	Coordinates []float64 `json:"coordinates"`
}

type rawProperties struct {
	EvID       string          `json:"evid"`
	TypePlot   json.RawMessage `json:"typeplot"`
	Mag        json.RawMessage `json:"mag"`
	MagType    string          `json:"magtype"`
	Intensidad string          `json:"intensidad"`
	Depth      json.RawMessage `json:"depth"`
	Fecha      string          `json:"fecha"`
	FechaLocal string          `json:"fechalocal"`
	Loc        string          `json:"loc"`
	TipoInt    string          `json:"tipoint"`
	Onda       string          `json:"onda"`
	Zona       string          `json:"zona"`
}

// ParseGeoJSONDataset decodes and normalizes one IGN GeoJSON FeatureCollection.
func ParseGeoJSONDataset(rawJSON []byte, dataset string) ([]Event, []string, error) {
	var fc rawFeatureCollection
	if err := json.Unmarshal(rawJSON, &fc); err != nil {
		return nil, nil, &UpstreamError{Message: fmt.Sprintf("IGN dataset %s contained invalid GeoJSON schema", dataset)}
	}
	if fc.Type != "FeatureCollection" {
		return nil, nil, &UpstreamError{Message: fmt.Sprintf("IGN dataset %s was not a GeoJSON FeatureCollection", dataset)}
	}

	events := make([]Event, 0, len(fc.Features))
	skipped := 0
	for _, f := range fc.Features {
		ev, ok := normalizeFeature(f, dataset)
		if !ok {
			skipped++
			continue
		}
		events = append(events, ev)
	}
	var warnings []string
	if skipped > 0 {
		warnings = append(warnings, fmt.Sprintf("skipped %d malformed upstream feature(s) in dataset %s", skipped, dataset))
	}
	sortEventsByTimeDesc(events)
	return events, warnings, nil
}

func normalizeFeature(f rawFeature, dataset string) (Event, bool) {
	evid := strings.TrimSpace(f.Properties.EvID)
	if evid == "" {
		return Event{}, false
	}
	if f.Geometry.Type != "Point" || len(f.Geometry.Coordinates) < 2 {
		return Event{}, false
	}
	lon, lat := f.Geometry.Coordinates[0], f.Geometry.Coordinates[1]
	if math.IsNaN(lat) || math.IsInf(lat, 0) || lat < -90 || lat > 90 ||
		math.IsNaN(lon) || math.IsInf(lon, 0) || lon < -180 || lon > 180 {
		return Event{}, false
	}

	utcTime, ok := parseIGNUTCTimestamp(f.Properties.Fecha)
	if !ok {
		return Event{}, false
	}

	var notes []string
	tz, localRFC3339, localNote := resolveLocalTime(utcTime, f.Properties.FechaLocal, dataset, lat, lon)
	if localNote != "" {
		notes = append(notes, localNote)
	}

	mag, magNote := parseFlexibleFloat(f.Properties.Mag)
	if magNote != "" {
		notes = append(notes, "invalid_magnitude_omitted")
	}
	depth, depthNote := parseFlexibleFloat(f.Properties.Depth)
	if depthNote != "" {
		notes = append(notes, "invalid_depth_omitted")
	}
	typePlot := parseFlexibleInt(f.Properties.TypePlot)

	signalURL, sigNote := sanitizeHTTPURL(f.Properties.Onda)
	if sigNote != "" {
		notes = append(notes, sigNote)
	}

	return Event{
		EventID:       evid,
		Dataset:       dataset,
		TimeUTC:       utcTime.Format(time.RFC3339),
		TimeLocal:     localRFC3339,
		Timezone:      tz,
		Latitude:      lat,
		Longitude:     lon,
		DepthKm:       depth,
		Magnitude:     mag,
		MagnitudeType: cleanOptionalText(f.Properties.MagType),
		Location:      strings.TrimSpace(f.Properties.Loc),
		Intensity:     cleanOptionalText(f.Properties.Intensidad),
		IntensityType: cleanOptionalText(f.Properties.TipoInt),
		Zone:          cleanOptionalText(f.Properties.Zona),
		TypePlot:      typePlot,
		SignalURL:     signalURL,
		QualityNotes:  notes,
		parsedUTC:     utcTime,
	}, true
}

func cleanOptionalText(s string) string {
	t := strings.TrimSpace(s)
	if t == "" || strings.EqualFold(t, "null") {
		return ""
	}
	return t
}

func parseIGNUTCTimestamp(raw string) (time.Time, bool) {
	s := strings.TrimSpace(raw)
	if s == "" {
		return time.Time{}, false
	}
	for _, layout := range []string{
		"2006-01-02 15:04:05",
		"2006/01/02 15:04:05",
		time.RFC3339,
	} {
		if t, err := time.ParseInLocation(layout, s, time.UTC); err == nil {
			return t.UTC(), true
		}
	}
	return time.Time{}, false
}

func isCanaryCoordinates(lat, lon float64) bool {
	return lat >= 26.0 && lat <= 31.5 && lon >= -20.0 && lon <= -12.0
}

func resolveLocalTime(utcTime time.Time, rawLocal, dataset string, lat, lon float64) (tz string, localRFC3339 string, note string) {
	trimmed := strings.TrimSpace(rawLocal)
	if trimmed == "" {
		if dataset == DatasetAntarctica || dataset == DatasetWorld {
			return "UTC", "", ""
		}
		if dataset == DatasetCanarias || isCanaryCoordinates(lat, lon) {
			return tzCanary, utcTime.In(locCanary).Format(time.RFC3339), ""
		}
		return tzMadrid, utcTime.In(locMadrid).Format(time.RFC3339), ""
	}

	normalized := strings.ReplaceAll(trimmed, "/", "-")
	canaryWall := utcTime.In(locCanary).Format("2006-01-02 15:04:05")
	madridWall := utcTime.In(locMadrid).Format("2006-01-02 15:04:05")

	if normalized == canaryWall {
		return tzCanary, utcTime.In(locCanary).Format(time.RFC3339), ""
	}
	if normalized == madridWall {
		return tzMadrid, utcTime.In(locMadrid).Format(time.RFC3339), ""
	}

	// Upstream occasionally emits sentinel placeholders such as "1999-01-01 00:00:00".
	// Replace honestly with derived IANA local time and flag in quality_notes.
	if dataset == DatasetCanarias || isCanaryCoordinates(lat, lon) {
		return tzCanary, utcTime.In(locCanary).Format(time.RFC3339), "upstream_local_time_sentinel_replaced"
	}
	return tzMadrid, utcTime.In(locMadrid).Format(time.RFC3339), "upstream_local_time_sentinel_replaced"
}

func parseFlexibleFloat(raw json.RawMessage) (*float64, string) {
	trimmed := trimJSONWhitespace(raw)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		return nil, ""
	}
	var s string
	if trimmed[0] == '"' {
		if err := json.Unmarshal(trimmed, &s); err != nil {
			return nil, "invalid"
		}
		s = strings.TrimSpace(s)
		if s == "" || strings.EqualFold(s, "null") {
			return nil, ""
		}
	} else {
		s = string(trimmed)
	}
	f, err := strconv.ParseFloat(s, 64)
	if err != nil || math.IsNaN(f) || math.IsInf(f, 0) {
		return nil, "invalid"
	}
	return &f, ""
}

func parseFlexibleInt(raw json.RawMessage) *int {
	trimmed := trimJSONWhitespace(raw)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		return nil
	}
	var s string
	if trimmed[0] == '"' {
		if err := json.Unmarshal(trimmed, &s); err != nil {
			return nil
		}
		s = strings.TrimSpace(s)
		if s == "" {
			return nil
		}
	} else {
		s = string(trimmed)
	}
	n, err := strconv.Atoi(s)
	if err != nil {
		return nil
	}
	return &n
}

func sanitizeHTTPURL(raw string) (string, string) {
	s := strings.TrimSpace(raw)
	if s == "" {
		return "", ""
	}
	for _, r := range s {
		if r < 0x20 || r == 0x7f {
			return "", "invalid_signal_url_omitted"
		}
	}
	u, err := url.Parse(s)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return "", "invalid_signal_url_omitted"
	}
	return s, ""
}

// GeoRSS XML structures for /ign/RssTools/sismologia.xml.
type rssDocument struct {
	XMLName xml.Name   `xml:"rss"`
	Channel rssChannel `xml:"channel"`
}

type rssChannel struct {
	Title       string    `xml:"title"`
	Description string    `xml:"description"`
	Items       []rssItem `xml:"item"`
}

type rssItem struct {
	Title       string `xml:"title"`
	Link        string `xml:"link"`
	Description string `xml:"description"`
	GUID        string `xml:"guid"`
	GeoLat      string `xml:"http://www.w3.org/2003/01/geo/wgs84_pos# lat"`
	GeoLong     string `xml:"http://www.w3.org/2003/01/geo/wgs84_pos# long"`
}

// ParseGeoRSS parses IGN's official 10-day GeoRSS XML feed into normalized Events.
func ParseGeoRSS(body []byte) ([]Event, []string, error) {
	var doc rssDocument
	if err := xml.Unmarshal(body, &doc); err != nil {
		return nil, nil, &UpstreamError{Message: "IGN GeoRSS feed returned malformed XML"}
	}
	if doc.XMLName.Local != "rss" {
		return nil, nil, &UpstreamError{Message: "IGN GeoRSS feed did not contain an <rss> root element"}
	}

	events := make([]Event, 0, len(doc.Channel.Items))
	skipped := 0
	for _, item := range doc.Channel.Items {
		ev, ok := normalizeRSSItem(item)
		if !ok {
			skipped++
			continue
		}
		events = append(events, ev)
	}
	var warnings []string
	if skipped > 0 {
		warnings = append(warnings, fmt.Sprintf("skipped %d malformed upstream GeoRSS item(s)", skipped))
	}
	sortEventsByTimeDesc(events)
	return events, warnings, nil
}

func normalizeRSSItem(item rssItem) (Event, bool) {
	link := strings.TrimSpace(item.Link)
	if link == "" {
		link = strings.TrimSpace(item.GUID)
	}
	detailURL, _ := sanitizeHTTPURL(link)
	evid := extractEvIDFromURL(link)
	if evid == "" {
		evid = extractEvIDFromURL(item.GUID)
	}

	lat, errLat := strconv.ParseFloat(strings.TrimSpace(item.GeoLat), 64)
	lon, errLon := strconv.ParseFloat(strings.TrimSpace(item.GeoLong), 64)
	if errLat != nil || errLon != nil ||
		math.IsNaN(lat) || math.IsInf(lat, 0) || lat < -90 || lat > 90 ||
		math.IsNaN(lon) || math.IsInf(lon, 0) || lon < -180 || lon > 180 {
		return Event{}, false
	}

	utcTime, ok := parseRSSTimestamp(item.Title, item.Description)
	if !ok {
		return Event{}, false
	}

	mag, loc := parseRSSDescription(item.Description)
	if evid == "" {
		return Event{}, false
	}

	tz := tzMadrid
	localStr := utcTime.In(locMadrid).Format(time.RFC3339)
	if isCanaryCoordinates(lat, lon) {
		tz = tzCanary
		localStr = utcTime.In(locCanary).Format(time.RFC3339)
	}

	return Event{
		EventID:   evid,
		Dataset:   DatasetFeed,
		TimeUTC:   utcTime.Format(time.RFC3339),
		TimeLocal: localStr,
		Timezone:  tz,
		Latitude:  lat,
		Longitude: lon,
		Magnitude: mag,
		Location:  loc,
		DetailURL: detailURL,
		parsedUTC: utcTime,
	}, true
}

func extractEvIDFromURL(raw string) string {
	u, err := url.Parse(strings.TrimSpace(raw))
	if err != nil {
		return ""
	}
	return strings.TrimSpace(u.Query().Get("evid"))
}

func parseRSSTimestamp(title, desc string) (time.Time, bool) {
	candidates := make([]string, 0, 2)
	if idx := strings.Index(title, ":"); idx >= 0 {
		candidates = append(candidates, strings.TrimSpace(title[idx+1:]))
	}
	if idx := strings.Index(desc, "en la fecha "); idx >= 0 {
		rest := desc[idx+len("en la fecha "):]
		if end := strings.Index(rest, " en la siguiente"); end >= 0 {
			rest = rest[:end]
		}
		candidates = append(candidates, strings.TrimSpace(rest))
	}
	for _, cand := range candidates {
		if t, ok := parseSpanishDateTimeUTC(cand); ok {
			return t, true
		}
	}
	return time.Time{}, false
}

// parseSpanishDateTimeUTC parses DD/MM/YYYY H:MM:SS or DD/MM/YYYY HH:MM:SS in UTC.
func parseSpanishDateTimeUTC(s string) (time.Time, bool) {
	parts := strings.Fields(strings.TrimSpace(s))
	if len(parts) != 2 {
		return time.Time{}, false
	}
	dParts := strings.Split(parts[0], "/")
	tParts := strings.Split(parts[1], ":")
	if len(dParts) != 3 || len(tParts) != 3 {
		return time.Time{}, false
	}
	day, e1 := strconv.Atoi(dParts[0])
	month, e2 := strconv.Atoi(dParts[1])
	year, e3 := strconv.Atoi(dParts[2])
	hour, e4 := strconv.Atoi(tParts[0])
	minute, e5 := strconv.Atoi(tParts[1])
	sec, e6 := strconv.Atoi(tParts[2])
	if e1 != nil || e2 != nil || e3 != nil || e4 != nil || e5 != nil || e6 != nil {
		return time.Time{}, false
	}
	if month < 1 || month > 12 || day < 1 || day > 31 || hour < 0 || hour > 23 || minute < 0 || minute > 59 || sec < 0 || sec > 59 {
		return time.Time{}, false
	}
	t := time.Date(year, time.Month(month), day, hour, minute, sec, 0, time.UTC)
	if t.Year() != year || int(t.Month()) != month || t.Day() != day {
		return time.Time{}, false
	}
	return t, true
}

func parseRSSDescription(desc string) (*float64, string) {
	var mag *float64
	var loc string

	if idx := strings.Index(desc, "magnitud "); idx >= 0 {
		rest := desc[idx+len("magnitud "):]
		fields := strings.Fields(rest)
		if len(fields) > 0 {
			if f, err := strconv.ParseFloat(strings.TrimRight(fields[0], ",.;"), 64); err == nil && !math.IsNaN(f) && !math.IsInf(f, 0) {
				mag = &f
			}
		}
		if enIdx := strings.Index(rest, " en "); enIdx >= 0 {
			locRest := rest[enIdx+len(" en "):]
			if dateIdx := strings.Index(locRest, " en la fecha"); dateIdx >= 0 {
				loc = strings.TrimSpace(locRest[:dateIdx])
			} else {
				loc = strings.TrimSpace(locRest)
			}
		}
	}
	return mag, loc
}

// HaversineKm returns the great-circle distance in kilometers between two WGS84 points.
func HaversineKm(lat1, lon1, lat2, lon2 float64) float64 {
	const degToRad = math.Pi / 180.0
	dLat := (lat2 - lat1) * degToRad
	dLon := (lon2 - lon1) * degToRad
	rLat1 := lat1 * degToRad
	rLat2 := lat2 * degToRad

	sinDLat := math.Sin(dLat / 2)
	sinDLon := math.Sin(dLon / 2)
	a := sinDLat*sinDLat + math.Cos(rLat1)*math.Cos(rLat2)*sinDLon*sinDLon
	if a < 0 {
		a = 0
	}
	if a > 1 {
		a = 1
	}
	c := 2 * math.Atan2(math.Sqrt(a), math.Sqrt(1-a))
	return earthMeanRadiusKm * c
}

func round2(v float64) float64 {
	return math.Round(v*100) / 100
}

func sortEventsByTimeDesc(events []Event) {
	sort.SliceStable(events, func(i, j int) bool {
		if !events[i].parsedUTC.Equal(events[j].parsedUTC) {
			return events[i].parsedUTC.After(events[j].parsedUTC)
		}
		return events[i].EventID > events[j].EventID
	})
}

func sortEventsByDistanceAsc(events []Event) {
	sort.SliceStable(events, func(i, j int) bool {
		di, dj := math.Inf(1), math.Inf(1)
		if events[i].DistanceKm != nil {
			di = *events[i].DistanceKm
		}
		if events[j].DistanceKm != nil {
			dj = *events[j].DistanceKm
		}
		if di != dj {
			return di < dj
		}
		if !events[i].parsedUTC.Equal(events[j].parsedUTC) {
			return events[i].parsedUTC.After(events[j].parsedUTC)
		}
		return events[i].EventID > events[j].EventID
	})
}

func filterEvents(events []Event, now time.Time, days int, minMag *float64, search string, limit int) (int, []Event) {
	var cutoff time.Time
	if days > 0 {
		cutoff = now.UTC().Add(-time.Duration(days) * 24 * time.Hour)
	}
	foldedQuery := ""
	if strings.TrimSpace(search) != "" {
		foldedQuery = foldText(search)
	}

	matched := make([]Event, 0, len(events))
	for _, ev := range events {
		if days > 0 && ev.parsedUTC.Before(cutoff) {
			continue
		}
		if minMag != nil {
			if ev.Magnitude == nil || *ev.Magnitude < *minMag {
				continue
			}
		}
		if foldedQuery != "" {
			if !strings.Contains(foldText(ev.Location), foldedQuery) &&
				!strings.Contains(foldText(ev.EventID), foldedQuery) {
				continue
			}
		}
		matched = append(matched, ev)
	}

	total := len(matched)
	if limit > 0 && len(matched) > limit {
		matched = matched[:limit]
	}
	return total, matched
}

// foldText normalizes Unicode strings to lowercase ASCII-folded alphanumeric tokens,
// stripping both precomposed Latin diacritics (NFC) and combining marks (NFD).
func foldText(s string) string {
	var b strings.Builder
	b.Grow(len(s))
	lastSpace := true
	for _, r := range s {
		if unicode.Is(unicode.Mn, r) {
			continue
		}
		r = foldLatinRune(unicode.ToLower(r))
		if unicode.IsLetter(r) || unicode.IsDigit(r) {
			b.WriteRune(r)
			lastSpace = false
		} else if !lastSpace {
			b.WriteByte(' ')
			lastSpace = true
		}
	}
	return strings.TrimSpace(b.String())
}

func foldLatinRune(r rune) rune {
	switch r {
	case 'á', 'à', 'ä', 'â', 'ã', 'å':
		return 'a'
	case 'é', 'è', 'ë', 'ê':
		return 'e'
	case 'í', 'ì', 'ï', 'î':
		return 'i'
	case 'ó', 'ò', 'ö', 'ô', 'õ':
		return 'o'
	case 'ú', 'ù', 'ü', 'û':
		return 'u'
	case 'ñ':
		return 'n'
	case 'ç':
		return 'c'
	case 'ý', 'ÿ':
		return 'y'
	default:
		return r
	}
}

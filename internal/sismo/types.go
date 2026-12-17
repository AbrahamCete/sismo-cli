package sismo

import (
	"bytes"
	"fmt"
	"math"
	"math/big"
	"strconv"
	"strings"
	"time"
)

const (
	// DefaultBaseURL is the official public IGN origin.
	DefaultBaseURL = "https://www.ign.es"

	// PathGeoRSSXML is the official 10-day GeoRSS XML earthquake feed.
	PathGeoRSSXML = "/ign/RssTools/sismologia.xml"

	// PathVisualizadoresJS is the official IGN viewer bundle containing embedded GeoJSON datasets.
	PathVisualizadoresJS = "/web/resources/sismologia/tproximos/todos_visualizadores.js"

	// Dataset identifiers supported by sismo-cli.
	DatasetSpain      = "spain"
	DatasetCanarias   = "canarias"
	DatasetAntarctica = "antarctica"
	DatasetWorld      = "world"
	DatasetFeed       = "feed"

	// Source labels.
	SourceIGNViewer = "IGN — Red Sísmica Nacional (www.ign.es, todos_visualizadores.js)"
	SourceIGNFeed   = "IGN — Red Sísmica Nacional GeoRSS (www.ign.es, sismologia.xml)"

	// CanariasVolcanicNote honestly discloses the scope of IGN Canary Islands seismic surveillance data.
	CanariasVolcanicNote = "IGN Canarias data reports seismic surveillance events and seismic waveform links from IGN's Canary viewer dataset (which also includes some offshore/mainland-adjacent events); these endpoints do not publish an official volcanic alert level (semáforo volcánico)."

	// ViewerCacheNote documents IGN CDN caching and viewer-bundle nature.
	ViewerCacheNote = "Data comes from IGN's public seismic viewer bundle (cached by IGN CDN and up to 60s in-process; retrieved_at reflects the fetch time) and is subject to continuous seismic revision."
)

// Exact rational bounds used for pre-conversion decimal validation across CLI, MCP, and parsers.
var (
	MinLatRat    = big.NewRat(-90, 1)
	MaxLatRat    = big.NewRat(90, 1)
	MinLonRat    = big.NewRat(-180, 1)
	MaxLonRat    = big.NewRat(180, 1)
	MinMagRat    = big.NewRat(-2, 1)
	MaxMagRat    = big.NewRat(10, 1)
	ZeroRat      = big.NewRat(0, 1)
	MaxRadiusRat = big.NewRat(20000, 1)
	MinDepthRat  = big.NewRat(-10, 1)
	MaxDepthRat  = big.NewRat(1000, 1)
)

// ValidDatasets lists the supported viewer datasets for recent/near queries.
var ValidDatasets = []string{
	DatasetSpain,
	DatasetCanarias,
	DatasetAntarctica,
	DatasetWorld,
}

// Event represents one normalized seismic event from IGN Sismología.
type Event struct {
	EventID       string   `json:"evid"`
	Dataset       string   `json:"dataset"`
	TimeUTC       string   `json:"time_utc"`
	TimeLocal     string   `json:"time_local,omitempty"`
	Timezone      string   `json:"timezone"`
	Latitude      float64  `json:"latitude"`
	Longitude     float64  `json:"longitude"`
	DepthKm       *float64 `json:"depth_km,omitempty"`
	Magnitude     *float64 `json:"magnitude,omitempty"`
	MagnitudeType string   `json:"magnitude_type,omitempty"`
	Location      string   `json:"location"`
	Intensity     string   `json:"intensity,omitempty"`
	IntensityType string   `json:"intensity_type,omitempty"`
	Zone          string   `json:"zone,omitempty"`
	TypePlot      *int     `json:"type_plot,omitempty"`
	SignalURL     string   `json:"signal_url,omitempty"`
	DetailURL     string   `json:"detail_url,omitempty"`
	DistanceKm    *float64 `json:"distance_km,omitempty"`
	QualityNotes  []string `json:"quality_notes,omitempty"`

	parsedUTC     time.Time
	distanceKmRaw float64
	hasDistance   bool
}

// EventListResult is the normalized JSON response for recent, canarias, near, and feed queries.
type EventListResult struct {
	Dataset       string         `json:"dataset"`
	Coverage      string         `json:"coverage"`
	RetrievedAt   string         `json:"retrieved_at"`
	Center        *GeoPoint      `json:"center,omitempty"`
	RadiusKm      *float64       `json:"radius_km,omitempty"`
	Filters       *AppliedFilter `json:"filters,omitempty"`
	TotalDataset  int            `json:"total_in_dataset"`
	TotalMatching int            `json:"total_matching"`
	Count         int            `json:"count"`
	Events        []Event        `json:"events"`
	Notes         []string       `json:"notes,omitempty"`
	Warnings      []string       `json:"warnings,omitempty"`
	Source        string         `json:"source"`
}

// EventDetailResult is the normalized JSON response for looking up one event by evid.
type EventDetailResult struct {
	RetrievedAt string   `json:"retrieved_at"`
	Datasets    []string `json:"datasets"`
	Event       Event    `json:"event"`
	Notes       []string `json:"notes,omitempty"`
	Warnings    []string `json:"warnings,omitempty"`
	Source      string   `json:"source"`
}

// GeoPoint represents a WGS84 latitude/longitude coordinate pair.
type GeoPoint struct {
	Latitude  float64 `json:"latitude"`
	Longitude float64 `json:"longitude"`
}

// AppliedFilter summarizes non-default filters applied to a query.
type AppliedFilter struct {
	Days   int      `json:"days,omitempty"`
	MinMag *float64 `json:"min_mag,omitempty"`
	Search string   `json:"search,omitempty"`
}

// RecentOptions controls filtering for recent and canarias queries.
type RecentOptions struct {
	Dataset string
	Days    int
	MinMag  *float64
	Search  string
	Limit   int
}

// NearOptions controls radius search around WGS84 coordinates.
type NearOptions struct {
	Lat      float64
	Lon      float64
	RadiusKm float64
	Dataset  string
	Days     int
	MinMag   *float64
	Limit    int
}

// FeedOptions controls filtering for the official 10-day GeoRSS XML feed.
type FeedOptions struct {
	MinMag *float64
	Search string
	Limit  int
}

// ValidationError signals invalid caller arguments (CLI exit 2, MCP -32602).
type ValidationError struct {
	Message string
}

func (e *ValidationError) Error() string { return e.Message }

// NotFoundError signals that a requested earthquake event ID was conclusively absent (CLI exit 3).
type NotFoundError struct {
	Message string
}

func (e *NotFoundError) Error() string { return e.Message }

// UpstreamError signals network, HTTP, rate-limit, redirect, or malformed upstream failures (CLI exit 1).
type UpstreamError struct {
	StatusCode int
	Blocked    bool
	RetryAfter string
	Message    string
}

func (e *UpstreamError) Error() string {
	if e.Message != "" {
		return e.Message
	}
	if e.Blocked {
		return fmt.Sprintf("upstream rate-limited or blocked request (HTTP %d)", e.StatusCode)
	}
	return fmt.Sprintf("upstream error (HTTP %d)", e.StatusCode)
}

// ParseStrictBase10Int parses an unsigned or signed strict base-10 integer (rejecting
// octal leading zeros like "010", hex "0x10", underscores "1_0", and leading "+").
func ParseStrictBase10Int(raw string) (int, error) {
	s := strings.TrimSpace(raw)
	if len(s) == 0 || len(s) > 20 {
		return 0, fmt.Errorf("invalid base-10 integer")
	}
	i := 0
	if s[0] == '-' {
		i = 1
		if i >= len(s) {
			return 0, fmt.Errorf("invalid base-10 integer")
		}
	}
	if s[i] == '0' && len(s) > i+1 {
		return 0, fmt.Errorf("leading zeros are not allowed in integer %q", raw)
	}
	for j := i; j < len(s); j++ {
		if s[j] < '0' || s[j] > '9' {
			return 0, fmt.Errorf("invalid base-10 integer %q", raw)
		}
	}
	v, err := strconv.ParseInt(s, 10, 64)
	if err != nil {
		return 0, fmt.Errorf("integer out of range")
	}
	if v < math.MinInt || v > math.MaxInt {
		return 0, fmt.Errorf("integer out of range")
	}
	return int(v), nil
}

// ParseExactJSONInt64 validates strict RFC 8259 JSON number grammar and parses an exact
// int64 without float64 precision loss, underflow-to-zero, or overflow wrap.
func ParseExactJSONInt64(trimmed []byte) (int64, error) {
	if len(trimmed) == 0 || len(trimmed) > 64 {
		return 0, fmt.Errorf("invalid integer token")
	}
	if !isStrictJSONNumber(trimmed) {
		return 0, fmt.Errorf("expected valid JSON number")
	}
	if !bytes.ContainsAny(trimmed, ".eE") {
		v, err := strconv.ParseInt(string(trimmed), 10, 64)
		if err != nil {
			return 0, fmt.Errorf("integer out of range")
		}
		return v, nil
	}
	s := string(trimmed)
	if idx := strings.IndexAny(s, "eE"); idx >= 0 {
		exp, err := strconv.Atoi(s[idx+1:])
		if err != nil || exp > 30 || exp < -30 {
			return 0, fmt.Errorf("integer exponent out of supported range")
		}
	}
	rat, ok := new(big.Rat).SetString(s)
	if !ok {
		return 0, fmt.Errorf("invalid numeric token")
	}
	if !rat.IsInt() {
		return 0, fmt.Errorf("number is not an integer")
	}
	num := rat.Num()
	if !num.IsInt64() {
		return 0, fmt.Errorf("integer out of int64 range")
	}
	return num.Int64(), nil
}

// ParseBoundedDecimal validates strict RFC 8259 decimal syntax (rejecting hex, underscores,
// leading "+", leading zeros, NaN/Inf, excessive exponents, and nonzero underflow to zero),
// enforces exact rational bounds BEFORE float64 conversion, and returns the finite float64.
func ParseBoundedDecimal(raw string, minRat, maxRat *big.Rat, minExclusive bool) (float64, error) {
	trimmed := []byte(strings.TrimSpace(raw))
	if len(trimmed) == 0 || len(trimmed) > 64 {
		return 0, fmt.Errorf("invalid decimal number")
	}
	if !isStrictJSONNumber(trimmed) {
		return 0, fmt.Errorf("expected valid decimal number")
	}
	s := string(trimmed)
	if idx := strings.IndexAny(s, "eE"); idx >= 0 {
		exp, err := strconv.Atoi(s[idx+1:])
		if err != nil || exp > 300 || exp < -300 {
			return 0, fmt.Errorf("decimal exponent out of supported range")
		}
	}
	rat, ok := new(big.Rat).SetString(s)
	if !ok {
		return 0, fmt.Errorf("invalid decimal number")
	}
	if minRat != nil {
		cmp := rat.Cmp(minRat)
		if minExclusive && cmp <= 0 {
			return 0, fmt.Errorf("value must be greater than %s", minRat.RatString())
		}
		if !minExclusive && cmp < 0 {
			return 0, fmt.Errorf("value must be at least %s", minRat.RatString())
		}
	}
	if maxRat != nil {
		if rat.Cmp(maxRat) > 0 {
			return 0, fmt.Errorf("value must be at most %s", maxRat.RatString())
		}
	}
	f, err := strconv.ParseFloat(s, 64)
	if err != nil || math.IsNaN(f) || math.IsInf(f, 0) {
		return 0, fmt.Errorf("number out of finite float64 range")
	}
	// Reject mathematically nonzero values that underflowed to IEEE 754 zero (e.g. 1e-500).
	if rat.Sign() != 0 && f == 0 {
		return 0, fmt.Errorf("nonzero number underflowed to zero")
	}
	// Normalize -0 to 0.
	if f == 0 {
		f = 0
	}
	return f, nil
}

// ParseExactJSONFloat64 validates strict RFC 8259 JSON number grammar and parses a finite float64,
// rejecting nonzero underflow to zero.
func ParseExactJSONFloat64(trimmed []byte) (float64, error) {
	if len(trimmed) == 0 || len(trimmed) > 64 {
		return 0, fmt.Errorf("invalid number token")
	}
	if !isStrictJSONNumber(trimmed) {
		return 0, fmt.Errorf("expected valid JSON number")
	}
	return ParseBoundedDecimal(string(trimmed), nil, nil, false)
}

// isStrictJSONNumber checks RFC 8259 §6 number grammar.
func isStrictJSONNumber(b []byte) bool {
	i := 0
	n := len(b)
	if i < n && b[i] == '-' {
		i++
	}
	if i >= n {
		return false
	}
	if b[i] == '0' {
		i++
	} else if b[i] >= '1' && b[i] <= '9' {
		i++
		for i < n && b[i] >= '0' && b[i] <= '9' {
			i++
		}
	} else {
		return false
	}
	if i < n && b[i] == '.' {
		i++
		if i >= n || b[i] < '0' || b[i] > '9' {
			return false
		}
		for i < n && b[i] >= '0' && b[i] <= '9' {
			i++
		}
	}
	if i < n && (b[i] == 'e' || b[i] == 'E') {
		i++
		if i < n && (b[i] == '+' || b[i] == '-') {
			i++
		}
		if i >= n || b[i] < '0' || b[i] > '9' {
			return false
		}
		for i < n && b[i] >= '0' && b[i] <= '9' {
			i++
		}
	}
	return i == n
}

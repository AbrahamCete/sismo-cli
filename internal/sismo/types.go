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
	CanariasVolcanicNote = "IGN Canarias data reports seismic surveillance events and seismic waveform links; these endpoints do not publish an official volcanic alert level (semáforo volcánico)."

	// ViewerCacheNote documents IGN CDN caching and viewer-bundle nature.
	ViewerCacheNote = "Data comes from IGN's public seismic viewer bundle (cached up to ~2 minutes on IGN CDN) and is subject to continuous seismic revision."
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

	parsedUTC time.Time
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

// NotFoundError signals that a requested earthquake event ID was not found (CLI exit 3).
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

// ParseExactJSONFloat64 validates strict RFC 8259 JSON number grammar and parses a finite float64.
func ParseExactJSONFloat64(trimmed []byte) (float64, error) {
	if len(trimmed) == 0 || len(trimmed) > 64 {
		return 0, fmt.Errorf("invalid number token")
	}
	if !isStrictJSONNumber(trimmed) {
		return 0, fmt.Errorf("expected valid JSON number")
	}
	f, err := strconv.ParseFloat(string(trimmed), 64)
	if err != nil || math.IsNaN(f) || math.IsInf(f, 0) {
		return 0, fmt.Errorf("number out of finite float64 range")
	}
	return f, nil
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

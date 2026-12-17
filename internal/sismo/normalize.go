package sismo

import (
	"bytes"
	"encoding/json"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"math"
	"math/big"
	"net/url"
	"sort"
	"strings"
	"time"
	_ "time/tzdata"
	"unicode"
	"unicode/utf8"
)

const (
	tzMadrid = "Europe/Madrid"
	tzCanary = "Atlantic/Canary"

	earthMeanRadiusKm = 6371.0088
	maxLimit          = 5000
	maxDays           = 3650
	maxRadiusKm       = 20000.0
	maxDatasetRecords = 25000
	maxEventIDBytes   = 64

	knownLocalTimeSentinel = "1999-01-01 00:00:00"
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

func datasetRollingCoverageDays(dataset string) int {
	switch dataset {
	case DatasetSpain:
		return 30
	case DatasetCanarias:
		return 90
	case DatasetAntarctica:
		return 365
	case DatasetFeed:
		return 10
	default:
		return 0
	}
}

func daysCoverageWarning(dataset string, days int) string {
	if days <= 0 {
		return ""
	}
	maxWindow := datasetRollingCoverageDays(dataset)
	if maxWindow <= 0 || days <= maxWindow {
		return ""
	}
	return fmt.Sprintf("requested --days %d exceeds the upstream %s dataset rolling window (~%d days); older events are not available from this dataset", days, dataset, maxWindow)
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

// isDisplayOrControlRune detects C0/C1 controls, DEL, BiDi overrides/isolates/marks, and Unicode line/paragraph separators.
func isDisplayOrControlRune(r rune) bool {
	return r < 0x20 ||
		r == 0x7f ||
		(r >= 0x80 && r <= 0x9f) ||
		r == 0x061c ||
		r == 0x200e || r == 0x200f ||
		(r >= 0x202a && r <= 0x202e) ||
		(r >= 0x2066 && r <= 0x2069) ||
		r == 0x2028 || r == 0x2029
}

// ValidateEventID enforces one consistent event ID validation policy across parsers, CLI, and MCP.
func ValidateEventID(evid string) (string, error) {
	id := strings.TrimSpace(evid)
	if id == "" {
		return "", &ValidationError{Message: "event id must not be blank"}
	}
	if len(id) > maxEventIDBytes {
		return "", &ValidationError{Message: fmt.Sprintf("event id exceeds %d-byte limit", maxEventIDBytes)}
	}
	for _, r := range id {
		if unicode.IsSpace(r) || isDisplayOrControlRune(r) {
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

// ExtractJSGeoJSON locates a top-level JavaScript declaration (`var|let|const <varName> = { ... };`)
// in a lexical-context-aware pass that handles ECMAScript line terminators (LF, CR, U+2028, U+2029),
// Unicode whitespace, comments, string literals, nested template literals, and regex literals,
// then verifies clean statement termination after the object literal and validates JSON syntax.
func ExtractJSGeoJSON(src []byte, varName string) ([]byte, error) {
	n := len(src)
	i := 0
	braceDepth := 0
	parenDepth := 0
	bracketDepth := 0
	atStmtStart := true
	canStartRegex := true

	for i < n {
		// Skip JS whitespace & line terminators (including CR, LF, U+2028, U+2029, NBSP, BOM).
		if r, sz := utf8.DecodeRune(src[i:]); isJSWhitespaceOrLineTerm(r) {
			if isJSLineTerminator(r) {
				if braceDepth == 0 && parenDepth == 0 && bracketDepth == 0 {
					atStmtStart = true
				}
			}
			i += sz
			continue
		}

		c := src[i]

		// Single-line comment // ... <LineTerminator>
		if c == '/' && i+1 < n && src[i+1] == '/' {
			i += 2
			for i < n {
				r, sz := utf8.DecodeRune(src[i:])
				if isJSLineTerminator(r) {
					i += sz
					if braceDepth == 0 && parenDepth == 0 && bracketDepth == 0 {
						atStmtStart = true
					}
					break
				}
				i += sz
			}
			continue
		}

		// Multi-line comment /* ... */
		if c == '/' && i+1 < n && src[i+1] == '*' {
			end, sawNL, ok := skipJSBlockComment(src, i)
			if !ok {
				return nil, &UpstreamError{Message: fmt.Sprintf("IGN viewer JS ended with unterminated block comment while searching for %s", varName)}
			}
			if sawNL && braceDepth == 0 && parenDepth == 0 && bracketDepth == 0 {
				atStmtStart = true
			}
			i = end
			continue
		}

		// Regex literal /pattern/flags when in expression-start context.
		if c == '/' && canStartRegex {
			end, ok := skipJSRegexLiteral(src, i)
			if !ok {
				return nil, &UpstreamError{Message: fmt.Sprintf("IGN viewer JS contained unterminated regex literal while searching for %s", varName)}
			}
			i = end
			atStmtStart = false
			canStartRegex = false
			continue
		}

		// Single or double quoted JS string literal.
		if c == '"' || c == '\'' {
			end, ok := skipJSQuotedString(src, i)
			if !ok {
				return nil, &UpstreamError{Message: fmt.Sprintf("IGN viewer JS contained unterminated string literal while searching for %s", varName)}
			}
			i = end
			atStmtStart = false
			canStartRegex = false
			continue
		}

		// Template literal `...${...}...` with nested expression support.
		if c == '`' {
			end, ok := skipJSTemplateLiteral(src, i, 0)
			if !ok {
				return nil, &UpstreamError{Message: fmt.Sprintf("IGN viewer JS contained unterminated template literal while searching for %s", varName)}
			}
			i = end
			atStmtStart = false
			canStartRegex = false
			continue
		}

		// Identifier or keyword.
		if isIdentStart(c) {
			start := i
			i++
			for i < n && isIdentPart(src[i]) {
				i++
			}
			word := string(src[start:i])

			if atStmtStart && braceDepth == 0 && parenDepth == 0 && bracketDepth == 0 &&
				(word == "var" || word == "let" || word == "const") {
				j, _, ok := skipJSWSAndComments(src, i)
				if !ok {
					return nil, &UpstreamError{Message: fmt.Sprintf("IGN viewer JS contained unterminated comment after %s", word)}
				}
				if j < n && isIdentStart(src[j]) {
					nameStart := j
					j++
					for j < n && isIdentPart(src[j]) {
						j++
					}
					ident := string(src[nameStart:j])
					if ident == varName {
						j, _, ok = skipJSWSAndComments(src, j)
						if !ok {
							return nil, &UpstreamError{Message: fmt.Sprintf("IGN viewer JS contained unterminated comment after %s", varName)}
						}
						if j < n && src[j] == '=' && (j+1 >= n || src[j+1] != '=') {
							j++
							j, _, ok = skipJSWSAndComments(src, j)
							if !ok {
								return nil, &UpstreamError{Message: fmt.Sprintf("IGN viewer JS contained unterminated comment in %s", varName)}
							}
							if j >= n || src[j] != '{' {
								return nil, &UpstreamError{Message: fmt.Sprintf("IGN viewer variable %s is not assigned a JSON object", varName)}
							}
							objEnd, ok := scanBalancedJSONObject(src, j)
							if !ok {
								return nil, &UpstreamError{Message: fmt.Sprintf("IGN viewer variable %s contains an unterminated JSON object", varName)}
							}
							if err := verifyCleanAssignmentTerminator(src, objEnd, varName); err != nil {
								return nil, err
							}
							raw := bytes.TrimSpace(src[j:objEnd])
							if !json.Valid(raw) {
								return nil, &UpstreamError{Message: fmt.Sprintf("IGN viewer variable %s does not contain valid JSON", varName)}
							}
							return raw, nil
						}
					}
				}
			}

			atStmtStart = false
			canStartRegex = isRegexPrecedingKeyword(word)
			continue
		}

		// Punctuation and operators.
		switch c {
		case '{':
			braceDepth++
			atStmtStart = false
			canStartRegex = true
		case '}':
			if braceDepth > 0 {
				braceDepth--
			}
			atStmtStart = braceDepth == 0 && parenDepth == 0 && bracketDepth == 0
			canStartRegex = true
		case '(':
			parenDepth++
			atStmtStart = false
			canStartRegex = true
		case ')':
			if parenDepth > 0 {
				parenDepth--
			}
			atStmtStart = false
			canStartRegex = false
		case '[':
			bracketDepth++
			atStmtStart = false
			canStartRegex = true
		case ']':
			if bracketDepth > 0 {
				bracketDepth--
			}
			atStmtStart = false
			canStartRegex = false
		case ';':
			atStmtStart = braceDepth == 0 && parenDepth == 0 && bracketDepth == 0
			canStartRegex = true
		case '=', ',', ':', '!', '?', '&', '|', '^', '~', '+', '-', '*', '%', '<', '>':
			atStmtStart = false
			canStartRegex = true
		default:
			atStmtStart = false
			canStartRegex = false
		}
		i++
	}
	return nil, &UpstreamError{Message: fmt.Sprintf("IGN viewer JS did not contain variable %s", varName)}
}

func verifyCleanAssignmentTerminator(src []byte, pos int, varName string) error {
	n := len(src)
	next, sawNL, ok := skipJSWSAndComments(src, pos)
	if !ok {
		return &UpstreamError{Message: fmt.Sprintf("IGN viewer variable %s followed by unterminated comment", varName)}
	}
	if next >= n {
		return nil
	}
	ch := src[next]
	if ch == ';' {
		return nil
	}
	// If no line terminator appeared before the next token (e.g. `var x = {...} && null`), reject.
	if !sawNL {
		return &UpstreamError{Message: fmt.Sprintf("IGN viewer variable %s assignment is followed by unexpected token", varName)}
	}
	// Even across a line break, reject binary/postfix continuation operators (`&&`, `||`, `.`, `[`, `?`, etc.).
	switch ch {
	case '&', '|', '?', '.', '[', '(', '+', '-', '*', '/', '%', '=', '!', '<', '>', '^', ',':
		return &UpstreamError{Message: fmt.Sprintf("IGN viewer variable %s assignment continues as compound expression", varName)}
	}
	return nil
}

func isJSLineTerminator(r rune) bool {
	return r == '\n' || r == '\r' || r == 0x2028 || r == 0x2029
}

func isJSWhitespaceOrLineTerm(r rune) bool {
	return isJSLineTerminator(r) || r == ' ' || r == '\t' || r == '\v' || r == '\f' || r == 0xfeff || unicode.IsSpace(r)
}

func isRegexPrecedingKeyword(word string) bool {
	switch word {
	case "return", "case", "throw", "typeof", "void", "delete", "in", "instanceof", "of", "new", "yield", "await", "else", "do":
		return true
	default:
		return false
	}
}

func isIdentStart(c byte) bool {
	return (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || c == '_' || c == '$'
}

func isIdentPart(c byte) bool {
	return isIdentStart(c) || (c >= '0' && c <= '9')
}

func skipJSBlockComment(src []byte, start int) (end int, sawNL bool, ok bool) {
	i := start + 2
	n := len(src)
	for i < n {
		if src[i] == '*' && i+1 < n && src[i+1] == '/' {
			return i + 2, sawNL, true
		}
		r, sz := utf8.DecodeRune(src[i:])
		if isJSLineTerminator(r) {
			sawNL = true
		}
		i += sz
	}
	return n, sawNL, false
}

func skipJSWSAndComments(src []byte, i int) (next int, sawNL bool, ok bool) {
	n := len(src)
	for i < n {
		r, sz := utf8.DecodeRune(src[i:])
		if isJSWhitespaceOrLineTerm(r) {
			if isJSLineTerminator(r) {
				sawNL = true
			}
			i += sz
			continue
		}
		if src[i] == '/' && i+1 < n && src[i+1] == '/' {
			i += 2
			for i < n {
				cr, csz := utf8.DecodeRune(src[i:])
				if isJSLineTerminator(cr) {
					sawNL = true
					i += csz
					break
				}
				i += csz
			}
			continue
		}
		if src[i] == '/' && i+1 < n && src[i+1] == '*' {
			end, blockNL, closed := skipJSBlockComment(src, i)
			if !closed {
				return n, sawNL, false
			}
			if blockNL {
				sawNL = true
			}
			i = end
			continue
		}
		break
	}
	return i, sawNL, true
}

func skipJSQuotedString(src []byte, start int) (int, bool) {
	quote := src[start]
	i := start + 1
	n := len(src)
	for i < n {
		c := src[i]
		if c == '\\' {
			if i+1 >= n {
				return n, false
			}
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

func skipJSRegexLiteral(src []byte, start int) (int, bool) {
	i := start + 1
	n := len(src)
	inClass := false
	for i < n {
		c := src[i]
		if c == '\\' {
			if i+1 >= n {
				return n, false
			}
			i += 2
			continue
		}
		r, sz := utf8.DecodeRune(src[i:])
		if isJSLineTerminator(r) {
			return n, false
		}
		if c == '[' {
			inClass = true
		} else if c == ']' {
			inClass = false
		} else if c == '/' && !inClass {
			i++
			for i < n && isIdentPart(src[i]) {
				i++
			}
			return i, true
		}
		i += sz
	}
	return n, false
}

func skipJSTemplateLiteral(src []byte, start int, depth int) (int, bool) {
	if depth > 64 {
		return len(src), false
	}
	i := start + 1
	n := len(src)
	for i < n {
		c := src[i]
		if c == '\\' {
			if i+1 >= n {
				return n, false
			}
			i += 2
			continue
		}
		if c == '`' {
			return i + 1, true
		}
		if c == '$' && i+1 < n && src[i+1] == '{' {
			i += 2
			exprDepth := 1
			exprCanRegex := true
			for i < n && exprDepth > 0 {
				if r, sz := utf8.DecodeRune(src[i:]); isJSWhitespaceOrLineTerm(r) {
					i += sz
					continue
				}
				ec := src[i]
				if ec == '/' && i+1 < n && src[i+1] == '/' {
					i += 2
					for i < n {
						cr, csz := utf8.DecodeRune(src[i:])
						if isJSLineTerminator(cr) {
							i += csz
							break
						}
						i += csz
					}
					continue
				}
				if ec == '/' && i+1 < n && src[i+1] == '*' {
					end, _, ok := skipJSBlockComment(src, i)
					if !ok {
						return n, false
					}
					i = end
					continue
				}
				if ec == '/' && exprCanRegex {
					end, ok := skipJSRegexLiteral(src, i)
					if !ok {
						return n, false
					}
					i = end
					exprCanRegex = false
					continue
				}
				if ec == '"' || ec == '\'' {
					end, ok := skipJSQuotedString(src, i)
					if !ok {
						return n, false
					}
					i = end
					exprCanRegex = false
					continue
				}
				if ec == '`' {
					end, ok := skipJSTemplateLiteral(src, i, depth+1)
					if !ok {
						return n, false
					}
					i = end
					exprCanRegex = false
					continue
				}
				switch ec {
				case '{':
					exprDepth++
					exprCanRegex = true
				case '}':
					exprDepth--
					exprCanRegex = false
				case '(', '[', '=', ',', ';', ':', '!', '?', '&', '|', '+', '-', '*', '%', '<', '>':
					exprCanRegex = true
				default:
					exprCanRegex = false
				}
				i++
			}
			if exprDepth != 0 {
				return n, false
			}
			continue
		}
		i++
	}
	return n, false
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

// parseObjectStrictKnownKeys parses a JSON object, rejecting exact duplicates OR
// case-insensitive aliases of any recognized key in knownLower, while keeping unknown keys forward-compatible.
func parseObjectStrictKnownKeys(raw []byte, knownLower map[string]bool) (map[string]json.RawMessage, error) {
	dec := json.NewDecoder(bytes.NewReader(raw))
	tok, err := dec.Token()
	if err != nil {
		return nil, err
	}
	if delim, ok := tok.(json.Delim); !ok || delim != '{' {
		return nil, errors.New("expected JSON object")
	}
	out := make(map[string]json.RawMessage)
	seenKnown := make(map[string]bool, len(knownLower))
	for dec.More() {
		keyTok, err := dec.Token()
		if err != nil {
			return nil, err
		}
		key, ok := keyTok.(string)
		if !ok {
			return nil, errors.New("expected object key")
		}
		var val json.RawMessage
		if err := dec.Decode(&val); err != nil {
			return nil, err
		}
		lower := strings.ToLower(key)
		if knownLower[lower] {
			if seenKnown[lower] {
				return nil, fmt.Errorf("ambiguous duplicate or case-aliased field %q", key)
			}
			if key != lower {
				return nil, fmt.Errorf("unexpected field casing %q (expected %q)", key, lower)
			}
			seenKnown[lower] = true
			out[lower] = val
		}
	}
	endTok, err := dec.Token()
	if err != nil {
		return nil, err
	}
	if delim, ok := endTok.(json.Delim); !ok || delim != '}' {
		return nil, errors.New("unterminated JSON object")
	}
	var trailing any
	if err := dec.Decode(&trailing); err != io.EOF {
		return nil, errors.New("unexpected trailing tokens")
	}
	return out, nil
}

var (
	knownFeatureKeys = map[string]bool{
		"type": true, "geometry": true, "properties": true,
	}
	knownGeometryKeys = map[string]bool{
		"type": true, "coordinates": true,
	}
	knownPropertyKeys = map[string]bool{
		"evid": true, "typeplot": true, "mag": true, "magtype": true,
		"intensidad": true, "depth": true, "fecha": true, "fechalocal": true,
		"loc": true, "tipoint": true, "onda": true, "zona": true,
	}
)

type parsedDatasetResult struct {
	events       []Event
	warnings     []string
	skippedEvIDs map[string]struct{}
}

// ParseGeoJSONDataset streams, strictly validates, deduplicates, and normalizes one IGN GeoJSON FeatureCollection.
func ParseGeoJSONDataset(rawJSON []byte, dataset string) ([]Event, []string, error) {
	res, err := parseGeoJSONDatasetDetailed(rawJSON, dataset)
	if err != nil {
		return nil, nil, err
	}
	return res.events, res.warnings, nil
}

func parseGeoJSONDatasetDetailed(rawJSON []byte, dataset string) (parsedDatasetResult, error) {
	dec := json.NewDecoder(bytes.NewReader(rawJSON))
	tok, err := dec.Token()
	if err != nil {
		return parsedDatasetResult{}, &UpstreamError{Message: fmt.Sprintf("IGN dataset %s contained invalid JSON", dataset)}
	}
	if delim, ok := tok.(json.Delim); !ok || delim != '{' {
		return parsedDatasetResult{}, &UpstreamError{Message: fmt.Sprintf("IGN dataset %s must be a GeoJSON object", dataset)}
	}

	var (
		hasType      bool
		fcType       string
		hasFeatures  bool
		rawCount     int
		skipped      int
		events       []Event
		skippedEvIDs = make(map[string]struct{})
	)

	for dec.More() {
		keyTok, err := dec.Token()
		if err != nil {
			return parsedDatasetResult{}, &UpstreamError{Message: fmt.Sprintf("IGN dataset %s contained invalid GeoJSON schema", dataset)}
		}
		key, ok := keyTok.(string)
		if !ok {
			return parsedDatasetResult{}, &UpstreamError{Message: fmt.Sprintf("IGN dataset %s contained invalid GeoJSON key", dataset)}
		}
		lower := strings.ToLower(key)
		switch lower {
		case "type":
			if hasType || key != "type" {
				return parsedDatasetResult{}, &UpstreamError{Message: fmt.Sprintf("IGN dataset %s contained ambiguous or duplicate type field", dataset)}
			}
			hasType = true
			var rawType json.RawMessage
			if err := dec.Decode(&rawType); err != nil {
				return parsedDatasetResult{}, &UpstreamError{Message: fmt.Sprintf("IGN dataset %s contained invalid type field", dataset)}
			}
			if err := decodeStrictJSONString(rawType, &fcType); err != nil {
				return parsedDatasetResult{}, &UpstreamError{Message: fmt.Sprintf("IGN dataset %s type must be a string", dataset)}
			}
		case "features":
			if hasFeatures || key != "features" {
				return parsedDatasetResult{}, &UpstreamError{Message: fmt.Sprintf("IGN dataset %s contained ambiguous or duplicate features field", dataset)}
			}
			hasFeatures = true
			arrTok, err := dec.Token()
			if err != nil {
				return parsedDatasetResult{}, &UpstreamError{Message: fmt.Sprintf("IGN dataset %s features must be a JSON array", dataset)}
			}
			if delim, ok := arrTok.(json.Delim); !ok || delim != '[' {
				return parsedDatasetResult{}, &UpstreamError{Message: fmt.Sprintf("IGN dataset %s features must be a non-null JSON array", dataset)}
			}
			for dec.More() {
				rawCount++
				if rawCount > maxDatasetRecords {
					return parsedDatasetResult{}, &UpstreamError{Message: fmt.Sprintf("IGN dataset %s exceeded %d-record safety limit", dataset, maxDatasetRecords)}
				}
				var rawFeat json.RawMessage
				if err := dec.Decode(&rawFeat); err != nil {
					return parsedDatasetResult{}, &UpstreamError{Message: fmt.Sprintf("IGN dataset %s contained malformed feature entry", dataset)}
				}
				ev, skippedID, schemaErr, ok := normalizeRawFeature(rawFeat, dataset)
				if schemaErr != nil {
					return parsedDatasetResult{}, &UpstreamError{Message: fmt.Sprintf("IGN dataset %s schema error: %s", dataset, schemaErr.Error())}
				}
				if !ok {
					skipped++
					if skippedID != "" {
						skippedEvIDs[strings.ToLower(skippedID)] = struct{}{}
					}
					continue
				}
				events = append(events, ev)
			}
			endArr, err := dec.Token()
			if err != nil {
				return parsedDatasetResult{}, &UpstreamError{Message: fmt.Sprintf("IGN dataset %s contained unterminated features array", dataset)}
			}
			if delim, ok := endArr.(json.Delim); !ok || delim != ']' {
				return parsedDatasetResult{}, &UpstreamError{Message: fmt.Sprintf("IGN dataset %s contained malformed features array terminator", dataset)}
			}
		default:
			// Forward-compatible unknown top-level GeoJSON fields (e.g. bbox, crs, name).
			var discard json.RawMessage
			if err := dec.Decode(&discard); err != nil {
				return parsedDatasetResult{}, &UpstreamError{Message: fmt.Sprintf("IGN dataset %s contained malformed field %q", dataset, key)}
			}
		}
	}

	endObj, err := dec.Token()
	if err != nil {
		return parsedDatasetResult{}, &UpstreamError{Message: fmt.Sprintf("IGN dataset %s contained unterminated FeatureCollection", dataset)}
	}
	if delim, ok := endObj.(json.Delim); !ok || delim != '}' {
		return parsedDatasetResult{}, &UpstreamError{Message: fmt.Sprintf("IGN dataset %s contained invalid terminator", dataset)}
	}
	var trailing any
	if err := dec.Decode(&trailing); err != io.EOF {
		return parsedDatasetResult{}, &UpstreamError{Message: fmt.Sprintf("IGN dataset %s contained trailing data", dataset)}
	}

	if !hasType || fcType != "FeatureCollection" {
		return parsedDatasetResult{}, &UpstreamError{Message: fmt.Sprintf("IGN dataset %s was not a GeoJSON FeatureCollection", dataset)}
	}
	if !hasFeatures {
		return parsedDatasetResult{}, &UpstreamError{Message: fmt.Sprintf("IGN dataset %s was missing required features array", dataset)}
	}
	if rawCount > 0 && len(events) == 0 {
		return parsedDatasetResult{}, &UpstreamError{Message: fmt.Sprintf("IGN dataset %s contained %d feature(s) but none were usable", dataset, rawCount)}
	}

	events, dupWarns := deduplicateEvents(events, dataset)
	var warnings []string
	if skipped > 0 {
		warnings = append(warnings, fmt.Sprintf("skipped %d malformed upstream feature(s) in dataset %s", skipped, dataset))
	}
	warnings = append(warnings, dupWarns...)
	sortEventsByTimeDesc(events)

	return parsedDatasetResult{
		events:       events,
		warnings:     warnings,
		skippedEvIDs: skippedEvIDs,
	}, nil
}

func decodeStrictJSONString(raw json.RawMessage, dst *string) error {
	trimmed := trimJSONWhitespace(raw)
	if len(trimmed) == 0 || trimmed[0] != '"' {
		return errors.New("expected JSON string")
	}
	return json.Unmarshal(trimmed, dst)
}

func decodeOptionalJSONString(raw json.RawMessage) (string, bool) {
	trimmed := trimJSONWhitespace(raw)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		return "", true
	}
	if trimmed[0] != '"' {
		return "", false
	}
	var s string
	if err := json.Unmarshal(trimmed, &s); err != nil {
		return "", false
	}
	return s, true
}

func normalizeRawFeature(rawFeat json.RawMessage, dataset string) (ev Event, skippedID string, schemaErr error, ok bool) {
	trimmed := trimJSONWhitespace(rawFeat)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) || trimmed[0] != '{' {
		return Event{}, "", nil, false
	}
	featFields, err := parseObjectStrictKnownKeys(trimmed, knownFeatureKeys)
	if err != nil {
		return Event{}, "", err, false
	}

	// Parse properties first (if present) so we can track skippedID even if geometry/type fails.
	var propFields map[string]json.RawMessage
	if rawProps, exists := featFields["properties"]; exists {
		tp := trimJSONWhitespace(rawProps)
		if len(tp) > 0 && tp[0] == '{' {
			pf, err := parseObjectStrictKnownKeys(tp, knownPropertyKeys)
			if err != nil {
				return Event{}, "", err, false
			}
			propFields = pf
			if rawEvID, hasEv := propFields["evid"]; hasEv {
				if idStr, validStr := decodeOptionalJSONString(rawEvID); validStr {
					if cleanID, err := ValidateEventID(idStr); err == nil {
						skippedID = cleanID
					}
				}
			}
		}
	}

	// Validate feature type == "Feature" (M01).
	var featType string
	if rawType, exists := featFields["type"]; !exists || decodeStrictJSONString(rawType, &featType) != nil || featType != "Feature" {
		return Event{}, skippedID, nil, false
	}

	if propFields == nil {
		return Event{}, skippedID, nil, false
	}
	if skippedID == "" {
		return Event{}, "", nil, false
	}

	// Validate geometry == Point with non-null strict decimal coordinates [lon, lat] (H03, M11, L02).
	rawGeom, hasGeom := featFields["geometry"]
	if !hasGeom {
		return Event{}, skippedID, nil, false
	}
	tg := trimJSONWhitespace(rawGeom)
	if len(tg) == 0 || tg[0] != '{' {
		return Event{}, skippedID, nil, false
	}
	geomFields, err := parseObjectStrictKnownKeys(tg, knownGeometryKeys)
	if err != nil {
		return Event{}, skippedID, err, false
	}
	var geomType string
	if rawGT, exists := geomFields["type"]; !exists || decodeStrictJSONString(rawGT, &geomType) != nil || geomType != "Point" {
		return Event{}, skippedID, nil, false
	}
	rawCoords, hasCoords := geomFields["coordinates"]
	if !hasCoords {
		return Event{}, skippedID, nil, false
	}
	tc := trimJSONWhitespace(rawCoords)
	if len(tc) == 0 || tc[0] != '[' {
		return Event{}, skippedID, nil, false
	}
	var coordTokens []json.RawMessage
	if err := json.Unmarshal(tc, &coordTokens); err != nil || len(coordTokens) < 2 {
		return Event{}, skippedID, nil, false
	}
	lon, errLon := parseStrictJSONCoord(coordTokens[0], MinLonRat, MaxLonRat)
	lat, errLat := parseStrictJSONCoord(coordTokens[1], MinLatRat, MaxLatRat)
	if errLon != nil || errLat != nil {
		return Event{}, skippedID, nil, false
	}

	// Parse UTC timestamp and enforce RFC 3339 4-digit year bounds (L03).
	fechaRaw, _ := decodeOptionalJSONString(propFields["fecha"])
	utcTime, okTime := parseIGNUTCTimestamp(fechaRaw)
	if !okTime {
		return Event{}, skippedID, nil, false
	}
	timeUTCStr, okFmt := formatRFC3339Bounded(utcTime)
	if !okFmt {
		return Event{}, skippedID, nil, false
	}

	var notes []string
	fechaLocalRaw, _ := decodeOptionalJSONString(propFields["fechalocal"])
	tz, localRFC3339, localNote := resolveLocalTime(utcTime, fechaLocalRaw, dataset, lat, lon)
	if localNote != "" {
		notes = append(notes, localNote)
	}

	mag, magNote := parseFlexibleBoundedDecimal(propFields["mag"], MinMagRat, MaxMagRat)
	if magNote != "" {
		notes = append(notes, "invalid_magnitude_omitted")
	}
	depth, depthNote := parseFlexibleBoundedDecimal(propFields["depth"], MinDepthRat, MaxDepthRat)
	if depthNote != "" {
		notes = append(notes, "invalid_depth_omitted")
	}
	typePlot := parseFlexibleInt(propFields["typeplot"])

	ondaRaw, _ := decodeOptionalJSONString(propFields["onda"])
	signalURL, sigNote := sanitizeHTTPURL(ondaRaw, "invalid_signal_url_omitted")
	if sigNote != "" {
		notes = append(notes, sigNote)
	}

	magTypeRaw, _ := decodeOptionalJSONString(propFields["magtype"])
	locRaw, _ := decodeOptionalJSONString(propFields["loc"])
	intRaw, _ := decodeOptionalJSONString(propFields["intensidad"])
	tipoIntRaw, _ := decodeOptionalJSONString(propFields["tipoint"])
	zonaRaw, _ := decodeOptionalJSONString(propFields["zona"])

	magType := cleanOptionalText(magTypeRaw)
	if mag == nil {
		magType = ""
	}
	intensity := cleanOptionalText(intRaw)
	intensityType := cleanOptionalText(tipoIntRaw)
	if intensity == "" {
		intensityType = ""
	}

	return Event{
		EventID:       skippedID,
		Dataset:       dataset,
		TimeUTC:       timeUTCStr,
		TimeLocal:     localRFC3339,
		Timezone:      tz,
		Latitude:      lat,
		Longitude:     lon,
		DepthKm:       depth,
		Magnitude:     mag,
		MagnitudeType: magType,
		Location:      strings.TrimSpace(locRaw),
		Intensity:     intensity,
		IntensityType: intensityType,
		Zone:          cleanOptionalText(zonaRaw),
		TypePlot:      typePlot,
		SignalURL:     signalURL,
		QualityNotes:  notes,
		parsedUTC:     utcTime,
	}, "", nil, true
}

func parseStrictJSONCoord(raw json.RawMessage, minRat, maxRat *big.Rat) (float64, error) {
	trimmed := trimJSONWhitespace(raw)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) || trimmed[0] == '"' {
		return 0, errors.New("coordinate must be a non-null JSON number")
	}
	return ParseBoundedDecimal(string(trimmed), minRat, maxRat, false)
}

func cleanOptionalText(s string) string {
	t := strings.TrimSpace(s)
	if t == "" || strings.EqualFold(t, "null") {
		return ""
	}
	return t
}

func formatRFC3339Bounded(t time.Time) (string, bool) {
	y := t.Year()
	if y < 1 || y > 9999 {
		return "", false
	}
	if t.Nanosecond() != 0 {
		return t.Format(time.RFC3339Nano), true
	}
	return t.Format(time.RFC3339), true
}

func parseIGNUTCTimestamp(raw string) (time.Time, bool) {
	s := strings.TrimSpace(raw)
	if s == "" {
		return time.Time{}, false
	}
	for _, layout := range []string{
		"2006-01-02 15:04:05",
		"2006-01-02 15:04:05.999999999",
		"2006/01/02 15:04:05",
		"2006/01/02 15:04:05.999999999",
		time.RFC3339Nano,
	} {
		if t, err := time.ParseInLocation(layout, s, time.UTC); err == nil {
			utc := t.UTC()
			if utc.Year() < 1 || utc.Year() > 9999 {
				return time.Time{}, false
			}
			return utc, true
		}
	}
	return time.Time{}, false
}

func isCanaryCoordinates(lat, lon float64) bool {
	return lat >= 26.0 && lat <= 31.5 && lon >= -20.0 && lon <= -12.0
}

func isMadridRegionCoordinates(lat, lon float64) bool {
	return lat >= 31.5 && lat <= 46.0 && lon >= -20.0 && lon <= 8.0
}

func geographicSpanishZone(lat, lon float64) (string, *time.Location, bool) {
	if isCanaryCoordinates(lat, lon) {
		return tzCanary, locCanary, true
	}
	if isMadridRegionCoordinates(lat, lon) {
		return tzMadrid, locMadrid, true
	}
	return "", nil, false
}

// resolveLocalTime applies one consistent geographic timezone policy across all sources,
// independent of dataset membership (M09). It distinguishes the known 1999-01-01 sentinel
// from invalid or conflicting wall times, never invents Spanish local time for foreign/Antarctic
// events, and enforces RFC 3339 4-digit year bounds on final local timestamps (L03).
func resolveLocalTime(utcTime time.Time, rawLocal, dataset string, lat, lon float64) (tz string, localRFC3339 string, note string) {
	trimmed := strings.TrimSpace(rawLocal)
	normalized := strings.ReplaceAll(trimmed, "/", "-")
	isSentinel := normalized == knownLocalTimeSentinel

	// Antarctica and World datasets never carry Spanish local time.
	if dataset == DatasetAntarctica || dataset == DatasetWorld {
		if isSentinel {
			return "UTC", "", "upstream_local_time_sentinel_ignored"
		}
		if trimmed != "" {
			return "UTC", "", "upstream_local_time_ignored_outside_spain"
		}
		return "UTC", "", ""
	}

	expectedTZ, expectedLoc, inSpanishRegion := geographicSpanishZone(lat, lon)
	if !inSpanishRegion {
		if isSentinel {
			return "UTC", "", "upstream_local_time_sentinel_ignored"
		}
		if trimmed != "" {
			return "UTC", "", "upstream_local_time_ignored_outside_spain"
		}
		return "UTC", "", ""
	}

	derivedLocal := utcTime.In(expectedLoc)
	derivedRFC, okDerived := formatRFC3339Bounded(derivedLocal)
	if !okDerived {
		return "UTC", "", "local_time_year_out_of_rfc3339_range"
	}

	if trimmed == "" {
		return expectedTZ, derivedRFC, ""
	}
	if isSentinel {
		return expectedTZ, derivedRFC, "upstream_local_time_sentinel_replaced"
	}

	// Validate upstream wall-clock syntax and check consistency with expected geographic zone.
	parsedWall, okWall := parseIGNWallClock(normalized)
	if !okWall {
		return expectedTZ, derivedRFC, "invalid_upstream_local_time"
	}
	expectedWall := derivedLocal.Truncate(time.Second).Format("2006-01-02 15:04:05")
	if parsedWall.Truncate(time.Second).Format("2006-01-02 15:04:05") == expectedWall {
		return expectedTZ, derivedRFC, ""
	}
	return expectedTZ, derivedRFC, "conflicting_upstream_local_time"
}

func parseIGNWallClock(s string) (time.Time, bool) {
	for _, layout := range []string{
		"2006-01-02 15:04:05",
		"2006-01-02 15:04:05.999999999",
	} {
		if t, err := time.Parse(layout, s); err == nil {
			if t.Year() < 1 || t.Year() > 9999 {
				return time.Time{}, false
			}
			return t, true
		}
	}
	return time.Time{}, false
}

func parseFlexibleBoundedDecimal(raw json.RawMessage, minRat, maxRat *big.Rat) (*float64, string) {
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
	f, err := ParseBoundedDecimal(s, minRat, maxRat, false)
	if err != nil {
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
	n, err := ParseStrictBase10Int(s)
	if err != nil {
		return nil
	}
	return &n
}

// sanitizeHTTPURL strictly validates published http/https URLs (L04):
// requires nonempty hostname, valid optional port (1..65535), no userinfo,
// no whitespace, and no C0/C1/BiDi/line-separator control characters.
func sanitizeHTTPURL(raw, invalidNote string) (string, string) {
	s := strings.TrimSpace(raw)
	if s == "" {
		return "", ""
	}
	for _, r := range s {
		if unicode.IsSpace(r) || isDisplayOrControlRune(r) {
			return "", invalidNote
		}
	}
	u, err := url.Parse(s)
	if err != nil {
		return "", invalidNote
	}
	if u.Scheme != "http" && u.Scheme != "https" {
		return "", invalidNote
	}
	if u.User != nil {
		return "", invalidNote
	}
	if u.Host == "" || strings.HasSuffix(u.Host, ":") {
		return "", invalidNote
	}
	if strings.Count(u.Host, ":") > 1 && !strings.HasPrefix(u.Host, "[") {
		return "", invalidNote
	}
	if u.Hostname() == "" {
		return "", invalidNote
	}
	if port := u.Port(); port != "" {
		p, err := ParseStrictBase10Int(port)
		if err != nil || p < 1 || p > 65535 {
			return "", invalidNote
		}
	}
	return u.String(), ""
}

type rssItem struct {
	Title       string `xml:"title"`
	Link        string `xml:"link"`
	Description string `xml:"description"`
	GUID        string `xml:"guid"`
	GeoLat      string `xml:"http://www.w3.org/2003/01/geo/wgs84_pos# lat"`
	GeoLong     string `xml:"http://www.w3.org/2003/01/geo/wgs84_pos# long"`
}

// ParseGeoRSS streams and strictly validates IGN's official 10-day GeoRSS XML feed through EOF (M02, M03).
func ParseGeoRSS(body []byte) ([]Event, []string, error) {
	res, err := parseGeoRSSDetailed(body)
	if err != nil {
		return nil, nil, err
	}
	return res.events, res.warnings, nil
}

func parseGeoRSSDetailed(body []byte) (parsedDatasetResult, error) {
	dec := xml.NewDecoder(bytes.NewReader(body))
	var (
		seenRoot     bool
		channelCount int
		rawItemCount int
		skipped      int
		events       []Event
		skippedEvIDs = make(map[string]struct{})
	)

	for {
		tok, err := dec.Token()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return parsedDatasetResult{}, &UpstreamError{Message: "IGN GeoRSS feed returned malformed XML"}
		}
		switch t := tok.(type) {
		case xml.ProcInst, xml.Comment, xml.Directive:
			continue
		case xml.CharData:
			if len(bytes.TrimSpace(t)) > 0 {
				return parsedDatasetResult{}, &UpstreamError{Message: "IGN GeoRSS feed contained unexpected text outside <rss>"}
			}
		case xml.StartElement:
			if seenRoot {
				return parsedDatasetResult{}, &UpstreamError{Message: "IGN GeoRSS feed contained multiple root elements"}
			}
			if t.Name.Local != "rss" || t.Name.Space != "" {
				return parsedDatasetResult{}, &UpstreamError{Message: "IGN GeoRSS feed did not contain an <rss> root element"}
			}
			seenRoot = true
			if err := parseRSSRoot(dec, &channelCount, &rawItemCount, &skipped, &events, skippedEvIDs); err != nil {
				return parsedDatasetResult{}, err
			}
		default:
			return parsedDatasetResult{}, &UpstreamError{Message: "IGN GeoRSS feed contained unexpected XML token"}
		}
	}

	if !seenRoot {
		return parsedDatasetResult{}, &UpstreamError{Message: "IGN GeoRSS feed did not contain an <rss> root element"}
	}
	if channelCount != 1 {
		return parsedDatasetResult{}, &UpstreamError{Message: fmt.Sprintf("IGN GeoRSS feed must contain exactly one <channel> element (found %d)", channelCount)}
	}
	if rawItemCount > 0 && len(events) == 0 {
		return parsedDatasetResult{}, &UpstreamError{Message: fmt.Sprintf("IGN GeoRSS feed contained %d item(s) but none were usable", rawItemCount)}
	}

	events, dupWarns := deduplicateEvents(events, DatasetFeed)

	parsedMagCount := 0
	unparsedDescCount := 0
	for _, ev := range events {
		if ev.Magnitude != nil {
			parsedMagCount++
		}
		if hasQualityNote(ev.QualityNotes, "unexpected_rss_description_format") {
			unparsedDescCount++
		}
	}
	if len(events) > 0 && parsedMagCount == 0 {
		return parsedDatasetResult{}, &UpstreamError{Message: fmt.Sprintf("IGN GeoRSS feed contained %d item(s) but none had a parseable magnitude in <description> (upstream format may have changed)", len(events))}
	}

	var warnings []string
	if skipped > 0 {
		warnings = append(warnings, fmt.Sprintf("skipped %d malformed upstream GeoRSS item(s)", skipped))
	}
	if unparsedDescCount > 0 {
		warnings = append(warnings, fmt.Sprintf("%d GeoRSS item(s) had unexpected <description> format (missing or unparseable magnitude/location)", unparsedDescCount))
	}
	warnings = append(warnings, dupWarns...)
	sortEventsByTimeDesc(events)

	return parsedDatasetResult{
		events:       events,
		warnings:     warnings,
		skippedEvIDs: skippedEvIDs,
	}, nil
}

func parseRSSRoot(dec *xml.Decoder, channelCount, rawItemCount, skipped *int, events *[]Event, skippedEvIDs map[string]struct{}) error {
	for {
		tok, err := dec.Token()
		if err != nil {
			return &UpstreamError{Message: "IGN GeoRSS feed contained unterminated <rss> element"}
		}
		switch t := tok.(type) {
		case xml.EndElement:
			return nil
		case xml.Comment, xml.ProcInst:
			continue
		case xml.CharData:
			if len(bytes.TrimSpace(t)) > 0 {
				return &UpstreamError{Message: "IGN GeoRSS feed contained unexpected character data inside <rss>"}
			}
		case xml.StartElement:
			if t.Name.Local == "channel" && t.Name.Space == "" {
				*channelCount++
				if *channelCount > 1 {
					return &UpstreamError{Message: "IGN GeoRSS feed contained multiple <channel> elements"}
				}
				if err := parseRSSChannel(dec, rawItemCount, skipped, events, skippedEvIDs); err != nil {
					return err
				}
			} else {
				if err := dec.Skip(); err != nil {
					return &UpstreamError{Message: "IGN GeoRSS feed contained malformed XML inside <rss>"}
				}
			}
		}
	}
}

func parseRSSChannel(dec *xml.Decoder, rawItemCount, skipped *int, events *[]Event, skippedEvIDs map[string]struct{}) error {
	for {
		tok, err := dec.Token()
		if err != nil {
			return &UpstreamError{Message: "IGN GeoRSS feed contained unterminated <channel> element"}
		}
		switch t := tok.(type) {
		case xml.EndElement:
			return nil
		case xml.Comment, xml.ProcInst, xml.CharData:
			continue
		case xml.StartElement:
			if t.Name.Local == "item" && t.Name.Space == "" {
				*rawItemCount++
				if *rawItemCount > maxDatasetRecords {
					return &UpstreamError{Message: fmt.Sprintf("IGN GeoRSS feed exceeded %d-item safety limit", maxDatasetRecords)}
				}
				var item rssItem
				if err := dec.DecodeElement(&item, &t); err != nil {
					return &UpstreamError{Message: "IGN GeoRSS feed contained malformed <item> element"}
				}
				ev, skippedID, ok := normalizeRSSItem(item)
				if !ok {
					*skipped++
					if skippedID != "" {
						skippedEvIDs[strings.ToLower(skippedID)] = struct{}{}
					}
					continue
				}
				*events = append(*events, ev)
			} else {
				if err := dec.Skip(); err != nil {
					return &UpstreamError{Message: "IGN GeoRSS feed contained malformed element inside <channel>"}
				}
			}
		}
	}
}

func normalizeRSSItem(item rssItem) (ev Event, skippedID string, ok bool) {
	link := strings.TrimSpace(item.Link)
	if link == "" {
		link = strings.TrimSpace(item.GUID)
	}

	rawEvID := extractEvIDFromURL(link)
	if rawEvID == "" {
		rawEvID = extractEvIDFromURL(item.GUID)
	}
	evid, errID := ValidateEventID(rawEvID)
	if errID != nil {
		return Event{}, "", false
	}

	lat, errLat := ParseBoundedDecimal(item.GeoLat, MinLatRat, MaxLatRat, false)
	lon, errLon := ParseBoundedDecimal(item.GeoLong, MinLonRat, MaxLonRat, false)
	if errLat != nil || errLon != nil {
		return Event{}, evid, false
	}

	utcTime, okTime := parseRSSTimestamp(item.Title, item.Description)
	if !okTime {
		return Event{}, evid, false
	}
	timeUTCStr, okFmt := formatRFC3339Bounded(utcTime)
	if !okFmt {
		return Event{}, evid, false
	}

	mag, magType, magInvalid, loc, descUnexpected := parseRSSDescription(item.Description)
	var notes []string
	if magInvalid {
		notes = append(notes, "invalid_magnitude_omitted")
	}
	if descUnexpected {
		notes = append(notes, "unexpected_rss_description_format")
	}

	detailURL, detailNote := sanitizeHTTPURL(link, "invalid_detail_url_omitted")
	if detailNote != "" {
		notes = append(notes, detailNote)
	}

	tz, localStr, localNote := resolveLocalTime(utcTime, "", DatasetFeed, lat, lon)
	if localNote != "" {
		notes = append(notes, localNote)
	}

	return Event{
		EventID:       evid,
		Dataset:       DatasetFeed,
		TimeUTC:       timeUTCStr,
		TimeLocal:     localStr,
		Timezone:      tz,
		Latitude:      lat,
		Longitude:     lon,
		Magnitude:     mag,
		MagnitudeType: magType,
		Location:      loc,
		DetailURL:     detailURL,
		QualityNotes:  notes,
		parsedUTC:     utcTime,
	}, "", true
}

func extractEvIDFromURL(raw string) string {
	u, err := url.Parse(strings.TrimSpace(raw))
	if err != nil {
		return ""
	}
	return u.Query().Get("evid")
}

func parseRSSTimestamp(title, desc string) (time.Time, bool) {
	candidates := make([]string, 0, 2)
	if idx := strings.Index(title, ":"); idx >= 0 {
		candidates = append(candidates, strings.TrimSpace(title[idx+1:]))
	}
	if idx := indexFoldASCII(desc, "en la fecha "); idx >= 0 {
		rest := desc[idx+len("en la fecha "):]
		if end := indexFoldASCII(rest, " en la siguiente"); end >= 0 {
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

// parseSpanishDateTimeUTC parses DD/MM/YYYY H:MM:SS or DD/MM/YYYY HH:MM:SS in UTC,
// requiring exact 4-digit year (0001..9999) and valid calendar fields while allowing single-digit hours.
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
	if len(dParts[0]) < 1 || len(dParts[0]) > 2 ||
		len(dParts[1]) < 1 || len(dParts[1]) > 2 ||
		len(dParts[2]) != 4 ||
		len(tParts[0]) < 1 || len(tParts[0]) > 2 ||
		len(tParts[1]) != 2 || len(tParts[2]) != 2 {
		return time.Time{}, false
	}
	day, e1 := parseDigits(dParts[0])
	month, e2 := parseDigits(dParts[1])
	year, e3 := parseDigits(dParts[2])
	hour, e4 := parseDigits(tParts[0])
	minute, e5 := parseDigits(tParts[1])
	sec, e6 := parseDigits(tParts[2])
	if !e1 || !e2 || !e3 || !e4 || !e5 || !e6 {
		return time.Time{}, false
	}
	if year < 1 || year > 9999 || month < 1 || month > 12 || day < 1 || day > 31 || hour < 0 || hour > 23 || minute < 0 || minute > 59 || sec < 0 || sec > 59 {
		return time.Time{}, false
	}
	t := time.Date(year, time.Month(month), day, hour, minute, sec, 0, time.UTC)
	if t.Year() != year || int(t.Month()) != month || t.Day() != day {
		return time.Time{}, false
	}
	return t, true
}

func parseDigits(s string) (int, bool) {
	if len(s) == 0 {
		return 0, false
	}
	v := 0
	for i := 0; i < len(s); i++ {
		if s[i] < '0' || s[i] > '9' {
			return 0, false
		}
		v = v*10 + int(s[i]-'0')
	}
	return v, true
}

// indexFoldASCII returns the byte index of the first ASCII case-insensitive match
// of asciiSub inside s, or -1 if absent. Because asciiSub is strictly ASCII, byte
// offsets into s are guaranteed valid even when s contains multi-byte UTF-8 runes.
func indexFoldASCII(s, asciiSub string) int {
	subLen := len(asciiSub)
	if subLen == 0 {
		return 0
	}
	if subLen > len(s) {
		return -1
	}
	for i := 0; i <= len(s)-subLen; i++ {
		if equalFoldASCII(s[i:i+subLen], asciiSub) {
			return i
		}
	}
	return -1
}

func findMagnitudRest(desc string) (string, bool) {
	const kw = "magnitud"
	offset := 0
	for offset <= len(desc)-len(kw) {
		rel := indexFoldASCII(desc[offset:], kw)
		if rel < 0 {
			return "", false
		}
		idx := offset + rel
		// Require a word boundary before "magnitud".
		if idx > 0 {
			prev, _ := utf8.DecodeLastRuneInString(desc[:idx])
			if unicode.IsLetter(prev) || unicode.IsDigit(prev) {
				offset = idx + len(kw)
				continue
			}
		}
		after := idx + len(kw)
		if after >= len(desc) {
			return "", false
		}
		// Allow optional ":" followed by whitespace, or whitespace directly after "magnitud".
		if desc[after] == ':' {
			after++
		}
		if after < len(desc) {
			next, _ := utf8.DecodeRuneInString(desc[after:])
			if unicode.IsSpace(next) {
				return desc[after:], true
			}
		}
		offset = idx + len(kw)
	}
	return "", false
}

func isRSSMagTypeToken(raw string) bool {
	tok := strings.Trim(raw, "(),.;:")
	if len(tok) == 0 || len(tok) > 8 {
		return false
	}
	if tok[0] != 'm' && tok[0] != 'M' {
		return false
	}
	for i := 0; i < len(tok); i++ {
		c := tok[i]
		if !((c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z')) {
			return false
		}
	}
	return true
}

func normalizeRSSDecimalToken(raw string) string {
	tok := strings.TrimRight(raw, ",.;:")
	if strings.Count(tok, ",") == 1 && !strings.Contains(tok, ".") {
		tok = strings.Replace(tok, ",", ".", 1)
	}
	return tok
}

func hasQualityNote(notes []string, target string) bool {
	for _, n := range notes {
		if n == target {
			return true
		}
	}
	return false
}

func parseRSSDescription(desc string) (mag *float64, magType string, magInvalid bool, loc string, descUnexpected bool) {
	rest, found := findMagnitudRest(desc)
	if !found {
		return nil, "", false, "", true
	}

	fields := strings.Fields(rest)
	if len(fields) > 0 {
		tok0 := normalizeRSSDecimalToken(fields[0])
		if f, err := ParseBoundedDecimal(tok0, MinMagRat, MaxMagRat, false); err == nil {
			mag = &f
			if len(fields) > 1 && isRSSMagTypeToken(fields[1]) {
				magType = strings.Trim(fields[1], "(),.;:")
			}
		} else if len(fields) > 1 && isRSSMagTypeToken(fields[0]) {
			tok1 := normalizeRSSDecimalToken(fields[1])
			if f2, err2 := ParseBoundedDecimal(tok1, MinMagRat, MaxMagRat, false); err2 == nil {
				mag = &f2
				magType = strings.Trim(fields[0], "(),.;:")
			} else if tok1 != "" {
				magInvalid = true
			}
		} else if tok0 != "" {
			magInvalid = true
		}
	}

	locScope := rest
	if dateIdx := indexFoldASCII(locScope, " en la fecha"); dateIdx >= 0 {
		locScope = locScope[:dateIdx]
	} else if nextIdx := indexFoldASCII(locScope, " en la siguiente"); nextIdx >= 0 {
		locScope = locScope[:nextIdx]
	}
	if enIdx := indexFoldASCII(locScope, " en "); enIdx >= 0 {
		loc = strings.TrimSpace(locScope[enIdx+len(" en "):])
	}

	descUnexpected = (mag == nil || loc == "")
	return mag, magType, magInvalid, loc, descUnexpected
}

// deduplicateEvents removes duplicate event IDs within one dataset using the same
// case-insensitive ID key as Event lookup (M07), keeping the first occurrence deterministically
// and emitting warnings when duplicates or conflicting duplicates are encountered.
func deduplicateEvents(events []Event, dataset string) ([]Event, []string) {
	if len(events) <= 1 {
		return events, nil
	}
	seen := make(map[string]int, len(events))
	out := make([]Event, 0, len(events))
	dupCount := 0
	conflictCount := 0

	for _, ev := range events {
		key := strings.ToLower(ev.EventID)
		if idx, exists := seen[key]; exists {
			dupCount++
			if !eventsEqualCore(out[idx], ev) {
				conflictCount++
			}
			continue
		}
		seen[key] = len(out)
		out = append(out, ev)
	}

	if dupCount == 0 {
		return out, nil
	}
	if conflictCount > 0 {
		return out, []string{fmt.Sprintf("deduplicated %d duplicate event ID(s) in dataset %s (%d with conflicting fields; kept first occurrence)", dupCount, dataset, conflictCount)}
	}
	return out, []string{fmt.Sprintf("deduplicated %d identical duplicate event ID(s) in dataset %s", dupCount, dataset)}
}

func eventsEqualCore(a, b Event) bool {
	return a.TimeUTC == b.TimeUTC &&
		a.Latitude == b.Latitude &&
		a.Longitude == b.Longitude &&
		floatPtrEqual(a.Magnitude, b.Magnitude) &&
		a.MagnitudeType == b.MagnitudeType &&
		floatPtrEqual(a.DepthKm, b.DepthKm) &&
		a.Location == b.Location &&
		a.Intensity == b.Intensity &&
		a.IntensityType == b.IntensityType &&
		a.SignalURL == b.SignalURL &&
		a.DetailURL == b.DetailURL
}

func floatPtrEqual(a, b *float64) bool {
	if a == nil && b == nil {
		return true
	}
	if a == nil || b == nil {
		return false
	}
	return *a == *b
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

// sortEventsByDistanceAsc sorts using full-precision float64 distanceKmRaw (M06).
func sortEventsByDistanceAsc(events []Event) {
	sort.SliceStable(events, func(i, j int) bool {
		di, dj := math.Inf(1), math.Inf(1)
		if events[i].hasDistance {
			di = events[i].distanceKmRaw
		} else if events[i].DistanceKm != nil {
			di = *events[i].DistanceKm
		}
		if events[j].hasDistance {
			dj = events[j].distanceKmRaw
		} else if events[j].DistanceKm != nil {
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

// inRollingDaysWindow enforces inclusive [now - days*24h, now] filtering (M10).
func inRollingDaysWindow(eventUTC, nowUTC time.Time, days int) bool {
	if days <= 0 {
		return true
	}
	cutoff := nowUTC.Add(-time.Duration(days) * 24 * time.Hour)
	return !eventUTC.Before(cutoff) && !eventUTC.After(nowUTC)
}

type filterResult struct {
	totalMatching            int
	events                   []Event
	excludedMissingMagnitude int
	inWindowWithMagnitude    int
}

func filterEvents(events []Event, now time.Time, days int, minMag *float64, search string, limit int) filterResult {
	nowUTC := now.UTC()
	foldedQuery := ""
	if strings.TrimSpace(search) != "" {
		foldedQuery = foldText(search)
	}

	res := filterResult{
		events: make([]Event, 0),
	}
	for _, ev := range events {
		if !inRollingDaysWindow(ev.parsedUTC, nowUTC, days) {
			continue
		}
		if minMag != nil {
			if ev.Magnitude == nil {
				res.excludedMissingMagnitude++
				continue
			}
			res.inWindowWithMagnitude++
			if *ev.Magnitude < *minMag {
				continue
			}
		}
		if foldedQuery != "" {
			if !strings.Contains(foldText(ev.Location), foldedQuery) &&
				!strings.Contains(foldText(ev.EventID), foldedQuery) {
				continue
			}
		}
		res.events = append(res.events, ev)
	}

	res.totalMatching = len(res.events)
	if limit > 0 && len(res.events) > limit {
		res.events = res.events[:limit]
	}
	return res
}

func applyMinMagFilterDiagnostics(minMag *float64, excludedMissingMag, withMag int, scope string, warnings []string) ([]string, error) {
	if minMag == nil || excludedMissingMag == 0 {
		return warnings, nil
	}
	if withMag == 0 {
		return nil, &UpstreamError{Message: fmt.Sprintf("cannot apply --min-mag filter: all %d %s event(s) had missing or unparseable magnitude", excludedMissingMag, scope)}
	}
	return append(warnings, fmt.Sprintf("excluded %d event(s) with missing or unparseable magnitude while applying --min-mag", excludedMissingMag)), nil
}

// foldText normalizes Unicode strings to lowercase ASCII-folded alphanumeric tokens,
// stripping combining marks (NFD) and folding precomposed Latin-1 + Latin Extended-A characters (L05).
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
	case 'á', 'à', 'ä', 'â', 'ã', 'å', 'ā', 'ă', 'ą':
		return 'a'
	case 'ć', 'ĉ', 'ċ', 'č', 'ç':
		return 'c'
	case 'ď', 'đ':
		return 'd'
	case 'é', 'è', 'ë', 'ê', 'ē', 'ĕ', 'ė', 'ę', 'ě':
		return 'e'
	case 'ĝ', 'ğ', 'ġ', 'ģ':
		return 'g'
	case 'ĥ', 'ħ':
		return 'h'
	case 'í', 'ì', 'ï', 'î', 'ĩ', 'ī', 'ĭ', 'į', 'ı':
		return 'i'
	case 'ĵ':
		return 'j'
	case 'ķ':
		return 'k'
	case 'ĺ', 'ļ', 'ľ', 'ŀ', 'ł':
		return 'l'
	case 'ñ', 'ń', 'ņ', 'ň':
		return 'n'
	case 'ó', 'ò', 'ö', 'ô', 'õ', 'ø', 'ō', 'ŏ', 'ő':
		return 'o'
	case 'ŕ', 'ŗ', 'ř':
		return 'r'
	case 'ś', 'ŝ', 'ş', 'š':
		return 's'
	case 'ţ', 'ť', 'ŧ':
		return 't'
	case 'ú', 'ù', 'ü', 'û', 'ũ', 'ū', 'ŭ', 'ů', 'ű', 'ų':
		return 'u'
	case 'ŵ':
		return 'w'
	case 'ý', 'ÿ', 'ŷ':
		return 'y'
	case 'ź', 'ż', 'ž':
		return 'z'
	default:
		return r
	}
}

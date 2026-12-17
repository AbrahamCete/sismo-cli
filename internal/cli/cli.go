package cli

import (
	"context"
	"flag"
	"fmt"
	"io"
	"math"
	"strconv"
	"strings"
	"time"

	"github.com/AbrahamCete/sismo-cli/internal/sismo"
)

const defaultCommandTimeout = 25 * time.Second

// App encapsulates CLI dependencies for testable execution.
type App struct {
	Version string
	Client  *sismo.Client
	Stdin   io.Reader
	Stdout  io.Writer
	Stderr  io.Writer
	RunMCP  func(ctx context.Context, client *sismo.Client, in io.Reader, out io.Writer) error
}

// Run executes the CLI command and returns a stable exit code (0/1/2/3).
func (a *App) Run(ctx context.Context, args []string) int {
	if a.Client == nil {
		a.Client = sismo.NewClient()
	}
	if a.Version == "" {
		a.Version = "dev"
	}

	if len(args) == 0 {
		if err := writeUsage(ctx, a.Stdout); err != nil {
			return writeError(a.Stderr, false, err)
		}
		return ExitOK
	}

	cmd := args[0]
	rest := args[1:]

	switch cmd {
	case "-h", "--help":
		if len(rest) > 0 {
			return writeError(a.Stderr, EffectiveHumanFlag(rest), &sismo.ValidationError{Message: fmt.Sprintf("unexpected argument %q for %s", rest[0], cmd)})
		}
		if err := writeUsage(ctx, a.Stdout); err != nil {
			return writeError(a.Stderr, false, err)
		}
		return ExitOK
	case "help":
		return a.runHelp(ctx, rest)
	case "version", "--version":
		return a.runVersion(ctx, rest)
	case "recent":
		return a.runRecent(ctx, rest, false)
	case "canarias":
		return a.runRecent(ctx, rest, true)
	case "near":
		return a.runNear(ctx, rest)
	case "feed":
		return a.runFeed(ctx, rest)
	case "event":
		return a.runEvent(ctx, rest)
	case "mcp":
		return a.runMCP(ctx, rest)
	default:
		return writeError(a.Stderr, EffectiveHumanFlag(args), &sismo.ValidationError{Message: fmt.Sprintf("unknown command %q (run 'sismo help' for usage)", cmd)})
	}
}

func (a *App) runHelp(ctx context.Context, args []string) int {
	if len(args) == 0 {
		if err := writeUsage(ctx, a.Stdout); err != nil {
			return writeError(a.Stderr, false, err)
		}
		return ExitOK
	}
	if len(args) > 1 {
		return writeError(a.Stderr, EffectiveHumanFlag(args), &sismo.ValidationError{Message: "help accepts at most one command name"})
	}
	if strings.HasPrefix(args[0], "-") {
		return writeError(a.Stderr, EffectiveHumanFlag(args), &sismo.ValidationError{Message: fmt.Sprintf("unknown flag %q for help", args[0])})
	}
	text, ok := commandHelpText(args[0])
	if !ok {
		return writeError(a.Stderr, false, &sismo.ValidationError{Message: fmt.Sprintf("unknown help topic %q", args[0])})
	}
	if err := writeContext(ctx, a.Stdout, []byte(text)); err != nil {
		return writeError(a.Stderr, false, err)
	}
	return ExitOK
}

func (a *App) runVersion(ctx context.Context, args []string) int {
	humanHint := EffectiveHumanFlag(args)
	fs := newFlagSet("version")
	var human bool
	fs.BoolVar(&human, "human", false, "human-readable output")
	pos, err := parseFlags(fs, args, map[string]bool{"--human": true, "-human": true}, nil, nil, nil)
	if err != nil {
		return writeError(a.Stderr, humanHint, err)
	}
	if len(pos) > 0 {
		return writeError(a.Stderr, human, &sismo.ValidationError{Message: fmt.Sprintf("unexpected argument %q", pos[0])})
	}
	if human {
		line := fmt.Sprintf("sismo-cli %s\n", sanitizeText(a.Version))
		if err := writeContext(ctx, a.Stdout, []byte(line)); err != nil {
			return writeError(a.Stderr, true, err)
		}
		return ExitOK
	}
	if err := writeJSON(ctx, a.Stdout, map[string]string{"name": "sismo-cli", "version": a.Version}); err != nil {
		return writeError(a.Stderr, false, err)
	}
	return ExitOK
}

func (a *App) runMCP(ctx context.Context, args []string) int {
	if len(args) > 0 {
		return writeError(a.Stderr, EffectiveHumanFlag(args), &sismo.ValidationError{Message: fmt.Sprintf("mcp does not accept arguments (got %q)", args[0])})
	}
	if a.RunMCP == nil {
		return writeError(a.Stderr, false, fmt.Errorf("MCP server runner is not configured"))
	}
	if err := a.RunMCP(ctx, a.Client, a.Stdin, a.Stdout); err != nil {
		return writeError(a.Stderr, false, err)
	}
	return ExitOK
}

func (a *App) runRecent(ctx context.Context, args []string, forceCanarias bool) int {
	cmdName := "recent"
	if forceCanarias {
		cmdName = "canarias"
	}
	humanHint := EffectiveHumanFlag(args)
	fs := newFlagSet(cmdName)
	var (
		daysRaw   string
		minMagRaw string
		dataset   string
		search    string
		limitRaw  string
		human     bool
		timeout   time.Duration
	)
	fs.StringVar(&daysRaw, "days", "", "filter events from the last N days")
	fs.StringVar(&minMagRaw, "min-mag", "", "minimum magnitude filter")
	if !forceCanarias {
		fs.StringVar(&dataset, "dataset", sismo.DatasetSpain, "dataset: spain, canarias, antarctica, world")
	}
	fs.StringVar(&search, "search", "", "accent-insensitive location or evid filter")
	fs.StringVar(&limitRaw, "limit", "30", "maximum events to return (0 for all)")
	fs.BoolVar(&human, "human", false, "human-readable output")
	fs.DurationVar(&timeout, "timeout", defaultCommandTimeout, "request timeout")

	boolFlags := map[string]bool{"--human": true, "-human": true}
	valFlags := map[string]bool{
		"--days": true, "-days": true,
		"--min-mag": true, "-min-mag": true,
		"--search": true, "-search": true,
		"--limit": true, "-limit": true,
		"--timeout": true, "-timeout": true,
	}
	nonEmptyFlags := map[string]bool{
		"search": true, "days": true, "min-mag": true, "limit": true, "timeout": true,
	}
	if !forceCanarias {
		valFlags["--dataset"] = true
		valFlags["-dataset"] = true
		nonEmptyFlags["dataset"] = true
	}
	signedNumFlags := map[string]bool{"--min-mag": true, "-min-mag": true}

	pos, err := parseFlags(fs, args, boolFlags, valFlags, signedNumFlags, nonEmptyFlags)
	if err != nil {
		return writeError(a.Stderr, humanHint, err)
	}
	if timeout <= 0 {
		return writeError(a.Stderr, human, &sismo.ValidationError{Message: "--timeout must be greater than 0"})
	}
	if len(pos) > 0 {
		return writeError(a.Stderr, human, &sismo.ValidationError{Message: fmt.Sprintf("%s does not accept positional arguments (got %q)", cmdName, pos[0])})
	}

	visited := visitedFlags(fs)
	days := 0
	if visited["days"] {
		d, err := sismo.ParseStrictBase10Int(daysRaw)
		if err != nil || d <= 0 {
			return writeError(a.Stderr, human, &sismo.ValidationError{Message: "--days must be a base-10 integer greater than 0"})
		}
		days = d
	}
	limit, err := sismo.ParseStrictBase10Int(limitRaw)
	if err != nil {
		return writeError(a.Stderr, human, &sismo.ValidationError{Message: fmt.Sprintf("invalid --limit %q: must be a base-10 integer", limitRaw)})
	}

	opts := sismo.RecentOptions{
		Dataset: dataset,
		Days:    days,
		Search:  search,
		Limit:   limit,
	}
	if forceCanarias {
		opts.Dataset = sismo.DatasetCanarias
	}
	if visited["min-mag"] {
		m, err := sismo.ParseBoundedDecimal(minMagRaw, sismo.MinMagRat, sismo.MaxMagRat, false)
		if err != nil {
			return writeError(a.Stderr, human, &sismo.ValidationError{Message: fmt.Sprintf("invalid --min-mag %q: %v", minMagRaw, err)})
		}
		opts.MinMag = &m
	}
	if _, err := sismo.ValidateRecentOptions(opts); err != nil {
		return writeError(a.Stderr, human, err)
	}

	reqCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	var res *sismo.EventListResult
	if forceCanarias {
		res, err = a.Client.Canarias(reqCtx, opts)
	} else {
		res, err = a.Client.Recent(reqCtx, opts)
	}
	if err != nil {
		return writeError(a.Stderr, human, err)
	}
	return a.emitEventList(ctx, res, human)
}

func (a *App) runNear(ctx context.Context, args []string) int {
	humanHint := EffectiveHumanFlag(args)
	fs := newFlagSet("near")
	var (
		latRaw      string
		lonRaw      string
		radiusKmRaw string
		minMagRaw   string
		daysRaw     string
		dataset     string
		limitRaw    string
		human       bool
		timeout     time.Duration
	)
	fs.StringVar(&latRaw, "lat", "", "latitude in decimal degrees (-90..90)")
	fs.StringVar(&lonRaw, "lon", "", "longitude in decimal degrees (-180..180)")
	fs.StringVar(&radiusKmRaw, "radius-km", "100", "search radius in kilometers")
	fs.StringVar(&minMagRaw, "min-mag", "", "minimum magnitude filter")
	fs.StringVar(&daysRaw, "days", "", "filter events from the last N days")
	fs.StringVar(&dataset, "dataset", sismo.DatasetSpain, "dataset: spain, canarias, antarctica, world")
	fs.StringVar(&limitRaw, "limit", "30", "maximum events to return (0 for all)")
	fs.BoolVar(&human, "human", false, "human-readable output")
	fs.DurationVar(&timeout, "timeout", defaultCommandTimeout, "request timeout")

	boolFlags := map[string]bool{"--human": true, "-human": true}
	valFlags := map[string]bool{
		"--lat": true, "-lat": true,
		"--lon": true, "-lon": true,
		"--radius-km": true, "-radius-km": true,
		"--min-mag": true, "-min-mag": true,
		"--days": true, "-days": true,
		"--dataset": true, "-dataset": true,
		"--limit": true, "-limit": true,
		"--timeout": true, "-timeout": true,
	}
	signedNumFlags := map[string]bool{
		"--lat": true, "-lat": true,
		"--lon": true, "-lon": true,
		"--min-mag": true, "-min-mag": true,
	}
	nonEmptyFlags := map[string]bool{
		"lat": true, "lon": true, "radius-km": true, "min-mag": true,
		"days": true, "dataset": true, "limit": true, "timeout": true,
	}

	pos, err := parseFlags(fs, args, boolFlags, valFlags, signedNumFlags, nonEmptyFlags)
	if err != nil {
		return writeError(a.Stderr, humanHint, err)
	}
	if timeout <= 0 {
		return writeError(a.Stderr, human, &sismo.ValidationError{Message: "--timeout must be greater than 0"})
	}
	if len(pos) > 0 {
		return writeError(a.Stderr, human, &sismo.ValidationError{Message: fmt.Sprintf("near does not accept positional arguments (got %q)", pos[0])})
	}

	visited := visitedFlags(fs)
	if !visited["lat"] || !visited["lon"] {
		return writeError(a.Stderr, human, &sismo.ValidationError{Message: "near requires both --lat and --lon"})
	}
	lat, err := sismo.ParseBoundedDecimal(latRaw, sismo.MinLatRat, sismo.MaxLatRat, false)
	if err != nil {
		return writeError(a.Stderr, human, &sismo.ValidationError{Message: fmt.Sprintf("invalid --lat %q: %v", latRaw, err)})
	}
	lon, err := sismo.ParseBoundedDecimal(lonRaw, sismo.MinLonRat, sismo.MaxLonRat, false)
	if err != nil {
		return writeError(a.Stderr, human, &sismo.ValidationError{Message: fmt.Sprintf("invalid --lon %q: %v", lonRaw, err)})
	}
	radiusKm, err := sismo.ParseBoundedDecimal(radiusKmRaw, sismo.ZeroRat, sismo.MaxRadiusRat, true)
	if err != nil {
		return writeError(a.Stderr, human, &sismo.ValidationError{Message: fmt.Sprintf("invalid --radius-km %q: %v", radiusKmRaw, err)})
	}
	days := 0
	if visited["days"] {
		d, err := sismo.ParseStrictBase10Int(daysRaw)
		if err != nil || d <= 0 {
			return writeError(a.Stderr, human, &sismo.ValidationError{Message: "--days must be a base-10 integer greater than 0"})
		}
		days = d
	}
	limit, err := sismo.ParseStrictBase10Int(limitRaw)
	if err != nil {
		return writeError(a.Stderr, human, &sismo.ValidationError{Message: fmt.Sprintf("invalid --limit %q: must be a base-10 integer", limitRaw)})
	}

	opts := sismo.NearOptions{
		Lat:      lat,
		Lon:      lon,
		RadiusKm: radiusKm,
		Dataset:  dataset,
		Days:     days,
		Limit:    limit,
	}
	if visited["min-mag"] {
		m, err := sismo.ParseBoundedDecimal(minMagRaw, sismo.MinMagRat, sismo.MaxMagRat, false)
		if err != nil {
			return writeError(a.Stderr, human, &sismo.ValidationError{Message: fmt.Sprintf("invalid --min-mag %q: %v", minMagRaw, err)})
		}
		opts.MinMag = &m
	}
	if _, err := sismo.ValidateNearOptions(opts); err != nil {
		return writeError(a.Stderr, human, err)
	}

	reqCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	res, err := a.Client.Near(reqCtx, opts)
	if err != nil {
		return writeError(a.Stderr, human, err)
	}
	return a.emitEventList(ctx, res, human)
}

func (a *App) runFeed(ctx context.Context, args []string) int {
	humanHint := EffectiveHumanFlag(args)
	fs := newFlagSet("feed")
	var (
		minMagRaw string
		search    string
		limitRaw  string
		human     bool
		timeout   time.Duration
	)
	fs.StringVar(&minMagRaw, "min-mag", "", "minimum magnitude filter")
	fs.StringVar(&search, "search", "", "accent-insensitive location or evid filter")
	fs.StringVar(&limitRaw, "limit", "30", "maximum events to return (0 for all)")
	fs.BoolVar(&human, "human", false, "human-readable output")
	fs.DurationVar(&timeout, "timeout", defaultCommandTimeout, "request timeout")

	boolFlags := map[string]bool{"--human": true, "-human": true}
	valFlags := map[string]bool{
		"--min-mag": true, "-min-mag": true,
		"--search": true, "-search": true,
		"--limit": true, "-limit": true,
		"--timeout": true, "-timeout": true,
	}
	signedNumFlags := map[string]bool{"--min-mag": true, "-min-mag": true}
	nonEmptyFlags := map[string]bool{
		"min-mag": true, "search": true, "limit": true, "timeout": true,
	}

	pos, err := parseFlags(fs, args, boolFlags, valFlags, signedNumFlags, nonEmptyFlags)
	if err != nil {
		return writeError(a.Stderr, humanHint, err)
	}
	if timeout <= 0 {
		return writeError(a.Stderr, human, &sismo.ValidationError{Message: "--timeout must be greater than 0"})
	}
	if len(pos) > 0 {
		return writeError(a.Stderr, human, &sismo.ValidationError{Message: fmt.Sprintf("feed does not accept positional arguments (got %q)", pos[0])})
	}

	visited := visitedFlags(fs)
	limit, err := sismo.ParseStrictBase10Int(limitRaw)
	if err != nil {
		return writeError(a.Stderr, human, &sismo.ValidationError{Message: fmt.Sprintf("invalid --limit %q: must be a base-10 integer", limitRaw)})
	}

	opts := sismo.FeedOptions{
		Search: search,
		Limit:  limit,
	}
	if visited["min-mag"] {
		m, err := sismo.ParseBoundedDecimal(minMagRaw, sismo.MinMagRat, sismo.MaxMagRat, false)
		if err != nil {
			return writeError(a.Stderr, human, &sismo.ValidationError{Message: fmt.Sprintf("invalid --min-mag %q: %v", minMagRaw, err)})
		}
		opts.MinMag = &m
	}
	if _, err := sismo.ValidateFeedOptions(opts); err != nil {
		return writeError(a.Stderr, human, err)
	}

	reqCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	res, err := a.Client.Feed(reqCtx, opts)
	if err != nil {
		return writeError(a.Stderr, human, err)
	}
	return a.emitEventList(ctx, res, human)
}

func (a *App) runEvent(ctx context.Context, args []string) int {
	humanHint := EffectiveHumanFlag(args)
	fs := newFlagSet("event")
	var (
		human   bool
		timeout time.Duration
	)
	fs.BoolVar(&human, "human", false, "human-readable output")
	fs.DurationVar(&timeout, "timeout", defaultCommandTimeout, "request timeout")

	boolFlags := map[string]bool{"--human": true, "-human": true}
	valFlags := map[string]bool{"--timeout": true, "-timeout": true}
	nonEmptyFlags := map[string]bool{"timeout": true}

	pos, err := parseFlags(fs, args, boolFlags, valFlags, nil, nonEmptyFlags)
	if err != nil {
		return writeError(a.Stderr, humanHint, err)
	}
	if timeout <= 0 {
		return writeError(a.Stderr, human, &sismo.ValidationError{Message: "--timeout must be greater than 0"})
	}
	if len(pos) != 1 {
		return writeError(a.Stderr, human, &sismo.ValidationError{Message: "event requires exactly one <evid> argument"})
	}
	if _, err := sismo.ValidateEventID(pos[0]); err != nil {
		return writeError(a.Stderr, human, err)
	}

	reqCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	res, err := a.Client.Event(reqCtx, pos[0])
	if err != nil {
		return writeError(a.Stderr, human, err)
	}
	if human {
		if err := renderEventDetailHuman(ctx, a.Stdout, res); err != nil {
			return writeError(a.Stderr, true, err)
		}
		return ExitOK
	}
	if err := writeJSON(ctx, a.Stdout, res); err != nil {
		return writeError(a.Stderr, false, err)
	}
	return ExitOK
}

func (a *App) emitEventList(ctx context.Context, res *sismo.EventListResult, human bool) int {
	if human {
		if err := renderEventListHuman(ctx, a.Stdout, res); err != nil {
			return writeError(a.Stderr, true, err)
		}
		return ExitOK
	}
	if err := writeJSON(ctx, a.Stdout, res); err != nil {
		return writeError(a.Stderr, false, err)
	}
	return ExitOK
}

func newFlagSet(name string) *flag.FlagSet {
	fs := flag.NewFlagSet(name, flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	return fs
}

func visitedFlags(fs *flag.FlagSet) map[string]bool {
	m := make(map[string]bool)
	fs.Visit(func(f *flag.Flag) {
		m[f.Name] = true
	})
	return m
}

// EffectiveHumanFlag mirrors Go's flag bool parsing (strconv.ParseBool, respecting "--")
// so parse-error and early-env-error formatting match success formatting identically.
func EffectiveHumanFlag(args []string) bool {
	human := false
	for _, tok := range args {
		if tok == "--" {
			break
		}
		if tok == "--human" || tok == "-human" {
			human = true
			continue
		}
		if strings.HasPrefix(tok, "--human=") || strings.HasPrefix(tok, "-human=") {
			idx := strings.IndexByte(tok, '=')
			if v, err := strconv.ParseBool(tok[idx+1:]); err == nil {
				human = v
			}
		}
	}
	return human
}

func isSignedNumberToken(s string) bool {
	if len(s) < 2 || s[0] != '-' {
		return false
	}
	if (s[1] < '0' || s[1] > '9') && s[1] != '.' {
		return false
	}
	f, err := strconv.ParseFloat(s, 64)
	return err == nil && !math.IsNaN(f) && !math.IsInf(f, 0)
}

func flagBaseName(tok string) string {
	return strings.TrimLeft(tok, "-")
}

// parseFlags allows flags and positional arguments in any order, strictly enforces "--",
// accepts signed negative numeric tokens for numeric flags (e.g. --lon -3.5986),
// rejects empty/whitespace values on every occurrence of nonEmptyFlags (L07),
// and rejects option-looking tokens after value-taking flags.
func parseFlags(fs *flag.FlagSet, args []string, boolFlags, valFlags, signedNumFlags, nonEmptyFlags map[string]bool) ([]string, error) {
	var flagArgs []string
	var posArgs []string

	for i := 0; i < len(args); i++ {
		tok := args[i]
		if tok == "--" {
			posArgs = append(posArgs, args[i+1:]...)
			break
		}
		if !strings.HasPrefix(tok, "-") || tok == "-" {
			posArgs = append(posArgs, tok)
			continue
		}
		if tok == "-h" || tok == "--help" {
			return nil, &sismo.ValidationError{Message: fmt.Sprintf("run 'sismo help %s' for command usage", fs.Name())}
		}
		if eq := strings.IndexByte(tok, '='); eq >= 0 {
			namePart := tok[:eq]
			valPart := tok[eq+1:]
			if !boolFlags[namePart] && !valFlags[namePart] {
				return nil, &sismo.ValidationError{Message: fmt.Sprintf("unknown flag %q", namePart)}
			}
			base := flagBaseName(namePart)
			if nonEmptyFlags[base] && strings.TrimSpace(valPart) == "" {
				return nil, &sismo.ValidationError{Message: fmt.Sprintf("--%s must not be empty", base)}
			}
			flagArgs = append(flagArgs, tok)
			continue
		}
		if boolFlags[tok] {
			flagArgs = append(flagArgs, tok)
			continue
		}
		if valFlags[tok] {
			if i+1 >= len(args) {
				return nil, &sismo.ValidationError{Message: fmt.Sprintf("flag %s requires a value", tok)}
			}
			next := args[i+1]
			if next == "--" || (strings.HasPrefix(next, "-") && next != "-" && !(signedNumFlags[tok] && isSignedNumberToken(next))) {
				return nil, &sismo.ValidationError{Message: fmt.Sprintf("flag %s requires a value (got option %q; pass %s=%s for a literal leading dash)", tok, next, tok, next)}
			}
			base := flagBaseName(tok)
			if nonEmptyFlags[base] && strings.TrimSpace(next) == "" {
				return nil, &sismo.ValidationError{Message: fmt.Sprintf("--%s must not be empty", base)}
			}
			flagArgs = append(flagArgs, tok, next)
			i++
			continue
		}
		return nil, &sismo.ValidationError{Message: fmt.Sprintf("unknown flag %q", tok)}
	}

	if err := fs.Parse(flagArgs); err != nil {
		return nil, &sismo.ValidationError{Message: err.Error()}
	}
	posArgs = append(posArgs, fs.Args()...)
	return posArgs, nil
}

func writeUsage(ctx context.Context, w io.Writer) error {
	const usage = `sismo — Spain IGN Sismología CLI & read-only stdio MCP server

Usage:
  sismo <command> [arguments] [flags]

Commands:
  recent                          Recent earthquakes from IGN viewer datasets (default: spain ~30d)
  near --lat <lat> --lon <lon>    Earthquakes within a radius (km) around WGS84 coordinates
  canarias                        Canary Islands seismic surveillance (~90d, includes waveform links)
  feed                            Official 10-day IGN GeoRSS XML feed (notable/above-threshold events only)
  event <evid>                    Look up one earthquake event by IGN event ID (evid)
  mcp                             Run read-only JSON-RPC 2.0 MCP server over stdio
  version                         Print CLI version
  help [command]                  Show general or per-command help

Common flags:
  --human                         Terminal-safe human output (default: JSON)
  --timeout <duration>            Request timeout (default: 25s)

Exit codes:
  0  Success
  1  Upstream, network, rate-limit (403/429), malformed response, or stdout write error
  2  Invalid arguments, flags, coordinates, or invalid SISMO_BASE_URL
  3  Event ID not found
`
	return writeContext(ctx, w, []byte(usage))
}

func commandHelpText(cmd string) (string, bool) {
	switch cmd {
	case "recent":
		return "Usage: sismo recent [--dataset spain|canarias|antarctica|world] [--days <n>] [--min-mag <f>] [--search <q>] [--limit 30] [--human] [--timeout 25s]\n" +
			"Queries IGN's official viewer datasets (spain ~30d, canarias ~90d, antarctica ~1y UTC-only, world highlights UTC-only). Default --limit 30 (0 = all).\n", true
	case "near":
		return "Usage: sismo near --lat <lat> --lon <lon> [--radius-km 100] [--min-mag <f>] [--days <n>] [--dataset spain|canarias|antarctica|world] [--limit 30] [--human] [--timeout 25s]\n" +
			"Finds seismic events within --radius-km (full-precision Haversine great-circle distance) sorted closest first.\n", true
	case "canarias":
		return "Usage: sismo canarias [--days <n>] [--min-mag <f>] [--search <q>] [--limit 30] [--human] [--timeout 25s]\n" +
			"Queries IGN's Canary Islands ~90-day seismic surveillance viewer dataset (includes seismic waveform links and some offshore/mainland-adjacent events included upstream).\n" +
			"Note: IGN's public endpoints do not publish an official volcanic alert level (semáforo volcánico).\n", true
	case "feed":
		return "Usage: sismo feed [--min-mag <f>] [--search <q>] [--limit 30] [--human] [--timeout 25s]\n" +
			"Queries IGN's official 10-day GeoRSS XML earthquake feed (https://www.ign.es/ign/RssTools/sismologia.xml).\n" +
			"Note: IGN's RSS feed only publishes notable/above-threshold earthquakes (not complete microseismicity); use 'sismo recent' for the full catalog.\n", true
	case "event":
		return "Usage: sismo event <evid> [--human] [--timeout 25s]\n" +
			"Looks up one earthquake event by IGN event ID across all 4 IGN viewer datasets, falling back to the 10-day GeoRSS XML feed only when absent from viewer datasets.\n", true
	case "mcp":
		return "Usage: sismo mcp\nRun the strictly read-only JSON-RPC 2.0 MCP server over stdin/stdout.\n", true
	case "version":
		return "Usage: sismo version [--human]\nPrint the CLI version.\n", true
	case "help":
		return "Usage: sismo help [command]\nShow general usage or detailed help for one command (recent, near, canarias, feed, event, mcp, version, help).\n", true
	default:
		return "", false
	}
}

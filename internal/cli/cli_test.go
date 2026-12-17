package cli

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/AbrahamCete/sismo-cli/internal/sismo"
)

const cliFixtureJS = `var tproximos = {"type":"FeatureCollection","features":[
{"type":"Feature","geometry":{"type":"Point","coordinates":[-3.5569, 37.1322]},"properties":{"evid":"es2026yquld","typeplot":0,"mag":"2.4","magtype":"mbLg","intensidad":" III ","depth":"5","fecha":"2026-12-17 15:33:52","fechalocal":"2026-12-17 16:33:52","loc":"E CÁJAR.GR\u001b[31m\u202eINJECT","tipoint":"3"}},
{"type":"Feature","geometry":{"type":"Point","coordinates":[-18.1000, 27.9184]},"properties":{"evid":"es2026yqvbf","typeplot":1,"mag":"2.7","magtype":"mbLg","intensidad":"  ","depth":"0","fecha":"2026-12-17 15:51:52","fechalocal":"2026-12-17 15:51:52","loc":"NW FRONTERA.IHI","tipoint":" "}}
]};
var tproximos_canarias = {"type":"FeatureCollection","features":[
{"type":"Feature","geometry":{"type":"Point","coordinates":[-18.1000, 27.9184]},"properties":{"evid":"es2026yqvbf","typeplot":1,"mag":"2.7","magtype":"mbLg","intensidad":"  ","depth":0,"fecha":"2026-12-17 15:51:52","fechalocal":"2026-12-17 15:51:52","loc":"NW FRONTERA.IHI","tipoint":" ","onda":"http://www.ign.es/web/ign/portal/vlc-senales-sismicas/sample"}}
]};
var tproximos_antartida = {"type":"FeatureCollection","features":[]};
var tmundiales = {"type":"FeatureCollection","features":[]};
`

const cliFixtureXML = `<?xml version="1.0" encoding="UTF-8"?>
<rss xmlns:geo="http://www.w3.org/2003/01/geo/wgs84_pos#" version="2.0">
  <channel>
    <title>GeoRSS Sismología IGN</title>
    <item>
      <title>-Info.terremoto: 17/12/2026 13:47:20</title>
      <link>http://www.ign.es/web/ign/portal/sis-catalogo-terremotos/-/catalogo-terremotos/detailTerremoto?evid=es2026yqqyj</link>
      <description>Se ha producido un terremoto de magnitud 2.8 en SW CABO DE SAN VICENTE en la fecha 17/12/2026 13:47:20 en la siguiente localización: 36.9286,-10.6894</description>
      <geo:lat>36.9286</geo:lat>
      <geo:long>-10.6894</geo:long>
    </item>
  </channel>
</rss>`

type failingWriter struct{}

func (failingWriter) Write([]byte) (int, error) { return 0, errors.New("broken pipe") }

func newTestApp(t *testing.T, srv *httptest.Server) (*App, *bytes.Buffer, *bytes.Buffer) {
	t.Helper()
	var stdout, stderr bytes.Buffer
	now := time.Date(2026, 12, 17, 17, 0, 0, 0, time.UTC)
	app := &App{
		Version: "v0.1.0-test",
		Client:  sismo.NewClient(sismo.WithBaseURL(srv.URL), sismo.WithNowFunc(func() time.Time { return now }), sismo.WithRetryDelay(0)),
		Stdin:   strings.NewReader(""),
		Stdout:  &stdout,
		Stderr:  &stderr,
	}
	return app, &stdout, &stderr
}

func newCLIFixtureServer(t *testing.T) *httptest.Server {
	t.Helper()
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case sismo.PathVisualizadoresJS:
			_, _ = w.Write([]byte(cliFixtureJS))
		case sismo.PathGeoRSSXML:
			_, _ = w.Write([]byte(cliFixtureXML))
		default:
			http.NotFound(w, r)
		}
	}))
}

func TestCLICommands(t *testing.T) {
	srv := newCLIFixtureServer(t)
	defer srv.Close()

	t.Run("version JSON and human", func(t *testing.T) {
		app, out, errOut := newTestApp(t, srv)
		if code := app.Run(context.Background(), []string{"version"}); code != ExitOK {
			t.Fatalf("version exit=%d stderr=%s", code, errOut.String())
		}
		var payload map[string]string
		if err := json.Unmarshal(out.Bytes(), &payload); err != nil || payload["name"] != "sismo-cli" || payload["version"] != "v0.1.0-test" {
			t.Fatalf("unexpected version JSON: %s (%v)", out.String(), err)
		}

		app2, out2, _ := newTestApp(t, srv)
		if code := app2.Run(context.Background(), []string{"version", "--human"}); code != ExitOK {
			t.Fatalf("version --human exit=%d", code)
		}
		if !strings.Contains(out2.String(), "sismo-cli v0.1.0-test") {
			t.Fatalf("unexpected human version: %s", out2.String())
		}
	})

	t.Run("recent JSON and human sanitizes ANSI/BiDi", func(t *testing.T) {
		app, out, errOut := newTestApp(t, srv)
		if code := app.Run(context.Background(), []string{"recent", "--limit", "5"}); code != ExitOK {
			t.Fatalf("recent exit=%d stderr=%s", code, errOut.String())
		}
		var res sismo.EventListResult
		if err := json.Unmarshal(out.Bytes(), &res); err != nil || res.Count != 2 {
			t.Fatalf("unexpected recent JSON: %s (%v)", out.String(), err)
		}

		app2, out2, errOut2 := newTestApp(t, srv)
		if code := app2.Run(context.Background(), []string{"recent", "--human"}); code != ExitOK {
			t.Fatalf("recent --human exit=%d stderr=%s", code, errOut2.String())
		}
		if strings.Contains(out2.String(), "\x1b") || strings.Contains(out2.String(), "\u202e") {
			t.Fatalf("human output did not strip ANSI/BiDi controls: %q", out2.String())
		}
	})

	t.Run("near accepts negative longitude without = sign", func(t *testing.T) {
		app, out, errOut := newTestApp(t, srv)
		code := app.Run(context.Background(), []string{"near", "--lat", "37.1773", "--lon", "-3.5986", "--radius-km", "50", "--limit", "5"})
		if code != ExitOK {
			t.Fatalf("near exit=%d stderr=%s", code, errOut.String())
		}
		var res sismo.EventListResult
		if err := json.Unmarshal(out.Bytes(), &res); err != nil || res.Count != 1 || res.Events[0].EventID != "es2026yquld" {
			t.Fatalf("unexpected near output: %s (%v)", out.String(), err)
		}
	})

	t.Run("canarias includes volcanic surveillance note", func(t *testing.T) {
		app, out, errOut := newTestApp(t, srv)
		if code := app.Run(context.Background(), []string{"canarias", "--limit", "5"}); code != ExitOK {
			t.Fatalf("canarias exit=%d stderr=%s", code, errOut.String())
		}
		var res sismo.EventListResult
		if err := json.Unmarshal(out.Bytes(), &res); err != nil || res.Count != 1 || len(res.Notes) == 0 {
			t.Fatalf("unexpected canarias JSON: %s (%v)", out.String(), err)
		}
	})

	t.Run("feed returns XML items", func(t *testing.T) {
		app, out, errOut := newTestApp(t, srv)
		if code := app.Run(context.Background(), []string{"feed", "--limit", "5"}); code != ExitOK {
			t.Fatalf("feed exit=%d stderr=%s", code, errOut.String())
		}
		var res sismo.EventListResult
		if err := json.Unmarshal(out.Bytes(), &res); err != nil || res.Count != 1 || res.Events[0].EventID != "es2026yqqyj" {
			t.Fatalf("unexpected feed JSON: %s (%v)", out.String(), err)
		}
	})

	t.Run("event found and not found exit codes", func(t *testing.T) {
		app, out, errOut := newTestApp(t, srv)
		if code := app.Run(context.Background(), []string{"event", "es2026yqvbf"}); code != ExitOK {
			t.Fatalf("event exit=%d stderr=%s", code, errOut.String())
		}
		var detail sismo.EventDetailResult
		if err := json.Unmarshal(out.Bytes(), &detail); err != nil || detail.Event.SignalURL == "" {
			t.Fatalf("unexpected event JSON: %s (%v)", out.String(), err)
		}

		appNF, _, errNF := newTestApp(t, srv)
		if code := appNF.Run(context.Background(), []string{"event", "es2026missing"}); code != ExitNotFound {
			t.Fatalf("expected ExitNotFound(3), got %d stderr=%s", code, errNF.String())
		}
	})
}

func TestCLIValidationAndHardening(t *testing.T) {
	srv := newCLIFixtureServer(t)
	defer srv.Close()

	tests := []struct {
		name     string
		args     []string
		wantCode int
	}{
		{name: "no args prints usage", args: nil, wantCode: ExitOK},
		{name: "help topic valid", args: []string{"help", "near"}, wantCode: ExitOK},
		{name: "help topic unknown", args: []string{"help", "bogus"}, wantCode: ExitUsage},
		{name: "help too many args", args: []string{"help", "recent", "extra"}, wantCode: ExitUsage},
		{name: "help flag rejected", args: []string{"help", "--human"}, wantCode: ExitUsage},
		{name: "unknown command", args: []string{"unknown"}, wantCode: ExitUsage},
		{name: "near missing lat and lon", args: []string{"near"}, wantCode: ExitUsage},
		{name: "near rejects option after lon", args: []string{"near", "--lat", "37.1", "--lon", "--human"}, wantCode: ExitUsage},
		{name: "recent rejects empty search flag", args: []string{"recent", "--search", ""}, wantCode: ExitUsage},
		{name: "recent rejects invalid dataset", args: []string{"recent", "--dataset", "mars"}, wantCode: ExitUsage},
		{name: "recent rejects zero days", args: []string{"recent", "--days", "0"}, wantCode: ExitUsage},
		{name: "recent rejects negative timeout", args: []string{"recent", "--timeout", "-1s"}, wantCode: ExitUsage},
		{name: "mcp rejects args", args: []string{"mcp", "--human"}, wantCode: ExitUsage},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			app, _, _ := newTestApp(t, srv)
			if got := app.Run(context.Background(), tt.args); got != tt.wantCode {
				t.Fatalf("args %v: got exit %d, want %d", tt.args, got, tt.wantCode)
			}
		})
	}

	t.Run("EffectiveHumanFlag respects -- and ParseBool", func(t *testing.T) {
		if !EffectiveHumanFlag([]string{"recent", "--human"}) {
			t.Fatal("expected true")
		}
		if EffectiveHumanFlag([]string{"recent", "--human=true", "--human=false"}) {
			t.Fatal("expected false after override")
		}
		if EffectiveHumanFlag([]string{"event", "--", "--human"}) {
			t.Fatal("expected false after --")
		}
	})

	t.Run("stdout write error exits 1", func(t *testing.T) {
		app, _, errOut := newTestApp(t, srv)
		app.Stdout = failingWriter{}
		if code := app.Run(context.Background(), []string{"version"}); code != ExitUpstream {
			t.Fatalf("expected ExitUpstream(1) on stdout write failure, got %d stderr=%s", code, errOut.String())
		}
	})

	t.Run("human renderers for near, canarias, feed, event and error modes", func(t *testing.T) {
		cases := [][]string{
			{"--help"},
			{"help", "recent"},
			{"help", "canarias"},
			{"help", "feed"},
			{"help", "event"},
			{"help", "mcp"},
			{"help", "version"},
			{"near", "--lat", "37.1773", "--lon", "-3.5986", "--radius-km", "50", "--human"},
			{"canarias", "--human"},
			{"feed", "--min-mag", "2.0", "--human"},
			{"event", "es2026yqvbf", "--human"},
		}
		for _, args := range cases {
			app, out, errOut := newTestApp(t, srv)
			if code := app.Run(context.Background(), args); code != ExitOK {
				t.Fatalf("args %v failed: exit=%d stderr=%s", args, code, errOut.String())
			}
			if out.Len() == 0 {
				t.Fatalf("args %v produced empty stdout", args)
			}
		}

		// Human error formatting and JSON control-character escaping on stderr
		appErr, _, errOut := newTestApp(t, srv)
		if code := appErr.Run(context.Background(), []string{"event", "bad\u202eid"}); code != ExitUsage {
			t.Fatalf("expected ExitUsage(2) for BiDi control in event id, got %d", code)
		}
		if strings.Contains(errOut.String(), "\u202e") || !strings.Contains(errOut.String(), `\u202e`) {
			t.Fatalf("expected escaped BiDi rune in JSON stderr, got %q", errOut.String())
		}
	})

	t.Run("audit regressions M11 L07 L08 L11", func(t *testing.T) {
		// L08: all 8 advertised help topics succeed
		for _, topic := range []string{"recent", "near", "canarias", "feed", "event", "mcp", "version", "help"} {
			app, out, errOut := newTestApp(t, srv)
			if code := app.Run(context.Background(), []string{"help", topic}); code != ExitOK || out.Len() == 0 {
				t.Fatalf("help %s failed: exit=%d stderr=%s", topic, code, errOut.String())
			}
		}

		// L07: empty string flag overridden by later flag still fails with exit 2
		for _, args := range [][]string{
			{"recent", "--search=", "--search=Cájar"},
			{"recent", "--dataset", "", "--dataset", "spain"},
		} {
			app, _, _ := newTestApp(t, srv)
			if code := app.Run(context.Background(), args); code != ExitUsage {
				t.Fatalf("L07 args %v: expected ExitUsage(2), got %d", args, code)
			}
		}

		// M11: exact decimal out-of-range, underflow, and octal/hex integers rejected
		for _, args := range [][]string{
			{"near", "--lat", "90.000000000000001", "--lon", "-3.5"},
			{"near", "--lat", "37.1", "--lon", "-180.000000000000001"},
			{"near", "--lat", "37.1", "--lon", "-3.5", "--radius-km", "20000.0000000000001"},
			{"recent", "--min-mag", "1e-500"},
			{"recent", "--limit", "010"},
			{"recent", "--limit", "0x10"},
			{"recent", "--days", "07"},
		} {
			app, _, _ := newTestApp(t, srv)
			if code := app.Run(context.Background(), args); code != ExitUsage {
				t.Fatalf("M11 args %v: expected ExitUsage(2), got %d", args, code)
			}
		}

		// L11: JSON stdout escapes BiDi/C1 controls while preserving decoded value
		app, out, errOut := newTestApp(t, srv)
		if code := app.Run(context.Background(), []string{"recent", "--limit", "5"}); code != ExitOK {
			t.Fatalf("recent JSON failed: exit=%d stderr=%s", code, errOut.String())
		}
		if strings.Contains(out.String(), "\u202e") || !strings.Contains(out.String(), `\u202e`) {
			t.Fatalf("L11 regression: raw BiDi control leaked to JSON stdout: %q", out.String())
		}
	})
}

func TestCLIReviewRemediations(t *testing.T) {
	t.Run("feed with all unparseable descriptions exits 1 instead of count 0 exit 0", func(t *testing.T) {
		badFeedXML := `<?xml version="1.0" encoding="UTF-8"?>
<rss xmlns:geo="http://www.w3.org/2003/01/geo/wgs84_pos#" version="2.0">
  <channel>
    <title>GeoRSS Sismología IGN</title>
    <item>
      <title>-Info.terremoto: 17/12/2026 13:47:20</title>
      <link>http://www.ign.es/detail?evid=esChanged1</link>
      <description>Completely changed upstream description without expected keywords</description>
      <geo:lat>36.9286</geo:lat>
      <geo:long>-10.6894</geo:long>
    </item>
  </channel>
</rss>`
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			_, _ = w.Write([]byte(badFeedXML))
		}))
		defer srv.Close()

		app, _, errOut := newTestApp(t, srv)
		if code := app.Run(context.Background(), []string{"feed", "--min-mag", "2.5"}); code != ExitUpstream {
			t.Fatalf("expected ExitUpstream(1) when all feed descriptions fail parsing, got %d stderr=%s", code, errOut.String())
		}
	})

	t.Run("recent --days 365 on spain warns in JSON and human output", func(t *testing.T) {
		srv := newCLIFixtureServer(t)
		defer srv.Close()

		appJSON, outJSON, errJSON := newTestApp(t, srv)
		if code := appJSON.Run(context.Background(), []string{"recent", "--days", "365"}); code != ExitOK {
			t.Fatalf("recent --days 365 failed: exit=%d stderr=%s", code, errJSON.String())
		}
		var res sismo.EventListResult
		if err := json.Unmarshal(outJSON.Bytes(), &res); err != nil {
			t.Fatalf("invalid JSON: %v", err)
		}
		if len(res.Warnings) == 0 || !strings.Contains(strings.Join(res.Warnings, " "), "~30 days") {
			t.Fatalf("expected ~30 days coverage warning in JSON, got %+v", res.Warnings)
		}

		appHuman, outHuman, errHuman := newTestApp(t, srv)
		if code := appHuman.Run(context.Background(), []string{"recent", "--days", "365", "--human"}); code != ExitOK {
			t.Fatalf("recent --days 365 --human failed: exit=%d stderr=%s", code, errHuman.String())
		}
		if !strings.Contains(outHuman.String(), "Warning:") || !strings.Contains(outHuman.String(), "~30 days") {
			t.Fatalf("expected Warning line in human output, got:\n%s", outHuman.String())
		}
	})

	t.Run("feed help documents notable threshold and points to recent", func(t *testing.T) {
		srv := newCLIFixtureServer(t)
		defer srv.Close()

		app, out, errOut := newTestApp(t, srv)
		if code := app.Run(context.Background(), []string{"help", "feed"}); code != ExitOK {
			t.Fatalf("help feed failed: exit=%d stderr=%s", code, errOut.String())
		}
		helpText := strings.ToLower(out.String())
		if !strings.Contains(helpText, "notable") || !strings.Contains(helpText, "recent") {
			t.Fatalf("help feed must document notable/above-threshold scope and point to recent, got:\n%s", out.String())
		}
	})

	t.Run("event --human renders cross-dataset discrepancy warnings", func(t *testing.T) {
		conflictJS := `var tproximos={"type":"FeatureCollection","features":[
{"type":"Feature","geometry":{"type":"Point","coordinates":[-18.1,27.9]},"properties":{"evid":"esConf","mag":"2.7","depth":"10","fecha":"2026-12-17 15:51:52","loc":"A"}}
]};
var tproximos_canarias={"type":"FeatureCollection","features":[
{"type":"Feature","geometry":{"type":"Point","coordinates":[-18.1,27.9]},"properties":{"evid":"esConf","mag":"3.1","depth":"15","fecha":"2026-12-17 15:51:52","loc":"B"}}
]};
var tproximos_antartida={"type":"FeatureCollection","features":[]};
var tmundiales={"type":"FeatureCollection","features":[]};`
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			_, _ = w.Write([]byte(conflictJS))
		}))
		defer srv.Close()

		app, out, errOut := newTestApp(t, srv)
		if code := app.Run(context.Background(), []string{"event", "esConf", "--human"}); code != ExitOK {
			t.Fatalf("event --human failed: exit=%d stderr=%s", code, errOut.String())
		}
		if !strings.Contains(out.String(), "Warning:") || !strings.Contains(out.String(), "conflicting field(s)") {
			t.Fatalf("expected discrepancy Warning in event --human output, got:\n%s", out.String())
		}
	})
}

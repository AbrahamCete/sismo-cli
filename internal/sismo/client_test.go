package sismo

import (
	"context"
	"errors"
	"math"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

const sampleJSFixture = `// IGN viewer data with tricky comment: var tproximos = {"fake": true};
/* multi-line comment with } and "var tproximos = {}" */
var banner = "text with ; and } and var tproximos = {}";
var tproximos = {"type":"FeatureCollection","features":[
{"type":"Feature","geometry":{"type":"Point","coordinates":[-18.1000, 27.9184]},"properties":{"evid":"es2026yqvbf","typeplot":1,"mag":"2.7","magtype":"mbLg","intensidad":"        ","depth":"0","fecha":"2026-12-17 15:51:52","fechalocal":"2026-12-17 15:51:52","loc":"NW FRONTERA.IHI","tipoint":" "}},
{"type":"Feature","geometry":{"type":"Point","coordinates":[-3.5569, 37.1322]},"properties":{"evid":"es2026yquld","typeplot":0,"mag":"1.1","magtype":"mbLg","intensidad":" III-IV ","depth":"5","fecha":"2026-12-17 15:33:52","fechalocal":"2026-12-17 16:33:52","loc":"E CÁJAR.GR","tipoint":" 3 "}},
{"type":"Feature","geometry":{"type":"Point","coordinates":[-15.2175, 30.5406]},"properties":{"evid":"es2026xxqrn","typeplot":1,"mag":"3.0","magtype":"mbLg","intensidad":"        ","depth":"15","fecha":"2026-12-07 04:07:33","fechalocal":"1999-01-01 00:00:00","loc":"CANARY ISLANDS, SPAIN REG","tipoint":" "}},
{"type":"Feature","geometry":{"type":"Point","coordinates":[-0.3563, 43.0981]},"properties":{"evid":"es2026old01","typeplot":0,"mag":"2.2","magtype":"mbLg","intensidad":"","depth":"12","fecha":"2026-11-20 10:00:00","fechalocal":"2026-11-20 11:00:00","loc":"SE ARUDY.FRA; \"quoted}brace\"","tipoint":""}}
]};
var tproximos_canarias = {"type":"FeatureCollection","features":[
{"type":"Feature","geometry":{"type":"Point","coordinates":[-18.1000, 27.9184]},"properties":{"evid":"es2026yqvbf","typeplot":1,"mag":"2.7","magtype":"mbLg","intensidad":"        ","depth":0,"fecha":"2026-12-17 15:51:52","fechalocal":"2026-12-17 15:51:52","loc":"NW FRONTERA.IHI","tipoint":" ","onda":"http://www.ign.es/web/ign/portal/vlc-senales-sismicas/-/senales-sismicas/getInfoHora?fecha=2026-12-17&estacion=HI01"}},
{"type":"Feature","geometry":{"type":"Point","coordinates":[-16.6362, 28.1716]},"properties":{"evid":"es2026siowl","typeplot":0,"mag":"0.9","magtype":"mbLg","intensidad":" II ","depth":8,"fecha":"2026-09-18 18:54:00","fechalocal":"2026-09-18 19:54:00","loc":"N VILAFLOR DE CHASNA.ITF","tipoint":"2","onda":"javascript:alert(1)"}}
]};
var tmundiales = {"type":"FeatureCollection","features":[
{"type":"Feature","geometry":{"type":"Point","coordinates":[138.9454, 27.4647]},"properties":{"evid":"es2026ynwdl","typeplot":1,"mag":"5.3","depth":"567","fecha":"2026/12/16 01:00:48","loc":"BONIN ISLANDS, JAPAN, REGION","zona":"3"}}
]};
var tproximos_antartida = {"type":"FeatureCollection","features":[
{"type":"Feature","geometry":{"type":"Point","coordinates":[-60.5635, -62.9521]},"properties":{"evid":"es2026ykjlg","typeplot":0,"mag":"1.6","magtype":"MLv","depth":null,"fecha":"2026-12-14 03:11:56","loc":"ISLAS SHETLAND DEL SUR","onda":"http://www.ign.es/web/ign/portal/vlc-area-volcanologia/senales-sismicas-antartida/-/senales-antartida/getInfoHora?fecha=2026-12-14&estacion=DE01"}}
]};
`

const sampleXMLFixture = `<?xml version="1.0" encoding="UTF-8"?>
<rss xmlns:geo="http://www.w3.org/2003/01/geo/wgs84_pos#" version="2.0">
  <channel>
    <title>GeoRSS Sismología IGN</title>
    <link>http://www.ign.es/ign/rss</link>
    <description>Últimos diez días</description>
    <item>
      <title>-Info.terremoto: 17/12/2026 13:47:20</title>
      <link>http://www.ign.es/web/ign/portal/sis-catalogo-terremotos/-/catalogo-terremotos/detailTerremoto?evid=es2026yqqyj</link>
      <description>Se ha producido un terremoto de magnitud 2.8 en SW CABO DE SAN VICENTE en la fecha 17/12/2026 13:47:20 en la siguiente localización: 36.9286,-10.6894</description>
      <guid>http://www.ign.es/web/ign/portal/sis-catalogo-terremotos/-/catalogo-terremotos/detailTerremoto?evid=es2026yqqyj</guid>
      <geo:lat>36.9286</geo:lat>
      <geo:long>-10.6894</geo:long>
    </item>
    <item>
      <title>-Info.terremoto: 17/12/2026 8:23:59</title>
      <link>http://www.ign.es/web/ign/portal/sis-catalogo-terremotos/-/catalogo-terremotos/detailTerremoto?evid=es2026yqggx</link>
      <description>Se ha producido un terremoto de magnitud 3.6 en GOLFO DE CÁDIZ en la fecha 17/12/2026 8:23:59 en la siguiente localización: 36.6133,-7.3834</description>
      <guid>http://www.ign.es/web/ign/portal/sis-catalogo-terremotos/-/catalogo-terremotos/detailTerremoto?evid=es2026yqggx</guid>
      <geo:lat>36.6133</geo:lat>
      <geo:long>-7.3834</geo:long>
    </item>
    <item>
      <title>-Info.terremoto: 16/12/2026 0:56:53</title>
      <link>http://www.ign.es/web/ign/portal/sis-catalogo-terremotos/-/catalogo-terremotos/detailTerremoto?evid=es2026feedonly</link>
      <description>Se ha producido un terremoto de magnitud 2.9 en NW FRONTERA.IHI en la fecha 16/12/2026 0:56:53 en la siguiente localización: 27.9184,-18.1000</description>
      <guid>http://www.ign.es/web/ign/portal/sis-catalogo-terremotos/-/catalogo-terremotos/detailTerremoto?evid=es2026feedonly</guid>
      <geo:lat>27.9184</geo:lat>
      <geo:long>-18.1000</geo:long>
    </item>
  </channel>
</rss>`

func newFixtureServer(t *testing.T) *httptest.Server {
	t.Helper()
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case PathVisualizadoresJS:
			w.Header().Set("Content-Type", "application/javascript; charset=utf-8")
			_, _ = w.Write([]byte(sampleJSFixture))
		case PathGeoRSSXML:
			w.Header().Set("Content-Type", "application/xml; charset=utf-8")
			_, _ = w.Write([]byte(sampleXMLFixture))
		default:
			http.NotFound(w, r)
		}
	}))
}

func TestValidateLoopbackBaseURL(t *testing.T) {
	tests := []struct {
		name    string
		raw     string
		wantOK  bool
		wantOut string
	}{
		{name: "localhost http", raw: "http://localhost:8080/", wantOK: true, wantOut: "http://localhost:8080"},
		{name: "localhost uppercase", raw: "http://LOCALHOST:9000", wantOK: true, wantOut: "http://LOCALHOST:9000"},
		{name: "ipv4 loopback", raw: "http://127.0.0.1:18080", wantOK: true, wantOut: "http://127.0.0.1:18080"},
		{name: "ipv6 loopback", raw: "https://[::1]:8443", wantOK: true, wantOut: "https://[::1]:8443"},
		{name: "empty rejected", raw: "   ", wantOK: false},
		{name: "non loopback rejected", raw: "https://www.ign.es", wantOK: false},
		{name: "unicode lookalike rejected", raw: "http://localho\u017ft:8080", wantOK: false},
		{name: "userinfo rejected", raw: "http://user:pass@127.0.0.1:8080", wantOK: false},
		{name: "query rejected", raw: "http://127.0.0.1:8080?x=1", wantOK: false},
		{name: "force query rejected", raw: "http://127.0.0.1:8080?", wantOK: false},
		{name: "fragment rejected", raw: "http://127.0.0.1:8080#frag", wantOK: false},
		{name: "empty port rejected", raw: "http://127.0.0.1:", wantOK: false},
		{name: "unbracketed ipv6 rejected", raw: "http://::1:8080", wantOK: false},
		{name: "non http scheme rejected", raw: "file:///etc/passwd", wantOK: false},
		{name: "port out of range rejected", raw: "http://127.0.0.1:99999", wantOK: false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := ValidateLoopbackBaseURL(tt.raw)
			if tt.wantOK {
				if err != nil {
					t.Fatalf("unexpected error: %v", err)
				}
				if got != tt.wantOut {
					t.Fatalf("got %q, want %q", got, tt.wantOut)
				}
				return
			}
			if err == nil {
				t.Fatalf("expected error for %q, got %q", tt.raw, got)
			}
			var valErr *ValidationError
			if !errors.As(err, &valErr) {
				t.Fatalf("expected ValidationError, got %T: %v", err, err)
			}
		})
	}
}

func TestExtractJSGeoJSON(t *testing.T) {
	tests := []struct {
		name    string
		js      string
		varName string
		wantErr bool
		wantSub string
	}{
		{
			name:    "extracts tproximos skipping comments and strings with braces",
			js:      sampleJSFixture,
			varName: "tproximos",
			wantSub: `"evid":"es2026old01"`,
		},
		{
			name:    "extracts tproximos_canarias not confused with tproximos prefix",
			js:      sampleJSFixture,
			varName: "tproximos_canarias",
			wantSub: `"evid":"es2026siowl"`,
		},
		{
			name:    "extracts multiline and let/const declarations",
			js:      "const foo = {\n  \"a\": \"}; // not a comment\",\n  \"b\": [1, 2, {\"c\": \"\\\\\\\"}\"}]\n};\n",
			varName: "foo",
			wantSub: `"a": "}; // not a comment"`,
		},
		{
			name:    "missing variable fails",
			js:      `var other = {"type":"FeatureCollection","features":[]};`,
			varName: "tproximos",
			wantErr: true,
		},
		{
			name:    "truncated object fails",
			js:      `var tproximos = {"type":"FeatureCollection","features":[`,
			varName: "tproximos",
			wantErr: true,
		},
		{
			name:    "non-object value fails",
			js:      `var tproximos = [1, 2, 3];`,
			varName: "tproximos",
			wantErr: true,
		},
		{
			name:    "invalid JSON inside braces fails",
			js:      `var tproximos = {unquoted: 1};`,
			varName: "tproximos",
			wantErr: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := ExtractJSGeoJSON([]byte(tt.js), tt.varName)
			if tt.wantErr {
				if err == nil {
					t.Fatalf("expected error, got %s", string(got))
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if !strings.Contains(string(got), tt.wantSub) {
				t.Fatalf("extracted JSON missing %q: %s", tt.wantSub, string(got))
			}
		})
	}
}

func TestClientRecentAndNormalization(t *testing.T) {
	srv := newFixtureServer(t)
	defer srv.Close()

	now := time.Date(2026, 12, 17, 17, 0, 0, 0, time.UTC)
	c := NewClient(WithBaseURL(srv.URL), WithNowFunc(func() time.Time { return now }), WithRetryDelay(0))

	t.Run("spain dataset normalizes fields honestly", func(t *testing.T) {
		res, err := c.Recent(context.Background(), RecentOptions{Dataset: DatasetSpain, Limit: 30})
		if err != nil {
			t.Fatalf("Recent failed: %v", err)
		}
		if res.Dataset != DatasetSpain || res.TotalMatching != 4 || res.Count != 4 {
			t.Fatalf("unexpected summary: %+v", res)
		}
		// Newest first: es2026yqvbf (Canarias, UTC+0)
		e0 := res.Events[0]
		if e0.EventID != "es2026yqvbf" || e0.TimeUTC != "2026-12-17T15:51:52Z" {
			t.Fatalf("unexpected first event: %+v", e0)
		}
		if e0.Timezone != "Atlantic/Canary" || e0.TimeLocal != "2026-12-17T15:51:52Z" {
			t.Fatalf("expected Atlantic/Canary local time, got tz=%q local=%q", e0.Timezone, e0.TimeLocal)
		}
		if e0.Intensity != "" || e0.IntensityType != "" {
			t.Fatalf("expected blank intensity/tipoint trimmed to empty, got %q / %q", e0.Intensity, e0.IntensityType)
		}
		if e0.DepthKm == nil || *e0.DepthKm != 0 {
			t.Fatalf("expected depth_km 0 pointer, got %v", e0.DepthKm)
		}
		if e0.Magnitude == nil || *e0.Magnitude != 2.7 {
			t.Fatalf("expected magnitude 2.7, got %v", e0.Magnitude)
		}

		// Second: es2026yquld (Granada, Europe/Madrid UTC+1, trimmed intensity III-IV and tipoint 3)
		e1 := res.Events[1]
		if e1.EventID != "es2026yquld" || e1.Timezone != "Europe/Madrid" || e1.TimeLocal != "2026-12-17T16:33:52+01:00" {
			t.Fatalf("unexpected Madrid event: %+v", e1)
		}
		if e1.Intensity != "III-IV" || e1.IntensityType != "3" {
			t.Fatalf("expected trimmed intensity III-IV / 3, got %q / %q", e1.Intensity, e1.IntensityType)
		}

		// Third: es2026xxqrn (sentinel fechalocal 1999-01-01 replaced honestly)
		e2 := res.Events[2]
		if e2.EventID != "es2026xxqrn" || e2.Timezone != "Atlantic/Canary" || e2.TimeLocal != "2026-12-07T04:07:33Z" {
			t.Fatalf("expected sentinel replaced with Atlantic/Canary, got %+v", e2)
		}
		if len(e2.QualityNotes) == 0 {
			t.Fatalf("expected quality note for replaced sentinel local time")
		}
	})

	t.Run("accent insensitive search NFC and NFD", func(t *testing.T) {
		for _, q := range []string{"cajar", "CÁJAR", "ca\u0301jar"} {
			res, err := c.Recent(context.Background(), RecentOptions{Dataset: DatasetSpain, Search: q, Limit: 10})
			if err != nil {
				t.Fatalf("search %q failed: %v", q, err)
			}
			if res.Count != 1 || res.Events[0].EventID != "es2026yquld" {
				t.Fatalf("search %q got %d events, want es2026yquld", q, res.Count)
			}
		}
	})

	t.Run("days and min-mag filters", func(t *testing.T) {
		minMag := 2.5
		res, err := c.Recent(context.Background(), RecentOptions{Dataset: DatasetSpain, Days: 5, MinMag: &minMag, Limit: 10})
		if err != nil {
			t.Fatalf("filtered recent failed: %v", err)
		}
		if res.Count != 1 || res.Events[0].EventID != "es2026yqvbf" {
			t.Fatalf("expected only es2026yqvbf, got %+v", res.Events)
		}
	})

	t.Run("canarias includes volcanic surveillance disclosure and validates onda URL", func(t *testing.T) {
		res, err := c.Canarias(context.Background(), RecentOptions{Limit: 10})
		if err != nil {
			t.Fatalf("Canarias failed: %v", err)
		}
		if res.Count != 2 {
			t.Fatalf("expected 2 canarias events, got %d", res.Count)
		}
		if len(res.Notes) == 0 || !strings.Contains(strings.ToLower(res.Notes[0]), "volcanic alert level") {
			t.Fatalf("expected volcanic disclosure note, got %+v", res.Notes)
		}
		if res.Events[0].SignalURL == "" || !strings.HasPrefix(res.Events[0].SignalURL, "http://www.ign.es/") {
			t.Fatalf("expected valid signal_url on first event, got %q", res.Events[0].SignalURL)
		}
		// Second event had javascript:alert(1) which must be dropped
		if res.Events[1].SignalURL != "" {
			t.Fatalf("expected unsafe javascript: signal_url stripped, got %q", res.Events[1].SignalURL)
		}
		if res.Events[1].TimeLocal != "2026-09-18T19:54:00+01:00" || res.Events[1].Timezone != "Atlantic/Canary" {
			t.Fatalf("expected summer Atlantic/Canary +01:00, got %+v", res.Events[1])
		}
	})

	t.Run("antarctica null depth omitted and world slash date parsed", func(t *testing.T) {
		ant, err := c.Recent(context.Background(), RecentOptions{Dataset: DatasetAntarctica, Limit: 10})
		if err != nil {
			t.Fatalf("Antarctica failed: %v", err)
		}
		if ant.Count != 1 || ant.Events[0].DepthKm != nil || ant.Events[0].Timezone != "UTC" || ant.Events[0].TimeLocal != "" {
			t.Fatalf("unexpected antarctica event: %+v", ant.Events)
		}

		world, err := c.Recent(context.Background(), RecentOptions{Dataset: DatasetWorld, Limit: 10})
		if err != nil {
			t.Fatalf("World failed: %v", err)
		}
		if world.Count != 1 || world.Events[0].TimeUTC != "2026-12-16T01:00:48Z" || world.Events[0].Zone != "3" {
			t.Fatalf("unexpected world event: %+v", world.Events)
		}
	})
}

func TestClientNearHaversine(t *testing.T) {
	srv := newFixtureServer(t)
	defer srv.Close()

	c := NewClient(WithBaseURL(srv.URL), WithRetryDelay(0))
	res, err := c.Near(context.Background(), NearOptions{
		Lat:      37.1773,
		Lon:      -3.5986,
		RadiusKm: 50,
		Dataset:  DatasetSpain,
		Limit:    10,
	})
	if err != nil {
		t.Fatalf("Near failed: %v", err)
	}
	if res.Count != 1 || res.Events[0].EventID != "es2026yquld" {
		t.Fatalf("expected Cájar near Granada, got %+v", res.Events)
	}
	if res.Events[0].DistanceKm == nil || *res.Events[0].DistanceKm <= 0 || *res.Events[0].DistanceKm >= 10 {
		t.Fatalf("expected ~6 km distance, got %v", res.Events[0].DistanceKm)
	}

	if d := HaversineKm(37.1773, -3.5986, 37.1773, -3.5986); d != 0 {
		t.Fatalf("same-point distance must be 0, got %v", d)
	}
	if d := HaversineKm(0, 0, 0, 180); math.Abs(d-20015.11) > 1.0 {
		t.Fatalf("antipodal distance unexpected: %v", d)
	}
}

func TestClientFeedAndEventLookup(t *testing.T) {
	srv := newFixtureServer(t)
	defer srv.Close()

	c := NewClient(WithBaseURL(srv.URL), WithRetryDelay(0))

	t.Run("feed parses GeoRSS XML including single-digit hours", func(t *testing.T) {
		res, err := c.Feed(context.Background(), FeedOptions{Limit: 10})
		if err != nil {
			t.Fatalf("Feed failed: %v", err)
		}
		if res.Count != 3 {
			t.Fatalf("expected 3 feed items, got %d", res.Count)
		}
		if res.Events[0].EventID != "es2026yqqyj" || res.Events[0].TimeUTC != "2026-12-17T13:47:20Z" || *res.Events[0].Magnitude != 2.8 {
			t.Fatalf("unexpected feed[0]: %+v", res.Events[0])
		}
		if res.Events[1].EventID != "es2026yqggx" || res.Events[1].TimeUTC != "2026-12-17T08:23:59Z" || res.Events[1].Location != "GOLFO DE CÁDIZ" {
			t.Fatalf("unexpected feed[1]: %+v", res.Events[1])
		}
		if res.Events[2].Timezone != "Atlantic/Canary" {
			t.Fatalf("expected Canary timezone for El Hierro feed event, got %q", res.Events[2].Timezone)
		}
	})

	t.Run("event lookup merges spain+canarias and falls back to XML feed", func(t *testing.T) {
		ev, err := c.Event(context.Background(), "es2026yqvbf")
		if err != nil {
			t.Fatalf("Event failed: %v", err)
		}
		if ev.Event.SignalURL == "" {
			t.Fatalf("expected merged signal_url from canarias dataset")
		}
		if len(ev.Datasets) != 2 {
			t.Fatalf("expected 2 matching datasets, got %v", ev.Datasets)
		}

		evFeed, err := c.Event(context.Background(), "es2026feedonly")
		if err != nil {
			t.Fatalf("Event feed fallback failed: %v", err)
		}
		if evFeed.Event.Dataset != DatasetFeed || evFeed.Event.EventID != "es2026feedonly" {
			t.Fatalf("unexpected feed fallback event: %+v", evFeed)
		}

		_, err = c.Event(context.Background(), "es2026missing")
		var nf *NotFoundError
		if !errors.As(err, &nf) {
			t.Fatalf("expected NotFoundError, got %T: %v", err, err)
		}
	})
}

func TestClientHardeningGuards(t *testing.T) {
	t.Run("blocks cross-origin redirect without leaking URL", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			http.Redirect(w, r, "https://evil.example.com/secret?token=abc", http.StatusFound)
		}))
		defer srv.Close()

		c := NewClient(WithBaseURL(srv.URL), WithRetryDelay(0))
		_, err := c.Feed(context.Background(), FeedOptions{Limit: 5})
		var up *UpstreamError
		if !errors.As(err, &up) {
			t.Fatalf("expected UpstreamError, got %T: %v", err, err)
		}
		if strings.Contains(err.Error(), "evil.example.com") || strings.Contains(err.Error(), "token=abc") {
			t.Fatalf("redirect error leaked target URL: %v", err)
		}
	})

	t.Run("403 and 429 fail fast without retrying", func(t *testing.T) {
		for _, status := range []int{http.StatusForbidden, http.StatusTooManyRequests} {
			var hits atomic.Int32
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				hits.Add(1)
				w.Header().Set("Retry-After", "60")
				w.WriteHeader(status)
			}))
			c := NewClient(WithBaseURL(srv.URL), WithRetryDelay(0))
			_, err := c.Feed(context.Background(), FeedOptions{Limit: 5})
			srv.Close()
			var up *UpstreamError
			if !errors.As(err, &up) || !up.Blocked || up.StatusCode != status || up.RetryAfter != "60" {
				t.Fatalf("status %d: unexpected error %#v", status, err)
			}
			if hits.Load() != 1 {
				t.Fatalf("status %d: expected 1 attempt (no retry), got %d", status, hits.Load())
			}
		}
	})

	t.Run("503 retries once with bounded Retry-After", func(t *testing.T) {
		var hits atomic.Int32
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if hits.Add(1) == 1 {
				w.Header().Set("Retry-After", "0")
				w.WriteHeader(http.StatusServiceUnavailable)
				return
			}
			_, _ = w.Write([]byte(sampleXMLFixture))
		}))
		defer srv.Close()

		c := NewClient(WithBaseURL(srv.URL), WithRetryDelay(0))
		res, err := c.Feed(context.Background(), FeedOptions{Limit: 5})
		if err != nil {
			t.Fatalf("expected retry success, got %v", err)
		}
		if res.Count != 3 || hits.Load() != 2 {
			t.Fatalf("unexpected retry result: count=%d hits=%d", res.Count, hits.Load())
		}
	})

	t.Run("rejects invalid UTF-8 response", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			_, _ = w.Write([]byte{0xff, 0xfe, 0xfd})
		}))
		defer srv.Close()

		c := NewClient(WithBaseURL(srv.URL), WithRetryDelay(0))
		_, err := c.Feed(context.Background(), FeedOptions{Limit: 5})
		var up *UpstreamError
		if !errors.As(err, &up) || !strings.Contains(err.Error(), "UTF-8") {
			t.Fatalf("expected UTF-8 UpstreamError, got %v", err)
		}
	})

	t.Run("503 excessive Retry-After fails fast without retry", func(t *testing.T) {
		var hits atomic.Int32
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			hits.Add(1)
			w.Header().Set("Retry-After", "120")
			w.WriteHeader(http.StatusServiceUnavailable)
		}))
		defer srv.Close()

		c := NewClient(WithBaseURL(srv.URL), WithRetryDelay(0))
		_, err := c.Feed(context.Background(), FeedOptions{Limit: 5})
		var up *UpstreamError
		if !errors.As(err, &up) || up.StatusCode != http.StatusServiceUnavailable || hits.Load() != 1 {
			t.Fatalf("expected single 503 attempt, got hits=%d err=%v", hits.Load(), err)
		}
	})

	t.Run("500 retries once and recovers", func(t *testing.T) {
		var hits atomic.Int32
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if hits.Add(1) == 1 {
				w.WriteHeader(http.StatusInternalServerError)
				return
			}
			_, _ = w.Write([]byte(sampleXMLFixture))
		}))
		defer srv.Close()

		c := NewClient(WithBaseURL(srv.URL), WithRetryDelay(0))
		res, err := c.Feed(context.Background(), FeedOptions{Limit: 5})
		if err != nil || res.Count != 3 || hits.Load() != 2 {
			t.Fatalf("expected retry recovery, got count=%v hits=%d err=%v", res, hits.Load(), err)
		}
	})

	t.Run("malformed XML and malformed GeoJSON fail with UpstreamError", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == PathGeoRSSXML {
				_, _ = w.Write([]byte(`<not-xml`))
				return
			}
			_, _ = w.Write([]byte(`var tproximos = {"type":"Wrong","features":[]};`))
		}))
		defer srv.Close()

		c := NewClient(WithBaseURL(srv.URL), WithRetryDelay(0), WithCacheTTL(0))
		var up *UpstreamError
		if _, err := c.Feed(context.Background(), FeedOptions{}); !errors.As(err, &up) {
			t.Fatalf("expected UpstreamError for malformed XML, got %v", err)
		}
		if _, err := c.Recent(context.Background(), RecentOptions{}); !errors.As(err, &up) {
			t.Fatalf("expected UpstreamError for bad FeatureCollection, got %v", err)
		}
	})
}

func TestExactJSONNumbersAndValidation(t *testing.T) {
	intTests := []struct {
		raw     string
		want    int64
		wantErr bool
	}{
		{raw: "0", want: 0},
		{raw: "42", want: 42},
		{raw: "-7", want: -7},
		{raw: "1e2", want: 100},
		{raw: "1.0", want: 1},
		{raw: "1.5", wantErr: true},
		{raw: "01", wantErr: true},
		{raw: "+1", wantErr: true},
		{raw: "1e50", wantErr: true},
		{raw: `"5"`, wantErr: true},
	}
	for _, tt := range intTests {
		got, err := ParseExactJSONInt64([]byte(tt.raw))
		if tt.wantErr {
			if err == nil {
				t.Fatalf("ParseExactJSONInt64(%q): expected error, got %d", tt.raw, got)
			}
			continue
		}
		if err != nil || got != tt.want {
			t.Fatalf("ParseExactJSONInt64(%q): got %d (%v), want %d", tt.raw, got, err, tt.want)
		}
	}

	floatTests := []struct {
		raw     string
		wantErr bool
	}{
		{raw: "37.1773"},
		{raw: "-3.5986"},
		{raw: "0"},
		{raw: "1.5e2"},
		{raw: "01", wantErr: true},
		{raw: "1.", wantErr: true},
		{raw: "+1.2", wantErr: true},
		{raw: "NaN", wantErr: true},
		{raw: `"3.5"`, wantErr: true},
	}
	for _, tt := range floatTests {
		_, err := ParseExactJSONFloat64([]byte(tt.raw))
		if tt.wantErr && err == nil {
			t.Fatalf("ParseExactJSONFloat64(%q): expected error", tt.raw)
		}
		if !tt.wantErr && err != nil {
			t.Fatalf("ParseExactJSONFloat64(%q): unexpected error: %v", tt.raw, err)
		}
	}

	now := time.Date(2026, 12, 17, 17, 0, 0, 0, time.UTC)
	if d, ok := parseBoundedRetryAfter(now.Add(2*time.Second).Format(http.TimeFormat), now); !ok || d != 2*time.Second {
		t.Fatalf("expected 2s HTTP-date Retry-After, got %v ok=%v", d, ok)
	}
	if _, ok := parseBoundedRetryAfter(now.Add(30*time.Second).Format(http.TimeFormat), now); ok {
		t.Fatalf("expected excessive HTTP-date Retry-After rejected")
	}
}

func TestLiveIGN(t *testing.T) {
	if os.Getenv("SISMO_LIVE") != "1" {
		t.Skip("set SISMO_LIVE=1 to run live IGN Sismología tests")
	}
	c := NewClient()
	ctx, cancel := context.WithTimeout(context.Background(), 25*time.Second)
	defer cancel()

	spain, err := c.Recent(ctx, RecentOptions{Dataset: DatasetSpain, Limit: 5})
	if err != nil {
		t.Fatalf("live spain recent failed: %v", err)
	}
	if spain.TotalMatching == 0 || spain.Count == 0 {
		t.Fatalf("expected live spain earthquakes, got %+v", spain)
	}
	t.Logf("live spain: total=%d newest=%s mag=%v loc=%q", spain.TotalMatching, spain.Events[0].EventID, spain.Events[0].Magnitude, spain.Events[0].Location)

	canarias, err := c.Canarias(ctx, RecentOptions{Limit: 5})
	if err != nil {
		t.Fatalf("live canarias failed: %v", err)
	}
	if canarias.TotalMatching == 0 {
		t.Fatalf("expected live canarias events")
	}
	t.Logf("live canarias: total=%d newest=%s signal=%q", canarias.TotalMatching, canarias.Events[0].EventID, canarias.Events[0].SignalURL)

	feed, err := c.Feed(ctx, FeedOptions{Limit: 5})
	if err != nil {
		t.Fatalf("live feed failed: %v", err)
	}
	if feed.TotalMatching == 0 {
		t.Fatalf("expected live feed items")
	}
	t.Logf("live feed: total=%d newest=%s loc=%q", feed.TotalMatching, feed.Events[0].EventID, feed.Events[0].Location)

	ev, err := c.Event(ctx, spain.Events[0].EventID)
	if err != nil {
		t.Fatalf("live event lookup failed: %v", err)
	}
	if ev.Event.EventID != spain.Events[0].EventID {
		t.Fatalf("event lookup mismatch: got %q", ev.Event.EventID)
	}
}

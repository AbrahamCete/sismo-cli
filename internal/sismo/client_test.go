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
		{name: "localhost uppercase canonicalized", raw: "http://LOCALHOST:9000", wantOK: true, wantOut: "http://localhost:9000"},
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

func TestAuditRegressionsSismo(t *testing.T) {
	t.Run("H01 mixed-case localhost direct and redirected bypass HTTP_PROXY", func(t *testing.T) {
		var proxyHits atomic.Int32
		proxySrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			proxyHits.Add(1)
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`var tproximos={"type":"FeatureCollection","features":[]};`))
		}))
		defer proxySrv.Close()

		var originHits atomic.Int32
		var originPort string
		originSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			originHits.Add(1)
			if r.URL.Path == PathGeoRSSXML {
				// Redirect to uppercase LOCALHOST on same port.
				http.Redirect(w, r, "http://LOCALHOST:"+originPort+"/redirected.xml", http.StatusFound)
				return
			}
			_, _ = w.Write([]byte(sampleXMLFixture))
		}))
		defer originSrv.Close()
		originPort = originSrv.URL[strings.LastIndex(originSrv.URL, ":")+1:]

		t.Setenv("HTTP_PROXY", proxySrv.URL)
		t.Setenv("http_proxy", proxySrv.URL)
		t.Setenv("NO_PROXY", "")
		t.Setenv("no_proxy", "")

		// Direct mixed-case LOCALHOST + redirected uppercase LOCALHOST
		c := NewClient(WithBaseURL("http://LOCALHOST:"+originPort), WithRetryDelay(0))
		res, err := c.Feed(context.Background(), FeedOptions{Limit: 5})
		if err != nil {
			t.Fatalf("Feed via LOCALHOST failed: %v", err)
		}
		if res.Count != 3 {
			t.Fatalf("expected 3 events from origin, got %d", res.Count)
		}
		if proxyHits.Load() != 0 {
			t.Fatalf("H01 regression: HTTP_PROXY received %d request(s) on loopback override", proxyHits.Load())
		}
		if originHits.Load() != 2 {
			t.Fatalf("expected 2 origin hits (initial + redirect), got %d", originHits.Load())
		}
	})

	t.Run("H02 incomplete Event lookups never report not_found", func(t *testing.T) {
		emptyJS := `var tproximos={"type":"FeatureCollection","features":[]};
var tproximos_canarias={"type":"FeatureCollection","features":[]};
var tproximos_antartida={"type":"FeatureCollection","features":[]};
var tmundiales={"type":"FeatureCollection","features":[]};`

		// 1. XML fallback returns 429 -> must return UpstreamError(Blocked), NOT NotFoundError
		srv429 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == PathVisualizadoresJS {
				_, _ = w.Write([]byte(emptyJS))
				return
			}
			w.Header().Set("Retry-After", "15")
			w.WriteHeader(http.StatusTooManyRequests)
		}))
		defer srv429.Close()
		c429 := NewClient(WithBaseURL(srv429.URL), WithRetryDelay(0), WithCacheTTL(0))
		_, err := c429.Event(context.Background(), "esGone")
		var up *UpstreamError
		var nf *NotFoundError
		if errors.As(err, &nf) || !errors.As(err, &up) || !up.Blocked || up.StatusCode != 429 || up.RetryAfter != "15" {
			t.Fatalf("expected typed 429 UpstreamError, got %T: %v", err, err)
		}

		// 2. Broken viewer + valid empty XML -> must return UpstreamError, NOT NotFoundError
		srvBrokenViewer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == PathVisualizadoresJS {
				_, _ = w.Write([]byte(`<html>temporary error</html>`))
				return
			}
			_, _ = w.Write([]byte(`<?xml version="1.0"?><rss version="2.0"><channel><title>IGN</title></channel></rss>`))
		}))
		defer srvBrokenViewer.Close()
		cBroken := NewClient(WithBaseURL(srvBrokenViewer.URL), WithRetryDelay(0), WithCacheTTL(0))
		_, err = cBroken.Event(context.Background(), "esGone")
		if errors.As(err, &nf) || !errors.As(err, &up) {
			t.Fatalf("expected UpstreamError when viewer failed and XML empty, got %T: %v", err, err)
		}

		// 3. Matching row skipped due to invalid coordinates -> UpstreamError, NOT NotFoundError
		skippedJS := `var tproximos={"type":"FeatureCollection","features":[
{"type":"Feature","geometry":{"type":"Point","coordinates":[null,null]},"properties":{"evid":"esBadCoord","mag":"2.0","fecha":"2026-12-17 15:00:00","loc":"X"}},
{"type":"Feature","geometry":{"type":"Point","coordinates":[-3.5,37.1]},"properties":{"evid":"esGood","mag":"2.0","fecha":"2026-12-17 15:00:00","loc":"GRANADA"}}
]};
var tproximos_canarias={"type":"FeatureCollection","features":[]};
var tproximos_antartida={"type":"FeatureCollection","features":[]};
var tmundiales={"type":"FeatureCollection","features":[]};`
		srvSkip := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == PathVisualizadoresJS {
				_, _ = w.Write([]byte(skippedJS))
				return
			}
			_, _ = w.Write([]byte(`<?xml version="1.0"?><rss version="2.0"><channel><title>IGN</title></channel></rss>`))
		}))
		defer srvSkip.Close()
		cSkip := NewClient(WithBaseURL(srvSkip.URL), WithRetryDelay(0), WithCacheTTL(0))
		_, err = cSkip.Event(context.Background(), "esBadCoord")
		if errors.As(err, &nf) || !errors.As(err, &up) {
			t.Fatalf("expected UpstreamError for skipped matching ID, got %T: %v", err, err)
		}

		// 4. Positive hit while another viewer dataset is missing includes partial_source_lookup note
		partialJS := `var tproximos={"type":"FeatureCollection","features":[
{"type":"Feature","geometry":{"type":"Point","coordinates":[-3.5,37.1]},"properties":{"evid":"esPartial","mag":"2.0","fecha":"2026-12-17 15:00:00","loc":"GRANADA"}}
]};`
		srvPartial := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			_, _ = w.Write([]byte(partialJS))
		}))
		defer srvPartial.Close()
		cPartial := NewClient(WithBaseURL(srvPartial.URL), WithRetryDelay(0), WithCacheTTL(0))
		detail, err := cPartial.Event(context.Background(), "esPartial")
		if err != nil {
			t.Fatalf("partial hit failed: %v", err)
		}
		if len(detail.Notes) == 0 || !strings.Contains(detail.Notes[0], "partial_source_lookup") {
			t.Fatalf("expected partial_source_lookup note, got %v", detail.Notes)
		}
	})

	t.Run("H03 null coordinates rejected while genuine [0,0] kept", func(t *testing.T) {
		raw := `{"type":"FeatureCollection","features":[
{"type":"Feature","geometry":{"type":"Point","coordinates":[0,0]},"properties":{"evid":"esZero","mag":"2.0","fecha":"2026-12-17 15:00:00","loc":"NULL ISLAND"}},
{"type":"Feature","geometry":{"type":"Point","coordinates":[null,null]},"properties":{"evid":"esNullBoth","mag":"2.0","fecha":"2026-12-17 15:00:00","loc":"BAD1"}},
{"type":"Feature","geometry":{"type":"Point","coordinates":[null,37.1]},"properties":{"evid":"esNullLon","mag":"2.0","fecha":"2026-12-17 15:00:00","loc":"BAD2"}},
{"type":"Feature","geometry":{"type":"Point","coordinates":[-3.5,null]},"properties":{"evid":"esNullLat","mag":"2.0","fecha":"2026-12-17 15:00:00","loc":"BAD3"}}
]}`
		evs, warns, err := ParseGeoJSONDataset([]byte(raw), DatasetSpain)
		if err != nil {
			t.Fatalf("ParseGeoJSONDataset failed: %v", err)
		}
		if len(evs) != 1 || evs[0].EventID != "esZero" {
			t.Fatalf("expected only esZero, got %+v", evs)
		}
		if len(warns) == 0 {
			t.Fatalf("expected warning for 3 skipped null-coordinate features")
		}
	})

	t.Run("M01 strict GeoJSON schema and M03 record cap", func(t *testing.T) {
		badCases := []struct {
			name string
			json string
		}{
			{name: "missing features", json: `{"type":"FeatureCollection"}`},
			{name: "null features", json: `{"type":"FeatureCollection","features":null}`},
			{name: "duplicate aliased evid", json: `{"type":"FeatureCollection","features":[{"type":"Feature","geometry":{"type":"Point","coordinates":[-3.5,37.1]},"properties":{"evid":"a","EVID":"b","fecha":"2026-12-17 15:00:00"}}]}`},
			{name: "nonempty all unusable", json: `{"type":"FeatureCollection","features":[{"type":"Polygon","geometry":{"type":"Point","coordinates":[-3.5,37.1]},"properties":{"evid":"a","fecha":"2026-12-17 15:00:00"}}]}`},
		}
		for _, tc := range badCases {
			t.Run(tc.name, func(t *testing.T) {
				if _, _, err := ParseGeoJSONDataset([]byte(tc.json), DatasetSpain); err == nil {
					t.Fatalf("expected error for %s", tc.name)
				}
			})
		}

		// Valid empty array + forward-compatible unknown top-level/property fields
		okEmpty := `{"type":"FeatureCollection","extra_meta":123,"features":[]}`
		evs, _, err := ParseGeoJSONDataset([]byte(okEmpty), DatasetSpain)
		if err != nil || len(evs) != 0 {
			t.Fatalf("expected valid empty collection, got len=%d err=%v", len(evs), err)
		}

		// M03: > maxDatasetRecords sparse nulls rejected while streaming
		var sb strings.Builder
		sb.WriteString(`{"type":"FeatureCollection","features":[`)
		for i := 0; i < maxDatasetRecords+5; i++ {
			if i > 0 {
				sb.WriteByte(',')
			}
			sb.WriteString("null")
		}
		sb.WriteString(`]}`)
		if _, _, err := ParseGeoJSONDataset([]byte(sb.String()), DatasetSpain); err == nil {
			t.Fatalf("expected M03 record-limit error")
		}
	})

	t.Run("M02 strict GeoRSS XML validation through EOF", func(t *testing.T) {
		badXMLs := []struct {
			name string
			xml  string
		}{
			{name: "trailing unclosed tag", xml: sampleXMLFixture + `<unclosed`},
			{name: "second rss root", xml: sampleXMLFixture + `<rss/>`},
			{name: "leading non-xml text", xml: `not xml` + sampleXMLFixture},
			{name: "missing channel", xml: `<?xml version="1.0"?><rss version="2.0"/>`},
			{name: "nonempty unusable items", xml: `<?xml version="1.0"?><rss version="2.0"><channel><item><title>bad</title></item></channel></rss>`},
		}
		for _, tc := range badXMLs {
			t.Run(tc.name, func(t *testing.T) {
				if _, _, err := ParseGeoRSS([]byte(tc.xml)); err == nil {
					t.Fatalf("expected error for %s", tc.name)
				}
			})
		}
	})

	t.Run("M04 bad snapshot not cached and cache hit preserves fetch time", func(t *testing.T) {
		var calls atomic.Int32
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if calls.Add(1) == 1 {
				_, _ = w.Write([]byte(`<html>temporary glitch</html>`))
				return
			}
			_, _ = w.Write([]byte(sampleJSFixture))
		}))
		defer srv.Close()

		curNow := time.Date(2026, 12, 17, 17, 0, 0, 0, time.UTC)
		c := NewClient(WithBaseURL(srv.URL), WithNowFunc(func() time.Time { return curNow }), WithRetryDelay(0), WithCacheTTL(60*time.Second))

		// First call fails on HTML glitch and MUST NOT cache it.
		if _, err := c.Recent(context.Background(), RecentOptions{Dataset: DatasetSpain}); err == nil {
			t.Fatalf("expected error on HTML error page")
		}
		// Second call 2s later immediately succeeds (hits upstream again).
		curNow = curNow.Add(2 * time.Second)
		res1, err := c.Recent(context.Background(), RecentOptions{Dataset: DatasetSpain})
		if err != nil {
			t.Fatalf("second call should succeed, got %v", err)
		}
		if calls.Load() != 2 {
			t.Fatalf("expected 2 HTTP GETs, got %d", calls.Load())
		}
		// Third call 30s later hits cache and preserves original retrieved_at!
		curNow = curNow.Add(30 * time.Second)
		res2, err := c.Recent(context.Background(), RecentOptions{Dataset: DatasetSpain})
		if err != nil {
			t.Fatalf("cached call failed: %v", err)
		}
		if calls.Load() != 2 {
			t.Fatalf("expected cache hit (still 2 GETs), got %d", calls.Load())
		}
		if res2.RetrievedAt != res1.RetrievedAt {
			t.Fatalf("M04 regression: cached retrieved_at changed from %q to %q", res1.RetrievedAt, res2.RetrievedAt)
		}
	})

	t.Run("M05 & L01 JS extractor skips regex/template decoys, handles CR/U+2028/NBSP, rejects && null", func(t *testing.T) {
		// Regex decoy before real var
		reJS := "const re = /var tproximos = {\"type\":\"FeatureCollection\",\"features\":[]}/;\nvar tproximos = {\"type\":\"FeatureCollection\",\"features\":[{\"x\":1}]};\n"
		got, err := ExtractJSGeoJSON([]byte(reJS), "tproximos")
		if err != nil || !strings.Contains(string(got), `"x":1`) {
			t.Fatalf("regex decoy fooled extractor: got=%s err=%v", string(got), err)
		}

		// Nested template literal decoy before real var
		tplJS := "const s = `a ${`var tproximos = {\"type\":\"FeatureCollection\",\"features\":[]}`}`;\nvar tproximos = {\"type\":\"FeatureCollection\",\"features\":[{\"x\":2}]};\n"
		got, err = ExtractJSGeoJSON([]byte(tplJS), "tproximos")
		if err != nil || !strings.Contains(string(got), `"x":2`) {
			t.Fatalf("nested template decoy fooled extractor: got=%s err=%v", string(got), err)
		}

		// Compound expression `&& null` rejected
		compoundJS := `var tproximos = {"type":"FeatureCollection","features":[]} && null;`
		if _, err := ExtractJSGeoJSON([]byte(compoundJS), "tproximos"); err == nil {
			t.Fatalf("expected compound expression && null to be rejected")
		}

		// L01: CR, U+2028, NBSP U+00A0
		unicodeJS := "// header\rvar\u00a0tproximos = {\"type\":\"FeatureCollection\",\"features\":[]}\u2028var other = {};"
		if _, err := ExtractJSGeoJSON([]byte(unicodeJS), "tproximos"); err != nil {
			t.Fatalf("L01 CR/U+2028/NBSP JS failed: %v", err)
		}
	})

	t.Run("M06 full-precision Haversine ranking beats rounded tie", func(t *testing.T) {
		js := `var tproximos={"type":"FeatureCollection","features":[
{"type":"Feature","geometry":{"type":"Point","coordinates":[-3.5,37.1]},"properties":{"evid":"esExactCenter","mag":"1.0","fecha":"2026-12-17 10:00:00","loc":"EXACT"}},
{"type":"Feature","geometry":{"type":"Point","coordinates":[-3.5,37.10003]},"properties":{"evid":"esSlightlyFurtherNewer","mag":"1.0","fecha":"2026-12-17 15:00:00","loc":"FURTHER"}}
]};
var tproximos_canarias={"type":"FeatureCollection","features":[]};
var tproximos_antartida={"type":"FeatureCollection","features":[]};
var tmundiales={"type":"FeatureCollection","features":[]};`
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			_, _ = w.Write([]byte(js))
		}))
		defer srv.Close()
		c := NewClient(WithBaseURL(srv.URL), WithRetryDelay(0))
		res, err := c.Near(context.Background(), NearOptions{Lat: 37.1, Lon: -3.5, RadiusKm: 5, Limit: 1})
		if err != nil || res.Count != 1 || res.Events[0].EventID != "esExactCenter" {
			t.Fatalf("M06 regression: expected esExactCenter first, got %+v (err=%v)", res, err)
		}
	})

	t.Run("M07 within-source dedup and M08 atomic cross-dataset merge", func(t *testing.T) {
		rawDup := `{"type":"FeatureCollection","features":[
{"type":"Feature","geometry":{"type":"Point","coordinates":[-3.5,37.1]},"properties":{"evid":"esDup","mag":"2.0","fecha":"2026-12-17 15:00:00","loc":"FIRST"}},
{"type":"Feature","geometry":{"type":"Point","coordinates":[-3.5,37.1]},"properties":{"evid":"ESDUP","mag":"2.5","fecha":"2026-12-17 15:00:00","loc":"CONFLICT"}}
]}`
		evs, warns, err := ParseGeoJSONDataset([]byte(rawDup), DatasetSpain)
		if err != nil || len(evs) != 1 || len(warns) == 0 || !strings.Contains(warns[0], "conflicting") {
			t.Fatalf("M07 expected 1 deduped event with conflict warning, got len=%d warns=%v err=%v", len(evs), warns, err)
		}

		// M08 atomic merge: Spain has mag=1 (no type) + bad signal_url note; Canarias has mag=3 (mbLg) + good signal_url
		m1 := 1.0
		m3 := 3.0
		merged := mergeMatchedEvents([]Event{
			{EventID: "esX", Magnitude: &m1, MagnitudeType: "", QualityNotes: []string{"invalid_signal_url_omitted"}},
			{EventID: "esX", Magnitude: &m3, MagnitudeType: "mbLg", SignalURL: "http://www.ign.es/wave"},
		})
		if merged.MagnitudeType != "" {
			t.Fatalf("M08 regression: paired mbLg from mag=3 onto mag=1")
		}
		if merged.SignalURL != "http://www.ign.es/wave" {
			t.Fatalf("M08 regression: signal_url not adopted: %+v", merged)
		}
		for _, note := range merged.QualityNotes {
			if note == "invalid_signal_url_omitted" {
				t.Fatalf("M08 regression: stale invalid_signal_url_omitted note not removed: %+v", merged.QualityNotes)
			}
		}
		if !containsString(merged.QualityNotes, "cross_dataset_discrepancy_magnitude") {
			t.Fatalf("expected magnitude discrepancy note in quality_notes, got %+v", merged.QualityNotes)
		}
	})

	t.Run("M09 consistent geographic timezone and M10 future event excluded from --days", func(t *testing.T) {
		js := `var tproximos={"type":"FeatureCollection","features":[
{"type":"Feature","geometry":{"type":"Point","coordinates":[-10.6894,36.9286]},"properties":{"evid":"esSanVicente","mag":"2.8","fecha":"2026-12-17 13:47:20","fechalocal":"1999-01-01 00:00:00","loc":"SW CABO DE SAN VICENTE"}},
{"type":"Feature","geometry":{"type":"Point","coordinates":[-3.5,37.1]},"properties":{"evid":"esFuture","mag":"4.0","fecha":"2026-12-19 10:00:00","fechalocal":"2026-12-19 11:00:00","loc":"FUTURE"}},
{"type":"Feature","geometry":{"type":"Point","coordinates":[-3.5,37.1]},"properties":{"evid":"esBadWall","mag":"2.0","fecha":"2026-07-17 12:00:00","fechalocal":"2026-07-17 13:00:00","loc":"GRANADA SUMMER CONFLICT"}}
]};
var tproximos_canarias={"type":"FeatureCollection","features":[
{"type":"Feature","geometry":{"type":"Point","coordinates":[-10.6894,36.9286]},"properties":{"evid":"esSanVicente","mag":"2.8","fecha":"2026-12-17 13:47:20","fechalocal":"1999-01-01 00:00:00","loc":"SW CABO DE SAN VICENTE"}}
]};
var tproximos_antartida={"type":"FeatureCollection","features":[]};
var tmundiales={"type":"FeatureCollection","features":[
{"type":"Feature","geometry":{"type":"Point","coordinates":[138.9454,27.4647]},"properties":{"evid":"esJapan","mag":"5.3","fecha":"2026/12/16 01:00:48","fechalocal":"1999-01-01 00:00:00","loc":"JAPAN"}}
]};`
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			_, _ = w.Write([]byte(js))
		}))
		defer srv.Close()
		now := time.Date(2026, 12, 17, 17, 0, 0, 0, time.UTC)
		c := NewClient(WithBaseURL(srv.URL), WithNowFunc(func() time.Time { return now }), WithRetryDelay(0))

		sp, err := c.Recent(context.Background(), RecentOptions{Dataset: DatasetSpain, Days: 1})
		if err != nil {
			t.Fatalf("Recent failed: %v", err)
		}
		if sp.Count != 1 || sp.Events[0].EventID != "esSanVicente" {
			t.Fatalf("M10 regression: future event not excluded by --days 1: %+v", sp.Events)
		}
		can, err := c.Canarias(context.Background(), RecentOptions{})
		if err != nil {
			t.Fatalf("Canarias failed: %v", err)
		}
		if sp.Events[0].Timezone != "Europe/Madrid" || can.Events[0].Timezone != "Europe/Madrid" {
			t.Fatalf("M09 regression: inconsistent timezone across spain=%q vs canarias=%q", sp.Events[0].Timezone, can.Events[0].Timezone)
		}
		// Mainland summer row with +1h instead of +2h stays Europe/Madrid with conflicting note
		allSp, _ := c.Recent(context.Background(), RecentOptions{Dataset: DatasetSpain})
		for _, e := range allSp.Events {
			if e.EventID == "esBadWall" {
				if e.Timezone != "Europe/Madrid" || len(e.QualityNotes) == 0 || e.QualityNotes[0] != "conflicting_upstream_local_time" {
					t.Fatalf("M09 regression on conflicting summer offset: %+v", e)
				}
			}
		}
		// Japan sentinel stays UTC-only
		wRes, _ := c.Recent(context.Background(), RecentOptions{Dataset: DatasetWorld})
		if wRes.Events[0].Timezone != "UTC" || wRes.Events[0].TimeLocal != "" {
			t.Fatalf("M09 regression: invented local time for Japan: %+v", wRes.Events[0])
		}
	})

	t.Run("M11/L02/L03/L04/L05/L06/L09 low and medium edge guards", func(t *testing.T) {
		// M11/L02: exact decimal bounds & underflow & Go-specific hex/underscore rejected
		for _, bad := range []string{"90.000000000000001", "0x1p3", "1_0", "1e-500"} {
			if _, err := ParseBoundedDecimal(bad, MinLatRat, MaxLatRat, false); err == nil {
				t.Fatalf("expected ParseBoundedDecimal(%q) to fail", bad)
			}
		}
		// L03: fractional seconds preserved and year > 9999 rejected
		tFrac, ok := parseIGNUTCTimestamp("2026-03-16T12:34:56.123Z")
		if !ok {
			t.Fatal("expected fractional RFC3339 timestamp parsed")
		}
		if s, ok := formatRFC3339Bounded(tFrac); !ok || s != "2026-03-16T12:34:56.123Z" {
			t.Fatalf("L03 lost fractional precision: %q", s)
		}
		if _, ok := parseSpanishDateTimeUTC("07/02/12026 1:02:03"); ok {
			t.Fatal("L03 accepted 5-digit year in RSS")
		}
		// L04: bad URLs rejected
		for _, badURL := range []string{"https://:443/path", "https://example.com:65536/x", "https://user:pass@www.ign.es/x", "https://www.ign.es/a\u202eb"} {
			if got, note := sanitizeHTTPURL(badURL, "bad"); got != "" || note != "bad" {
				t.Fatalf("L04 accepted bad URL %q -> %q (%q)", badURL, got, note)
			}
		}
		// L05: Latin Extended-A NFC == NFD
		pairs := [][2]string{
			{"Český", "C\u030cesky\u0301"},
			{"Žilina", "Z\u030cilina"},
			{"Şanlıurfa", "S\u0327anlıurfa"},
			{"Āland", "A\u0304land"},
		}
		for _, p := range pairs {
			if foldText(p[0]) != foldText(p[1]) {
				t.Fatalf("L05 NFC/NFD mismatch: %q (%q) vs %q (%q)", p[0], foldText(p[0]), p[1], foldText(p[1]))
			}
		}
		// L06: unified event ID rejects space and C1 control
		for _, badID := range []string{"bad id", "a\u009bb", strings.Repeat("a", 65)} {
			if _, err := ValidateEventID(badID); err == nil {
				t.Fatalf("L06 accepted invalid event ID %q", badID)
			}
		}
		// L09: oversized/garbage Retry-After stripped, valid seconds/date preserved
		if got := normalizeRetryAfterHeader(strings.Repeat("x", 8192)); got != "" {
			t.Fatalf("L09 echoed garbage Retry-After: len=%d", len(got))
		}
		if got := normalizeRetryAfterHeader("45"); got != "45" {
			t.Fatalf("L09 stripped valid Retry-After: %q", got)
		}
	})
}

func containsString(slice []string, target string) bool {
	for _, s := range slice {
		if s == target {
			return true
		}
	}
	return false
}

func containsSubstring(slice []string, sub string) bool {
	for _, s := range slice {
		if strings.Contains(s, sub) {
			return true
		}
	}
	return false
}

func TestMinMagMissingMagnitudeBehavior(t *testing.T) {
	now := time.Date(2026, 12, 17, 17, 0, 0, 0, time.UTC)

	t.Run("recent warns when some in-window events have missing magnitude", func(t *testing.T) {
		js := `var tproximos={"type":"FeatureCollection","features":[
{"type":"Feature","geometry":{"type":"Point","coordinates":[-3.5,37.1]},"properties":{"evid":"esValid","mag":"3.2","fecha":"2026-12-17 15:00:00","loc":"GRANADA"}},
{"type":"Feature","geometry":{"type":"Point","coordinates":[-3.6,37.2]},"properties":{"evid":"esMissingMag","mag":null,"fecha":"2026-12-17 14:00:00","loc":"JAEN"}}
]};
var tproximos_canarias={"type":"FeatureCollection","features":[]};
var tproximos_antartida={"type":"FeatureCollection","features":[]};
var tmundiales={"type":"FeatureCollection","features":[]};`
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			_, _ = w.Write([]byte(js))
		}))
		defer srv.Close()

		minMag := 2.5
		c := NewClient(WithBaseURL(srv.URL), WithNowFunc(func() time.Time { return now }), WithRetryDelay(0))
		res, err := c.Recent(context.Background(), RecentOptions{Dataset: DatasetSpain, MinMag: &minMag, Limit: 10})
		if err != nil {
			t.Fatalf("Recent failed: %v", err)
		}
		if res.Count != 1 || res.Events[0].EventID != "esValid" {
			t.Fatalf("expected only esValid, got %+v", res.Events)
		}
		if !containsSubstring(res.Warnings, "excluded 1 event(s) with missing or unparseable magnitude while applying --min-mag") {
			t.Fatalf("expected missing-magnitude exclusion warning, got %+v", res.Warnings)
		}
	})

	t.Run("recent returns UpstreamError when all in-window events have missing magnitude", func(t *testing.T) {
		js := `var tproximos={"type":"FeatureCollection","features":[
{"type":"Feature","geometry":{"type":"Point","coordinates":[-3.5,37.1]},"properties":{"evid":"esNoMag1","mag":null,"fecha":"2026-12-17 15:00:00","loc":"GRANADA"}},
{"type":"Feature","geometry":{"type":"Point","coordinates":[-3.6,37.2]},"properties":{"evid":"esNoMag2","mag":"bad","fecha":"2026-12-17 14:00:00","loc":"JAEN"}}
]};
var tproximos_canarias={"type":"FeatureCollection","features":[]};
var tproximos_antartida={"type":"FeatureCollection","features":[]};
var tmundiales={"type":"FeatureCollection","features":[]};`
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			_, _ = w.Write([]byte(js))
		}))
		defer srv.Close()

		minMag := 2.0
		c := NewClient(WithBaseURL(srv.URL), WithNowFunc(func() time.Time { return now }), WithRetryDelay(0))
		_, err := c.Recent(context.Background(), RecentOptions{Dataset: DatasetSpain, MinMag: &minMag, Limit: 10})
		var upErr *UpstreamError
		if !errors.As(err, &upErr) {
			t.Fatalf("expected UpstreamError when all in-window events lack magnitude, got %T: %v", err, err)
		}
	})

	t.Run("recent with empty time window and min-mag returns count 0 without error", func(t *testing.T) {
		js := `var tproximos={"type":"FeatureCollection","features":[
{"type":"Feature","geometry":{"type":"Point","coordinates":[-3.5,37.1]},"properties":{"evid":"esOld","mag":null,"fecha":"2026-11-01 15:00:00","loc":"OLD"}}
]};
var tproximos_canarias={"type":"FeatureCollection","features":[]};
var tproximos_antartida={"type":"FeatureCollection","features":[]};
var tmundiales={"type":"FeatureCollection","features":[]};`
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			_, _ = w.Write([]byte(js))
		}))
		defer srv.Close()

		minMag := 2.0
		c := NewClient(WithBaseURL(srv.URL), WithNowFunc(func() time.Time { return now }), WithRetryDelay(0))
		res, err := c.Recent(context.Background(), RecentOptions{Dataset: DatasetSpain, Days: 5, MinMag: &minMag, Limit: 10})
		if err != nil {
			t.Fatalf("expected no error for empty time window, got %v", err)
		}
		if res.Count != 0 || len(res.Warnings) != 0 {
			t.Fatalf("expected count 0 and no warnings, got count=%d warnings=%+v", res.Count, res.Warnings)
		}
	})

	t.Run("near warns on partial missing magnitude and errors on all missing magnitude", func(t *testing.T) {
		partialJS := `var tproximos={"type":"FeatureCollection","features":[
{"type":"Feature","geometry":{"type":"Point","coordinates":[-3.55,37.13]},"properties":{"evid":"esNearValid","mag":"3.1","fecha":"2026-12-17 15:00:00","loc":"GRANADA"}},
{"type":"Feature","geometry":{"type":"Point","coordinates":[-3.56,37.14]},"properties":{"evid":"esNearNil","mag":null,"fecha":"2026-12-17 14:00:00","loc":"GRANADA 2"}}
]};
var tproximos_canarias={"type":"FeatureCollection","features":[]};
var tproximos_antartida={"type":"FeatureCollection","features":[]};
var tmundiales={"type":"FeatureCollection","features":[]};`
		srvPartial := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			_, _ = w.Write([]byte(partialJS))
		}))
		defer srvPartial.Close()

		minMag := 2.0
		cPartial := NewClient(WithBaseURL(srvPartial.URL), WithNowFunc(func() time.Time { return now }), WithRetryDelay(0))
		res, err := cPartial.Near(context.Background(), NearOptions{Lat: 37.1773, Lon: -3.5986, RadiusKm: 50, MinMag: &minMag, Limit: 10})
		if err != nil {
			t.Fatalf("Near partial failed: %v", err)
		}
		if res.Count != 1 || res.Events[0].EventID != "esNearValid" {
			t.Fatalf("expected esNearValid, got %+v", res.Events)
		}
		if !containsSubstring(res.Warnings, "excluded 1 event(s) with missing or unparseable magnitude while applying --min-mag") {
			t.Fatalf("expected missing-magnitude warning in Near, got %+v", res.Warnings)
		}

		allNilJS := `var tproximos={"type":"FeatureCollection","features":[
{"type":"Feature","geometry":{"type":"Point","coordinates":[-3.55,37.13]},"properties":{"evid":"esNearNil1","mag":null,"fecha":"2026-12-17 15:00:00","loc":"GRANADA"}}
]};
var tproximos_canarias={"type":"FeatureCollection","features":[]};
var tproximos_antartida={"type":"FeatureCollection","features":[]};
var tmundiales={"type":"FeatureCollection","features":[]};`
		srvAllNil := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			_, _ = w.Write([]byte(allNilJS))
		}))
		defer srvAllNil.Close()

		cAllNil := NewClient(WithBaseURL(srvAllNil.URL), WithNowFunc(func() time.Time { return now }), WithRetryDelay(0))
		_, err = cAllNil.Near(context.Background(), NearOptions{Lat: 37.1773, Lon: -3.5986, RadiusKm: 50, MinMag: &minMag, Limit: 10})
		var upErr *UpstreamError
		if !errors.As(err, &upErr) {
			t.Fatalf("expected UpstreamError for Near when all events lack magnitude, got %T: %v", err, err)
		}
	})
}

func TestParseRSSDescriptionVariantsAndFailures(t *testing.T) {
	t.Run("handles IGN wording variants cleanly", func(t *testing.T) {
		xmlBody := `<?xml version="1.0" encoding="UTF-8"?>
<rss xmlns:geo="http://www.w3.org/2003/01/geo/wgs84_pos#" version="2.0">
  <channel>
    <title>GeoRSS Sismología IGN</title>
    <item>
      <title>-Info.terremoto: 17/12/2026 13:47:20</title>
      <link>http://www.ign.es/detail?evid=esVar1</link>
      <description>Se ha producido un terremoto de Magnitud 3,6 en GOLFO DE CÁDIZ en la fecha 17/12/2026 13:47:20 en la siguiente localización: 36.6,-7.3</description>
      <geo:lat>36.6</geo:lat>
      <geo:long>-7.3</geo:long>
    </item>
    <item>
      <title>-Info.terremoto: 17/12/2026 12:10:00</title>
      <link>http://www.ign.es/detail?evid=esVar2</link>
      <description>Se ha producido un terremoto de magnitud mbLg 3.6 en SW CABO DE SAN VICENTE en la fecha 17/12/2026 12:10:00 en la siguiente localización: 36.9,-10.6</description>
      <geo:lat>36.9</geo:lat>
      <geo:long>-10.6</geo:long>
    </item>
    <item>
      <title>-Info.terremoto: 17/12/2026 11:05:00</title>
      <link>http://www.ign.es/detail?evid=esVar3</link>
      <description>Se ha producido un terremoto de MAGNITUD Mw 4,1 en LORCA.MU en la fecha 17/12/2026 11:05:00 en la siguiente localización: 37.6,-1.7</description>
      <geo:lat>37.6</geo:lat>
      <geo:long>-1.7</geo:long>
    </item>
  </channel>
</rss>`
		evs, warns, err := ParseGeoRSS([]byte(xmlBody))
		if err != nil {
			t.Fatalf("ParseGeoRSS failed: %v", err)
		}
		if len(warns) != 0 {
			t.Fatalf("expected no warnings for valid variants, got %+v", warns)
		}
		if len(evs) != 3 {
			t.Fatalf("expected 3 events, got %d", len(evs))
		}
		if evs[0].Magnitude == nil || *evs[0].Magnitude != 3.6 || evs[0].Location != "GOLFO DE CÁDIZ" {
			t.Fatalf("variant 1 mismatch: %+v", evs[0])
		}
		if evs[1].Magnitude == nil || *evs[1].Magnitude != 3.6 || evs[1].MagnitudeType != "mbLg" || evs[1].Location != "SW CABO DE SAN VICENTE" {
			t.Fatalf("variant 2 mismatch: %+v", evs[1])
		}
		if evs[2].Magnitude == nil || *evs[2].Magnitude != 4.1 || evs[2].MagnitudeType != "Mw" || evs[2].Location != "LORCA.MU" {
			t.Fatalf("variant 3 mismatch: %+v", evs[2])
		}
	})

	t.Run("partial unexpected description emits result warning that survives filtering", func(t *testing.T) {
		xmlBody := `<?xml version="1.0" encoding="UTF-8"?>
<rss xmlns:geo="http://www.w3.org/2003/01/geo/wgs84_pos#" version="2.0">
  <channel>
    <title>GeoRSS Sismología IGN</title>
    <item>
      <title>-Info.terremoto: 17/12/2026 13:47:20</title>
      <link>http://www.ign.es/detail?evid=esGoodFeed</link>
      <description>Se ha producido un terremoto de magnitud 3.2 en GOLFO DE CÁDIZ en la fecha 17/12/2026 13:47:20 en la siguiente localización: 36.6,-7.3</description>
      <geo:lat>36.6</geo:lat>
      <geo:long>-7.3</geo:long>
    </item>
    <item>
      <title>-Info.terremoto: 17/12/2026 12:10:00</title>
      <link>http://www.ign.es/detail?evid=esUnparsedFeed</link>
      <description>Earthquake event M3.9 near Alboran Sea</description>
      <geo:lat>36.1</geo:lat>
      <geo:long>-3.5</geo:long>
    </item>
    <item>
      <title>-Info.terremoto: 17/12/2026 11:00:00</title>
      <link>http://www.ign.es/detail?evid=esMissingLocFeed</link>
      <description>Se ha producido un terremoto de magnitud 2.9 en la fecha 17/12/2026 11:00:00 en la siguiente localización: 36.5,-4.0</description>
      <geo:lat>36.5</geo:lat>
      <geo:long>-4.0</geo:long>
    </item>
  </channel>
</rss>`
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			_, _ = w.Write([]byte(xmlBody))
		}))
		defer srv.Close()

		c := NewClient(WithBaseURL(srv.URL), WithRetryDelay(0))
		minMag := 3.0
		res, err := c.Feed(context.Background(), FeedOptions{MinMag: &minMag, Limit: 10})
		if err != nil {
			t.Fatalf("Feed failed: %v", err)
		}
		if res.Count != 1 || res.Events[0].EventID != "esGoodFeed" {
			t.Fatalf("expected only esGoodFeed after min-mag=3.0, got %+v", res.Events)
		}
		if !containsSubstring(res.Warnings, "unexpected <description> format") {
			t.Fatalf("expected unexpected description warning to survive filtering, got %+v", res.Warnings)
		}
		if !containsSubstring(res.Warnings, "excluded 1 event(s) with missing or unparseable magnitude while applying --min-mag") {
			t.Fatalf("expected missing-magnitude exclusion warning, got %+v", res.Warnings)
		}

		// Also verify unfiltered item quality_notes and empty location on esMissingLocFeed
		allRes, err := c.Feed(context.Background(), FeedOptions{Limit: 10})
		if err != nil {
			t.Fatalf("unfiltered Feed failed: %v", err)
		}
		for _, ev := range allRes.Events {
			if ev.EventID == "esUnparsedFeed" {
				if !containsString(ev.QualityNotes, "unexpected_rss_description_format") {
					t.Fatalf("expected unexpected_rss_description_format note on esUnparsedFeed, got %+v", ev.QualityNotes)
				}
			}
			if ev.EventID == "esMissingLocFeed" {
				if ev.Location != "" {
					t.Fatalf("expected empty location (not date text) on esMissingLocFeed, got %q", ev.Location)
				}
				if !containsString(ev.QualityNotes, "unexpected_rss_description_format") {
					t.Fatalf("expected unexpected_rss_description_format note on esMissingLocFeed, got %+v", ev.QualityNotes)
				}
			}
		}
	})

	t.Run("all items failing description parsing returns UpstreamError", func(t *testing.T) {
		xmlBody := `<?xml version="1.0" encoding="UTF-8"?>
<rss xmlns:geo="http://www.w3.org/2003/01/geo/wgs84_pos#" version="2.0">
  <channel>
    <title>GeoRSS Sismología IGN</title>
    <item>
      <title>-Info.terremoto: 17/12/2026 13:47:20</title>
      <link>http://www.ign.es/detail?evid=esChanged1</link>
      <description>New upstream template without expected keywords (3.5)</description>
      <geo:lat>36.6</geo:lat>
      <geo:long>-7.3</geo:long>
    </item>
    <item>
      <title>-Info.terremoto: 17/12/2026 12:10:00</title>
      <link>http://www.ign.es/detail?evid=esChanged2</link>
      <description>Another unrecognized description</description>
      <geo:lat>36.9</geo:lat>
      <geo:long>-10.6</geo:long>
    </item>
  </channel>
</rss>`
		_, _, err := ParseGeoRSS([]byte(xmlBody))
		var upErr *UpstreamError
		if !errors.As(err, &upErr) {
			t.Fatalf("expected UpstreamError when zero RSS items have parseable magnitude, got %T: %v", err, err)
		}
	})

	t.Run("parseRSSDescription edge cases table", func(t *testing.T) {
		tests := []struct {
			name           string
			desc           string
			wantMag        *float64
			wantMagType    string
			wantMagInvalid bool
			wantLoc        string
			wantUnexpected bool
		}{
			{
				name:           "colon after magnitud and decimal comma",
				desc:           "Terremoto de Magnitud: 3,4 en ALBORÁN en la fecha 17/12/2026 12:00:00",
				wantMag:        floatPtr(3.4),
				wantLoc:        "ALBORÁN",
				wantUnexpected: false,
			},
			{
				name:           "mag type after magnitude value",
				desc:           "Se ha producido un terremoto de magnitud 3.6 mbLg en GOLFO DE CÁDIZ en la fecha 17/12/2026 12:00:00",
				wantMag:        floatPtr(3.6),
				wantMagType:    "mbLg",
				wantLoc:        "GOLFO DE CÁDIZ",
				wantUnexpected: false,
			},
			{
				name:           "out of bounds magnitude with valid mag type",
				desc:           "Se ha producido un terremoto de magnitud mbLg 99.9 en GRANADA en la fecha 17/12/2026 12:00:00",
				wantMagInvalid: true,
				wantLoc:        "GRANADA",
				wantUnexpected: true,
			},
			{
				name:           "non-word-boundary inmagnitud ignored",
				desc:           "Evento sin palabras clave inmagnitud 3.5 en GRANADA",
				wantUnexpected: true,
			},
		}
		for _, tt := range tests {
			t.Run(tt.name, func(t *testing.T) {
				mag, magType, magInvalid, loc, unexpected := parseRSSDescription(tt.desc)
				if !floatPtrEqual(mag, tt.wantMag) || magType != tt.wantMagType || magInvalid != tt.wantMagInvalid || loc != tt.wantLoc || unexpected != tt.wantUnexpected {
					t.Fatalf("parseRSSDescription(%q) = (%v, %q, %v, %q, %v), want (%v, %q, %v, %q, %v)",
						tt.desc, mag, magType, magInvalid, loc, unexpected,
						tt.wantMag, tt.wantMagType, tt.wantMagInvalid, tt.wantLoc, tt.wantUnexpected)
				}
			})
		}
	})
}

func floatPtr(v float64) *float64 { return &v }

func TestDaysExceedingDatasetCoverageWarning(t *testing.T) {
	srv := newFixtureServer(t)
	defer srv.Close()
	now := time.Date(2026, 12, 17, 17, 0, 0, 0, time.UTC)
	c := NewClient(WithBaseURL(srv.URL), WithNowFunc(func() time.Time { return now }), WithRetryDelay(0))

	tests := []struct {
		name     string
		dataset  string
		days     int
		wantWarn string
	}{
		{name: "spain within 30d has no warning", dataset: DatasetSpain, days: 30},
		{name: "spain exceeding 30d warns", dataset: DatasetSpain, days: 365, wantWarn: "~30 days"},
		{name: "canarias within 90d has no warning", dataset: DatasetCanarias, days: 90},
		{name: "canarias exceeding 90d warns", dataset: DatasetCanarias, days: 120, wantWarn: "~90 days"},
		{name: "antarctica within 365d has no warning", dataset: DatasetAntarctica, days: 365},
		{name: "antarctica exceeding 365d warns", dataset: DatasetAntarctica, days: 400, wantWarn: "~365 days"},
		{name: "world has no fixed rolling window warning", dataset: DatasetWorld, days: 500},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			res, err := c.Recent(context.Background(), RecentOptions{Dataset: tt.dataset, Days: tt.days, Limit: 10})
			if err != nil {
				t.Fatalf("Recent failed: %v", err)
			}
			if tt.wantWarn == "" {
				if containsSubstring(res.Warnings, "exceeds the upstream") {
					t.Fatalf("unexpected coverage warning: %+v", res.Warnings)
				}
				return
			}
			if !containsSubstring(res.Warnings, tt.wantWarn) {
				t.Fatalf("expected coverage warning containing %q, got %+v", tt.wantWarn, res.Warnings)
			}
		})
	}

	t.Run("near exceeding spain 30d warns", func(t *testing.T) {
		res, err := c.Near(context.Background(), NearOptions{Lat: 37.1773, Lon: -3.5986, RadiusKm: 50, Dataset: DatasetSpain, Days: 60, Limit: 10})
		if err != nil {
			t.Fatalf("Near failed: %v", err)
		}
		if !containsSubstring(res.Warnings, "~30 days") {
			t.Fatalf("expected coverage warning in Near, got %+v", res.Warnings)
		}
	})

	t.Run("feed rolling coverage warning helper", func(t *testing.T) {
		if w := daysCoverageWarning(DatasetFeed, 10); w != "" {
			t.Fatalf("expected no warning for feed days=10, got %q", w)
		}
		if w := daysCoverageWarning(DatasetFeed, 15); !strings.Contains(w, "~10 days") {
			t.Fatalf("expected ~10 days warning for feed days=15, got %q", w)
		}
	})
}

func TestMergeMatchedEventsDiscrepancies(t *testing.T) {
	t.Run("records discrepancy notes and warnings when datasets disagree on non-empty fields", func(t *testing.T) {
		js := `var tproximos={"type":"FeatureCollection","features":[
{"type":"Feature","geometry":{"type":"Point","coordinates":[-18.1000, 27.9184]},"properties":{"evid":"esConflict","typeplot":1,"mag":"2.7","magtype":"mbLg","intensidad":" III ","depth":"10","fecha":"2026-12-17 15:51:52","fechalocal":"2026-12-17 15:51:52","loc":"NW FRONTERA.IHI","tipoint":"3"}}
]};
var tproximos_canarias={"type":"FeatureCollection","features":[
{"type":"Feature","geometry":{"type":"Point","coordinates":[-18.1500, 27.9500]},"properties":{"evid":"esConflict","typeplot":1,"mag":"2.9","magtype":"Mw","intensidad":" IV ","depth":14,"fecha":"2026-12-17 15:51:52","fechalocal":"2026-12-17 15:51:52","loc":"W FRONTERA.IHI","tipoint":"4","onda":"http://www.ign.es/wave"}}
]};
var tproximos_antartida={"type":"FeatureCollection","features":[]};
var tmundiales={"type":"FeatureCollection","features":[]};`
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			_, _ = w.Write([]byte(js))
		}))
		defer srv.Close()

		c := NewClient(WithBaseURL(srv.URL), WithRetryDelay(0))
		detail, err := c.Event(context.Background(), "esConflict")
		if err != nil {
			t.Fatalf("Event failed: %v", err)
		}
		// Keeps first dataset's values and still adopts missing SignalURL.
		if detail.Event.Magnitude == nil || *detail.Event.Magnitude != 2.7 || detail.Event.SignalURL != "http://www.ign.es/wave" {
			t.Fatalf("unexpected merged event values: %+v", detail.Event)
		}
		for _, wantNote := range []string{
			"cross_dataset_discrepancy_coordinates",
			"cross_dataset_discrepancy_magnitude",
			"cross_dataset_discrepancy_magnitude_type",
			"cross_dataset_discrepancy_depth_km",
			"cross_dataset_discrepancy_location",
			"cross_dataset_discrepancy_intensity",
			"cross_dataset_discrepancy_intensity_type",
		} {
			if !containsString(detail.Event.QualityNotes, wantNote) {
				t.Fatalf("missing quality note %q in %+v", wantNote, detail.Event.QualityNotes)
			}
		}
		if len(detail.Warnings) == 0 || !containsSubstring(detail.Warnings, "conflicting field(s)") {
			t.Fatalf("expected discrepancy warning on EventDetailResult, got %+v", detail.Warnings)
		}
	})

	t.Run("identical overlapping fields produce no discrepancy notes or warnings", func(t *testing.T) {
		srv := newFixtureServer(t)
		defer srv.Close()
		c := NewClient(WithBaseURL(srv.URL), WithRetryDelay(0))
		detail, err := c.Event(context.Background(), "es2026yqvbf")
		if err != nil {
			t.Fatalf("Event failed: %v", err)
		}
		if len(detail.Event.QualityNotes) != 0 {
			t.Fatalf("expected no quality notes for matching merge, got %+v", detail.Event.QualityNotes)
		}
		if len(detail.Warnings) != 0 {
			t.Fatalf("expected no warnings for matching merge, got %+v", detail.Warnings)
		}
	})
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

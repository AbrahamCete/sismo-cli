package mcp

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/AbrahamCete/sismo-cli/internal/sismo"
)

const mcpFixtureJS = `var tproximos = {"type":"FeatureCollection","features":[
{"type":"Feature","geometry":{"type":"Point","coordinates":[-3.5569, 37.1322]},"properties":{"evid":"es2026yquld","typeplot":0,"mag":"2.4","magtype":"mbLg","intensidad":" III ","depth":"5","fecha":"2026-12-17 15:33:52","fechalocal":"2026-12-17 16:33:52","loc":"E CÁJAR.GR","tipoint":"3"}},
{"type":"Feature","geometry":{"type":"Point","coordinates":[-18.1000, 27.9184]},"properties":{"evid":"es2026yqvbf","typeplot":1,"mag":"2.7","magtype":"mbLg","intensidad":"  ","depth":"0","fecha":"2026-12-17 15:51:52","fechalocal":"2026-12-17 15:51:52","loc":"NW FRONTERA.IHI","tipoint":" "}}
]};
var tproximos_canarias = {"type":"FeatureCollection","features":[
{"type":"Feature","geometry":{"type":"Point","coordinates":[-18.1000, 27.9184]},"properties":{"evid":"es2026yqvbf","typeplot":1,"mag":"2.7","magtype":"mbLg","intensidad":"  ","depth":0,"fecha":"2026-12-17 15:51:52","fechalocal":"2026-12-17 15:51:52","loc":"NW FRONTERA.IHI","tipoint":" ","onda":"http://www.ign.es/web/ign/portal/vlc-senales-sismicas/sample"}}
]};
var tproximos_antartida = {"type":"FeatureCollection","features":[]};
var tmundiales = {"type":"FeatureCollection","features":[]};
`

const mcpFixtureXML = `<?xml version="1.0" encoding="UTF-8"?>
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

const initLine = `{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-06-18","capabilities":{},"clientInfo":{"name":"test-client","version":"1.0"}}}`

func newMCPFixtureServer(t *testing.T, hits *atomic.Int32) *httptest.Server {
	t.Helper()
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if hits != nil {
			hits.Add(1)
		}
		switch r.URL.Path {
		case sismo.PathVisualizadoresJS:
			_, _ = w.Write([]byte(mcpFixtureJS))
		case sismo.PathGeoRSSXML:
			_, _ = w.Write([]byte(mcpFixtureXML))
		default:
			http.NotFound(w, r)
		}
	}))
}

func runSession(t *testing.T, client *sismo.Client, lines ...string) []map[string]any {
	t.Helper()
	in := strings.NewReader(strings.Join(lines, "\n") + "\n")
	var out bytes.Buffer
	if err := ServeStdio(context.Background(), client, "0.1.0-test", in, &out); err != nil {
		t.Fatalf("ServeStdio failed: %v", err)
	}
	var resps []map[string]any
	for _, line := range strings.Split(strings.TrimSpace(out.String()), "\n") {
		if strings.TrimSpace(line) == "" {
			continue
		}
		var m map[string]any
		if err := json.Unmarshal([]byte(line), &m); err != nil {
			t.Fatalf("invalid JSON response line %q: %v", line, err)
		}
		resps = append(resps, m)
	}
	return resps
}

func TestMCPHandshakeAndAllFiveTools(t *testing.T) {
	srv := newMCPFixtureServer(t, nil)
	defer srv.Close()
	now := time.Date(2026, 12, 17, 17, 0, 0, 0, time.UTC)
	client := sismo.NewClient(sismo.WithBaseURL(srv.URL), sismo.WithNowFunc(func() time.Time { return now }), sismo.WithRetryDelay(0))

	resps := runSession(t, client,
		initLine,
		`{"jsonrpc":"2.0","id":2,"method":"ping","params":{"_meta":{"progressToken":"p1"}}}`,
		`{"jsonrpc":"2.0","id":3,"method":"tools/list"}`,
		`{"jsonrpc":"2.0","id":4,"method":"tools/call","params":{"name":"sismo_recent","arguments":{"dataset":"spain","limit":5}}}`,
		`{"jsonrpc":"2.0","id":5,"method":"tools/call","params":{"name":"sismo_near","arguments":{"lat":37.1773,"lon":-3.5986,"radius_km":50,"limit":5}}}`,
		`{"jsonrpc":"2.0","id":6,"method":"tools/call","params":{"name":"sismo_canarias","arguments":{"limit":5}}}`,
		`{"jsonrpc":"2.0","id":7,"method":"tools/call","params":{"name":"sismo_feed","arguments":{"limit":5}}}`,
		`{"jsonrpc":"2.0","id":8,"method":"tools/call","params":{"name":"sismo_event","arguments":{"evid":"es2026yqvbf"}}}`,
		`{"jsonrpc":"2.0","id":9,"method":"tools/call","params":{"name":"sismo_event","arguments":{"evid":"es2026missing"}}}`,
	)

	byID := map[int]map[string]any{}
	for _, r := range resps {
		if idf, ok := r["id"].(float64); ok {
			byID[int(idf)] = r
		}
	}
	if len(byID) != 9 {
		t.Fatalf("expected 9 responses, got %d: %v", len(byID), resps)
	}

	// Verify initialize
	initRes := byID[1]["result"].(map[string]any)
	if initRes["protocolVersion"] != "2025-06-18" {
		t.Fatalf("unexpected protocolVersion: %v", initRes)
	}
	if initRes["serverInfo"].(map[string]any)["name"] != "sismo-cli" {
		t.Fatalf("unexpected serverInfo: %v", initRes)
	}

	// Verify tools/list has all 5 read-only tools with strict annotations
	tools := byID[3]["result"].(map[string]any)["tools"].([]any)
	if len(tools) != 5 {
		t.Fatalf("expected 5 tools, got %d", len(tools))
	}
	expectedTools := map[string]bool{
		"sismo_recent":   false,
		"sismo_near":     false,
		"sismo_canarias": false,
		"sismo_feed":     false,
		"sismo_event":    false,
	}
	for _, rawT := range tools {
		tm := rawT.(map[string]any)
		name := tm["name"].(string)
		if _, ok := expectedTools[name]; !ok {
			t.Fatalf("unexpected tool %q", name)
		}
		expectedTools[name] = true
		ann := tm["annotations"].(map[string]any)
		if ann["readOnlyHint"] != true || ann["destructiveHint"] != false || ann["idempotentHint"] != true || ann["openWorldHint"] != true {
			t.Fatalf("tool %q has wrong annotations: %v", name, ann)
		}
	}
	for name, seen := range expectedTools {
		if !seen {
			t.Fatalf("missing tool %q", name)
		}
	}

	// Verify tool call payloads
	for _, id := range []int{4, 5, 6, 7, 8} {
		res := byID[id]["result"].(map[string]any)
		if isErr, _ := res["isError"].(bool); isErr {
			t.Fatalf("tool call id=%d unexpectedly returned isError: %v", id, res)
		}
	}
	// Verify canarias includes volcanic disclosure note
	canText := byID[6]["result"].(map[string]any)["content"].([]any)[0].(map[string]any)["text"].(string)
	if !strings.Contains(strings.ToLower(canText), "volcanic alert level") {
		t.Fatalf("canarias MCP payload missing volcanic disclosure: %s", canText)
	}
	// Verify missing event returns structured isError not_found
	nfRes := byID[9]["result"].(map[string]any)
	if isErr, _ := nfRes["isError"].(bool); !isErr {
		t.Fatalf("expected isError=true for missing event: %v", nfRes)
	}
	nfText := nfRes["content"].([]any)[0].(map[string]any)["text"].(string)
	if !strings.Contains(nfText, `"not_found"`) {
		t.Fatalf("expected not_found code, got %s", nfText)
	}
}

func TestMCPPreIOValidationAndDuplicateKeyRejection(t *testing.T) {
	var hits atomic.Int32
	srv := newMCPFixtureServer(t, &hits)
	defer srv.Close()
	client := sismo.NewClient(sismo.WithBaseURL(srv.URL), sismo.WithRetryDelay(0))

	tests := []struct {
		name     string
		req      string
		wantCode float64
	}{
		{
			name:     "duplicate key in tool arguments rejected",
			req:      `{"jsonrpc":"2.0","id":10,"method":"tools/call","params":{"name":"sismo_recent","arguments":{"limit":5,"limit":10}}}`,
			wantCode: -32602,
		},
		{
			name:     "duplicate key in envelope extension rejected",
			req:      `{"jsonrpc":"2.0","id":11,"method":"ping","ext":{"a":1,"a":2}}`,
			wantCode: -32600,
		},
		{
			name:     "invalid progressToken object rejected",
			req:      `{"jsonrpc":"2.0","id":12,"method":"ping","params":{"_meta":{"progressToken":{}}}}`,
			wantCode: -32602,
		},
		{
			name:     "near out-of-range lat fails pre-IO",
			req:      `{"jsonrpc":"2.0","id":13,"method":"tools/call","params":{"name":"sismo_near","arguments":{"lat":95,"lon":-3.5}}}`,
			wantCode: -32602,
		},
		{
			name:     "near string lat fails pre-IO",
			req:      `{"jsonrpc":"2.0","id":14,"method":"tools/call","params":{"name":"sismo_near","arguments":{"lat":"37.1","lon":-3.5}}}`,
			wantCode: -32602,
		},
		{
			name:     "recent fractional limit fails pre-IO",
			req:      `{"jsonrpc":"2.0","id":15,"method":"tools/call","params":{"name":"sismo_recent","arguments":{"limit":1.5}}}`,
			wantCode: -32602,
		},
		{
			name:     "unknown argument fails pre-IO",
			req:      `{"jsonrpc":"2.0","id":16,"method":"tools/call","params":{"name":"sismo_feed","arguments":{"bogus":true}}}`,
			wantCode: -32602,
		},
		{
			name:     "event blank evid fails pre-IO",
			req:      `{"jsonrpc":"2.0","id":17,"method":"tools/call","params":{"name":"sismo_event","arguments":{"evid":"   "}}}`,
			wantCode: -32602,
		},
		{
			name:     "M11 near decimal boundary 90.000000000000001 fails pre-IO",
			req:      `{"jsonrpc":"2.0","id":18,"method":"tools/call","params":{"name":"sismo_near","arguments":{"lat":90.000000000000001,"lon":-3.5}}}`,
			wantCode: -32602,
		},
		{
			name:     "M11 min_mag underflow 1e-500 fails pre-IO",
			req:      `{"jsonrpc":"2.0","id":19,"method":"tools/call","params":{"name":"sismo_recent","arguments":{"min_mag":1e-500}}}`,
			wantCode: -32602,
		},
		{
			name:     "L10 fractional progressToken 1.25 fails pre-IO",
			req:      `{"jsonrpc":"2.0","id":20,"method":"tools/call","params":{"_meta":{"progressToken":1.25},"name":"sismo_feed"}}`,
			wantCode: -32602,
		},
		{
			name:     "L06 event C1 control fails pre-IO",
			req:      `{"jsonrpc":"2.0","id":21,"method":"tools/call","params":{"name":"sismo_event","arguments":{"evid":"a\u009bb"}}}`,
			wantCode: -32602,
		},
		{
			name:     "M12 unpaired surrogate request ID rejected",
			req:      `{"jsonrpc":"2.0","id":"\ud800","method":"ping"}`,
			wantCode: -32600,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			before := hits.Load()
			resps := runSession(t, client, initLine, tt.req)
			if len(resps) < 2 {
				t.Fatalf("expected 2 responses, got %v", resps)
			}
			errObj, ok := resps[1]["error"].(map[string]any)
			if !ok {
				t.Fatalf("expected JSON-RPC error, got %v", resps[1])
			}
			if errObj["code"].(float64) != tt.wantCode {
				t.Fatalf("got code %v, want %v (msg=%v)", errObj["code"], tt.wantCode, errObj["message"])
			}
			if hits.Load() != before {
				t.Fatalf("validation hit upstream network! hits went from %d to %d", before, hits.Load())
			}
		})
	}
}

func TestMCPTimeoutVsCancellationAndDuplicateInflightID(t *testing.T) {
	t.Run("deadline timeout returns structured timeout error instead of silent drop", func(t *testing.T) {
		release := make(chan struct{})
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			select {
			case <-release:
				_, _ = w.Write([]byte(mcpFixtureXML))
			case <-r.Context().Done():
			}
		}))
		defer srv.Close()
		defer close(release)

		client := sismo.NewClient(sismo.WithBaseURL(srv.URL), sismo.WithRetryDelay(0))
		in := strings.NewReader(initLine + "\n" + `{"jsonrpc":"2.0","id":42,"method":"tools/call","params":{"name":"sismo_feed"}}` + "\n")
		var out bytes.Buffer
		err := serveStdio(context.Background(), client, "dev", in, &out, serveOptions{
			toolTimeout:          60 * time.Millisecond,
			eofDrainTimeout:      time.Second,
			writeShutdownTimeout: 100 * time.Millisecond,
		})
		if err != nil {
			t.Fatalf("serveStdio error: %v", err)
		}
		var timeoutPayload map[string]any
		for _, line := range strings.Split(strings.TrimSpace(out.String()), "\n") {
			var resp map[string]any
			if err := json.Unmarshal([]byte(line), &resp); err != nil {
				t.Fatalf("invalid JSON line %q: %v", line, err)
			}
			if idf, ok := resp["id"].(float64); ok && int(idf) == 42 {
				res := resp["result"].(map[string]any)
				if isErr, _ := res["isError"].(bool); !isErr {
					t.Fatalf("expected isError=true for timeout, got %v", res)
				}
				txt := res["content"].([]any)[0].(map[string]any)["text"].(string)
				if err := json.Unmarshal([]byte(txt), &timeoutPayload); err != nil {
					t.Fatalf("invalid timeout payload JSON: %v", err)
				}
			}
		}
		if timeoutPayload == nil || timeoutPayload["error"].(map[string]any)["code"] != "timeout" {
			t.Fatalf("expected structured timeout error for id 42, got stdout:\n%s", out.String())
		}
	})

	t.Run("L17+M12 client cancellation via 7.7e1 cancels active HTTP and suppresses response; duplicate 77.0 rejected", func(t *testing.T) {
		started := make(chan struct{}, 1)
		canceled := make(chan struct{}, 1)
		release := make(chan struct{})
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			select {
			case started <- struct{}{}:
			default:
			}
			select {
			case <-release:
				_, _ = w.Write([]byte(mcpFixtureXML))
			case <-r.Context().Done():
				select {
				case canceled <- struct{}{}:
				default:
				}
			}
		}))
		defer srv.Close()
		defer close(release)

		client := sismo.NewClient(sismo.WithBaseURL(srv.URL), sismo.WithRetryDelay(0))
		pr, pw := io.Pipe()
		var out bytes.Buffer
		done := make(chan error, 1)
		go func() {
			done <- serveStdio(context.Background(), client, "dev", pr, &out, serveOptions{
				toolTimeout:          2 * time.Second,
				eofDrainTimeout:      time.Second,
				writeShutdownTimeout: 100 * time.Millisecond,
			})
		}()

		_, _ = io.WriteString(pw, initLine+"\n")
		_, _ = io.WriteString(pw, `{"jsonrpc":"2.0","id":77,"method":"tools/call","params":{"name":"sismo_feed"}}`+"\n")
		select {
		case <-started:
		case <-time.After(time.Second):
			t.Fatal("timed out waiting for HTTP handler start")
		}
		// Duplicate active ID 77.0 sent while 77 is still in flight
		_, _ = io.WriteString(pw, `{"jsonrpc":"2.0","id":77.0,"method":"ping"}`+"\n")
		// Integral scientific notation 7.7e1 cancels active 77!
		_, _ = io.WriteString(pw, `{"jsonrpc":"2.0","method":"notifications/cancelled","params":{"requestId":7.7e1,"reason":"user canceled"}}`+"\n")
		select {
		case <-canceled:
		case <-time.After(time.Second):
			t.Fatal("M12 regression: 7.7e1 cancellation did not cancel active HTTP request for ID 77")
		}
		// Verify exact integral request IDs 401.0 and 402e0 are accepted and preserve raw ID
		_, _ = io.WriteString(pw, `{"jsonrpc":"2.0","id":401.0,"method":"ping"}`+"\n")
		_, _ = io.WriteString(pw, `{"jsonrpc":"2.0","id":402e0,"method":"ping"}`+"\n")
		_ = pw.Close()

		if err := <-done; err != nil {
			t.Fatalf("serveStdio error: %v", err)
		}
		lines := strings.Split(strings.TrimSpace(out.String()), "\n")
		if len(lines) != 4 {
			t.Fatalf("expected 4 lines (init, dup 77.0, ping 401.0, ping 402e0), got %d:\n%s", len(lines), out.String())
		}
		if !strings.Contains(lines[1], "duplicate in-flight request id") {
			t.Fatalf("expected duplicate in-flight error, got %s", lines[1])
		}
		if !strings.Contains(lines[2], `"id":401.0`) || !strings.Contains(lines[3], `"id":402e0`) {
			t.Fatalf("expected raw integral IDs preserved: %s | %s", lines[2], lines[3])
		}
	})

	t.Run("M12 unpaired surrogate cancel cannot cancel U+FFFD request", func(t *testing.T) {
		started := make(chan struct{}, 1)
		release := make(chan struct{})
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			select {
			case started <- struct{}{}:
			default:
			}
			select {
			case <-release:
				_, _ = w.Write([]byte(mcpFixtureXML))
			case <-r.Context().Done():
			}
		}))
		defer srv.Close()

		client := sismo.NewClient(sismo.WithBaseURL(srv.URL), sismo.WithRetryDelay(0))
		pr, pw := io.Pipe()
		var out bytes.Buffer
		done := make(chan error, 1)
		go func() {
			done <- serveStdio(context.Background(), client, "dev", pr, &out, serveOptions{
				toolTimeout:          2 * time.Second,
				eofDrainTimeout:      time.Second,
				writeShutdownTimeout: 100 * time.Millisecond,
			})
		}()

		_, _ = io.WriteString(pw, initLine+"\n")
		_, _ = io.WriteString(pw, `{"jsonrpc":"2.0","id":"\ufffd","method":"tools/call","params":{"name":"sismo_feed"}}`+"\n")
		select {
		case <-started:
		case <-time.After(time.Second):
			t.Fatal("timed out waiting for HTTP handler start")
		}
		// Unpaired surrogate \ud800 MUST NOT cancel real \ufffd!
		_, _ = io.WriteString(pw, `{"jsonrpc":"2.0","method":"notifications/cancelled","params":{"requestId":"\ud800"}}`+"\n")
		time.Sleep(30 * time.Millisecond)
		close(release)
		_ = pw.Close()

		if err := <-done; err != nil {
			t.Fatalf("serveStdio error: %v", err)
		}
		if !strings.Contains(out.String(), "es2026yqqyj") {
			t.Fatalf("M12 regression: unpaired surrogate canceled real U+FFFD request! out=%s", out.String())
		}
	})
}

func TestMCPCleanEOFDrainBoundedOnStalledStdout(t *testing.T) {
	srv := newMCPFixtureServer(t, nil)
	defer srv.Close()
	client := sismo.NewClient(sismo.WithBaseURL(srv.URL), sismo.WithRetryDelay(0))

	var sb strings.Builder
	sb.WriteString(initLine + "\n")
	for i := 2; i <= 13; i++ {
		sb.WriteString(`{"jsonrpc":"2.0","id":` + string(rune('a'+i)) + `,"method":"tools/list"}` + "\n")
	}
	// Use valid numeric IDs for 12 tools/list calls.
	sb.Reset()
	sb.WriteString(initLine + "\n")
	for i := 2; i <= 13; i++ {
		sb.WriteString(`{"jsonrpc":"2.0","id":`)
		sb.WriteString(jsonNumber(i))
		sb.WriteString(`,"method":"tools/list"}` + "\n")
	}

	bw := &blockingWriter{block: make(chan struct{})}
	defer close(bw.block)

	done := make(chan error, 1)
	go func() {
		done <- serveStdio(context.Background(), client, "dev", strings.NewReader(sb.String()), bw, serveOptions{
			toolTimeout:          time.Second,
			eofDrainTimeout:      120 * time.Millisecond,
			writeShutdownTimeout: 50 * time.Millisecond,
		})
	}()

	select {
	case err := <-done:
		if err == nil {
			t.Fatal("M15 regression: expected non-nil undelivered-output error on stalled stdout EOF drain")
		}
	case <-time.After(800 * time.Millisecond):
		t.Fatal("M15 regression: clean EOF hung indefinitely on stalled stdout")
	}
}

func jsonNumber(n int) string {
	b, _ := json.Marshal(n)
	return string(b)
}

type blockingWriter struct {
	block chan struct{}
}

func (b *blockingWriter) Write(p []byte) (int, error) {
	<-b.block
	return len(p), nil
}

func TestMCPSIGTERMExitsPromptlyOnStalledStdout(t *testing.T) {
	srv := newMCPFixtureServer(t, nil)
	defer srv.Close()
	client := sismo.NewClient(sismo.WithBaseURL(srv.URL), sismo.WithRetryDelay(0))

	pr, pw := io.Pipe()
	defer pw.Close()
	bw := &blockingWriter{block: make(chan struct{})}
	defer close(bw.block)

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- serveStdio(ctx, client, "dev", pr, bw, serveOptions{
			toolTimeout:          time.Second,
			eofDrainTimeout:      time.Second,
			writeShutdownTimeout: 50 * time.Millisecond,
		})
	}()

	_, _ = io.WriteString(pw, initLine+"\n")
	time.Sleep(30 * time.Millisecond)
	cancel()

	select {
	case <-done:
	case <-time.After(500 * time.Millisecond):
		t.Fatal("serveStdio hung on stalled stdout after context cancellation")
	}
}

func TestMCPReviewRemediations(t *testing.T) {
	t.Run("sismo_feed tool description documents notable threshold and sismo_recent", func(t *testing.T) {
		srv := newMCPFixtureServer(t, nil)
		defer srv.Close()
		client := sismo.NewClient(sismo.WithBaseURL(srv.URL), sismo.WithRetryDelay(0))

		resps := runSession(t, client, initLine, `{"jsonrpc":"2.0","id":2,"method":"tools/list"}`)
		tools := resps[1]["result"].(map[string]any)["tools"].([]any)
		var feedDesc string
		for _, rawT := range tools {
			tm := rawT.(map[string]any)
			if tm["name"] == "sismo_feed" {
				feedDesc = strings.ToLower(tm["description"].(string))
			}
		}
		if !strings.Contains(feedDesc, "notable") || !strings.Contains(feedDesc, "sismo_recent") {
			t.Fatalf("sismo_feed description should document notable/above-threshold scope and reference sismo_recent, got %q", feedDesc)
		}
	})

	t.Run("sismo_recent days exceeding dataset coverage surfaces warning", func(t *testing.T) {
		srv := newMCPFixtureServer(t, nil)
		defer srv.Close()
		now := time.Date(2026, 12, 17, 17, 0, 0, 0, time.UTC)
		client := sismo.NewClient(sismo.WithBaseURL(srv.URL), sismo.WithNowFunc(func() time.Time { return now }), sismo.WithRetryDelay(0))

		resps := runSession(t, client,
			initLine,
			`{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"sismo_recent","arguments":{"dataset":"spain","days":365}}}`,
		)
		res := resps[1]["result"].(map[string]any)
		txt := res["content"].([]any)[0].(map[string]any)["text"].(string)
		if !strings.Contains(txt, "~30 days") {
			t.Fatalf("expected ~30 days coverage warning in MCP response, got:\n%s", txt)
		}
	})

	t.Run("sismo_recent min_mag on all-missing-magnitude dataset returns structured upstream_error", func(t *testing.T) {
		noMagJS := `var tproximos={"type":"FeatureCollection","features":[
{"type":"Feature","geometry":{"type":"Point","coordinates":[-3.5,37.1]},"properties":{"evid":"esNoMag","mag":null,"fecha":"2026-12-17 15:00:00","loc":"GRANADA"}}
]};
var tproximos_canarias={"type":"FeatureCollection","features":[]};
var tproximos_antartida={"type":"FeatureCollection","features":[]};
var tmundiales={"type":"FeatureCollection","features":[]};`
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			_, _ = w.Write([]byte(noMagJS))
		}))
		defer srv.Close()
		now := time.Date(2026, 12, 17, 17, 0, 0, 0, time.UTC)
		client := sismo.NewClient(sismo.WithBaseURL(srv.URL), sismo.WithNowFunc(func() time.Time { return now }), sismo.WithRetryDelay(0))

		resps := runSession(t, client,
			initLine,
			`{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"sismo_recent","arguments":{"min_mag":2.5}}}`,
		)
		res := resps[1]["result"].(map[string]any)
		if isErr, _ := res["isError"].(bool); !isErr {
			t.Fatalf("expected isError=true for all-missing-magnitude min_mag query, got %+v", res)
		}
		txt := res["content"].([]any)[0].(map[string]any)["text"].(string)
		if !strings.Contains(txt, `"upstream_error"`) {
			t.Fatalf("expected upstream_error code, got:\n%s", txt)
		}
	})
}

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
	started := make(chan struct{}, 2)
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
	defer close(release)

	client := sismo.NewClient(sismo.WithBaseURL(srv.URL), sismo.WithRetryDelay(0))

	t.Run("deadline timeout returns structured timeout error instead of silent drop", func(t *testing.T) {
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

	t.Run("client cancellation suppresses response and inflight duplicate ID is rejected", func(t *testing.T) {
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
		<-started
		// Duplicate active ID 77 sent while 77 is still in flight
		_, _ = io.WriteString(pw, `{"jsonrpc":"2.0","id":77,"method":"ping"}`+"\n")
		// Cancel active 77
		_, _ = io.WriteString(pw, `{"jsonrpc":"2.0","method":"notifications/cancelled","params":{"requestId":77,"reason":"user canceled"}}`+"\n")
		_ = pw.Close()

		if err := <-done; err != nil {
			t.Fatalf("serveStdio error: %v", err)
		}
		lines := strings.Split(strings.TrimSpace(out.String()), "\n")
		// Should contain init(1) + duplicate inflight error(77), and NOT a tool result for canceled 77!
		if len(lines) != 2 {
			t.Fatalf("expected 2 lines (init + dup inflight error), got %d:\n%s", len(lines), out.String())
		}
		if !strings.Contains(lines[1], "duplicate in-flight request id") {
			t.Fatalf("expected duplicate in-flight error, got %s", lines[1])
		}
	})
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

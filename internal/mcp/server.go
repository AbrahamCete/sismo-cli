package mcp

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/big"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode/utf8"

	"github.com/AbrahamCete/sismo-cli/internal/sismo"
)

const (
	defaultProtocolVersion      = "2025-06-18"
	maxFrameBytes               = 10 << 20 // 10 MiB per JSON-RPC line
	maxConcurrentToolCalls      = 4
	maxInflightToolCalls        = 16
	defaultToolTimeout          = 25 * time.Second
	eofDrainTimeout             = 5 * time.Second
	defaultWriteShutdownTimeout = 150 * time.Millisecond
	writerQueueCapacity         = maxInflightToolCalls + 16
	maxJSONValidationDepth      = 64
)

var supportedProtocolVersions = map[string]bool{
	"2024-11-05": true,
	"2025-06-18": true,
}

var mcpAllowedDatasets = map[string]bool{
	sismo.DatasetSpain:      true,
	sismo.DatasetCanarias:   true,
	sismo.DatasetAntarctica: true,
	sismo.DatasetWorld:      true,
}

type rpcResponse struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id"`
	Result  any             `json:"result,omitempty"`
	Error   *rpcError       `json:"error,omitempty"`
}

type rpcError struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
}

type toolAnnotations struct {
	ReadOnlyHint    bool `json:"readOnlyHint"`
	DestructiveHint bool `json:"destructiveHint"`
	IdempotentHint  bool `json:"idempotentHint"`
	OpenWorldHint   bool `json:"openWorldHint"`
}

type toolDefinition struct {
	Name        string          `json:"name"`
	Description string          `json:"description"`
	InputSchema map[string]any  `json:"inputSchema"`
	Annotations toolAnnotations `json:"annotations"`
}

type toolContent struct {
	Type string `json:"type"`
	Text string `json:"text"`
}

type toolCallResult struct {
	Content []toolContent `json:"content"`
	IsError bool          `json:"isError,omitempty"`
}

type readEvent struct {
	line     []byte
	tooLarge bool
	err      error
}

type inflightEntry struct {
	token          uint64
	cancel         context.CancelFunc
	clientCanceled *atomic.Bool
}

type serveOptions struct {
	toolTimeout          time.Duration
	eofDrainTimeout      time.Duration
	writeShutdownTimeout time.Duration
}

func defaultServeOptions() serveOptions {
	return serveOptions{
		toolTimeout:          defaultToolTimeout,
		eofDrainTimeout:      eofDrainTimeout,
		writeShutdownTimeout: defaultWriteShutdownTimeout,
	}
}

// ServeStdio runs a strictly read-only MCP JSON-RPC 2.0 server over stdin/stdout.
func ServeStdio(ctx context.Context, client *sismo.Client, version string, stdin io.Reader, stdout io.Writer) error {
	return serveStdio(ctx, client, version, stdin, stdout, defaultServeOptions())
}

func serveStdio(ctx context.Context, client *sismo.Client, version string, stdin io.Reader, stdout io.Writer, opts serveOptions) error {
	if client == nil {
		client = sismo.NewClient()
	}
	if version == "" {
		version = "dev"
	}
	if opts.toolTimeout <= 0 {
		opts.toolTimeout = defaultToolTimeout
	}
	if opts.eofDrainTimeout <= 0 {
		opts.eofDrainTimeout = eofDrainTimeout
	}
	if opts.writeShutdownTimeout <= 0 {
		opts.writeShutdownTimeout = defaultWriteShutdownTimeout
	}

	sessionCtx, sessionCancel := context.WithCancel(ctx)
	defer sessionCancel()

	var writeErrMu sync.Mutex
	var fatalWriteErr error
	setWriteErr := func(err error) {
		writeErrMu.Lock()
		if fatalWriteErr == nil {
			fatalWriteErr = err
		}
		writeErrMu.Unlock()
	}
	getWriteErr := func() error {
		writeErrMu.Lock()
		defer writeErrMu.Unlock()
		return fatalWriteErr
	}

	outCh := make(chan []byte, writerQueueCapacity)
	writerDone := make(chan struct{})
	go func() {
		defer close(writerDone)
		for payload := range outCh {
			if _, err := stdout.Write(payload); err != nil {
				setWriteErr(err)
				sessionCancel()
				return
			}
		}
	}()

	stdinEOF := make(chan struct{})
	events := make(chan readEvent, 1)
	go readFrames(sessionCtx, stdin, events, stdinEOF)

	send := func(resp rpcResponse) error {
		if err := getWriteErr(); err != nil {
			return err
		}
		var buf bytes.Buffer
		enc := json.NewEncoder(&buf)
		enc.SetEscapeHTML(false)
		if err := enc.Encode(resp); err != nil {
			return err
		}
		payload := buf.Bytes()
		select {
		case outCh <- payload:
			return nil
		case <-writerDone:
			if err := getWriteErr(); err != nil {
				return err
			}
			return io.ErrClosedPipe
		case <-sessionCtx.Done():
			return getWriteErr()
		case <-stdinEOF:
			// M15: Stdin closed while stdout queue is full; bound the enqueue wait so EOF
			// shutdown cannot hang indefinitely on a stalled stdout consumer.
			timer := time.NewTimer(opts.eofDrainTimeout)
			defer timer.Stop()
			select {
			case outCh <- payload:
				return nil
			case <-writerDone:
				if err := getWriteErr(); err != nil {
					return err
				}
				return io.ErrClosedPipe
			case <-sessionCtx.Done():
				return getWriteErr()
			case <-timer.C:
				err := errors.New("stdout writer timed out during EOF drain: undelivered output")
				setWriteErr(err)
				sessionCancel()
				return err
			}
		}
	}

	var inflightMu sync.Mutex
	inflight := map[string]inflightEntry{}
	var tokenSeq atomic.Uint64
	sem := make(chan struct{}, maxConcurrentToolCalls)
	var wg sync.WaitGroup
	initialized := false

	waitWorkers := func(deadline time.Time, immediateCancel bool) {
		done := make(chan struct{})
		go func() {
			wg.Wait()
			close(done)
		}()
		if immediateCancel {
			sessionCancel()
			<-done
			return
		}
		rem := time.Until(deadline)
		if rem <= 0 {
			sessionCancel()
			<-done
			return
		}
		timer := time.NewTimer(rem)
		defer timer.Stop()
		select {
		case <-done:
		case <-ctx.Done():
			sessionCancel()
			<-done
		case <-timer.C:
			sessionCancel()
			<-done
		}
	}

	// M15: Bound BOTH worker drain and final writerDone drain under one unified budget
	// so clean EOF on a stalled stdout never waits indefinitely and surfaces undelivered output.
	shutdown := func(drain time.Duration) error {
		var deadline time.Time
		if drain > 0 {
			deadline = time.Now().Add(drain)
			waitWorkers(deadline, false)
		} else {
			deadline = time.Now().Add(opts.writeShutdownTimeout)
			waitWorkers(deadline, true)
		}

		close(outCh)

		waitBudget := opts.writeShutdownTimeout
		if drain > 0 && sessionCtx.Err() == nil {
			rem := time.Until(deadline)
			if rem < 0 {
				rem = 0
			}
			waitBudget = rem
		}

		if waitBudget == 0 {
			select {
			case <-writerDone:
				return getWriteErr()
			default:
				if err := getWriteErr(); err != nil {
					return err
				}
				if drain > 0 {
					return errors.New("stdout writer timed out during EOF drain: undelivered output")
				}
				return nil
			}
		}

		timer := time.NewTimer(waitBudget)
		defer timer.Stop()
		select {
		case <-writerDone:
			return getWriteErr()
		case <-ctx.Done():
			// Parent context canceled while draining; give writeShutdownTimeout grace then exit.
			if drain > 0 {
				grace := time.NewTimer(opts.writeShutdownTimeout)
				defer grace.Stop()
				select {
				case <-writerDone:
				case <-grace.C:
				}
			}
			return getWriteErr()
		case <-timer.C:
			if err := getWriteErr(); err != nil {
				return err
			}
			if drain > 0 {
				return errors.New("stdout writer timed out during EOF drain: undelivered output")
			}
			return nil
		}
	}

	for {
		var ev readEvent
		var ok bool
		select {
		case <-sessionCtx.Done():
			return shutdown(0)
		case ev, ok = <-events:
			if !ok {
				return shutdown(opts.eofDrainTimeout)
			}
		}

		if ev.err != nil {
			if werr := shutdown(0); werr != nil {
				return werr
			}
			return ev.err
		}
		if ev.tooLarge {
			if err := send(rpcResponse{
				JSONRPC: "2.0",
				ID:      json.RawMessage("null"),
				Error:   &rpcError{Code: -32600, Message: fmt.Sprintf("invalid request: frame exceeds %d-byte limit", maxFrameBytes)},
			}); err != nil {
				if werr := shutdown(0); werr != nil {
					return werr
				}
				return err
			}
			continue
		}

		trimmed := trimJSONWhitespace(ev.line)
		if len(trimmed) == 0 {
			continue
		}
		if !utf8.Valid(trimmed) {
			if err := send(rpcResponse{JSONRPC: "2.0", ID: json.RawMessage("null"), Error: &rpcError{Code: -32700, Message: "parse error: invalid UTF-8"}}); err != nil {
				if werr := shutdown(0); werr != nil {
					return werr
				}
				return err
			}
			continue
		}
		if !json.Valid(trimmed) {
			if err := send(rpcResponse{JSONRPC: "2.0", ID: json.RawMessage("null"), Error: &rpcError{Code: -32700, Message: "parse error: malformed JSON"}}); err != nil {
				if werr := shutdown(0); werr != nil {
					return werr
				}
				return err
			}
			continue
		}
		if trimmed[0] != '{' {
			if err := send(rpcResponse{JSONRPC: "2.0", ID: json.RawMessage("null"), Error: &rpcError{Code: -32600, Message: "invalid request: expected JSON object"}}); err != nil {
				if werr := shutdown(0); werr != nil {
					return werr
				}
				return err
			}
			continue
		}

		raw, err := parseObjectNoDuplicateKeys(trimmed)
		if err != nil {
			if err := send(rpcResponse{JSONRPC: "2.0", ID: json.RawMessage("null"), Error: &rpcError{Code: -32600, Message: "invalid request: " + err.Error()}}); err != nil {
				if werr := shutdown(0); werr != nil {
					return werr
				}
				return err
			}
			continue
		}
		// Recursively validate any non-params extension fields on the envelope so duplicate
		// keys inside accepted extension objects/arrays cannot bypass no-duplicate-key guarantees.
		extErr := error(nil)
		for k, v := range raw {
			if k == "jsonrpc" || k == "method" || k == "id" || k == "params" {
				continue
			}
			if err := validateNoDuplicateKeysRecursive(v, 0); err != nil {
				extErr = err
				break
			}
		}
		if extErr != nil {
			if err := send(rpcResponse{JSONRPC: "2.0", ID: json.RawMessage("null"), Error: &rpcError{Code: -32600, Message: "invalid request: " + extErr.Error()}}); err != nil {
				if werr := shutdown(0); werr != nil {
					return werr
				}
				return err
			}
			continue
		}

		var jrpc string
		if rawJrpc, ok := raw["jsonrpc"]; !ok || decodeStrictStringToken(rawJrpc, &jrpc) != nil || jrpc != "2.0" {
			if err := send(rpcResponse{JSONRPC: "2.0", ID: json.RawMessage("null"), Error: &rpcError{Code: -32600, Message: "invalid request: jsonrpc must be \"2.0\""}}); err != nil {
				if werr := shutdown(0); werr != nil {
					return werr
				}
				return err
			}
			continue
		}
		var method string
		if rawMethod, ok := raw["method"]; !ok || decodeStrictStringToken(rawMethod, &method) != nil || strings.TrimSpace(method) == "" {
			if err := send(rpcResponse{JSONRPC: "2.0", ID: json.RawMessage("null"), Error: &rpcError{Code: -32600, Message: "invalid request: method must be a non-empty string"}}); err != nil {
				if werr := shutdown(0); werr != nil {
					return werr
				}
				return err
			}
			continue
		}

		idRaw, hasID := raw["id"]
		if !hasID {
			if method == "notifications/cancelled" {
				if p, ok := raw["params"]; ok {
					if key, ok := parseCancelledNotificationParams(p); ok {
						inflightMu.Lock()
						if entry, exists := inflight[key]; exists {
							entry.clientCanceled.Store(true)
							entry.cancel()
						}
						inflightMu.Unlock()
					}
				}
			}
			continue
		}

		idKey, validID := canonicalRequestID(idRaw)
		if !validID {
			if err := send(rpcResponse{JSONRPC: "2.0", ID: json.RawMessage("null"), Error: &rpcError{Code: -32600, Message: "invalid request: id must be a valid string or integer"}}); err != nil {
				if werr := shutdown(0); werr != nil {
					return werr
				}
				return err
			}
			continue
		}

		inflightMu.Lock()
		_, dupInflight := inflight[idKey]
		inflightMu.Unlock()
		if dupInflight {
			if err := send(rpcResponse{JSONRPC: "2.0", ID: idRaw, Error: &rpcError{Code: -32600, Message: "invalid request: duplicate in-flight request id"}}); err != nil {
				if werr := shutdown(0); werr != nil {
					return werr
				}
				return err
			}
			continue
		}

		params, hasParams := raw["params"]
		if hasParams {
			if err := validateNoDuplicateKeysRecursive(params, 0); err != nil {
				if serr := send(rpcResponse{JSONRPC: "2.0", ID: idRaw, Error: &rpcError{Code: -32602, Message: "invalid params: " + err.Error()}}); serr != nil {
					if werr := shutdown(0); werr != nil {
						return werr
					}
					return serr
				}
				continue
			}
		}

		switch method {
		case "initialize":
			if initialized {
				if err := send(rpcResponse{JSONRPC: "2.0", ID: idRaw, Error: &rpcError{Code: -32600, Message: "invalid request: server already initialized"}}); err != nil {
					if werr := shutdown(0); werr != nil {
						return werr
					}
					return err
				}
				continue
			}
			resp, okInit := handleInitialize(idRaw, version, params, hasParams)
			if okInit {
				initialized = true
			}
			if err := send(resp); err != nil {
				if werr := shutdown(0); werr != nil {
					return werr
				}
				return err
			}

		case "ping":
			if hasParams {
				if err := validateEmptyObjectParams(params); err != nil {
					if serr := send(rpcResponse{JSONRPC: "2.0", ID: idRaw, Error: &rpcError{Code: -32602, Message: "invalid ping params: " + err.Error()}}); serr != nil {
						if werr := shutdown(0); werr != nil {
							return werr
						}
						return serr
					}
					continue
				}
			}
			if err := send(rpcResponse{JSONRPC: "2.0", ID: idRaw, Result: map[string]any{}}); err != nil {
				if werr := shutdown(0); werr != nil {
					return werr
				}
				return err
			}

		case "tools/list":
			if !initialized {
				if err := send(rpcResponse{JSONRPC: "2.0", ID: idRaw, Error: &rpcError{Code: -32600, Message: "invalid request: server not initialized"}}); err != nil {
					if werr := shutdown(0); werr != nil {
						return werr
					}
					return err
				}
				continue
			}
			if hasParams {
				if err := validateToolsListParams(params); err != nil {
					if serr := send(rpcResponse{JSONRPC: "2.0", ID: idRaw, Error: &rpcError{Code: -32602, Message: "invalid tools/list params: " + err.Error()}}); serr != nil {
						if werr := shutdown(0); werr != nil {
							return werr
						}
						return serr
					}
					continue
				}
			}
			if err := send(rpcResponse{JSONRPC: "2.0", ID: idRaw, Result: map[string]any{"tools": listTools()}}); err != nil {
				if werr := shutdown(0); werr != nil {
					return werr
				}
				return err
			}

		case "tools/call":
			if !initialized {
				if err := send(rpcResponse{JSONRPC: "2.0", ID: idRaw, Error: &rpcError{Code: -32600, Message: "invalid request: server not initialized"}}); err != nil {
					if werr := shutdown(0); werr != nil {
						return werr
					}
					return err
				}
				continue
			}
			if !hasParams {
				if err := send(rpcResponse{JSONRPC: "2.0", ID: idRaw, Error: &rpcError{Code: -32602, Message: "invalid tools/call params: missing params"}}); err != nil {
					if werr := shutdown(0); werr != nil {
						return werr
					}
					return err
				}
				continue
			}

			reqCtx, cancel := context.WithTimeout(sessionCtx, opts.toolTimeout)
			tok := tokenSeq.Add(1)
			clientCanceled := &atomic.Bool{}

			inflightMu.Lock()
			if _, dup := inflight[idKey]; dup {
				inflightMu.Unlock()
				cancel()
				if err := send(rpcResponse{JSONRPC: "2.0", ID: idRaw, Error: &rpcError{Code: -32600, Message: "invalid request: duplicate in-flight request id"}}); err != nil {
					if werr := shutdown(0); werr != nil {
						return werr
					}
					return err
				}
				continue
			}
			if len(inflight) >= maxInflightToolCalls {
				inflightMu.Unlock()
				cancel()
				if err := send(rpcResponse{JSONRPC: "2.0", ID: idRaw, Error: &rpcError{Code: -32000, Message: "server busy: too many concurrent tool calls"}}); err != nil {
					if werr := shutdown(0); werr != nil {
						return werr
					}
					return err
				}
				continue
			}
			inflight[idKey] = inflightEntry{token: tok, cancel: cancel, clientCanceled: clientCanceled}
			inflightMu.Unlock()

			idCopy := append(json.RawMessage(nil), idRaw...)
			paramsCopy := append(json.RawMessage(nil), params...)

			wg.Add(1)
			go func() {
				defer wg.Done()
				defer func() {
					cancel()
					inflightMu.Lock()
					if cur, exists := inflight[idKey]; exists && cur.token == tok {
						delete(inflight, idKey)
					}
					inflightMu.Unlock()
				}()

				select {
				case sem <- struct{}{}:
					defer func() { <-sem }()
				case <-reqCtx.Done():
					if !clientCanceled.Load() && sessionCtx.Err() == nil && errors.Is(reqCtx.Err(), context.DeadlineExceeded) {
						_ = send(toolJSONResponse(idCopy, map[string]any{
							"error": map[string]any{
								"code":    "timeout",
								"message": "tool call timed out waiting for execution slot",
							},
						}, true))
					}
					return
				}

				resp := handleToolCall(reqCtx, client, idCopy, paramsCopy)
				if clientCanceled.Load() || sessionCtx.Err() != nil {
					return
				}
				if errors.Is(reqCtx.Err(), context.DeadlineExceeded) {
					_ = send(toolJSONResponse(idCopy, map[string]any{
						"error": map[string]any{
							"code":    "timeout",
							"message": "tool call timed out",
						},
					}, true))
					return
				}
				if reqCtx.Err() != nil {
					return
				}
				_ = send(resp)
			}()

		default:
			if err := send(rpcResponse{JSONRPC: "2.0", ID: idRaw, Error: &rpcError{Code: -32601, Message: fmt.Sprintf("method not found: %s", method)}}); err != nil {
				if werr := shutdown(0); werr != nil {
					return werr
				}
				return err
			}
		}
	}
}

func readFrames(ctx context.Context, r io.Reader, out chan<- readEvent, eofSignal chan<- struct{}) {
	defer close(out)
	defer close(eofSignal)
	br := bufio.NewReaderSize(r, 64*1024)
	var buf bytes.Buffer

	for {
		buf.Reset()
		tooLarge := false
		for {
			chunk, err := br.ReadSlice('\n')
			if errors.Is(err, bufio.ErrBufferFull) {
				if !tooLarge {
					if buf.Len()+len(chunk) > maxFrameBytes {
						tooLarge = true
						buf.Reset()
					} else {
						buf.Write(chunk)
					}
				}
				continue
			}
			if !tooLarge {
				if buf.Len()+len(chunk) > maxFrameBytes {
					tooLarge = true
					buf.Reset()
				} else {
					buf.Write(chunk)
				}
			}
			if err != nil {
				if errors.Is(err, io.EOF) {
					if tooLarge {
						select {
						case out <- readEvent{tooLarge: true}:
						case <-ctx.Done():
						}
					} else if buf.Len() > 0 {
						line := append([]byte(nil), buf.Bytes()...)
						select {
						case out <- readEvent{line: line}:
						case <-ctx.Done():
						}
					}
					return
				}
				select {
				case out <- readEvent{err: err}:
				case <-ctx.Done():
				}
				return
			}
			ev := readEvent{tooLarge: tooLarge}
			if !tooLarge {
				ev.line = append([]byte(nil), buf.Bytes()...)
			}
			select {
			case out <- ev:
			case <-ctx.Done():
				return
			}
			break
		}
	}
}

func trimJSONWhitespace(b []byte) []byte {
	start := 0
	for start < len(b) && isJSONWhitespace(b[start]) {
		start++
	}
	end := len(b)
	for end > start && isJSONWhitespace(b[end-1]) {
		end--
	}
	return b[start:end]
}

func isJSONWhitespace(c byte) bool {
	return c == ' ' || c == '\t' || c == '\r' || c == '\n'
}

// hasUnpairedSurrogateEscape detects ill-formed UTF-16 surrogate escapes (\ud800..\udfff)
// in a raw JSON string token BEFORE json.Unmarshal silently replaces them with U+FFFD (M12).
func hasUnpairedSurrogateEscape(raw []byte) bool {
	if len(raw) < 2 || raw[0] != '"' || raw[len(raw)-1] != '"' {
		return false
	}
	inner := raw[1 : len(raw)-1]
	for i := 0; i < len(inner); i++ {
		if inner[i] != '\\' {
			continue
		}
		if i+1 >= len(inner) {
			return false
		}
		if inner[i+1] != 'u' {
			i++
			continue
		}
		if i+6 > len(inner) {
			return false
		}
		val, ok := parseHex4(inner[i+2 : i+6])
		if !ok {
			return false
		}
		if val >= 0xDC00 && val <= 0xDFFF {
			// Isolated low surrogate.
			return true
		}
		if val >= 0xD800 && val <= 0xDBFF {
			// High surrogate MUST be immediately followed by \u + low surrogate.
			if i+12 > len(inner) || inner[i+6] != '\\' || inner[i+7] != 'u' {
				return true
			}
			low, okLow := parseHex4(inner[i+8 : i+12])
			if !okLow || low < 0xDC00 || low > 0xDFFF {
				return true
			}
			i += 11
			continue
		}
		i += 5
	}
	return false
}

func parseHex4(b []byte) (uint16, bool) {
	if len(b) != 4 {
		return 0, false
	}
	var out uint16
	for i := 0; i < 4; i++ {
		c := b[i]
		var d uint16
		switch {
		case c >= '0' && c <= '9':
			d = uint16(c - '0')
		case c >= 'a' && c <= 'f':
			d = uint16(c-'a') + 10
		case c >= 'A' && c <= 'F':
			d = uint16(c-'A') + 10
		default:
			return 0, false
		}
		out = (out << 4) | d
	}
	return out, true
}

func decodeStrictStringToken(raw json.RawMessage, dst *string) error {
	trimmed := trimJSONWhitespace(raw)
	if len(trimmed) == 0 || trimmed[0] != '"' {
		return errors.New("expected JSON string")
	}
	if hasUnpairedSurrogateEscape(trimmed) {
		return errors.New("string contains unpaired UTF-16 surrogate escape")
	}
	return json.Unmarshal(trimmed, dst)
}

// canonicalRequestID canonicalizes string and exact-integral numeric JSON-RPC request IDs (M12).
// Rejects unpaired surrogate escapes in strings and accepts exact integer forms such as 77.0 or 7.7e1.
func canonicalRequestID(raw json.RawMessage) (string, bool) {
	trimmed := trimJSONWhitespace(raw)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		return "", false
	}
	if trimmed[0] == '"' {
		var s string
		if err := decodeStrictStringToken(trimmed, &s); err != nil {
			return "", false
		}
		return "s:" + s, true
	}
	if (trimmed[0] >= '0' && trimmed[0] <= '9') || trimmed[0] == '-' {
		n, err := sismo.ParseExactJSONInt64(trimmed)
		if err != nil {
			return "", false
		}
		return "n:" + strconv.FormatInt(n, 10), true
	}
	return "", false
}

func parseCancelledNotificationParams(raw json.RawMessage) (string, bool) {
	trimmed := trimJSONWhitespace(raw)
	if len(trimmed) == 0 || trimmed[0] != '{' {
		return "", false
	}
	fields, err := parseObjectNoDuplicateKeys(trimmed)
	if err != nil {
		return "", false
	}
	var reqIDRaw json.RawMessage
	var hasReqID bool
	for k, v := range fields {
		switch k {
		case "requestId":
			reqIDRaw = v
			hasReqID = true
		case "reason":
			var s string
			if err := decodeStrictStringToken(v, &s); err != nil {
				return "", false
			}
		case "_meta":
			if err := validateMetaObject(v); err != nil {
				return "", false
			}
		default:
			return "", false
		}
	}
	if !hasReqID {
		return "", false
	}
	return canonicalRequestID(reqIDRaw)
}

func parseObjectNoDuplicateKeys(raw []byte) (map[string]json.RawMessage, error) {
	dec := json.NewDecoder(bytes.NewReader(raw))
	tok, err := dec.Token()
	if err != nil {
		return nil, err
	}
	if delim, ok := tok.(json.Delim); !ok || delim != '{' {
		return nil, errors.New("expected JSON object")
	}
	fields := make(map[string]json.RawMessage)
	for dec.More() {
		keyTok, err := dec.Token()
		if err != nil {
			return nil, err
		}
		key, ok := keyTok.(string)
		if !ok {
			return nil, errors.New("expected string key")
		}
		if _, exists := fields[key]; exists {
			return nil, fmt.Errorf("duplicate key %q", key)
		}
		var val json.RawMessage
		if err := dec.Decode(&val); err != nil {
			return nil, err
		}
		fields[key] = val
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
	return fields, nil
}

func validateNoDuplicateKeysRecursive(raw []byte, depth int) error {
	if depth > maxJSONValidationDepth {
		return errors.New("JSON nesting depth exceeded")
	}
	trimmed := trimJSONWhitespace(raw)
	if len(trimmed) == 0 {
		return errors.New("empty JSON value")
	}
	switch trimmed[0] {
	case '{':
		fields, err := parseObjectNoDuplicateKeys(trimmed)
		if err != nil {
			return err
		}
		for _, v := range fields {
			if err := validateNoDuplicateKeysRecursive(v, depth+1); err != nil {
				return err
			}
		}
		return nil
	case '[':
		var elems []json.RawMessage
		if err := json.Unmarshal(trimmed, &elems); err != nil {
			return err
		}
		for _, el := range elems {
			if err := validateNoDuplicateKeysRecursive(el, depth+1); err != nil {
				return err
			}
		}
		return nil
	default:
		if !json.Valid(trimmed) {
			return errors.New("invalid JSON value")
		}
		return nil
	}
}

func validateMetaObject(raw json.RawMessage) error {
	trimmed := trimJSONWhitespace(raw)
	if len(trimmed) == 0 || trimmed[0] != '{' {
		return errors.New("_meta must be a JSON object")
	}
	fields, err := parseObjectNoDuplicateKeys(trimmed)
	if err != nil {
		return err
	}
	for k, v := range fields {
		if err := validateNoDuplicateKeysRecursive(v, 1); err != nil {
			return err
		}
		if k == "progressToken" && !isValidProgressToken(v) {
			return errors.New("_meta.progressToken must be a valid string or integer")
		}
	}
	return nil
}

// isValidProgressToken enforces MCP ProgressToken schema: string (no unpaired surrogates)
// or exact mathematical integer (rejecting fractional numbers such as 1.25) (L10).
func isValidProgressToken(raw json.RawMessage) bool {
	tv := trimJSONWhitespace(raw)
	if len(tv) == 0 {
		return false
	}
	if tv[0] == '"' {
		var s string
		return decodeStrictStringToken(tv, &s) == nil
	}
	if (tv[0] >= '0' && tv[0] <= '9') || tv[0] == '-' {
		_, err := sismo.ParseExactJSONInt64(tv)
		return err == nil
	}
	return false
}

func validateEmptyObjectParams(raw json.RawMessage) error {
	trimmed := trimJSONWhitespace(raw)
	if len(trimmed) == 0 || trimmed[0] != '{' {
		return errors.New("params must be a JSON object")
	}
	fields, err := parseObjectNoDuplicateKeys(trimmed)
	if err != nil {
		return err
	}
	for k, v := range fields {
		if k != "_meta" {
			return fmt.Errorf("unexpected parameter %q", k)
		}
		if err := validateMetaObject(v); err != nil {
			return err
		}
	}
	return nil
}

func validateToolsListParams(raw json.RawMessage) error {
	trimmed := trimJSONWhitespace(raw)
	if len(trimmed) == 0 || trimmed[0] != '{' {
		return errors.New("params must be a JSON object")
	}
	fields, err := parseObjectNoDuplicateKeys(trimmed)
	if err != nil {
		return err
	}
	for k, v := range fields {
		switch k {
		case "_meta":
			if err := validateMetaObject(v); err != nil {
				return err
			}
		case "cursor":
			var s string
			if err := decodeStrictStringToken(v, &s); err != nil {
				return errors.New("cursor must be a valid string")
			}
		default:
			return fmt.Errorf("unexpected parameter %q", k)
		}
	}
	return nil
}

func handleInitialize(id json.RawMessage, version string, rawParams json.RawMessage, hasParams bool) (rpcResponse, bool) {
	if !hasParams {
		return rpcResponse{JSONRPC: "2.0", ID: id, Error: &rpcError{Code: -32602, Message: "invalid initialize params: params object is required"}}, false
	}
	trimmed := trimJSONWhitespace(rawParams)
	if len(trimmed) == 0 || trimmed[0] != '{' {
		return rpcResponse{JSONRPC: "2.0", ID: id, Error: &rpcError{Code: -32602, Message: "invalid initialize params: expected JSON object"}}, false
	}
	fields, err := parseObjectNoDuplicateKeys(trimmed)
	if err != nil {
		return rpcResponse{JSONRPC: "2.0", ID: id, Error: &rpcError{Code: -32602, Message: "invalid initialize params: " + err.Error()}}, false
	}
	if rawMeta, ok := fields["_meta"]; ok {
		if err := validateMetaObject(rawMeta); err != nil {
			return rpcResponse{JSONRPC: "2.0", ID: id, Error: &rpcError{Code: -32602, Message: "invalid initialize params: " + err.Error()}}, false
		}
	}
	rawProto, okProto := fields["protocolVersion"]
	var protoReq string
	if !okProto || decodeStrictStringToken(rawProto, &protoReq) != nil || strings.TrimSpace(protoReq) == "" {
		return rpcResponse{JSONRPC: "2.0", ID: id, Error: &rpcError{Code: -32602, Message: "invalid initialize params: protocolVersion must be a non-empty string"}}, false
	}
	rawCaps, okCaps := fields["capabilities"]
	trimmedCaps := trimJSONWhitespace(rawCaps)
	if !okCaps || len(trimmedCaps) == 0 || trimmedCaps[0] != '{' {
		return rpcResponse{JSONRPC: "2.0", ID: id, Error: &rpcError{Code: -32602, Message: "invalid initialize params: capabilities must be a JSON object"}}, false
	}
	if err := validateNoDuplicateKeysRecursive(trimmedCaps, 0); err != nil {
		return rpcResponse{JSONRPC: "2.0", ID: id, Error: &rpcError{Code: -32602, Message: "invalid initialize params: capabilities: " + err.Error()}}, false
	}
	rawClient, okClient := fields["clientInfo"]
	trimmedClient := trimJSONWhitespace(rawClient)
	if !okClient || len(trimmedClient) == 0 || trimmedClient[0] != '{' {
		return rpcResponse{JSONRPC: "2.0", ID: id, Error: &rpcError{Code: -32602, Message: "invalid initialize params: clientInfo must be a JSON object"}}, false
	}
	if err := validateNoDuplicateKeysRecursive(trimmedClient, 0); err != nil {
		return rpcResponse{JSONRPC: "2.0", ID: id, Error: &rpcError{Code: -32602, Message: "invalid initialize params: clientInfo: " + err.Error()}}, false
	}
	clientFields, err := parseObjectNoDuplicateKeys(trimmedClient)
	if err != nil {
		return rpcResponse{JSONRPC: "2.0", ID: id, Error: &rpcError{Code: -32602, Message: "invalid initialize params: clientInfo: " + err.Error()}}, false
	}
	var clientName string
	if rn, ok := clientFields["name"]; !ok || decodeStrictStringToken(rn, &clientName) != nil || strings.TrimSpace(clientName) == "" {
		return rpcResponse{JSONRPC: "2.0", ID: id, Error: &rpcError{Code: -32602, Message: "invalid initialize params: clientInfo.name must be a non-empty string"}}, false
	}
	var clientVer string
	if rv, ok := clientFields["version"]; !ok || decodeStrictStringToken(rv, &clientVer) != nil || strings.TrimSpace(clientVer) == "" {
		return rpcResponse{JSONRPC: "2.0", ID: id, Error: &rpcError{Code: -32602, Message: "invalid initialize params: clientInfo.version must be a non-empty string"}}, false
	}

	proto := defaultProtocolVersion
	if supportedProtocolVersions[protoReq] {
		proto = protoReq
	}
	return rpcResponse{
		JSONRPC: "2.0",
		ID:      id,
		Result: map[string]any{
			"protocolVersion": proto,
			"capabilities":    map[string]any{"tools": map[string]any{}},
			"serverInfo":      map[string]any{"name": "sismo-cli", "version": version},
		},
	}, true
}

func listTools() []toolDefinition {
	ro := toolAnnotations{
		ReadOnlyHint:    true,
		DestructiveHint: false,
		IdempotentHint:  true,
		OpenWorldHint:   true,
	}

	return []toolDefinition{
		{
			Name:        "sismo_recent",
			Description: "List recent earthquakes from IGN Sismología official viewer datasets: spain (~30 days), canarias (~90 days), antarctica (~1 year, UTC-only), or world (notable highlights, UTC-only). Sorted newest first.",
			InputSchema: map[string]any{
				"type":                 "object",
				"additionalProperties": false,
				"properties": map[string]any{
					"dataset": map[string]any{"type": "string", "enum": sismo.ValidDatasets, "description": "IGN viewer dataset (default: spain)."},
					"days":    map[string]any{"type": "integer", "minimum": 1, "maximum": 3650, "description": "Optional inclusive window [now - N*24h, now] in days."},
					"min_mag": map[string]any{"type": "number", "minimum": -2, "maximum": 10, "description": "Optional minimum magnitude filter."},
					"search":  map[string]any{"type": "string", "minLength": 1, "description": "Optional Latin-1/Extended-A accent-insensitive location or evid filter."},
					"limit":   map[string]any{"type": "integer", "minimum": 0, "maximum": 5000, "description": "Maximum events to return (default 30; 0 returns all matching)."},
				},
			},
			Annotations: ro,
		},
		{
			Name:        "sismo_near",
			Description: "Find recent earthquakes within radius_km (full-precision Haversine great-circle distance) of WGS84 coordinates (lat, lon) in an IGN viewer dataset, sorted closest first.",
			InputSchema: map[string]any{
				"type":                 "object",
				"additionalProperties": false,
				"required":             []string{"lat", "lon"},
				"properties": map[string]any{
					"lat":       map[string]any{"type": "number", "minimum": -90, "maximum": 90, "description": "Latitude in decimal degrees (WGS84)."},
					"lon":       map[string]any{"type": "number", "minimum": -180, "maximum": 180, "description": "Longitude in decimal degrees (WGS84)."},
					"radius_km": map[string]any{"type": "number", "exclusiveMinimum": 0, "maximum": 20000, "description": "Search radius in kilometers (default 100)."},
					"dataset":   map[string]any{"type": "string", "enum": sismo.ValidDatasets, "description": "IGN viewer dataset (default: spain)."},
					"days":      map[string]any{"type": "integer", "minimum": 1, "maximum": 3650, "description": "Optional inclusive window [now - N*24h, now] in days."},
					"min_mag":   map[string]any{"type": "number", "minimum": -2, "maximum": 10, "description": "Optional minimum magnitude filter."},
					"limit":     map[string]any{"type": "integer", "minimum": 0, "maximum": 5000, "description": "Maximum events to return (default 30; 0 returns all matching)."},
				},
			},
			Annotations: ro,
		},
		{
			Name:        "sismo_canarias",
			Description: "List IGN Canary Islands viewer seismic surveillance events (~90-day window, including waveform links and some offshore/mainland-adjacent events included by IGN upstream). Note: reports seismic surveillance only, not an official volcanic alert level.",
			InputSchema: map[string]any{
				"type":                 "object",
				"additionalProperties": false,
				"properties": map[string]any{
					"days":    map[string]any{"type": "integer", "minimum": 1, "maximum": 3650, "description": "Optional inclusive window [now - N*24h, now] in days."},
					"min_mag": map[string]any{"type": "number", "minimum": -2, "maximum": 10, "description": "Optional minimum magnitude filter."},
					"search":  map[string]any{"type": "string", "minLength": 1, "description": "Optional Latin-1/Extended-A accent-insensitive location or evid filter."},
					"limit":   map[string]any{"type": "integer", "minimum": 0, "maximum": 5000, "description": "Maximum events to return (default 30; 0 returns all matching)."},
				},
			},
			Annotations: ro,
		},
		{
			Name:        "sismo_feed",
			Description: "Fetch IGN's official 10-day GeoRSS XML earthquake feed (https://www.ign.es/ign/RssTools/sismologia.xml). Note: IGN's RSS feed only publishes notable/above-threshold earthquakes, not complete microseismicity; use sismo_recent for the full seismic catalog.",
			InputSchema: map[string]any{
				"type":                 "object",
				"additionalProperties": false,
				"properties": map[string]any{
					"min_mag": map[string]any{"type": "number", "minimum": -2, "maximum": 10, "description": "Optional minimum magnitude filter."},
					"search":  map[string]any{"type": "string", "minLength": 1, "description": "Optional Latin-1/Extended-A accent-insensitive location or evid filter."},
					"limit":   map[string]any{"type": "integer", "minimum": 0, "maximum": 5000, "description": "Maximum events to return (default 30; 0 returns all matching)."},
				},
			},
			Annotations: ro,
		},
		{
			Name:        "sismo_event",
			Description: "Look up a single earthquake event by its IGN event ID (evid, e.g. es2026yqvbf) across all 4 IGN viewer datasets, falling back to the 10-day GeoRSS XML feed only when absent from viewer datasets.",
			InputSchema: map[string]any{
				"type":                 "object",
				"additionalProperties": false,
				"required":             []string{"evid"},
				"properties": map[string]any{
					"evid": map[string]any{"type": "string", "minLength": 1, "maxLength": 64, "pattern": `^[^\s\x00-\x1f\x7f-\x9f]+$`, "description": "IGN seismic event identifier without whitespace or control characters (e.g. es2026yqvbf)."},
				},
			},
			Annotations: ro,
		},
	}
}

func parseStrictArgs(raw json.RawMessage, allowed map[string]bool) (map[string]json.RawMessage, error) {
	trimmed := trimJSONWhitespace(raw)
	if len(trimmed) == 0 {
		return map[string]json.RawMessage{}, nil
	}
	if trimmed[0] != '{' {
		return nil, errors.New("arguments must be a JSON object")
	}
	fields, err := parseObjectNoDuplicateKeys(trimmed)
	if err != nil {
		return nil, err
	}
	for k, v := range fields {
		if !allowed[k] {
			return nil, fmt.Errorf("unknown argument %q", k)
		}
		if bytes.Equal(trimJSONWhitespace(v), []byte("null")) {
			return nil, fmt.Errorf("argument %q must not be null", k)
		}
	}
	return fields, nil
}

func decodeString(raw json.RawMessage, name string) (string, error) {
	var s string
	if err := decodeStrictStringToken(raw, &s); err != nil {
		return "", fmt.Errorf("argument %q must be a valid string", name)
	}
	return s, nil
}

func decodeIntegral(raw json.RawMessage, name string, minVal, maxVal int) (int, error) {
	trimmed := trimJSONWhitespace(raw)
	n, err := sismo.ParseExactJSONInt64(trimmed)
	if err != nil {
		return 0, fmt.Errorf("argument %q must be an integer", name)
	}
	if n < int64(minVal) || n > int64(maxVal) {
		return 0, fmt.Errorf("argument %q must be an integer between %d and %d", name, minVal, maxVal)
	}
	return int(n), nil
}

// decodeBoundedFloat validates raw JSON decimal tokens against exact rational bounds
// BEFORE float64 conversion, rejecting rounding-bypass and nonzero underflow (M11).
func decodeBoundedFloat(raw json.RawMessage, name string, minRat, maxRat *big.Rat, minExclusive bool) (float64, error) {
	trimmed := trimJSONWhitespace(raw)
	if len(trimmed) == 0 || trimmed[0] == '"' {
		return 0, fmt.Errorf("argument %q must be a finite number", name)
	}
	f, err := sismo.ParseBoundedDecimal(string(trimmed), minRat, maxRat, minExclusive)
	if err != nil {
		return 0, fmt.Errorf("argument %q: %w", name, err)
	}
	return f, nil
}

func decodeRequiredNonBlank(fields map[string]json.RawMessage, name string) (string, error) {
	raw, ok := fields[name]
	if !ok {
		return "", fmt.Errorf("%s is required", name)
	}
	s, err := decodeString(raw, name)
	if err != nil {
		return "", err
	}
	if strings.TrimSpace(s) == "" {
		return "", fmt.Errorf("%s must not be blank", name)
	}
	return s, nil
}

func invalidParamsError(id json.RawMessage, msg string) rpcResponse {
	return rpcResponse{JSONRPC: "2.0", ID: id, Error: &rpcError{Code: -32602, Message: "invalid arguments: " + msg}}
}

func toolJSONResponse(id json.RawMessage, payload any, isError bool) rpcResponse {
	b, err := json.MarshalIndent(payload, "", "  ")
	if err != nil {
		return rpcResponse{JSONRPC: "2.0", ID: id, Error: &rpcError{Code: -32603, Message: "failed to encode tool response"}}
	}
	return rpcResponse{
		JSONRPC: "2.0",
		ID:      id,
		Result: toolCallResult{
			Content: []toolContent{{Type: "text", Text: string(b)}},
			IsError: isError,
		},
	}
}

func mapDomainError(id json.RawMessage, err error) rpcResponse {
	var valErr *sismo.ValidationError
	if errors.As(err, &valErr) {
		return invalidParamsError(id, valErr.Message)
	}
	var nfErr *sismo.NotFoundError
	if errors.As(err, &nfErr) {
		return toolJSONResponse(id, map[string]any{
			"error": map[string]any{
				"code":    "not_found",
				"message": nfErr.Message,
			},
		}, true)
	}
	var upErr *sismo.UpstreamError
	if errors.As(err, &upErr) {
		code := "upstream_error"
		if upErr.Blocked {
			code = "rate_limited"
		}
		return toolJSONResponse(id, map[string]any{
			"error": map[string]any{
				"code":        code,
				"message":     upErr.Error(),
				"status_code": upErr.StatusCode,
				"retry_after": upErr.RetryAfter,
			},
		}, true)
	}
	return toolJSONResponse(id, map[string]any{
		"error": map[string]any{
			"code":    "internal_error",
			"message": err.Error(),
		},
	}, true)
}

func decodeRecentArgs(rawArgs json.RawMessage, forceCanarias bool) (sismo.RecentOptions, error) {
	allowed := map[string]bool{
		"days": true, "min_mag": true, "search": true, "limit": true,
	}
	if !forceCanarias {
		allowed["dataset"] = true
	}
	fields, err := parseStrictArgs(rawArgs, allowed)
	if err != nil {
		return sismo.RecentOptions{}, err
	}
	opts := sismo.RecentOptions{
		Dataset: sismo.DatasetSpain,
		Limit:   30,
	}
	if forceCanarias {
		opts.Dataset = sismo.DatasetCanarias
	}
	if r, ok := fields["dataset"]; ok {
		ds, err := decodeString(r, "dataset")
		if err != nil {
			return opts, err
		}
		if !mcpAllowedDatasets[ds] {
			return opts, fmt.Errorf("dataset must be one of %s", strings.Join(sismo.ValidDatasets, ", "))
		}
		opts.Dataset = ds
	}
	if r, ok := fields["days"]; ok {
		opts.Days, err = decodeIntegral(r, "days", 1, 3650)
		if err != nil {
			return opts, err
		}
	}
	if r, ok := fields["min_mag"]; ok {
		m, err := decodeBoundedFloat(r, "min_mag", sismo.MinMagRat, sismo.MaxMagRat, false)
		if err != nil {
			return opts, err
		}
		opts.MinMag = &m
	}
	if r, ok := fields["search"]; ok {
		s, err := decodeString(r, "search")
		if err != nil {
			return opts, err
		}
		if strings.TrimSpace(s) == "" {
			return opts, errors.New("search must not be blank")
		}
		opts.Search = s
	}
	if r, ok := fields["limit"]; ok {
		opts.Limit, err = decodeIntegral(r, "limit", 0, 5000)
		if err != nil {
			return opts, err
		}
	}
	return sismo.ValidateRecentOptions(opts)
}

func decodeNearArgs(rawArgs json.RawMessage) (sismo.NearOptions, error) {
	allowed := map[string]bool{
		"lat": true, "lon": true, "radius_km": true, "dataset": true,
		"days": true, "min_mag": true, "limit": true,
	}
	fields, err := parseStrictArgs(rawArgs, allowed)
	if err != nil {
		return sismo.NearOptions{}, err
	}
	rawLat, okLat := fields["lat"]
	if !okLat {
		return sismo.NearOptions{}, errors.New("lat is required")
	}
	lat, err := decodeBoundedFloat(rawLat, "lat", sismo.MinLatRat, sismo.MaxLatRat, false)
	if err != nil {
		return sismo.NearOptions{}, err
	}
	rawLon, okLon := fields["lon"]
	if !okLon {
		return sismo.NearOptions{}, errors.New("lon is required")
	}
	lon, err := decodeBoundedFloat(rawLon, "lon", sismo.MinLonRat, sismo.MaxLonRat, false)
	if err != nil {
		return sismo.NearOptions{}, err
	}

	opts := sismo.NearOptions{
		Lat:      lat,
		Lon:      lon,
		RadiusKm: 100,
		Dataset:  sismo.DatasetSpain,
		Limit:    30,
	}
	if r, ok := fields["radius_km"]; ok {
		rad, err := decodeBoundedFloat(r, "radius_km", sismo.ZeroRat, sismo.MaxRadiusRat, true)
		if err != nil {
			return opts, err
		}
		opts.RadiusKm = rad
	}
	if r, ok := fields["dataset"]; ok {
		ds, err := decodeString(r, "dataset")
		if err != nil {
			return opts, err
		}
		if !mcpAllowedDatasets[ds] {
			return opts, fmt.Errorf("dataset must be one of %s", strings.Join(sismo.ValidDatasets, ", "))
		}
		opts.Dataset = ds
	}
	if r, ok := fields["days"]; ok {
		opts.Days, err = decodeIntegral(r, "days", 1, 3650)
		if err != nil {
			return opts, err
		}
	}
	if r, ok := fields["min_mag"]; ok {
		m, err := decodeBoundedFloat(r, "min_mag", sismo.MinMagRat, sismo.MaxMagRat, false)
		if err != nil {
			return opts, err
		}
		opts.MinMag = &m
	}
	if r, ok := fields["limit"]; ok {
		opts.Limit, err = decodeIntegral(r, "limit", 0, 5000)
		if err != nil {
			return opts, err
		}
	}
	return sismo.ValidateNearOptions(opts)
}

func decodeFeedArgs(rawArgs json.RawMessage) (sismo.FeedOptions, error) {
	fields, err := parseStrictArgs(rawArgs, map[string]bool{"min_mag": true, "search": true, "limit": true})
	if err != nil {
		return sismo.FeedOptions{}, err
	}
	opts := sismo.FeedOptions{Limit: 30}
	if r, ok := fields["min_mag"]; ok {
		m, err := decodeBoundedFloat(r, "min_mag", sismo.MinMagRat, sismo.MaxMagRat, false)
		if err != nil {
			return opts, err
		}
		opts.MinMag = &m
	}
	if r, ok := fields["search"]; ok {
		s, err := decodeString(r, "search")
		if err != nil {
			return opts, err
		}
		if strings.TrimSpace(s) == "" {
			return opts, errors.New("search must not be blank")
		}
		opts.Search = s
	}
	if r, ok := fields["limit"]; ok {
		opts.Limit, err = decodeIntegral(r, "limit", 0, 5000)
		if err != nil {
			return opts, err
		}
	}
	return sismo.ValidateFeedOptions(opts)
}

func handleToolCall(ctx context.Context, client *sismo.Client, id json.RawMessage, rawParams json.RawMessage) rpcResponse {
	trimmed := trimJSONWhitespace(rawParams)
	if len(trimmed) == 0 || trimmed[0] != '{' {
		return rpcResponse{JSONRPC: "2.0", ID: id, Error: &rpcError{Code: -32602, Message: "invalid tools/call params: expected JSON object"}}
	}
	topFields, err := parseObjectNoDuplicateKeys(trimmed)
	if err != nil {
		return rpcResponse{JSONRPC: "2.0", ID: id, Error: &rpcError{Code: -32602, Message: "invalid tools/call params: " + err.Error()}}
	}
	for k, v := range topFields {
		switch k {
		case "name", "arguments":
		case "_meta":
			if err := validateMetaObject(v); err != nil {
				return rpcResponse{JSONRPC: "2.0", ID: id, Error: &rpcError{Code: -32602, Message: "invalid tools/call params: " + err.Error()}}
			}
		default:
			return rpcResponse{JSONRPC: "2.0", ID: id, Error: &rpcError{Code: -32602, Message: fmt.Sprintf("invalid tools/call params: unknown field %q", k)}}
		}
	}
	rawName, okName := topFields["name"]
	var toolName string
	if !okName || decodeStrictStringToken(rawName, &toolName) != nil || strings.TrimSpace(toolName) == "" {
		return rpcResponse{JSONRPC: "2.0", ID: id, Error: &rpcError{Code: -32602, Message: "invalid tools/call params: name must be a non-empty string"}}
	}
	rawArgs := topFields["arguments"]

	switch toolName {
	case "sismo_recent":
		opts, err := decodeRecentArgs(rawArgs, false)
		if err != nil {
			return invalidParamsError(id, err.Error())
		}
		res, err := client.Recent(ctx, opts)
		if err != nil {
			return mapDomainError(id, err)
		}
		return toolJSONResponse(id, res, false)

	case "sismo_near":
		opts, err := decodeNearArgs(rawArgs)
		if err != nil {
			return invalidParamsError(id, err.Error())
		}
		res, err := client.Near(ctx, opts)
		if err != nil {
			return mapDomainError(id, err)
		}
		return toolJSONResponse(id, res, false)

	case "sismo_canarias":
		opts, err := decodeRecentArgs(rawArgs, true)
		if err != nil {
			return invalidParamsError(id, err.Error())
		}
		res, err := client.Canarias(ctx, opts)
		if err != nil {
			return mapDomainError(id, err)
		}
		return toolJSONResponse(id, res, false)

	case "sismo_feed":
		opts, err := decodeFeedArgs(rawArgs)
		if err != nil {
			return invalidParamsError(id, err.Error())
		}
		res, err := client.Feed(ctx, opts)
		if err != nil {
			return mapDomainError(id, err)
		}
		return toolJSONResponse(id, res, false)

	case "sismo_event":
		fields, err := parseStrictArgs(rawArgs, map[string]bool{"evid": true})
		if err != nil {
			return invalidParamsError(id, err.Error())
		}
		evid, err := decodeRequiredNonBlank(fields, "evid")
		if err != nil {
			return invalidParamsError(id, err.Error())
		}
		if _, err := sismo.ValidateEventID(evid); err != nil {
			return mapDomainError(id, err)
		}
		res, err := client.Event(ctx, evid)
		if err != nil {
			return mapDomainError(id, err)
		}
		return toolJSONResponse(id, res, false)

	default:
		return rpcResponse{JSONRPC: "2.0", ID: id, Error: &rpcError{Code: -32602, Message: fmt.Sprintf("unknown tool: %s", toolName)}}
	}
}

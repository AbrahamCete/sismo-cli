package main

import (
	"bytes"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/AbrahamCete/sismo-cli/internal/sismo"
)

func buildTestBinary(t *testing.T) string {
	t.Helper()
	bin := filepath.Join(t.TempDir(), "sismo-test")
	if runtime.GOOS == "windows" {
		bin += ".exe"
	}
	cmd := exec.Command("go", "build", "-o", bin, ".")
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("failed to build test binary: %v\n%s", err, string(out))
	}
	return bin
}

func TestMainBlankBaseURLFailsClosed(t *testing.T) {
	bin := buildTestBinary(t)
	for _, val := range []string{"", "   "} {
		cmd := exec.Command(bin, "version")
		cmd.Env = append(os.Environ(), "SISMO_BASE_URL="+val)
		var stderr bytes.Buffer
		cmd.Stderr = &stderr
		err := cmd.Run()
		var exitErr *exec.ExitError
		if err == nil || !strings.Contains(stderr.String(), "SISMO_BASE_URL") {
			t.Fatalf("SISMO_BASE_URL=%q: expected exit 2 validation error, err=%v stderr=%s", val, err, stderr.String())
		}
		if ok := errorAsExit(err, &exitErr); !ok || exitErr.ExitCode() != 2 {
			t.Fatalf("SISMO_BASE_URL=%q: expected exit code 2, got %v", val, err)
		}
	}
}

func TestMainSIGPIPEExitsOneAndSIGTERMUnblocksStalledStdout(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("Unix pipe/signal behavior test")
	}
	bin := buildTestBinary(t)

	t.Run("M13 closed stdout pipe exits 1 instead of SIGPIPE", func(t *testing.T) {
		r, w, err := os.Pipe()
		if err != nil {
			t.Fatalf("os.Pipe: %v", err)
		}
		_ = r.Close() // close read end so write triggers EPIPE/SIGPIPE
		defer w.Close()

		cmd := exec.Command(bin, "version")
		cmd.Stdout = w
		var stderr bytes.Buffer
		cmd.Stderr = &stderr
		err = cmd.Run()
		var exitErr *exec.ExitError
		if !errorAsExit(err, &exitErr) {
			t.Fatalf("expected ExitError on closed stdout pipe, got %v", err)
		}
		ws := exitErr.Sys().(syscall.WaitStatus)
		if ws.Signaled() {
			t.Fatalf("process died by signal %v instead of exiting 1 via EPIPE", ws.Signal())
		}
		if exitErr.ExitCode() != 1 {
			t.Fatalf("expected exit code 1, got %d (stderr=%s)", exitErr.ExitCode(), stderr.String())
		}
		if !strings.Contains(stderr.String(), `"error"`) {
			t.Fatalf("expected JSON error envelope on stderr, got %q", stderr.String())
		}
	})

	t.Run("M14 SIGTERM terminates CLI promptly when stdout pipe is full and unread", func(t *testing.T) {
		// Build a large valid viewer bundle (~120 KiB) so output exceeds Linux 64 KiB pipe buffer.
		var sb strings.Builder
		sb.WriteString(`var tproximos={"type":"FeatureCollection","features":[`)
		for i := 0; i < 600; i++ {
			if i > 0 {
				sb.WriteByte(',')
			}
			sb.WriteString(`{"type":"Feature","geometry":{"type":"Point","coordinates":[-3.5569,37.1322]},"properties":{"evid":"es2026big`)
			sb.WriteString(strings.Repeat("0", 4))
			sb.WriteString(string(rune('a' + (i % 26))))
			sb.WriteString(string(rune('a' + ((i / 26) % 26))))
			sb.WriteString(`","mag":"2.1","magtype":"mbLg","depth":"5","fecha":"2026-12-17 15:33:52","fechalocal":"2026-12-17 16:33:52","loc":"GRANADA VERY LONG LOCATION DESCRIPTION FOR PIPE FILL"}}`)
		}
		sb.WriteString(`]};`)
		sb.WriteString(`var tproximos_canarias={"type":"FeatureCollection","features":[]};`)
		sb.WriteString(`var tproximos_antartida={"type":"FeatureCollection","features":[]};`)
		sb.WriteString(`var tmundiales={"type":"FeatureCollection","features":[]};`)
		bundle := sb.String()

		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == sismo.PathVisualizadoresJS {
				_, _ = w.Write([]byte(bundle))
				return
			}
			http.NotFound(w, r)
		}))
		defer srv.Close()

		pr, pw, err := os.Pipe()
		if err != nil {
			t.Fatalf("os.Pipe: %v", err)
		}
		defer pr.Close()

		cmd := exec.Command(bin, "recent", "--limit", "0")
		cmd.Env = append(os.Environ(), "SISMO_BASE_URL="+srv.URL)
		cmd.Stdout = pw
		var stderr bytes.Buffer
		cmd.Stderr = &stderr
		if err := cmd.Start(); err != nil {
			_ = pw.Close()
			t.Fatalf("cmd.Start: %v", err)
		}
		_ = pw.Close()

		// Let the process fetch and stall writing to the unread 64 KiB pipe.
		time.Sleep(150 * time.Millisecond)
		_ = cmd.Process.Signal(syscall.SIGTERM)

		done := make(chan error, 1)
		go func() { done <- cmd.Wait() }()
		select {
		case <-done:
			// Exited promptly!
		case <-time.After(1500 * time.Millisecond):
			_ = cmd.Process.Kill()
			t.Fatal("CLI process hung on SIGTERM while stdout pipe was full and unread")
		}
	})
}

func errorAsExit(err error, target **exec.ExitError) bool {
	if err == nil {
		return false
	}
	ee, ok := err.(*exec.ExitError)
	if ok {
		*target = ee
	}
	return ok
}

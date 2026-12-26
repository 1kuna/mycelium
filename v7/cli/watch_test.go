package cli

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"mycelium/v7/client"
)

// The door lends its credential to reads of the picture and to nothing else.
func TestWatchDoorOnlyShowsThePicture(t *testing.T) {
	t.Parallel()
	queue := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer secret" || r.Header.Get("Cookie") != "" {
			http.Error(w, "wrong credential", http.StatusUnauthorized)
			return
		}
		fmt.Fprint(w, r.Method, " ", r.URL)
	}))
	defer queue.Close()
	c, err := client.New(client.Config{Queue: queue.URL, Token: "secret"})
	if err != nil {
		t.Fatal(err)
	}
	h := door("/key/", c)
	for _, x := range []struct {
		method, path string
		code         int
		body         string
	}{
		{"GET", "/key/", 200, "GET /"},
		{"GET", "/key/api/watch", 200, "GET /api/watch"},
		{"GET", "/key/api/status?sections=jobs", 200, "GET /api/status?sections=alerts"},
		{"GET", "/key/api/policy", 404, ""},
		{"GET", "/", 404, ""},
		{"GET", "/api/watch", 404, ""},
		{"POST", "/key/api/watch", 405, ""},
	} {
		r := httptest.NewRequest(x.method, x.path, nil)
		r.Header.Set("Cookie", "a=b")
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		if w.Code != x.code || x.body != "" && w.Body.String() != x.body {
			t.Errorf("%s %s: %d %q", x.method, x.path, w.Code, w.Body.String())
		}
	}
}

func TestWatchDoorDoesNotCompleteTruncatedPage(t *testing.T) {
	queue := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/" {
			t.Errorf("forwarded path = %q, want /", r.URL.Path)
		}
		w.Header().Set("Content-Type", "text/html")
		w.Header().Set("Content-Length", "100")
		fmt.Fprint(w, "<html><body>partial page")
		w.(http.Flusher).Flush()
	}))
	defer queue.Close()
	c, err := client.New(client.Config{Queue: queue.URL, Token: "fixture"})
	if err != nil {
		t.Fatal(err)
	}
	proxy := httptest.NewServer(door("/fixture/", c))
	defer proxy.Close()
	resp, err := proxy.Client().Get(proxy.URL + "/fixture/")
	if err != nil {
		return // The proxy can abort before sending response headers.
	}
	defer resp.Body.Close()
	if page, err := io.ReadAll(resp.Body); err == nil {
		t.Fatalf("proxy completed a truncated page: HTTP %d, %q", resp.StatusCode, page)
	}
}

type cancelOnWrite struct {
	io.Writer
	cancel context.CancelFunc
}

func (w cancelOnWrite) Write(p []byte) (int, error) {
	w.cancel()
	return w.Writer.Write(p)
}

func TestWatchReportsMissingBrowserOpener(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("Windows looks for executables outside PATH")
	}
	t.Setenv("PATH", t.TempDir())
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	queue := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		fmt.Fprint(w, "{}")
	}))
	defer queue.Close()
	var out, diagnostic strings.Builder
	err := watch(ctx, stdio{out: cancelOnWrite{&out, cancel}, err: &diagnostic},
		[]string{"--queue", queue.URL, "--token", "test", "--joining-file", ""})
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(out.String(), "Watching at http://") || !strings.Contains(diagnostic.String(), "Couldn't open a browser") {
		t.Fatalf("stdout %q, stderr %q", out.String(), diagnostic.String())
	}
}

func TestWatchReportsBrowserOpenerExit(t *testing.T) {
	opener := map[string]string{"darwin": "open", "linux": "xdg-open"}[runtime.GOOS]
	if opener == "" {
		t.Skip("fixture requires a POSIX opener")
	}
	dir := t.TempDir()
	t.Setenv("PATH", dir)
	if err := os.WriteFile(filepath.Join(dir, opener), []byte("#!/bin/sh\nexit 1\n"), 0700); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	queue := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		fmt.Fprint(w, "{}")
	}))
	defer queue.Close()
	diagnostic := &browserOpenerDiagnostic{failed: make(chan string, 1), cancel: cancel}
	err := watch(ctx, stdio{out: io.Discard, err: diagnostic},
		[]string{"--queue", queue.URL, "--token", "test", "--joining-file", ""})
	if err != nil {
		t.Fatal(err)
	}
	select {
	case message := <-diagnostic.failed:
		if !strings.Contains(message, "exit status 1") {
			t.Fatalf("diagnostic = %q", message)
		}
	default:
		t.Fatal("browser opener exited without a diagnostic")
	}
}

type browserOpenerDiagnostic struct {
	failed chan string
	cancel context.CancelFunc
}

func (d *browserOpenerDiagnostic) Write(p []byte) (int, error) {
	if strings.Contains(string(p), "Couldn't open a browser") {
		d.failed <- string(p)
		d.cancel()
	}
	return len(p), nil
}

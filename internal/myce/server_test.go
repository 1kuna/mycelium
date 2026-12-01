package myce

import (
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"
)

func TestGeneralServerChild(t *testing.T) {
	if os.Getenv("MYCE_SERVER_CHILD") != "1" {
		return
	}
	if os.Getenv("MYCE_TOKEN") != "" {
		os.Exit(9)
	}
	mode := os.Getenv("MYCE_SERVER_MODE")
	if mode == "crash" {
		os.Exit(7)
	}
	if mode == "ignore" {
		signal.Ignore(syscall.SIGTERM)
	}
	port := os.Args[len(os.Args)-1]
	streamRelease := make(chan struct{})
	var releaseOnce sync.Once
	var healthFailed atomic.Bool
	h := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/health" {
			if mode == "timeout" || healthFailed.Load() {
				w.WriteHeader(503)
			}
			if mode == "redirect" {
				http.Redirect(w, r, "/ready-somewhere-else", http.StatusFound)
			}
			return
		}
		if r.URL.Path == "/fail-health" {
			healthFailed.Store(true)
			return
		}
		if r.URL.Path == "/invalid" {
			http.Error(w, "invalid fixture input", 422)
			return
		}
		if r.URL.Path == "/exit" {
			os.Exit(7)
		}
		w.Header().Set("X-Engine-Header", "preserved")
		w.Header().Set("Content-Type", "application/octet-stream")
		if r.URL.Path == "/release-stream" {
			releaseOnce.Do(func() { close(streamRelease) })
			return
		}
		if r.URL.Path == "/stream" {
			fmt.Fprint(w, "first\n")
			w.(http.Flusher).Flush()
			select {
			case <-streamRelease:
			case <-r.Context().Done():
				return
			}
			fmt.Fprint(w, "last\n")
			return
		}
		data, _ := io.ReadAll(r.Body)
		fmt.Fprintf(w, "%s|%s|%s|%s|%s|%s", r.Method, r.URL.RequestURI(), r.Header.Get("X-Custom"), os.Getenv("CUDA_VISIBLE_DEVICES"), os.Getenv("MYCE_TOKEN"), data)
	})
	if err := http.ListenAndServe("127.0.0.1:"+port, h); err != nil {
		os.Exit(8)
	}
	os.Exit(0)
}
func serverTestModel(t *testing.T, mode string) Model {
	t.Helper()
	exe, _ := os.Executable()
	dir := t.TempDir()
	launcher := filepath.Join(dir, "test-server")
	script := fmt.Sprintf("#!/bin/sh\nexport MYCE_SERVER_CHILD=1 MYCE_SERVER_MODE='%s'\nexec '%s' -test.run=^TestGeneralServerChild$ -- \"$@\"\n", mode, strings.ReplaceAll(exe, "'", "'\\''"))
	if err := os.WriteFile(launcher, []byte(script), 0700); err != nil {
		t.Fatal(err)
	}
	return Model{Name: "general", Engine: "server", Path: "unused", MemoryGB: 1, Platforms: []string{"fake"}, StartCommand: []string{launcher, "{port}"}, HealthURL: "http://127.0.0.1:{port}/health", ReadyTimeout: testWaitTimeout, StopTimeout: 50 * time.Millisecond, Device: "2", DeviceEnv: map[string]string{"CUDA_VISIBLE_DEVICES": "{device}"}}
}

func TestGeneralServerRouteRequiresToken(t *testing.T) {
	q, _, _ := modelFixture(t)
	for _, token := range []string{"", "wrong"} {
		req := httptest.NewRequest("POST", "/models/test/infer", strings.NewReader("input"))
		req.Header.Set("X-Myce-Project", "attacker")
		req.Header.Set("X-Myce-Priority", "production")
		if token != "" {
			req.Header.Set("Authorization", "Bearer "+token)
		}
		w := httptest.NewRecorder()
		API{Queue: q, Token: "token"}.Handler().ServeHTTP(w, req)
		if w.Code != 401 || len(q.calls) != 0 || len(q.s.ModelSlots) != 0 {
			t.Fatalf("unauthorized model work: %d", w.Code)
		}
	}
}

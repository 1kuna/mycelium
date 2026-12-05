package main

import (
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"

	"mycelium/internal/cli"
)

func TestSpecCheckTranslatesPreviousQueueAdvice(t *testing.T) {
	const old = "run myce resolve to check compatibility"
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.URL.Path != "/api/resolve" {
			t.Errorf("unexpected request %s %s", r.Method, r.URL.Path)
		}
		fmt.Fprintf(w, `{"hold":{"kind":"no_eligible_host","owner":"consumer","reason":"no eligible host","next":%q}}`, old)
	}))
	t.Cleanup(server.Close)
	spec := filepath.Join(t.TempDir(), "job.yaml")
	requireNoError(t, os.WriteFile(spec, []byte("name: review-fixture\nproject: review\nrun: {command: [echo, ok]}\nneeds: {platform: cuda}\n"), 0600))
	for _, mode := range [][]string{nil, {"--json"}} {
		args := append([]string{"spec", "check", "--resolve", "--queue", server.URL, "--token", "fixture"}, mode...)
		out, _, err := captureUsageOutput(t, append(args, spec))
		if cli.ExitStatus(err) != 1 || strings.Contains(out, old) || !strings.Contains(out, "myce spec check --resolve FILE") {
			t.Fatalf("spec check %v = %s (%v)", mode, out, err)
		}
		if len(mode) != 0 && !json.Valid([]byte(out)) {
			t.Fatalf("invalid JSON: %s", out)
		}
	}
}

func TestCLIQueueReadsRecover(t *testing.T) {
	const status = `{"hyphas":[],"jobs":[]}`
	const partialStatus = `{"hyphas":[],"jobs":[`
	digest := fmt.Sprintf("%x", sha256.Sum256([]byte("ok")))
	for _, tc := range []struct {
		name, method, path string
		args               []string
	}{
		{"portability", http.MethodPost, "/api/portability", []string{"portability", "--json"}},
		{"blob", http.MethodGet, "/api/files/blobs/" + digest, []string{"file", "get", "--size-bytes", "2"}},
		{"blob body", http.MethodGet, "/api/files/blobs/" + digest, []string{"file", "get", "--size-bytes", "2"}},
		{"stream", http.MethodGet, "/api/status", []string{"status", "--json", "--sections", "jobs"}},
		{"partial stream", http.MethodGet, "/api/status", []string{"status", "--json", "--sections", "jobs"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var calls atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method != tc.method || r.URL.Path != tc.path {
					t.Errorf("unexpected request %s %s", r.Method, r.URL.Path)
					http.NotFound(w, r)
					return
				}
				if calls.Add(1) == 1 {
					switch tc.name {
					case "stream", "partial stream":
						w.Header().Set("Content-Length", "1024")
						w.WriteHeader(http.StatusOK)
						if tc.name == "partial stream" {
							fmt.Fprint(w, partialStatus)
						}
						return
					case "blob body":
						w.Header().Set("ETag", fmt.Sprintf("%q", digest))
						w.Header().Set("Content-Length", "2")
						fmt.Fprint(w, "o")
						return
					}
					w.WriteHeader(http.StatusInternalServerError)
					fmt.Fprint(w, `{"code":"internal","error":"fixture"}`)
					return
				}
				switch tc.name {
				case "portability":
					fmt.Fprint(w, `{"inventory":"fixture","targets":[]}`)
				case "blob":
					w.Header().Set("ETag", fmt.Sprintf("%q", digest))
					fmt.Fprint(w, "ok")
				case "blob body":
					if got := r.Header.Get("Range"); got != "bytes=1-" {
						t.Errorf("resume range = %q", got)
					}
					w.Header().Set("ETag", fmt.Sprintf("%q", digest))
					w.Header().Set("Content-Range", "bytes 1-1/2")
					w.WriteHeader(http.StatusPartialContent)
					fmt.Fprint(w, "k")
				case "stream":
					fmt.Fprint(w, status)
				}
			}))
			t.Cleanup(server.Close)
			args := append(tc.args, "--queue", server.URL, "--token", "fixture")
			dest := filepath.Join(t.TempDir(), "result")
			if tc.args[0] == "file" {
				args = append(args, digest, dest)
			}
			out, _, err := captureUsageOutput(t, args)
			if tc.name == "partial stream" {
				if err == nil || !strings.Contains(err.Error(), "unexpected EOF") || out != partialStatus || calls.Load() != 1 {
					t.Fatalf("requests = %d, stdout = %q, error = %v", calls.Load(), out, err)
				}
				return
			}
			if err != nil || calls.Load() != 2 {
				t.Fatalf("requests = %d, stdout = %q, error = %v", calls.Load(), out, err)
			}
			switch tc.name {
			case "portability":
				if !json.Valid([]byte(out)) || !strings.Contains(out, `"fixture"`) {
					t.Fatalf("portability report = %q", out)
				}
			case "blob", "blob body":
				data, err := os.ReadFile(dest)
				if err != nil || string(data) != "ok" {
					t.Fatalf("download = %q (%v)", data, err)
				}
			case "stream":
				if out != status {
					t.Fatalf("status stream = %q", out)
				}
			}
		})
	}
}

func TestFilePutScopesOnlyNamedProjects(t *testing.T) {
	file := filepath.Join(t.TempDir(), "plain.txt")
	requireNoError(t, os.WriteFile(file, []byte("ok"), 0600))
	digest := fmt.Sprintf("%x", sha256.Sum256([]byte("ok")))
	var claims atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.Method + " " + r.URL.Path {
		case "POST /api/files/input-claims":
			claims.Add(1)
			var scope struct{ Project string }
			if err := json.NewDecoder(r.Body).Decode(&scope); err != nil || scope.Project != "review" {
				w.WriteHeader(http.StatusBadRequest)
				fmt.Fprint(w, `{"code":"job_spec_invalid"}`)
				return
			}
			fmt.Fprint(w, `{"id":"fixture-claim"}`)
		case "HEAD /api/files/blobs/" + digest:
			w.Header().Set("ETag", fmt.Sprintf("%q", digest))
			w.Header().Set("Content-Length", "2")
		default:
			t.Errorf("unexpected request %s %s", r.Method, r.URL.Path)
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(server.Close)
	for _, flags := range [][]string{nil, {"--project", "review"}} {
		args := append([]string{"file", "put", "--queue", server.URL, "--token", "fixture"}, flags...)
		out, _, err := captureUsageOutput(t, append(args, file))
		if err != nil || !strings.Contains(out, digest) {
			t.Fatalf("file put %v = %q (%v)", flags, out, err)
		}
	}
	if claims.Load() != 1 {
		t.Fatalf("claims = %d, want one for the named project", claims.Load())
	}
}

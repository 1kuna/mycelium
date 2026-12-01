package submission

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/http/httptrace"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"mycelium/internal/authoring"
)

func submissionFixtureRoot(t *testing.T) string {
	t.Helper()
	root := t.TempDir()
	t.Setenv("HOME", root)
	t.Setenv("MYCE_PROJECT_TOKEN_FILE", "")
	t.Setenv("MYCE_DEV_SESSION_ROOT", "")
	return root
}

func refusalCode(err error) int {
	var refusal *Refusal
	if errors.As(err, &refusal) {
		return refusal.ExitCode()
	}
	return 0
}

func storageAdapterYAML() string {
	return fmt.Sprintf(`schema: 1
project: adapter-fixture
default: work
entries:
  work:
    source: {directory: source}
    run: {command: [sh, run.sh]}
    needs: {cpu_cores: 1, memory_gb: 0.25, platform: cpu}
    targets: [{os: %s, arch: %s, platform: cpu}]
    outputs: {result: results}
    checks: {result: [test, -s, result]}
`, runtime.GOOS, runtime.GOARCH)
}

type storageRetryReport func([]byte)

func (report storageRetryReport) Write(p []byte) (int, error) {
	report(p)
	return len(p), nil
}

func TestProfileStorageFailureCause(t *testing.T) {
	for _, adapter := range []bool{false, true} {
		for _, operation := range []string{"preflight", "upload"} {
			for _, failure := range []string{"503", "429", "401", "timeout", "refused", "reset"} {
				t.Run(strings.Join([]string{map[bool]string{false: "profile", true: "entry"}[adapter], operation, failure}, "/"), func(t *testing.T) {
					root := submissionFixtureRoot(t)
					source := filepath.Join(root, "source")
					if err := os.Mkdir(source, 0700); err != nil {
						t.Fatal(err)
					}
					if err := os.WriteFile(filepath.Join(source, "run.sh"), []byte("true"), 0600); err != nil {
						t.Fatal(err)
					}
					a, err := authoring.DecodeAdapter([]byte(storageAdapterYAML()))
					if err != nil {
						t.Fatal(err)
					}
					p, _, err := authoring.SelectEntry(a, "work")
					if err != nil {
						t.Fatal(err)
					}
					p.Adapter = adapter
					const secret = "fixture-secret-never-print"
					var reached, preflightDone atomic.Bool
					var expirePreflight context.CancelCauseFunc
					release := make(chan struct{})
					var server *httptest.Server
					server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
						if operation == "upload" && r.URL.Path == "/api/files/preflight" {
							preflightDone.Store(true)
							w.WriteHeader(200)
							return
						}
						reached.Store(true)
						switch failure {
						case "timeout":
							if expirePreflight != nil {
								expirePreflight(context.DeadlineExceeded)
							}
							select {
							case <-r.Context().Done():
							case <-release:
							}
						case "refused":
							// Stop accepting after preflight so the next upload connection is refused.
							if operation == "upload" {
								t.Error("refused fixture must close before upload")
							}
						case "reset":
							conn, _, e := w.(http.Hijacker).Hijack()
							if e != nil {
								t.Error(e)
								return
							}
							_ = conn.(*net.TCPConn).SetLinger(0)
							_ = conn.Close()
						default:
							status := 503
							if failure == "429" {
								status = 429
								w.Header().Set("Retry-After", "1")
							}
							if failure == "401" {
								status = 401
							}
							w.WriteHeader(status)
							_ = json.NewEncoder(w).Encode(map[string]string{"code": "request_failed", "error": secret + " https://private.invalid/path"})
						}
					}))
					defer server.Close()
					defer close(release)
					if failure == "refused" {
						if operation == "upload" {
							server.Config.Handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
								reached.Store(true)
								_ = server.Listener.Close()
								w.Header().Set("Connection", "close")
								w.WriteHeader(200)
							})
						} else {
							server.Close()
						}
					}
					ctx, cancel := context.WithCancel(t.Context())
					if failure == "timeout" && operation == "preflight" {
						cancel()
						// Expire the synthetic deadline only after real preflight
						// entry; local staging must not consume its failure budget.
						ctx, expirePreflight = context.WithCancelCause(t.Context())
						cancel = func() { expirePreflight(context.Canceled) }
					}

					if failure == "timeout" && operation == "upload" {
						cancel()
						ctx, cancel = context.WithTimeout(t.Context(), 60*time.Second)
						// The upload phase begins with an input-claim request. Staging
						// and successful preflight must not spend its 150ms budget.
						ctx = httptrace.WithClientTrace(ctx, &httptrace.ClientTrace{GotConn: func(info httptrace.GotConnInfo) {
							if preflightDone.Load() {
								if err := info.Conn.SetDeadline(time.Now().Add(150 * time.Millisecond)); err != nil {
									t.Error(err)
								}
							}
						}})
					}
					defer cancel()
					want := map[string]string{"503": "HTTP 503 code=request_failed", "429": "HTTP 429 code=request_failed", "401": "HTTP 401 code=request_failed", "timeout": "timeout", "refused": "ECONNREFUSED", "reset": "ECONNRESET"}[failure]
					reports := 0
					report := storageRetryReport(func(p []byte) {
						reports++
						diagnostic := string(p)
						for _, part := range []string{"operation=" + operation, `input="source"`, want, "same intent retained"} {
							if !strings.Contains(diagnostic, part) {
								t.Errorf("retry report missing %q: %s", part, diagnostic)
							}
						}
						for _, bad := range []string{secret, "private.invalid", root, server.URL} {
							if strings.Contains(diagnostic, bad) {
								t.Errorf("unsafe retry report: %s", diagnostic)
							}
						}
						// This fixture inspects a transient cause, not recovery. Its
						// owner interrupts when informed, before any retry pause.
						// Without that owner action, generic outages correctly retry
						// indefinitely; an HTTP status is not a permanent refusal.
						cancel()
					})
					receipt, err := Run(ctx, Options{
						Root: root, Profile: p, Recipe: []byte("fixture"), Key: "storage-cause", Address: server.URL, Token: secret,
					}, report)
					if code := refusalCode(err); code != 69 {
						t.Fatalf("exit=%d err=%v", code, err)
					}
					transient := failure != "401" && (failure != "timeout" || operation == "upload")
					if transient && reports == 0 || !transient && reports != 0 {
						t.Fatalf("transient=%v, retry reports=%d", transient, reports)
					}
					for _, part := range []string{"operation=" + operation, `input="source"`, want, "intent retained", "rerunning the same command resumes from the receipt without duplicating anything"} {
						if !strings.Contains(err.Error(), part) {
							t.Errorf("missing %q: %v", part, err)
						}
					}
					for _, bad := range []string{secret, "private.invalid", root, server.URL} {
						if strings.Contains(err.Error(), bad) {
							t.Errorf("unsafe diagnostic: %v", err)
						}
					}
					if receipt == nil || receipt.Key == "" {
						t.Fatal("submission returned no receipt")
					}
					saved := filepath.Join(root, ".mycelium", "receipts", authoring.Digest([]string{p.Project, "storage-cause"}), "receipt.json")
					var retained Receipt
					if e := ReadJSON(saved, &retained); e != nil || retained.Key != receipt.Key || retained.Status != "intent" || len(retained.Uploads) == 0 {
						t.Fatalf("intent not retained: %v", e)
					}
					if failure != "refused" && !reached.Load() {
						t.Fatal("fake server not reached")
					}
				})
			}
		}
	}
}

func TestProfileStorageNamesAuthoredInput(t *testing.T) {
	for _, adapter := range []bool{false, true} {
		t.Run(map[bool]string{false: "profile", true: "entry"}[adapter], func(t *testing.T) {
			root := submissionFixtureRoot(t)
			if err := os.Mkdir(filepath.Join(root, "source"), 0700); err != nil {
				t.Fatal(err)
			}
			input := filepath.Join(root, "private-local-file")
			if err := os.WriteFile(input, []byte("fixture"), 0600); err != nil {
				t.Fatal(err)
			}
			a, err := authoring.DecodeAdapter([]byte(storageAdapterYAML()))
			if err != nil {
				t.Fatal(err)
			}
			p, _, err := authoring.SelectEntry(a, "work")
			if err != nil {
				t.Fatal(err)
			}
			p.Adapter = adapter
			// Supply per-command input separately: an explicit-key replay skips
			// preparation and must still recover the authored name from these flags.
			itemInputs := map[string]string{"dataset.json": input}
			var files map[string]struct {
				SHA256    string `json:"sha256"`
				SizeBytes int64  `json:"size_bytes"`
			}
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch r.URL.Path {
				case "/api/files/preflight":
					if err := json.NewDecoder(r.Body).Decode(&files); err != nil {
						t.Error(err)
					}
				case "/api/files/input-claims":
					_, _ = io.WriteString(w, `{"id":"fixture-claim"}`)
				default:
					for name, ref := range files {
						if strings.HasSuffix(r.URL.Path, ref.SHA256) {
							if name == "files/dataset.json" || strings.Contains(name, ".myce-inputs/") {
								w.WriteHeader(403)
								_, _ = io.WriteString(w, `{"code":"request_failed","error":"untrusted private detail"}`)
								return
							}
							w.Header().Set("ETag", `"`+ref.SHA256+`"`)
							w.Header().Set("Content-Length", fmt.Sprint(ref.SizeBytes))
							w.WriteHeader(200)
							return
						}
					}
					t.Errorf("unexpected request %s", r.URL.Path)
					w.WriteHeader(400)
				}
			}))
			defer server.Close()
			for attempt := 0; attempt < 2; attempt++ {
				_, err = Run(t.Context(), Options{
					Root: root, Profile: p, Recipe: []byte("fixture"), Inputs: itemInputs,
					Key: "named-input", Address: server.URL, Token: "fixture-token",
				}, io.Discard)
				if refusalCode(err) != 69 || !strings.Contains(err.Error(), `operation=upload input="dataset.json" HTTP 403`) || strings.Contains(err.Error(), input) {
					t.Fatalf("invocation %d: wrong diagnostic: %v", attempt+1, err)
				}
			}
		})
	}
}

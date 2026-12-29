package cli

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"mycelium/v7/contract"
)

// Agents ran status beside a wait they already had, and it told them to start
// another. Only a wait of the same session counts, and only while it lives.
func TestStatusKnowsThisSessionIsWaiting(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	t.Setenv("XDG_CACHE_HOME", t.TempDir())
	t.Setenv("LocalAppData", t.TempDir())
	t.Setenv("CLAUDE_CODE_SESSION_ID", "one")
	f, url := newFake(t)
	f.add(contract.Job{ID: "going", State: contract.StateRunning})
	advice := func() string { _, diagnostic, _ := runCLI(t, url, "", "status", "going"); return diagnostic }
	const start, watched = "Wait for the outcome: myce wait --summary going", "Already waiting for going in this session."
	if got := advice(); !strings.Contains(got, start) {
		t.Fatalf("nobody waits: %s", got)
	}
	release := watching("going")
	if got := advice(); !strings.Contains(got, watched) || strings.Contains(got, start) {
		t.Fatalf("this session waits: %s", got)
	}
	t.Setenv("CLAUDE_CODE_SESSION_ID", "two")
	if got := advice(); !strings.Contains(got, start) {
		t.Fatalf("another session waits: %s", got)
	}
	t.Setenv("CLAUDE_CODE_SESSION_ID", "one")
	release()
	if got := advice(); !strings.Contains(got, start) {
		t.Fatalf("the wait is over: %s", got)
	}
}

// A wait that a caller cut short said only that time was up. The caller then
// asked status, or cut the next wait short too.
func TestCutWaitSaysWhatIsLeftAndHowToWaitOnce(t *testing.T) {
	f, url := newFake(t)
	started := time.Now().Add(-3 * time.Minute)
	f.add(contract.Job{ID: "going", State: contract.StateRunning, StartedAt: &started})
	f.add(contract.Job{ID: "done", State: contract.StateSucceeded})
	_, diagnostic, code := runCLI(t, url, "", "wait", "done", "going", "--timeout", "300ms")
	for _, want := range []string{"wait timed out; jobs continue", "1 succeeded, 0 failed or cancelled so far", "going running", "without --timeout: myce wait done going\n"} {
		if code != 3 || !strings.Contains(diagnostic, want) {
			t.Fatalf("exit %d, missing %q in %s", code, want, diagnostic)
		}
	}
}

func TestCutBeforeFirstWaitReplyStillNamesTheOriginalJobs(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		io.Copy(io.Discard, r.Body)
		<-r.Context().Done()
	}))
	defer server.Close()
	_, diagnostic, code := runCLI(t, server.URL, "", "wait", "--timeout", "100ms", "--summary", "first", "second")
	if code != 3 || !strings.Contains(diagnostic, "without --timeout: myce wait --summary first second") {
		t.Fatalf("exit %d: %s", code, diagnostic)
	}
}

func TestWaitReleasesFinishedJobWatchFiles(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	t.Setenv("XDG_CACHE_HOME", t.TempDir())
	t.Setenv("LocalAppData", t.TempDir())
	t.Setenv("CLAUDE_CODE_SESSION_ID", "fixture")

	ids := make([]string, 49)
	for i := range ids {
		ids[i] = fmt.Sprintf("job-%02d", i)
	}
	dir := filepath.Dir(watchFile(ids[0]))
	var calls atomic.Int64
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/api/ping" {
			send(w, struct{}{})
			return
		}
		var req contract.WaitRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			t.Error(err)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		call := calls.Add(1)
		if call > 1 {
			files, err := os.ReadDir(dir)
			if err != nil {
				t.Error(err)
			}
			t.Logf("poll %d: %d watch files for %d pending jobs", call, len(files), len(req.IDs))
			if len(files) != len(req.IDs) {
				t.Errorf("poll %d: %d watch files for %d pending jobs", call, len(files), len(req.IDs))
			}
		}
		var reply contract.WaitReply
		for i, id := range req.IDs {
			state := contract.StateRunning
			if call == 5 || call > 1 && i < min(16, len(req.IDs)-1) {
				state = contract.StateSucceeded
			}
			reply.Jobs = append(reply.Jobs, contract.WaitState{ID: id, State: state, Revision: uint64(call)})
		}
		send(w, reply)
	}))
	defer server.Close()
	out, diagnostic, code := runCLI(t, server.URL, "", append([]string{"wait"}, ids...)...)
	if code != 0 || calls.Load() != 5 || out != "49 succeeded, 0 failed or cancelled\n" ||
		diagnostic != waitNotice {
		t.Fatalf("wait exit %d after %d polls: %q %q", code, calls.Load(), out, diagnostic)
	}
	if files, err := os.ReadDir(dir); err != nil || len(files) != 0 {
		t.Fatalf("watch files after wait: %v, %v", files, err)
	}
}

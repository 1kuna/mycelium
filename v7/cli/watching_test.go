package cli

import (
	"strings"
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
	const start, watched = "run this once in the background: myce wait going", "No need to check again"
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
	for _, want := range []string{"wait timed out; jobs continue", "1 succeeded, 0 failed or cancelled so far", "going running", "without --timeout: myce wait going\n"} {
		if code != 3 || !strings.Contains(diagnostic, want) {
			t.Fatalf("exit %d, missing %q in %s", code, want, diagnostic)
		}
	}
}

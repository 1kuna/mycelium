package dev

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"mycelium/v7/contract"
)

type fixedPlanner struct {
	plan  contract.Plan
	fails bool
}

func (f *fixedPlanner) Plan(contract.Snapshot) contract.Plan {
	if f.fails {
		panic("lost its way")
	}
	return f.plan
}

// The shadow writes down where it would do something else, once, and a crash
// of its own stays there.
func TestShadowOnlyWatches(t *testing.T) {
	t.Parallel()
	path := filepath.Join(t.TempDir(), "shadow.jsonl")
	own := &fixedPlanner{plan: contract.Plan{Starts: []contract.Start{{Job: "a", Machine: "m"}, {Job: "b", Machine: "m"}}}}
	s := &shadow{planner: own, path: path}
	snap := contract.Snapshot{Now: time.Unix(0, 0).UTC(), Jobs: []contract.JobView{{ID: "a", State: contract.StateQueued}, {ID: "b", State: contract.StateQueued}}}
	live := contract.Plan{Starts: []contract.Start{{Job: "a", Machine: "m"}}, Reasons: map[string]contract.Reason{"b": {Code: "waiting_for_room", Machine: "m", Detail: "full"}}}
	lines := func(want int) []string {
		t.Helper()
		for range 500 {
			b, _ := os.ReadFile(path)
			if got := strings.Split(strings.TrimSpace(string(b)), "\n"); len(b) > 0 && len(got) == want {
				return got
			}
			time.Sleep(10 * time.Millisecond)
		}
		t.Fatalf("no %d lines in the shadow's file", want)
		return nil
	}
	watch := func() { // and waits, so the next pass is not dropped
		s.watch(snap, live)
		s.busy.Lock()
		s.busy.Unlock()
	}
	watch()
	watch()
	if got := lines(1)[0]; !strings.Contains(got, `"waiting":2,"same":1,"shadow_starts":[{"job":"b","machine":"m","variant":0,"other":"waiting_for_room m: full"}]`) {
		t.Fatalf("wrote %s", got)
	}
	own.fails = true
	watch()
	if got := lines(2)[1]; !strings.Contains(got, "lost its way") || !strings.Contains(got, `"passes":2`) {
		t.Fatalf("wrote %s", got)
	}
}

func TestShadowRetriesAfterWriteFailure(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "logs")
	s := &shadow{planner: &fixedPlanner{}, path: filepath.Join(dir, "shadow.jsonl")}
	snap := contract.Snapshot{Now: time.Unix(0, 0).UTC()}
	s.decide(snap, contract.Plan{}) // The parent directory is temporarily missing.
	if err := os.Mkdir(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	s.decide(snap, contract.Plan{})
	body, err := os.ReadFile(s.path)
	if err != nil || !strings.Contains(string(body), `"passes":2`) {
		t.Fatalf("shadow did not record both passes after write recovered: %s (%v)", body, err)
	}
}

func TestShadowStopsAppendingWhenRotationFails(t *testing.T) {
	path := filepath.Join(t.TempDir(), "shadow.jsonl")
	if err := os.WriteFile(path, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	const size = 64<<20 + 1
	if err := os.Truncate(path, size); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(path+".1", 0o700); err != nil {
		t.Fatal(err)
	}
	s := &shadow{path: path}
	s.write([]byte("{}\n"))
	got, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if got.Size() != size {
		t.Fatalf("shadow log grew to %d bytes after failed rotation, want %d", got.Size(), size)
	}
}

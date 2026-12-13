package plantrace_test

import (
	"errors"
	"io"
	"os"
	"reflect"
	"slices"
	"testing"

	"mycelium/v7/internal/plantrace"
	"mycelium/v7/plan"
)

// Run at the recording revision before a comparison with a new planner.
// Keep identifiers, decisions and route details out of the test log.
func TestRecordedBaseline(t *testing.T) {
	path := os.Getenv("MYCE_REPLAY_INPUT")
	if path == "" {
		t.Skip("requires a private queue recording")
	}
	f, err := os.Open(path)
	if err != nil {
		t.Fatal("cannot open recording")
	}
	defer f.Close()
	plans, grants, contacts, offers := 0, 0, 0, 0
	for seq := uint64(1); ; seq++ {
		e, err := plantrace.Read(f)
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil || e.Sequence != seq {
			t.Fatalf("incomplete trace at event %d", seq)
		}
		if e.Contact != nil {
			contacts++
			offers += len(e.Contact.Starts)
			continue
		}
		d := e.Plan
		if d == nil {
			t.Fatalf("unknown event %d", seq)
		}
		plans++
		grants += len(d.Grants)
		got := plan.New().Plan(d.Input)
		if !slices.Equal(got.Ranked, d.Ranked) || !reflect.DeepEqual(got.Starts, d.Starts) ||
			!slices.Equal(got.Stops, d.Stops) || !reflect.DeepEqual(got.PrewarmJobs, d.PrewarmJobs) {
			t.Fatalf("baseline diverged at event %d", seq)
		}
		if errs := plan.Check(d.Input, got); len(errs) > 0 {
			t.Fatalf("%d invariant failures at event %d", len(errs), seq)
		}
	}
	t.Logf("%d plans, %d grants, %d contacts, %d start directives", plans, grants, contacts, offers)
	if plans == 0 || grants == 0 || contacts == 0 || offers == 0 {
		t.Fatal("insufficient placement and delivery evidence")
	}
}

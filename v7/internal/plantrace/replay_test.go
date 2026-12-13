package plantrace_test

import (
	"os"
	"testing"

	"mycelium/v7/internal/plantrace"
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
	b, err := plantrace.Verify(f)
	t.Logf("%d plans, %d grants, %d contacts, %d offers, %d confirmed starts", b.Plans, b.Grants, b.Contacts, b.Offers, b.Started)
	if err != nil {
		t.Fatal(err)
	}
}

package xefault

import (
	"slices"
	"strings"
	"testing"

	"mycelium/v7/contract"
)

func TestJournalFollowerDrainsBeforeReadyAndStopsAtInvalidation(t *testing.T) {
	stream := strings.Join([]string{
		`{"MESSAGE":"xe 0000:00:02.0: [drm] GT0: reset done","__REALTIME_TIMESTAMP":"100000000"}`,
		"ready",
		kernelLossRow,
		"ready",
		"invalidated",
		"ready", // the invalidated view can never restore availability
	}, "\n")
	var got []string
	err := readJournal(strings.NewReader(stream), func() { got = append(got, "ready") }, func(event Event) {
		got = append(got, event.Kind)
	})
	want := []string{contract.XPUGTDone, "ready", KernelLoss, "ready"}
	if err == nil || !slices.Equal(got, want) {
		t.Fatalf("followed %v, error %v, want %v and an invalidation error", got, err, want)
	}
}

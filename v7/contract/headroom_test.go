package contract

import (
	"testing"
	"time"
)

// Refusals close together double the delay; hours apart they start over.
func TestDiskDelayFades(t *testing.T) {
	at := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	last := DiskRetry{At: at}
	for i, step := range []struct{ since, want time.Duration }{
		{time.Minute, time.Minute},
		{2 * time.Minute, 2 * time.Minute},
		{3 * time.Minute, 4 * time.Minute},
		{5 * time.Minute, 8 * time.Minute},
		{9 * time.Minute, 16 * time.Minute},
		{17 * time.Minute, 32 * time.Minute},
		{33 * time.Minute, 32 * time.Minute},
		{32*time.Minute + 2*maxDiskDelay, 16 * time.Minute},
		{6 * time.Hour, 0},
		{2 * time.Hour, 0},
	} {
		at = at.Add(step.since)
		last = DiskRetry{At: at}.Following(last)
		if last.After != step.want {
			t.Fatalf("refusal %d waits %v, want %v", i+2, last.After, step.want)
		}
		if again := (DiskRetry{At: at}).Following(last); again.After != step.want {
			t.Fatalf("the same refusal reported twice waits %v, want %v", again.After, step.want)
		}
	}
}

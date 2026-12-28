package cli

import (
	"context"
	"fmt"
	"io"
	"maps"
	"slices"

	"mycelium/v7/client"
	"mycelium/v7/contract"
)

type retryNotes struct {
	client  *client.Client
	job     string
	through int
	pending map[int]string
}

func retryAttempt(attempt int, state contract.JobState) int {
	if state == contract.StateQueued {
		return attempt + 1
	}
	return attempt
}

// read looks up the ledger only when a new attempt needs an explanation.
// A history read can fail even while a job or its logs remain available.
func (r *retryNotes) read(ctx context.Context, attempt int) {
	if attempt < 2 || attempt <= r.through {
		return
	}
	history, err := readJobHistory(ctx, r.client, client.JobPath(r.job, "/ledger"))
	if err != nil {
		return
	}
	if r.pending == nil {
		r.pending = map[int]string{}
	}
	for _, entry := range history.Entries {
		next := entry.Attempt + 1
		if next < 2 || next <= r.through || next > attempt || entry.Reason == "" || entry.Kind != "state" {
			continue
		}
		if state := contract.JobState(entry.State); (state == contract.StateQueued || state == contract.StatePaused) && r.pending[next] == "" {
			r.pending[next] = oneLine(r.client.Redact(entry.Reason))
		}
	}
	r.through = attempt
}

func (r *retryNotes) take(ctx context.Context, attempt int) string {
	r.read(ctx, attempt)
	reason := r.pending[attempt]
	delete(r.pending, attempt)
	return reason
}

func (r *retryNotes) show(ctx context.Context, out io.Writer, attempt int) error {
	r.read(ctx, attempt)
	for _, n := range slices.Sorted(maps.Keys(r.pending)) {
		if n > attempt {
			break
		}
		if _, err := io.WriteString(out, attemptReasonLine(n, r.pending[n])); err != nil {
			return err
		}
		delete(r.pending, n)
	}
	return nil
}

func attemptReasonLine(attempt int, reason string) string {
	return fmt.Sprintf("[attempt %d: %s]\n", attempt, reason)
}

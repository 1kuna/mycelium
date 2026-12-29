package scenario

import (
	"os"
	"path/filepath"
	"testing"

	"mycelium/v7/contract"
)

func TestWorkerReportsCommandExitWithoutRetrying(t *testing.T) {
	t.Parallel()
	l := newLive(t)
	starts := filepath.Join(t.TempDir(), "command-starts")
	s := command("sh", "-ec", "printf start >> \"$1\"; exit 37", l.marker, starts)
	j := l.submit(s)
	l.finishes(j.ID)

	got := l.job(j.ID)
	if got.State != contract.StateFailed || got.Attempt != 1 || got.Starts != 1 || got.InfrastructureRetries != 0 ||
		got.ExitCode == nil || *got.ExitCode != 37 || got.ExecutionCause == nil || got.ExecutionCause.Class != "command_exit" {
		t.Fatalf("ordinary command exit: %s attempt %d, starts %d, retries %d, exit %v, cause %+v",
			got.State, got.Attempt, got.Starts, got.InfrastructureRetries, got.ExitCode, got.ExecutionCause)
	}
	if data, err := os.ReadFile(starts); err != nil || string(data) != "start" {
		t.Fatalf("ordinary command start record: %q, %v", data, err)
	}
}

package cli

import (
	"strings"
	"testing"
	"time"

	"mycelium/v7/contract"
)

func TestStatusDistinguishesPauseFromPlacement(t *testing.T) {
	f, url := newFake(t)
	j := contract.Job{
		ID: "demo", State: contract.StatePaused, Attempt: 3, Starts: 0,
		Reason: "waiting for memory",
		Hold: &contract.Hold{Kind: contract.ReasonNeedsYou, Owner: contract.OwnerYou,
			Reason: "launch refused: missing input", Next: "repair the input, then myce resume demo"},
	}
	f.add(j)
	out, diagnostic, code := runCLI(t, url, "", "status", j.ID)
	if code != 0 || out != "demo paused · attempt 3. launch refused: missing input; next: repair the input, then myce resume demo\n" {
		t.Fatalf("status exit %d: %s %s", code, out, diagnostic)
	}
	at, _, ok := strings.Cut(strings.TrimPrefix(diagnostic, "observed "), " · ")
	observed, err := time.Parse(time.RFC3339, at)
	if !ok || err != nil || diagnostic != jobGuidance(j, observed)+"\n" ||
		!strings.Contains(diagnostic, "starts 0 · owner you · inspect myce logs demo before resuming") {
		t.Fatalf("missing observation or owner action: %s", diagnostic)
	}
	if line := waitLine(contract.WaitState{ID: j.ID, State: j.State, Reason: j.Hold.Kind}); !strings.Contains(line, "myce status demo") {
		t.Fatalf("paused wait: %s", line)
	}
	if _, diagnostic, code := runCLI(t, url, "", "status", j.ID, "--json"); code != 0 || diagnostic != "" {
		t.Fatalf("structured status exit %d: %s", code, diagnostic)
	}
	j.State = contract.StateQueued
	j.Hold = &contract.Hold{Kind: contract.ReasonWaitingForRoom, Owner: contract.OwnerMycelium}
	if got := jobGuidance(j, observed); got != "observed "+at+" · starts 0 · owner mycelium" {
		t.Fatalf("placement wait: %s", got)
	}
}

func TestFailedJobGuidance(t *testing.T) {
	f, url := newFake(t)
	j := contract.Job{ID: "demo", State: contract.StateFailed, Reason: "producer failed", DiagnosticCode: "upstream_failed"}
	f.add(j)
	_, diagnostic, code := runCLI(t, url, "", "status", j.ID)
	if code != 0 || diagnostic != "next: repair or rerun the upstream job and resubmit using its accepted outputs\n" {
		t.Fatalf("failure exit %d: %s", code, diagnostic)
	}
	j.DiagnosticCode = "command_exit"
	j.Attempt = 1
	if !strings.Contains(j.FailureAction(), "myce logs demo") {
		t.Fatal(j.FailureAction())
	}
	j.Spec.Logs = "none"
	if strings.Contains(j.FailureAction(), "logs") {
		t.Fatal(j.FailureAction())
	}
}

func TestAttachedFailureShowsCauseOnceAndKeepsExitCode(t *testing.T) {
	t.Chdir(project(t))
	f, url := newFake(t)
	f.finish = func(j *contract.Job) {
		j.State, j.Attempt, j.ExitCode = contract.StateFailed, 1, ptr(3)
		j.Reason = "input was empty"
	}
	out, diagnostic, code := runCLI(t, url, "", "run", "--wait", "--", "false")
	if code != 3 || out != "" || strings.Count(diagnostic, "input was empty") != 1 ||
		!strings.Contains(diagnostic, "next: read myce logs "+jobID) {
		t.Fatalf("attached failure exit %d: %q %q", code, out, diagnostic)
	}
}

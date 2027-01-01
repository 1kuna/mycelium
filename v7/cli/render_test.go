package cli

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"mycelium/v7/author"
	"mycelium/v7/contract"
)

func TestStatusShowsSlowSetupPhases(t *testing.T) {
	setup := &contract.WorkerSetup{StagingSeconds: 3, PreparationSeconds: 5,
		Phases: contract.SetupPhases{
			Environment:  contract.EnvironmentSetup{Wait: time.Second, Install: 3 * time.Second, Activate: 50 * time.Millisecond, Publish: 100 * time.Millisecond},
			SlowestInput: contract.InputSetup{Bytes: 4e6, Wait: 2 * time.Second, Fetch: 300 * time.Millisecond, Total: 3 * time.Second},
		}}
	job := contract.Job{State: contract.StateSucceeded, WorkerSetup: setup}
	for _, want := range []string{"Staging 3s", "4.00 MB, cache wait 2s, fetch/verify 300ms", "download/install 3s, activation 50ms, publish 100ms"} {
		if got := statusLine(job); !strings.Contains(got, want) {
			t.Errorf("status %q misses %q", got, want)
		}
	}
	setup.StagingSeconds = 0.25
	setup.Phases.Environment = contract.EnvironmentSetup{Wait: time.Millisecond}
	if got := statusLine(job); strings.Contains(got, "Staging") || strings.Contains(got, "Environment") {
		t.Errorf("fast setup crowded status: %q", got)
	}
}

func TestHealthShowsTheReportedWindow(t *testing.T) {
	now := time.Date(2026, 1, 2, 12, 0, 0, 0, time.UTC)
	for _, tc := range []struct {
		name    string
		window  time.Duration
		through time.Time
		want    string
	}{
		{"short", 15 * time.Minute, now, "the last 15m"},
		{"historical", 90 * time.Minute, now.Add(-time.Hour), "the 1h30m to 2026-01-02T11:00:00Z"},
		{"default", 24 * time.Hour, now, "the last 24 h"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var out strings.Builder
			report := contract.HealthReport{Now: now, Through: tc.through, From: tc.through.Add(-tc.window)}
			if err := printHealth(&out, report, false); err != nil {
				t.Fatal(err)
			}
			header, _, _ := strings.Cut(out.String(), "\n")
			if !strings.HasPrefix(header, "Capacity evidence for "+tc.want+".") {
				t.Fatalf("got %q, want a period of %q", header, tc.want)
			}
		})
	}
}

func TestStatusDistinguishesPauseFromPlacement(t *testing.T) {
	f, url := newFake(t)
	j := contract.Job{
		ID: "demo", State: contract.StatePaused, Attempt: 3, Starts: 0,
		Reason:        "waiting for memory",
		VariantAdvice: []string{"test another variant"},
		Portability:   &contract.JobPortability{FleetMachines: 2},
		Hold: &contract.Hold{Kind: contract.ReasonPaused, Owner: contract.OwnerYou,
			Reason: "paused: checking inputs", Next: "myce resume demo"},
	}
	f.add(j)
	out, diagnostic, code := runCLI(t, url, "", "status", j.ID)
	if code != 0 || out != "demo paused · attempt 3. paused: checking inputs; next: resume the pause using the same queue and authentication\n" {
		t.Fatalf("status exit %d: %s %s", code, out, diagnostic)
	}
	if diagnostic != "To hear when it ends, run this once in the background: myce wait demo\n" {
		t.Fatalf("missing the way to be told: %s", diagnostic)
	}
	w := contract.WaitState{ID: j.ID, State: j.State, Hold: j.Hold, VariantAdvice: j.VariantAdvice}
	if line := waitLine(w); !strings.Contains(line, "myce resume demo") || strings.Contains(line, "variant") || !strings.Contains(detailedWait(w), "test another variant") {
		t.Fatalf("paused wait: %s", line)
	}
	if raw, diagnostic, code := runCLI(t, url, "", "status", j.ID, "--json"); code != 0 || diagnostic != "" ||
		!strings.Contains(raw, "test another variant") || !strings.Contains(raw, "fleet_machines") {
		t.Fatalf("structured status exit %d: %s", code, diagnostic)
	}
	w = contract.WaitState{ID: j.ID, State: contract.StateRunning, StartedAt: ptr(time.Now().Add(-time.Minute))}
	if line := waitLine(w); line != "demo running" {
		t.Fatalf("elapsed time would repeat progress on every update: %s", line)
	}
	j.State, j.Queued, j.Starts = contract.StateQueued, time.Now().Add(-90*time.Minute), 1
	if got := statusLine(j); !strings.HasPrefix(got, "queued for 1h30m, started 1 time · attempt 3. ") {
		t.Fatalf("placement wait: %s", got)
	}
	j.State, j.CPU = contract.StateFailed, &contract.CPUUse{Seconds: 41, WaitedSeconds: 120}
	if got := statusLine(j); !strings.Contains(got, "It got 41s of processor time and stood ready for 2m0s while other work") {
		t.Fatalf("a failed job hides the processor time it got: %s", got)
	}
}

// Agents asked status, then logs, then status again. One status names every
// job, how long it has been so, and why a command failed.
func TestStatusAnswersForSeveralJobs(t *testing.T) {
	f, url := newFake(t)
	started, ended := time.Now().Add(-12*time.Minute), time.Now().Add(-2*time.Minute)
	f.add(contract.Job{ID: "going", State: contract.StateRunning, Attempt: 1, Machine: "m1", StartedAt: &started})
	f.add(contract.Job{ID: "broke", State: contract.StateFailed, Attempt: 1, Machine: "m2", StartedAt: &started, FinishedAt: &ended,
		ExitCode: ptr(3), Reason: "the command exited with code 3"})
	f.logs["broke"] = []contract.Log{{Seq: 1, Attempt: 1, Text: "KeyError: rate\n"}}
	out, diagnostic, code := runCLI(t, url, "", "status", "going", "broke")
	for _, want := range []string{"going running for 12m · attempt 1 on m1\n", "broke failed with exit code 3 after 10m, 2m0s ago", "KeyError: rate"} {
		if !strings.Contains(out, want) {
			t.Fatalf("missing %q in %s", want, out)
		}
	}
	if code != 0 || !strings.HasSuffix(diagnostic, "myce wait going\n") {
		t.Fatalf("exit %d: %s", code, diagnostic)
	}
	out, _, code = runCLI(t, url, "", "status", "--json", "going", "broke")
	first, second, _ := strings.Cut(out, "\n")
	if code != 0 || strings.Count(out, "\n") != 2 || !strings.Contains(first, `"id":"going"`) || !strings.Contains(second, `"id":"broke"`) {
		t.Fatalf("one document per line in argument order, exit %d: %s", code, out)
	}
	out, diagnostic, code = runCLI(t, url, "", "status", "gone", "going")
	if code != 1 || !strings.Contains(out, "going running") || !strings.Contains(diagnostic, "gone: ") {
		t.Fatalf("one unknown job hid the other, exit %d: %s %s", code, out, diagnostic)
	}
	out, diagnostic, code = runCLI(t, url, "", "wait", "broke")
	if code != 1 || !strings.Contains(out+diagnostic, "KeyError: rate") || strings.Contains(diagnostic, "myce status") {
		t.Fatalf("a failed wait must say why, exit %d: %s %s", code, out, diagnostic)
	}
}

func TestStatusSaysASharedHoldOnce(t *testing.T) {
	var rows []outcome
	for i := range 40 {
		rows = append(rows, outcome{fmt.Sprint("j", i), "queued. same reason"})
	}
	for i := range 20 {
		rows = append(rows, outcome{fmt.Sprint("k", i), fmt.Sprint("queued. reason ", i)})
	}
	lines := groupLines(rows, 12, 5, "elsewhere")
	if len(lines) != 13 || lines[0] != "j0 j1 j2 j3 j4 and 35 more queued. same reason" || lines[12] != "9 more: elsewhere" {
		t.Fatalf("%q", lines)
	}
}

func TestStatusReportsOtherJobsAfterMalformedReply(t *testing.T) {
	queue := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/jobs/broken":
			fmt.Fprint(w, `{"id":`)
		case "/api/jobs/nonobject":
			fmt.Fprint(w, `null`)
		case "/api/jobs/done":
			fmt.Fprint(w, `{"id":"done","state":"succeeded"}`)
		default:
			http.NotFound(w, r)
		}
	}))
	defer queue.Close()
	for _, jsonOutput := range []bool{false, true} {
		args := []string{"status", "broken", "nonobject", "done"}
		want := "done succeeded\n"
		if jsonOutput {
			args = append(args, "--json")
			want = `{"id":"done","state":"succeeded"}` + "\n"
		}
		out, diagnostic, code := runCLI(t, queue.URL, "", args...)
		if code != 1 || out != want || !strings.Contains(diagnostic, "broken: ") || !strings.Contains(diagnostic, "nonobject: ") {
			t.Errorf("json=%v: exit %d, output %q, diagnostic %q", jsonOutput, code, out, diagnostic)
		}
	}
}

func TestStatusShowsPrewarmErrorBeforeFirstAttempt(t *testing.T) {
	f, url := newFake(t)
	const tail = "Timeout (300s) when waiting for lock"
	seconds := 2.5
	cause := &contract.Cause{
		Operation: "environment", Class: "host", Code: contract.CauseEnvironmentBuildFailed,
		DetailCode: contract.BuildDiagnosticLockTimeout, BuildSeconds: &seconds,
		Reason: contract.BuildDiagnosticReason(contract.BuildDiagnosticLockTimeout) + " (exit 1)",
	}
	f.add(contract.Job{ID: "demo", State: contract.StateQueued, ExecutionCause: cause,
		Hold: &contract.Hold{Kind: contract.ReasonWaitingForRoom, Owner: contract.OwnerMycelium}})
	f.logs["demo"] = []contract.Log{{Seq: 1, Text: tail}}
	out, diagnostic, code := runCLI(t, url, "", "status", "demo")
	if code != 0 || !strings.Contains(out, cause.DetailCode) || !strings.Contains(out, cause.Reason) || !strings.Contains(out, "2.5s") || strings.Contains(out, tail) {
		t.Fatalf("prewarm status exit %d: %s %s", code, out, diagnostic)
	}
	out, diagnostic, code = runCLI(t, url, "", "logs", "demo")
	if code != 0 || !strings.Contains(out, tail) || !strings.Contains(out, "attempt 0") {
		t.Fatalf("prewarm logs exit %d: %s %s", code, out, diagnostic)
	}
	// An older worker still sends a generic disk message alongside the
	// more specific class indicating that it already resized the request.
	cause = &contract.Cause{Operation: "environment", Class: contract.BuildReservationGrew, Code: contract.CauseEnvironmentBuildFailed,
		DetailCode: contract.BuildDiagnosticDiskLimit, BuildSeconds: &seconds, Reason: contract.BuildDiagnosticReason(contract.BuildDiagnosticDiskLimit)}
	f.add(contract.Job{ID: "growth", State: contract.StateQueued, ExecutionCause: cause})
	out, diagnostic, code = runCLI(t, url, "", "status", "growth")
	if code != 0 || !strings.Contains(out, "larger staging reservation") || !strings.Contains(out, "retry") ||
		!strings.Contains(out, "2.5s") || strings.Contains(out, cause.Reason) || strings.Contains(out, "Environment failure") {
		t.Fatalf("staging correction exit %d: %s %s", code, out, diagnostic)
	}
}

func TestStatusShowsPrivateInstallReason(t *testing.T) {
	f, url := newFake(t)
	const reason = "installing the environment for this attempt only: environment images require exact Python pins with SHA-256 hashes or full Git commits"
	f.add(contract.Job{ID: "demo", State: contract.StateRunning, Attempt: 1, EnvironmentView: &contract.EnvironmentView{Reason: reason}})
	out, diagnostic, code := runCLI(t, url, "", "status", "demo")
	if code != 0 || !strings.Contains(out, "Environment: "+reason) {
		t.Fatalf("status exit %d: %s %s", code, out, diagnostic)
	}
}

func TestFailedJobGuidance(t *testing.T) {
	f, url := newFake(t)
	f.add(contract.Job{ID: "downstream", State: contract.StateFailed, Reason: "producer failed", DiagnosticCode: "upstream_failed"})
	j := contract.Job{ID: "demo", State: contract.StateFailed, Attempt: 1, DiagnosticCode: "input_not_found",
		Reason: "launch refused (input_not_found): missing input; fix and resubmit"}
	f.add(j)
	_, diagnostic, code := runCLI(t, url, "", "status", "downstream")
	if code != 0 || diagnostic != "next: repair or rerun the upstream job and resubmit using its accepted outputs\n" {
		t.Fatalf("failure exit %d: %s", code, diagnostic)
	}
	out, diagnostic, code := runCLI(t, url, "", "status", j.ID)
	if code != 0 || !strings.Contains(out, "failed · attempt 1. "+j.Reason) || !strings.Contains(diagnostic, "next: read myce logs demo") {
		t.Fatalf("refused launch exit %d: %s %s", code, out, diagnostic)
	}
	j.Spec.Logs = "none"
	if strings.Contains(j.FailureAction(), "logs") {
		t.Fatal(j.FailureAction())
	}
	j = contract.Job{ID: "redirected", State: contract.StateRunning, Attempt: 2}
	f.add(j)
	f.finish = func(job *contract.Job) {
		job.State = contract.StateFailed
		job.KeptFiles = map[int]contract.FileManifest{2: {"trace.txt": f.put("detail")}}
	}
	const recovery = "myce result redirected --attempt 2 --out DIR"
	for _, args := range [][]string{{"logs", j.ID, "--follow"}, {"logs", j.ID}, {"status", j.ID}} {
		out, diagnostic, code := runCLI(t, url, "", args...)
		if code != 0 || strings.Count(diagnostic, recovery) != 1 || args[0] == "logs" && out != "" {
			t.Fatalf("%v exit %d: %q %q", args, code, out, diagnostic)
		}
	}
	if _, diagnostic, code := runCLI(t, url, "", "logs", j.ID, "--after", "4"); code != 0 || diagnostic != "" {
		t.Fatalf("resume exit %d: %q", code, diagnostic)
	}
	f.logs[j.ID] = []contract.Log{{Seq: 1, Attempt: 2, Text: "details"}}
	if out, diagnostic, code := runCLI(t, url, "", "logs", j.ID); code != 0 || diagnostic != "" || out != "details" {
		t.Fatalf("logs exit %d: %q %q", code, out, diagnostic)
	}
	f.jobs[j.ID].Spec.Logs = "none"
	if out, diagnostic, code := runCLI(t, url, "", "logs", j.ID); code != 0 || !strings.Contains(diagnostic, recovery) || strings.Contains(out, "details") {
		t.Fatalf("disabled exit %d: %q %q", code, out, diagnostic)
	}
	f.jobs[j.ID].FilesExpired = true
	if _, diagnostic, code := runCLI(t, url, "", "logs", j.ID); code != 0 || diagnostic != "" {
		t.Fatalf("expired exit %d: %q", code, diagnostic)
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
		!strings.Contains(diagnostic, "full log: myce logs "+jobID) {
		t.Fatalf("attached failure exit %d: %q %q", code, out, diagnostic)
	}
}

func TestAttachedFailureKeepsR677ExitCode(t *testing.T) {
	t.Chdir(project(t))
	f, url := newFake(t)
	f.finish = func(j *contract.Job) {
		j.State, j.Attempt = contract.StateFailed, 1
		j.ExecutionCause = &contract.Cause{Class: "command_exit", ExitCode: ptr(37)}
	}
	_, diagnostic, code := runCLI(t, url, "", "run", "--wait", "--", "false")
	if code != 37 {
		t.Fatalf("attached failure exit %d, want 37: %q", code, diagnostic)
	}
}

// From a project's folder, plain status is about that project.
func TestStatusStartsWithTheCallersProject(t *testing.T) {
	t.Chdir(project(t))
	mine := author.CheckoutProject(t.Context())
	f, url := newFake(t)
	hold := &contract.Hold{Kind: contract.ReasonWaitingForRoom, Reason: "waiting for room"}
	f.status = contract.CompactStatus{Jobs: []contract.CompactJob{
		{ID: "a1", Name: "fit", Project: mine, State: contract.StateRunning, Machine: "m1"},
		{ID: "a2", Name: "fit", Project: mine, State: contract.StateQueued, Hold: hold},
		{ID: "b1", Name: "secret", Project: "other", State: contract.StateQueued, Hold: hold, Next: "fix theirs"}}}
	out, diagnostic, code := runCLI(t, url, "", "status")
	for _, want := range []string{mine + ": 1 running, 1 queued. Other projects have 1 jobs here", "a1 fit running on m1", "a2 queued. waiting for room"} {
		if !strings.Contains(out, want) {
			t.Fatalf("missing %q in %s", want, out)
		}
	}
	if code != 0 || strings.Contains(out, "b1") || strings.Contains(out, "theirs") {
		t.Fatalf("exit %d: %s %s", code, out, diagnostic)
	}
}

func TestStatusHidesOtherProjectsWhenTheCallersProjectHasNoJobs(t *testing.T) {
	t.Chdir(project(t))
	f, url := newFake(t)
	f.status = contract.CompactStatus{Jobs: []contract.CompactJob{{
		ID: "b1", Name: "secret", Project: "other", State: contract.StateQueued,
		Hold: &contract.Hold{Kind: contract.ReasonWaitingForRoom, Reason: "private hold"},
	}}}
	out, diagnostic, code := runCLI(t, url, "", "status")
	if code != 0 || diagnostic != "" {
		t.Fatalf("exit %d: %s %s", code, out, diagnostic)
	}
	if !strings.Contains(out, "no active jobs. Other projects have 1 jobs here") ||
		strings.Contains(out, "b1") || strings.Contains(out, "private hold") {
		t.Fatalf("expected a count for the other project: %s", out)
	}
}

func TestStatusRoundsFractionalProgressAge(t *testing.T) {
	j := contract.Job{State: contract.StateRunning, Attempt: 2, ApplicationProgress: &contract.ApplicationProgress{
		Attempt: 2, Completed: 1, Total: 2, TotalWorkKnown: true, Unit: "pieces", AgeSeconds: 1.5,
	}}
	if line := statusLine(j); !strings.Contains(line, "1 of 2 pieces, reported 2s ago") {
		t.Fatalf("status line: %s", line)
	}
}
func TestStatusCountsDistinctAlertKinds(t *testing.T) {
	_, sentence, _ := fleetSummary(contract.CompactStatus{Alerts: []contract.Alert{
		{Code: "machine_silent", Machine: "worker-a"},
		{Code: "machine_silent", Machine: "worker-b"},
		{Code: "device_fault", Machine: "worker-a"},
	}})
	if !strings.Contains(sentence, "alerts active in 2 kinds") {
		t.Fatalf("status summary: %s", sentence)
	}
}

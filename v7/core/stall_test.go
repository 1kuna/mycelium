package core

import (
	"slices"
	"strings"
	"testing"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/pour"
	"mycelium/v7/store"
)

// A stall is silence well past any finished run of the same work. It is
// reported and never stops the job (#1504).
func TestStallJudgedAgainstFinishedRuns(t *testing.T) {
	ctx := t.Context()
	e := newEnv(t)
	e.cfg.Planner = pour.New()
	e.reopen()
	q := e.q
	report := workerReport()
	check := func() contract.CheckinReply {
		t.Helper()
		report.Sample.At, report.Sample.Sequence = e.clock.Now(), report.Sample.Sequence+1
		reply, err := q.Checkin(ctx, report)
		must(t, err)
		return reply
	}
	quiet := func(silence time.Duration, refs ...contract.AttemptRef) contract.CheckinReply {
		t.Helper()
		report.Attempts, report.Sample.Attempts = nil, nil
		for _, r := range refs {
			report.Attempts = append(report.Attempts, running(r))
			report.Sample.Attempts = append(report.Sample.Attempts, contract.AttemptReading{Ref: r, Quiet: silence})
		}
		return check()
	}
	submit := func(s contract.Spec) contract.Job {
		t.Helper()
		s.Needs.CPUCores, s.Needs.HostMemoryGB = 1, 1
		j, err := q.Submit(ctx, contract.SubmitRequest{Spec: s})
		must(t, err)
		return j
	}
	// start launches everything waiting beside what already runs.
	start := func(already ...contract.AttemptRef) []contract.AttemptRef {
		t.Helper()
		refs := already
		for range 4 {
			e.clock.Advance(time.Second)
			must(t, q.Tick(ctx))
			reply := quiet(0, refs...)
			for _, d := range append(reply.Directives, quiet(0, refs...).Directives...) {
				if d.Action == contract.ActStart && !slices.Contains(refs, d.Ref) {
					refs = append(refs, d.Ref)
				}
			}
		}
		quiet(0, refs...)
		return refs
	}
	finish := func(r contract.AttemptRef, ran time.Duration, still ...contract.AttemptRef) {
		t.Helper()
		exit := 0
		must(t, q.Complete(ctx, contract.AttemptResult{Ref: r, Machine: report.Machine, Session: report.Session,
			Released: true, Success: true, Outcome: contract.OutcomeAccepted, ExitCode: &exit, Run: ran}))
		quiet(0, still...)
	}
	stalls := func(ids ...string) []*contract.Stall {
		t.Helper()
		reply, err := q.Wait(ctx, contract.WaitRequest{IDs: ids})
		must(t, err)
		var out []*contract.Stall
		for i, w := range reply.Jobs {
			out = append(out, w.Stall)
			j, err := q.Job(ctx, ids[i])
			must(t, err)
			if (j.Stall == nil) != (w.Stall == nil) || w.Stall != nil && *j.Stall != *w.Stall {
				t.Fatalf("job says %+v, wait says %+v", j.Stall, w.Stall)
			}
		}
		return out
	}
	work := spec("work")
	work.Name, work.Class = "gate", "production"
	check()

	first := submit(work)
	refs := start()
	if len(refs) != 1 {
		t.Fatalf("started %v", refs)
	}
	quiet(24*time.Hour, refs...)
	if got := stalls(first.ID)[0]; got != nil {
		t.Fatalf("judged without a finished run: %+v", got)
	}
	j, err := q.Job(ctx, first.ID)
	must(t, err)
	if j.QuietSeconds != 86400 {
		t.Fatalf("job says quiet for %v s", j.QuietSeconds)
	}
	finish(refs[0], 10*time.Second)
	submit(work)
	finish(start()[0], 5*time.Second)

	e.blobs.add(ref(1), ref(2), ref(3))
	short := spec("sh", "-c", "exec sh ./task.sh", "myce-git", "ignored")
	short.Name, short.Class, short.AuthoringOrigin = "sh", work.Class, "adapter"
	short.Files = contract.FileManifest{contract.SourceBundle: ref(3), "task.sh": ref(1)}
	for range 10 {
		j := submit(short)
		refs = start()
		if len(refs) != 1 {
			t.Fatalf("short run did not start: %+v", e.job(j.ID))
		}
		finish(refs[0], 2*time.Second)
	}

	other := short
	other.Name = "different-task"
	other.Files = contract.FileManifest{contract.SourceBundle: ref(3), "task.sh": ref(2)}
	unrelated := submit(other)
	refs = start()
	quiet(time.Minute, refs...)
	if got := stalls(unrelated.ID)[0]; got != nil {
		t.Fatalf("another named job supplied stall history: %+v", got)
	}
	finish(refs[0], time.Minute)

	for _, tc := range []struct {
		name, origin string
		command      []string
	}{
		{"", "", []string{"sh", "./task.sh"}},
		{"command", "adapter", []string{"sh", "-c", "exec \"$@\"", "myce-git", "python3", "a.py"}},
		{"sh", "command", []string{"sh", "./task.sh"}},
		{"python3", "command", []string{"/usr/bin/python3", "a.py"}},
		{"bash", "command", []string{"bash", "./task.sh"}},
	} {
		generic := short
		generic.Name, generic.AuthoringOrigin, generic.Run.Command = tc.name, tc.origin, tc.command
		submit(generic)
		finish(start()[0], time.Second)

		generic.Run.Command = slices.Clone(tc.command)
		generic.Run.Command[len(tc.command)-1] = "other-task"
		job := submit(generic)
		refs = start()
		quiet(time.Minute, refs...)
		if got := stalls(job.ID)[0]; got != nil {
			t.Fatalf("shared name %q supplied stall history: %+v", tc.name, got)
		}
		finish(refs[0], time.Minute)
	}

	edited := other
	edited.Name = short.Name
	edited.Run.Command = []string{"sh", "-c", "sleep 12", "myce-git", "ignored"}
	healthy := submit(edited)
	refs = start()
	quiet(12*time.Second, refs...)
	if got := stalls(healthy.ID)[0]; got != nil {
		t.Fatalf("healthy replacement reported as stalled: %+v", got)
	}
	finish(refs[0], 12*time.Second)

	edited.Run.Command = []string{"sh", "-c", "exec sh ./task.sh --seed 2", "myce-git", "ignored"}
	stuck := submit(edited)
	refs = start()
	floor := 2 * contract.SilentPeriods * contract.IdlePeriod
	quiet(floor, refs...)
	if got := stalls(stuck.ID)[0]; got != nil {
		t.Fatalf("stalled at the reporting floor: %+v", got)
	}
	quiet(floor+time.Second, refs...)
	if got := stalls(stuck.ID)[0]; got == nil || got.Runs != 11 {
		t.Fatalf("edited task lost its history: %+v", got)
	}
	finish(refs[0], time.Minute)

	work.Outputs = map[string]string{"out.txt": "out.txt"}
	hung := submit(work)
	after := spec("after")
	after.Name, after.After = "after", &contract.PieceDependency{Job: hung.ID, Outputs: map[string]string{"in.txt": "out.txt"}}
	blocked := submit(after)
	refs = start()
	chat := spec("serve")
	chat.Name, chat.Class = "gate", "interactive"
	served := submit(chat)
	refs = start(refs...)
	if len(refs) != 2 {
		t.Fatalf("started %v", refs)
	}
	// Two runs took at most 10 s, so the bound is 20/2 times that.
	quiet(100*time.Second, refs...)
	if got := stalls(hung.ID, blocked.ID); got[0] != nil || got[1] != nil {
		t.Fatalf("stalled at the bound: %+v", got)
	}
	reply := quiet(101*time.Second, refs...)
	got := stalls(hung.ID, blocked.ID, served.ID)
	want := contract.Stall{QuietSeconds: 101, LongestRunSeconds: 10, Runs: 2, Machine: "worker"}
	if got[0] == nil || *got[0] != want {
		t.Fatalf("stall %+v, want %+v", got[0], want)
	}
	want.Upstream = hung.ID
	if got[1] == nil || *got[1] != want {
		t.Fatalf("dependent %+v, want %+v", got[1], want)
	}
	if got[2] != nil {
		t.Fatalf("a quiet service stalled: %+v", got[2])
	}
	// Other work had the processors for as long: it is not silent, but its
	// owner hears of it all the same.
	report.Sample.Attempts[0].Quiet, report.Sample.Attempts[0].Waited = 0, 101*time.Second
	check()
	want = contract.Stall{WaitedSeconds: 101, LongestRunSeconds: 10, Runs: 2, Machine: "worker"}
	if got := stalls(hung.ID); got[0] == nil || *got[0] != want {
		t.Fatalf("kept from the processors: %+v, want %+v", got[0], want)
	}
	quiet(101*time.Second, refs...)
	if len(reply.Directives) != 0 {
		t.Fatalf("a stall reached the worker: %+v", reply.Directives)
	}
	quiet(0, refs...)
	if got := stalls(hung.ID, blocked.ID); got[0] != nil || got[1] != nil {
		t.Fatalf("still stalled after working again: %+v", got)
	}

	work.Outputs = nil
	work.FanOut = &contract.FanOut{Pieces: []contract.FanOutPiece{
		{Key: "a", Args: []string{"--seed", "1"}},
		{Key: "b", Args: []string{"--seed", "2"}},
	}}
	parent := submit(work)
	others := refs
	refs = start(others...)[2:]
	if len(refs) != 2 {
		t.Fatalf("started %v", refs)
	}
	quiet(time.Hour, append(slices.Clone(refs), others...)...)
	if got := stalls(parent.ID)[0]; got == nil || got.Pieces != 2 {
		t.Fatalf("both pieces hang: %+v", got)
	}
	report.Sample.Attempts[1].Quiet = 0
	check()
	if got := stalls(parent.ID)[0]; got != nil {
		t.Fatalf("a piece still works: %+v", got)
	}
	finish(refs[0], 10*time.Second, append(slices.Clone(others), refs[1])...)
	finish(refs[1], 10*time.Second, others...)
	quiet(time.Hour, others...)
	if got := stalls(hung.ID)[0]; got == nil || got.Runs != 4 {
		t.Fatalf("finished pieces are history too: %+v", got)
	}
}

func TestSilentQualificationOffersPause(t *testing.T) {
	t.Parallel()
	ref := contract.AttemptRef{Job: "fixture-job", Attempt: 1}
	now := t0.Add(2 * time.Hour)
	attempt := &store.Attempt{Ref: ref, Machine: "worker", Session: "session", Prepare: true, GrantedAt: t0}
	job := &store.Job{ID: ref.Job, State: contract.StateRunning, Spec: contract.Spec{Project: "owner's project"}}
	worker := &machine{rec: store.Machine{Session: attempt.Session}, lastSeen: now,
		sample: contract.Sample{Attempts: []contract.AttemptReading{{Ref: ref, SetupQuiet: 2 * time.Hour}}}}
	q := &Queue{clock: contract.NewFakeClock(now), jobs: map[string]*store.Job{job.ID: job},
		machines: map[string]*machine{attempt.Machine: worker}}

	const want = `myce pause fixture-job --project 'owner'\''s project' --yield --confirm-restart --reason 'extension check is silent'`
	if got := q.setupStatus(job, attempt); !strings.Contains(got, want) {
		t.Fatalf("silent check has no pause command: %q", got)
	}
	worker.sample.Attempts[0].SetupQuiet = 5 * time.Minute
	if got := q.setupStatus(job, attempt); !strings.Contains(got, "silent for 5m0s") || strings.Contains(got, "myce pause") {
		t.Fatalf("a check that may be downloading was offered a pause: %q", got)
	}
	worker.sample.Attempts[0].SetupQuiet = 2 * time.Hour
	job.Spec.Logs = "none"
	if got := q.setupStatus(job, attempt); strings.Contains(got, "myce pause") {
		t.Fatalf("private check advertised silence: %q", got)
	}
	job.Spec.Logs = ""
	worker.sample.Attempts[0].SetupQuiet = 0
	if got := q.setupStatus(job, attempt); strings.Contains(got, "myce pause") {
		t.Fatalf("check making progress advertised silence: %q", got)
	}
	worker.sample.Attempts[0].SetupQuiet = 2 * time.Hour
	attempt.StartedAt = &now
	if got := q.setupStatus(job, attempt); got != "" {
		t.Fatalf("started command advertised setup: %q", got)
	}
}

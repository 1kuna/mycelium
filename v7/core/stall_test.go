package core

import (
	"slices"
	"testing"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/pour"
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
	work := spec("sh", "suite.sh")
	e.blobs.add(ref(1), ref(2))
	work.Files = contract.FileManifest{"suite.sh": ref(1)}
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

	short := spec("sh", "-c", "sleep 2")
	short.Name, short.Class = "sh", work.Class
	for range 10 {
		j := submit(short)
		refs = start()
		if len(refs) != 1 {
			t.Fatalf("short run did not start: %+v", e.job(j.ID))
		}
		finish(refs[0], 2*time.Second)
	}
	slow := short
	slow.Run.Command = []string{"sh", "-c", "echo started; sleep 12; echo ended"}
	healthy := submit(slow)
	refs = start()
	if len(refs) != 1 {
		t.Fatalf("slow run did not start: %+v", e.job(healthy.ID))
	}
	quiet(4800*time.Millisecond, refs...)
	if got := stalls(healthy.ID)[0]; got != nil {
		t.Errorf("a different shell command supplied stall history: %+v", got)
	}
	finish(refs[0], 12*time.Second)

	work.Outputs = map[string]string{"out.txt": "out.txt"}
	work.Name = "renamed-gate"
	work.Files = contract.FileManifest{"suite.sh": ref(2)}
	hung := submit(work)
	after := spec("after")
	after.Name, after.After = "after", &contract.PieceDependency{Job: hung.ID, Outputs: map[string]string{"in.txt": "out.txt"}}
	blocked := submit(after)
	refs = start()
	chat := work
	chat.Class = "interactive"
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
		{Key: "a", Args: []string{"a"}}, {Key: "b", Args: []string{"b"}},
	}}
	others := refs
	submit(work)
	refs = start(others...)[2:]
	if len(refs) != 2 {
		t.Fatalf("started %v", refs)
	}
	finish(refs[0], 10*time.Second, append(slices.Clone(others), refs[1])...)
	finish(refs[1], 10*time.Second, others...)

	parent := submit(work)
	refs = start(others...)[2:]
	if len(refs) != 2 {
		t.Fatalf("started %v", refs)
	}
	quiet(time.Hour, append(slices.Clone(refs), others...)...)
	if got := stalls(parent.ID)[0]; got == nil || got.Pieces != 2 || got.Runs != 1 {
		t.Fatalf("both pieces hang: %+v", got)
	}
	report.Sample.Attempts[1].Quiet = 0
	check()
	if got := stalls(parent.ID)[0]; got != nil {
		t.Fatalf("a piece still works: %+v", got)
	}
	quiet(time.Hour, others...)
	if got := stalls(hung.ID)[0]; got == nil || got.Runs != 2 {
		t.Fatalf("pieces with different arguments supplied stall history: %+v", got)
	}
}

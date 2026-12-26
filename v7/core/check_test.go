package core

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"maps"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"mycelium/v7/anygpu"
	"mycelium/v7/contract"
	environment "mycelium/v7/env"
	"mycelium/v7/learn"
	"mycelium/v7/plan"
	"mycelium/v7/pour"
	"mycelium/v7/store"
)

// contentBlobs also keeps bytes, for comparisons that read them.
type contentBlobs struct {
	*fakeBlobs
	data map[string][]byte
}

func (b contentBlobs) Open(_ context.Context, r contract.FileRef) (io.ReadCloser, error) {
	b.mu.Lock() // the queue compares in the background
	defer b.mu.Unlock()
	return io.NopCloser(bytes.NewReader(b.data[r.SHA256])), nil
}

func (b contentBlobs) keep(s string) contract.FileManifest {
	sum := sha256.Sum256([]byte(s))
	r := contract.FileRef{SHA256: hex.EncodeToString(sum[:]), SizeBytes: int64(len(s))}
	b.mu.Lock()
	b.data[r.SHA256] = []byte(s)
	b.mu.Unlock()
	b.add(r)
	return contract.FileManifest{"out.json": r}
}

func gpuStation(r *rig, name, os, arch, platform string) *station {
	s := r.station(name)
	s.Inventory.Kind = contract.MachineKind{OS: os, Arch: arch, Platforms: []string{"cpu", platform}, MemoryLayout: "unified"}
	s.Inventory.Devices = []contract.Device{{ID: name + "-0", Platform: platform, Fingerprint: "f", MemoryBytes: 32 << 30, Unified: true, Selector: "0"}}
	s.Inventory.Forms = []string{contract.FormGPU}
	return s
}

// A check runs a job once more on another machine. Production's data, and data
// a project keeps off workers, are never copied there for that, nor run
// rebuilt.
func TestPrivateWorkIsNeverChecked(t *testing.T) {
	t.Parallel()
	after := func(id, out string) *contract.PieceDependency {
		return &contract.PieceDependency{Job: id, Outputs: map[string]string{"in.json": out}}
	}
	for name, private := range map[string]func(f *formRig, s *contract.Spec) bool{
		"ordinary": func(*formRig, *contract.Spec) bool { return false },
		"ephemeral": func(_ *formRig, s *contract.Spec) bool {
			s.WorkerData = contract.WorkerDataEphemeral
			return true
		},
		"uses production's result": func(f *formRig, s *contract.Spec) bool {
			s.After = after("made", "out.json")
			return true
		},
		"uses it through another job": func(f *formRig, s *contract.Spec) bool {
			s.After = after("between", "out.json")
			return true
		},
		"pieces that use it": func(f *formRig, s *contract.Spec) bool {
			s.After, s.FanOut = after("made", "out.json"), &contract.FanOut{Pieces: []contract.FanOutPiece{{Key: "a"}, {Key: "b"}}}
			return true
		},
		"uses an ordinary result": func(f *formRig, s *contract.Spec) bool {
			s.After = after("plain", "out.json")
			return false
		},
	} {
		for _, shown := range []bool{false, true} {
			f := newFormRig(t, 1)
			_, err := f.q.db.Write(func(tx *store.Tx) error {
				at := f.clock.Now()
				for _, j := range []*store.Job{{ID: "made", Spec: contract.Spec{Class: "production"}}, {ID: "between", Spec: contract.Spec{After: after("made", "out.json")}}, {ID: "plain"}} {
					j.Spec.Project, j.Spec.Outputs = spec("x").Project, map[string]string{"out.json": "results"}
					j.State, j.FinishedAt, j.Outputs = contract.StateSucceeded, &at, f.blobs.keep(`{"p": [0.5]}`)
					if err := tx.PutJob(j); err != nil {
						return err
					}
				}
				return nil
			})
			must(t, err)
			if shown {
				f.know(t, metalForm, contract.FormResult{Shown: true})
			}
			ordinary, last := false, ""
			for range 3 {
				f.seed++
				s := spec("python", "a.py", "--seed", strconv.Itoa(f.seed))
				s.Outputs = map[string]string{"out.json": "results"}
				ordinary = !private(f, &s)
				last = f.queue(t, s).ID
			}
			if !shown {
				if _, err := f.q.Check(t.Context(), last, contract.CheckRequest{}); (err == nil) != ordinary {
					t.Errorf("%s: asked for a check: %v", name, err)
				}
				continue
			}
			started := false
			for range 6 {
				f.round(t)
				started = started || f.live[f.macs[0]] != nil
			}
			if started != ordinary {
				t.Errorf("%s: ran on the other GPU %t, want %t", name, started, ordinary)
			}
		}
	}
}

// formRig is a queue with the pouring planner, a GPU machine jobs are written
// for and Macs that could run them rebuilt.
type formRig struct {
	*rig
	blobs contentBlobs
	home  *station
	macs  []*station
	live  map[*station]*contract.Directive
	seed  int
}

var bothMakers = []string{"cuda", "metal"}

func newFormRig(t *testing.T, macs int, others ...contract.Variant) *formRig {
	t.Helper()
	e := newEnv(t)
	f := &formRig{rig: &rig{env: e}, blobs: contentBlobs{e.blobs, map[string][]byte{}}, live: map[*station]*contract.Directive{}}
	e.cfg.Blobs, e.cfg.Planner, e.cfg.Learn, e.cfg.RebuildFor = f.blobs, pour.New(), learn.Build, bothMakers
	e.cfg.Variants = func(s contract.Spec, _ *contract.Extension) ([]contract.Variant, error) {
		out := []contract.Variant{{Target: contract.ExecutionTarget{OS: "linux", Platform: "xpu"}, Cards: 1, CPUCores: 1, Exclusive: true}}
		if s.Class == "production" {
			return out, nil
		}
		return environment.Checked(s, append(append(out, contract.Variant{Target: contract.ExecutionTarget{OS: "darwin", Arch: "arm64", Platform: "metal"}, Cards: 1, CPUCores: 1, Exclusive: true,
			Form: &contract.Form{Kind: contract.FormGPU, From: "xpu", Check: true}}), others...))
	}
	f.restart(t)
	f.home = gpuStation(f.rig, "home", "linux", "amd64", "xpu")
	f.home.report(t)
	for i := range macs {
		s := gpuStation(f.rig, "mac"+strconv.Itoa(i), "darwin", "arm64", "metal")
		s.report(t)
		f.macs = append(f.macs, s)
	}
	return f
}

func (f *formRig) job(t *testing.T) string {
	f.seed++
	s := spec("python", "a.py", "--seed", strconv.Itoa(f.seed))
	s.Outputs = map[string]string{"out.json": "results"}
	return f.queue(t, s).ID
}

func (f *formRig) round(t *testing.T) {
	t.Helper()
	f.plan(t)
	for _, s := range append([]*station{f.home}, f.macs...) {
		var on []contract.AttemptReport
		if d := f.live[s]; d != nil {
			on = append(on, running(d.Ref))
		}
		if d := find(s.report(t, on...), contract.ActStart); d != nil {
			f.live[s] = d
			s.report(t, running(d.Ref))
		}
	}
}

func (f *formRig) end(t *testing.T, s *station, r contract.AttemptResult) {
	t.Helper()
	r.Ref, r.Released, r.Run = f.live[s].Ref, true, 60e9
	if s != f.home && r.Form == nil {
		r.Form = &contract.FormReport{Version: anygpu.Version(), Checked: 3}
	}
	delete(f.live, s)
	s.finish(t, r)
	s.report(t)
}

func (f *formRig) succeed(t *testing.T, s *station) {
	t.Helper()
	zero := 0
	f.end(t, s, contract.AttemptResult{Success: true, ExitCode: &zero, Outputs: f.blobs.keep(`{"p": [0.51234]}`)})
}

func (f *formRig) fail(t *testing.T, s *station) {
	t.Helper()
	code := 1
	f.end(t, s, contract.AttemptResult{ExitCode: &code, Outcome: contract.OutcomeJobFault, Cause: &contract.Cause{Operation: "command", Class: "command_exit", ExitCode: &code}})
}

// know records a verdict on a form for the kind of work job() makes.
func (f *formRig) know(t *testing.T, variant string, r contract.FormResult) {
	t.Helper()
	s := spec("python", "a.py", "--seed", "0")
	s.Outputs = map[string]string{"out.json": "results"}
	r.Program = s.ProgramRecipe()
	f.q.mu.Lock()
	defer f.q.mu.Unlock()
	must(t, f.q.tx(func(w *txn) error { w.formVerdict("earlier", "mac0", variant, r); return nil }))
}

const metalForm = "darwin/arm64/metal/1/gpu-from-xpu"

// However a job fails in a rebuilt form, it runs again as written: not failed,
// and not in the next form. Too little time or memory is no verdict on the form.
func TestAFailedFormIsTheLast(t *testing.T) {
	t.Parallel()
	code := 1
	for name, tc := range map[string]struct {
		cause contract.Cause
		room  bool
	}{
		"exit":      {contract.Cause{Operation: "command", Class: "command_exit", ExitCode: &code}, false},
		"wall time": {contract.Cause{Operation: "run", Class: "job", Code: "wall_time_exceeded"}, true},
		"memory":    {contract.Cause{Operation: "run", Class: "job", Code: contract.CauseMemoryOverExpected, RAMAtReserve: true}, true},
		"killed":    {contract.Cause{Operation: "run", Class: "job", Code: "memory_killed"}, true},
		"any other": {contract.Cause{Operation: "run", Class: "job", Code: "something_new"}, false},
	} {
		t.Run(name, func(t *testing.T) {
			f := newFormRig(t, 1, contract.Variant{Target: contract.ExecutionTarget{OS: "linux", Platform: "cuda"}, Cards: 1, CPUCores: 1, Exclusive: true,
				Form: &contract.Form{Kind: contract.FormGPU, From: "xpu", Check: true}})
			spark := gpuStation(f.rig, "spark", "linux", "arm64", "cuda")
			spark.report(t)
			f.macs = append(f.macs, spark)
			f.know(t, metalForm, contract.FormResult{Shown: true})
			f.know(t, "linux/arm64/cuda/1/gpu-from-xpu", contract.FormResult{Shown: true})
			f.occupyHome(t)
			id, failed := f.job(t), 0
			for range 8 {
				f.round(t)
				for _, s := range f.macs {
					if d := f.live[s]; d != nil && d.Ref.Job == id {
						failed++
						all := uint64(1) << 50 // more than any machine here has
						f.end(t, s, contract.AttemptResult{Outcome: contract.OutcomeJobFault, Cause: &tc.cause,
							Peaks: map[string]contract.PoolPeak{"ram": {Bytes: all, Expected: all, OverE: tc.room, Killed: tc.room}}})
					}
				}
			}
			if got := f.read(t, id); failed != 1 || got.State != contract.StateQueued {
				t.Fatalf("it failed %d times in rebuilt forms and is %s", failed, got.State)
			}
			if j := f.q.jobs[id]; (j.FormWhy == "") != tc.room {
				t.Fatalf("held against the form: %q", j.FormWhy)
			}
		})
	}
}

// A rebuilt job that meets a wrong operation part way delivers nothing: it
// runs again as written, its kind leaves the form, and what earlier jobs made
// in it is marked.
func TestAWrongOperationFoundPartWay(t *testing.T) {
	t.Parallel()
	f := newFormRig(t, 1)
	mac := f.macs[0]
	earlier := f.rebuiltRun(t)
	f.succeed(t, mac)
	id := f.job(t)
	f.runsOn(t, mac, id)
	why := "aten.tanh.default: off by 2%"
	f.end(t, mac, contract.AttemptResult{Outcome: contract.OutcomeHostFault, Form: &contract.FormReport{Version: anygpu.Version(), Checked: 40, Mismatch: why, Refused: why},
		Cause: &contract.Cause{Operation: "form", Class: "form", Code: contract.CauseFormRefused, Reason: why}})
	for range 4 {
		f.round(t)
	}
	if got := f.read(t, id); got.State != contract.StateQueued || len(f.stored(id).Outputs) != 0 || f.live[mac] != nil {
		t.Fatalf("after a wrong operation it is %s with %v; on the Mac: %+v", got.State, f.stored(id).Outputs, f.live[mac])
	}
	if by := f.read(t, earlier).RebuiltBy; len(by) != 1 || !strings.Contains(by[0].Refused, why) {
		t.Fatalf("the earlier result is not marked: %+v", by)
	}
	f.succeed(t, f.home) // what kept it busy
	f.runsOn(t, f.home, id)
	f.succeed(t, f.home)
	if got := f.read(t, id); got.State != contract.StateSucceeded || len(got.RebuiltBy) != 0 {
		t.Fatalf("as written it is %s, %+v", got.State, got.RebuiltBy)
	}
}

// A rebuilt job whose program could not write down all it saw delivers nothing
// and runs again, and its form stays as it was.
func TestARunWithACutOffReportRunsAgain(t *testing.T) {
	t.Parallel()
	f := newFormRig(t, 1)
	mac := f.macs[0]
	earlier := f.rebuiltRun(t)
	f.succeed(t, mac)
	id := f.job(t)
	f.runsOn(t, mac, id)
	f.end(t, mac, contract.AttemptResult{Outcome: contract.OutcomeHostFault, Form: &contract.FormReport{Version: anygpu.Version(), Checked: 40},
		Cause: &contract.Cause{Operation: "form", Class: "host", Code: contract.CauseFormReportCut, Reason: "the disk is full"}})
	if got := f.read(t, id); got.State != contract.StateQueued || len(f.stored(id).Outputs) != 0 {
		t.Fatalf("after a cut-off report it is %s with %v", got.State, f.stored(id).Outputs)
	}
	if by := f.read(t, earlier).RebuiltBy; len(by) != 1 || by[0].Refused != "" {
		t.Fatalf("the form was refused: %+v", by)
	}
	f.succeed(t, f.home) // what kept it busy
	f.runsOn(t, f.home, id)
	f.succeed(t, f.home)
	if got := f.read(t, id); got.State != contract.StateSucceeded {
		t.Fatalf("run again it is %s", got.State)
	}
}

// A wrong operation counts whatever ended the run, and then nothing goes on
// from what it saved: it may have been wrong since the last check that passed.
func TestAWrongOperationInARunThatWasEnding(t *testing.T) {
	t.Parallel()
	found := &contract.FormReport{Version: anygpu.Version(), Checked: 40, Mismatch: "aten.tanh.default: off by 2%", Refused: "aten.tanh.default: off by 2%"}
	refused := &contract.Cause{Operation: "form", Class: "form", Code: contract.CauseFormRefused, Reason: found.Refused}
	for name, end := range map[string]func(*testing.T, *formRig, string){
		"paused for other work": func(t *testing.T, f *formRig, id string) {
			f.q.mu.Lock()
			err := f.q.tx(func(w *txn) error {
				f.q.applyStop(w, contract.Stop{Ref: f.live[f.macs[0]].Ref, Cause: contract.StopYield, Save: true})
				return nil
			})
			f.q.mu.Unlock()
			must(t, err)
			f.end(t, f.macs[0], contract.AttemptResult{Outcome: contract.OutcomeHostFault, StopKind: contract.StopYield, Form: found, Cause: refused})
		},
		"cancelled": func(t *testing.T, f *formRig, id string) {
			_, err := f.q.Cancel(t.Context(), id)
			must(t, err)
			f.end(t, f.macs[0], contract.AttemptResult{Outcome: contract.OutcomeCancelled, Form: found, Cause: refused})
		},
		"given up on": func(t *testing.T, f *formRig, id string) {
			ref := f.live[f.macs[0]].Ref
			f.q.mu.Lock()
			err := f.q.tx(func(w *txn) error {
				w.attempt(store.AttemptID(ref)).ExpiredAt = new(f.clock.Now())
				f.q.endAttempt(w, w.attempt(store.AttemptID(ref)), contract.OutcomePlanned, nil, nil, nil)
				return nil
			})
			f.q.mu.Unlock()
			must(t, err)
			if err := f.q.Complete(t.Context(), contract.AttemptResult{Ref: ref, Machine: f.macs[0].Machine, Session: f.macs[0].Session, Outcome: contract.OutcomePlanned, Form: found, Cause: refused}); !errors.Is(err, contract.ErrStale) {
				t.Fatalf("a late result: %v", err)
			}
			delete(f.live, f.macs[0])
		},
	} {
		t.Run(name, func(t *testing.T) {
			f := newFormRig(t, 1)
			earlier := f.rebuiltRun(t)
			f.succeed(t, f.macs[0])
			s := spec("python", "a.py", "--seed", "100")
			s.Outputs = map[string]string{"out.json": "results"}
			s.Resumable, s.Preemptible, s.CheckpointPolicy = true, true, "local_files"
			id := f.queue(t, s).ID
			f.runsOn(t, f.macs[0], id)
			if !f.save(t, f.macs[0], 1, true).Accepted {
				t.Fatal("setup: not saved")
			}
			end(t, f, id)
			if j := f.stored(id); len(j.FormSaves) != 0 || j.Checkpoint != nil {
				t.Errorf("it can go on from %+v, %+v", j.FormSaves, j.Checkpoint)
			}
			for range 4 {
				f.round(t)
			}
			if d := f.live[f.macs[0]]; d != nil {
				t.Errorf("rebuilt again: %+v", d.Ref)
			}
			if by := f.read(t, earlier).RebuiltBy; len(by) != 1 || !strings.Contains(by[0].Refused, "aten.tanh") {
				t.Errorf("the earlier result is not marked: %+v", by)
			}
		})
	}
}

// A rebuilt job's status says how much of it was checked, over the runs its
// result came through and no others.
func TestStatusSaysHowMuchWasChecked(t *testing.T) {
	t.Parallel()
	f := newFormRig(t, 1)
	id, mac := f.resumableRun(t), f.macs[0]
	saw := func(checked int, never ...string) *contract.FormReport {
		return &contract.FormReport{Checked: checked, Skipped: 1, Kinds: 30, NeverJudged: len(never), Never: never}
	}
	f.end(t, mac, contract.AttemptResult{Outcome: contract.OutcomePlanned, StopKind: contract.StopYield, Form: saw(100)}) // nothing saved
	f.runsOn(t, mac, id)
	if !f.save(t, mac, 1, false).Accepted {
		t.Fatal("setup: not saved")
	}
	f.end(t, mac, contract.AttemptResult{Outcome: contract.OutcomePlanned, StopKind: contract.StopYield, Form: saw(7, "eig")})
	f.runsOn(t, mac, id)
	zero := 0
	f.end(t, mac, contract.AttemptResult{Success: true, ExitCode: &zero, Outputs: f.blobs.keep(`{"p": [0.5]}`), Form: saw(5, "randn")})
	c := f.read(t, id).Checks
	if c == nil || c.Checked != 12 || c.Skipped != 2 || c.Kinds != 30 || c.NeverJudged != 2 || !slices.Equal(c.Never, []string{"eig", "randn"}) {
		t.Fatalf("checks: %+v", c)
	}
	if says := "12 of its calls checked, 2 left unchecked, 2 of 30 kinds of operations never judged (eig, randn)"; !strings.Contains(c.String(), says) {
		t.Errorf("%s; want %s", c, says)
	}
}

// Turning rebuilds off also ends the checks of them that still wait.
func TestTurningRebuildsOffEndsWaitingChecks(t *testing.T) {
	t.Parallel()
	for _, left := range [][]string{nil, {"cuda"}} {
		f := newFormRig(t, 1)
		parent := f.check(t, f.job(t))
		f.cfg.RebuildFor = left
		f.restart(t)
		for range 12 {
			f.round(t)
			if d := f.live[f.macs[0]]; d != nil {
				t.Fatalf("%v: a piece started rebuilt: %+v", left, d.Launch.Variant)
			}
			if f.live[f.home] != nil {
				f.succeed(t, f.home)
			}
			f.q.startJudging(t.Context())
			for f.q.judging.Load() {
				time.Sleep(time.Millisecond)
			}
		}
		if j := f.q.storedJob(parent); j.State != contract.StateFailed {
			t.Errorf("%v: the check is %s: %s", left, j.State, j.Reason)
		}
	}
}

// occupyHome keeps the GPU jobs are written for busy with production.
func (f *formRig) occupyHome(t *testing.T) {
	t.Helper()
	busy := spec("python", "other.py")
	busy.Class = "production"
	f.queue(t, busy)
	f.round(t)
	if f.live[f.home] == nil {
		t.Fatal("setup: the job's own GPU is free")
	}
}

// Production takes only results made as written, also through other work and
// when it asks after the work began.
func TestWorkForProductionRunsAsWritten(t *testing.T) {
	t.Parallel()
	f := newFormRig(t, 1)
	f.know(t, metalForm, contract.FormResult{Shown: true})
	f.occupyHome(t)
	first := f.job(t)
	f.round(t)
	mac := f.macs[0]
	if d := f.live[mac]; d == nil || d.Ref.Job != first {
		t.Fatalf("setup: %+v", d)
	}
	between := spec("python", "between.py")
	between.Outputs = map[string]string{"mid.json": "results"}
	between.After = &contract.PieceDependency{Job: first, Outputs: map[string]string{"in.json": "out.json"}}
	last := spec("python", "last.py")
	last.Class = "production"
	last.After = &contract.PieceDependency{Job: f.queue(t, between).ID, Outputs: map[string]string{"in.json": "mid.json"}}
	f.queue(t, last)
	f.plan(t)
	a := f.q.attempts[store.AttemptID(f.live[mac].Ref)]
	if a == nil || a.Stop == nil || a.Stop.Cause != contract.StopForm {
		t.Fatalf("still running rebuilt for production: %+v", a)
	}
	f.end(t, mac, contract.AttemptResult{Outcome: contract.OutcomePlanned, StopKind: contract.StopForm})
	for range 3 {
		f.round(t)
		if d := f.live[mac]; d != nil {
			t.Fatalf("started rebuilt again: %+v", d.Ref)
		}
	}
	if got := f.read(t, first); got.State != contract.StateQueued {
		t.Fatal(got.State)
	}
}

// A queue rebuilds jobs only for the GPUs its setting names, known good or not.
func TestRebuiltFormsCanBeTurnedOff(t *testing.T) {
	t.Parallel()
	f := newFormRig(t, 2)
	f.know(t, metalForm, contract.FormResult{Shown: true})
	f.q.cfg.RebuildFor = []string{"cuda"}
	for range 4 {
		f.job(t)
	}
	for range 3 {
		f.round(t)
		for _, s := range f.macs {
			if d := f.live[s]; d != nil {
				t.Fatalf("a rebuilt form started: %+v", d.Launch.Variant)
			}
		}
	}
	if f.live[f.home] == nil {
		t.Fatal("nothing runs as written")
	}
}

// A queue may rebuild the jobs of some projects only. Another project's are
// neither run rebuilt nor checked.
func TestRebuiltFormsForSomeProjects(t *testing.T) {
	t.Parallel()
	for _, only := range [][]string{{}, {"someone-else"}, {"someone-else", spec("python", "a.py").Project}} { // [] is no project at all
		listed := len(only) == 2
		f := newFormRig(t, 1)
		f.know(t, metalForm, contract.FormResult{Shown: true})
		f.q.cfg.RebuildOnly = only
		started := false
		for range 6 {
			f.job(t)
			f.round(t)
			started = started || f.live[f.macs[0]] != nil
		}
		if started != listed {
			t.Errorf("project listed %t: used the other GPU %t", listed, started)
		}
		if f.live[f.home] == nil {
			t.Error("nothing runs as written")
		}
		_, err := f.q.Check(t.Context(), f.job(t), contract.CheckRequest{})
		if err == nil || strings.Contains(err.Error(), "rebuild_projects") == listed {
			t.Errorf("project listed %t: check says %v", listed, err)
		}
	}
}

// Nothing is rebuilt until the owner says for which GPUs, and a
// planner that can't use rebuilt forms is given none.
func TestRebuiltOnlyWhenAsked(t *testing.T) {
	t.Parallel()
	f := newFormRig(t, 1)
	for _, tc := range []struct {
		planner contract.Planner
		on      []string
		want    []string
	}{{pour.New(), nil, nil}, {pour.New(), []string{"xpu"}, []string{"xpu"}}, {pour.New(), []string{}, []string{}}, {plan.New(), []string{"metal"}, nil}} {
		f.q.cfg.Planner, f.q.cfg.RebuildFor = tc.planner, tc.on
		if got := f.q.rebuildFor(); !slices.Equal(got, tc.want) {
			t.Errorf("rebuild_for %v: %v, want %v", tc.on, got, tc.want)
		}
		id := f.job(t)
		if forms := len(f.q.variants[id]) > 1; forms != (len(tc.want) > 0) {
			t.Errorf("rebuild_for %v: the job has rebuilt forms: %t", tc.on, forms)
		}
	}
}

// An environment that can't be rebuilt costs its jobs nothing: they run as
// written, and the form is refused where no later build could end otherwise.
func TestRebuildsAreNotTheJobsProblem(t *testing.T) {
	t.Parallel()
	for name, tc := range map[string]struct {
		cause   contract.Cause
		refused bool
		updated bool
	}{
		"no such package":         {contract.Cause{Operation: "form", Class: "form", Code: contract.CauseFormRefused, Reason: "its packages have no build for Apple"}, true, false},
		"told by the next worker": {contract.Cause{Operation: "form", Class: "form", Code: contract.CauseFormRefused, Reason: "its packages have no build for Apple"}, false, true},
		"no network":              {contract.Cause{Operation: "environment", Class: "host", Code: contract.CauseEnvironmentBuildFailed, DetailCode: contract.BuildDiagnosticSetup, Reason: "download failed"}, false, false},
		"no such build":           {contract.Cause{Operation: "environment", Class: "host", Code: contract.CauseEnvironmentBuildFailed, DetailCode: contract.BuildDiagnosticPlatform, Reason: "no wheel for this Mac"}, true, false},
		"pins that can't be met":  {contract.Cause{Operation: "environment", Class: "host", Code: contract.CauseEnvironmentBuildFailed, DetailCode: contract.BuildDiagnosticUnsolvable, Reason: "pin-a needs a newer Python"}, true, false},
		"an odd lock":             {contract.Cause{Operation: "environment", Class: "job", Code: "job_environment_invalid", Reason: "bad lock"}, true, false},
	} {
		t.Run(name, func(t *testing.T) {
			f := newFormRig(t, 0)
			written := f.cfg.Variants
			f.cfg.Variants = func(s contract.Spec, x *contract.Extension) ([]contract.Variant, error) {
				vs, err := written(s, x)
				for i := range vs {
					vs[i].Environment = &contract.EnvironmentRecipe{Key: "env" + strconv.Itoa(i), Retarget: vs[i].Form != nil}
				}
				return vs, err
			}
			f.restart(t)
			f.home = gpuStation(f.rig, "home", "linux", "amd64", "xpu")
			f.home.Ready = []string{"env0"}
			mac := gpuStation(f.rig, "mac0", "darwin", "arm64", "metal")
			for _, s := range []*station{f.home, mac} {
				s.Prewarm, s.PrewarmReceipts, s.SetupPermits = true, true, 4
				// Real workers report their disks, and the queue checks a build against them.
				s.Sample.Disk = []contract.DiskVolume{{ID: "data", StateRoot: true, CacheRoot: true, TotalBytes: 1 << 40, FreeBytes: 1 << 39, RoomBytes: 1 << 39, LentBytes: 1 << 39}}
				s.report(t)
			}
			f.know(t, metalForm, contract.FormResult{Shown: true})
			_, err := f.q.SetHostOff(t.Context(), contract.HostOff{Machine: "home", Off: true, Reason: "test"})
			must(t, err)
			first := f.job(t)
			second := f.job(t)
			f.round(t)
			reply := mac.report(t)
			if reply.Recipe == nil || reply.Recipe.Key != "env1" {
				t.Fatalf("no rebuild was asked for: %+v; %+v", f.q.plan.Builds, f.q.plan.Reasons[second])
			}
			mac.Environments = map[string]contract.EnvironmentPreparation{"env1": {State: contract.EnvironmentBuilding, PrepareID: reply.PrepareID}}
			if r := mac.report(t); r.ReleasePreparations["env1"] != "" {
				t.Fatal("the rebuild was called off with nothing else to do")
			}
			mac.Environments = map[string]contract.EnvironmentPreparation{"env1": {State: contract.EnvironmentFailed, PrepareID: reply.PrepareID, Cause: &tc.cause}}
			if tc.updated {
				// The build was the last worker's, and says nothing of this one's translation.
				f.replaceWorker(t, mac, "two")
				mac.report(t)
				f.plan(t)
				if slices.ContainsFunc(f.q.obs, func(o contract.Observation) bool { return o.Form != nil && o.Form.Refused != "" }) {
					t.Fatalf("a verdict from a build of the worker before: %+v", f.q.obs)
				}
				return
			}
			mac.report(t)
			f.plan(t)
			for _, id := range []string{first, second} {
				if j := f.q.jobs[id]; j == nil || j.State.Terminal() || j.Cause != nil || len(j.Refusals) != 0 {
					t.Fatalf("a rebuild's failure was charged to a job: %+v", j)
				}
			}
			mac.Environments = nil
			if r := mac.report(t); r.Recipe != nil {
				t.Fatalf("asked for again at once: %+v, %+v, plan %+v", r.Recipe, f.q.obs, f.q.plan.Builds["mac0"])
			}
			vs, _ := f.cfg.Variants(spec("python", "a.py"), nil)
			est := learn.Build(f.q.learned, f.q.obs, time.Now().AddDate(100, 0, 0)).Estimate(contract.EstimateInput{Program: f.q.program(f.q.jobs[second])}, vs[1],
				contract.MachineView{ID: "mac0", Inventory: f.q.machines["mac0"].rec.Inventory})
			if (est.Refused != "") != tc.refused {
				t.Fatalf("refused %q", est.Refused)
			}
		})
	}
}

// Pieces of one run that do different work are different kinds, and stay so
// when the queue loads them again.
func TestPiecesKeepTheirOwnKinds(t *testing.T) {
	t.Parallel()
	r := newFormRig(t, 0)
	s := spec("python", "run.py")
	s.FanOut = &contract.FanOut{Pieces: []contract.FanOutPiece{
		{Key: "a", Args: []string{"train", "--seed", "1"}}, {Key: "b", Args: []string{"train", "--seed", "2"}}, {Key: "c", Args: []string{"score", "--seed", "1"}}}}
	parent := r.queue(t, s)
	kinds := func() (out []contract.WorkKey) {
		for _, id := range r.q.jobs[parent.ID].Children {
			out = append(out, r.q.program(r.q.jobs[id]))
		}
		return out
	}
	before := kinds()
	if len(before) != 3 || before[0] == "" || before[0] != before[1] || before[0] == before[2] {
		t.Fatalf("kinds %q", before)
	}
	r.restart(t)
	if after := kinds(); !slices.Equal(before, after) {
		t.Fatalf("before %q, after a restart %q", before, after)
	}
}

// A job nothing can run as written fails. A form of it for another GPU is no
// way to run it until it has been proven, and gives no reason to wait.
func TestAFormIsNoReasonToWait(t *testing.T) {
	t.Parallel()
	for _, planner := range []contract.Planner{plan.New(), pour.New()} {
		f := newFormRig(t, 1)
		f.cfg.Planner = planner
		f.restart(t)
		f.home, f.macs[0] = gpuStation(f.rig, "home", "linux", "amd64", "xpu"), gpuStation(f.rig, "mac0", "darwin", "arm64", "metal")
		mac := f.macs[0]
		mac.Inventory.RAMBytes *= 4
		mac.Sample.Pools = []contract.Pool{{Name: "ram", CapacityBytes: mac.Inventory.RAMBytes, FreeBytes: mac.Inventory.RAMBytes}}
		all := f.home.Inventory.RAMBytes
		f.home.report(t)
		mac.report(t)
		id := f.job(t)
		f.round(t)
		if f.live[f.home] == nil {
			t.Fatal("setup: it didn't start")
		}
		f.end(t, f.home, contract.AttemptResult{Outcome: contract.OutcomeJobFault, Cause: &contract.Cause{Operation: "run", Class: "job", Code: contract.CauseMemoryOverExpected, RAMAtReserve: true},
			Peaks: map[string]contract.PoolPeak{"ram": {Bytes: all, Expected: all, Clean: true, OverE: true}}})
		f.round(t)
		if j := f.read(t, id); j.State != contract.StateFailed {
			t.Errorf("%T: it needs more than its machine has and is %s", planner, j.State)
		}
	}
}

// A run told to stop because its rebuilt result may not be used can finish
// before it hears. The result is dropped and the job runs as written.
func TestAWithdrawnFormDeliversNothing(t *testing.T) {
	t.Parallel()
	for name, withdraw := range map[string]func(*formRig, string){
		"production waits for it": func(f *formRig, id string) { f.queue(t, forProductionAfter(id, "")) },
		"its form was refused": func(f *formRig, _ string) {
			f.know(t, metalForm, contract.FormResult{Refused: "it gives a different answer there"})
		},
	} {
		t.Run(name, func(t *testing.T) {
			f := newFormRig(t, 1)
			id := f.rebuiltRun(t)
			withdraw(f, id)
			f.succeed(t, f.macs[0])
			if j := f.q.jobs[id]; j == nil || j.State != contract.StateQueued || len(j.Outputs) > 0 {
				t.Fatalf("it delivered: %+v", f.q.storedJob(id))
			}
			f.succeed(t, f.home)
			for range 3 {
				f.round(t)
			}
			if d := f.live[f.home]; d == nil || d.Ref.Job != id {
				t.Fatalf("it doesn't run as written: %+v", d)
			}
		})
	}
}

// rebuiltRun has a job running in the known-good rebuilt form on the Mac.
func (f *formRig) rebuiltRun(t *testing.T) string {
	t.Helper()
	f.know(t, metalForm, contract.FormResult{Shown: true})
	f.occupyHome(t)
	id := f.job(t)
	f.round(t)
	if d := f.live[f.macs[0]]; d == nil || d.Ref.Job != id {
		t.Fatalf("setup: %+v", d)
	}
	return id
}

// Records expire after a week. Work whose origin is no longer on record starts
// in no rebuilt form, but a result one already made for it stands.
func TestARebuiltResultOutlivesItsOriginsRecord(t *testing.T) {
	t.Parallel()
	f := newFormRig(t, 1)
	at := f.clock.Now()
	from := func(id string) *contract.PieceDependency {
		return &contract.PieceDependency{Job: id, Outputs: map[string]string{"in.json": "out.json"}}
	}
	_, err := f.q.db.Write(func(tx *store.Tx) error {
		for _, j := range []*store.Job{{ID: "first"}, {ID: "second", Spec: contract.Spec{After: from("first")}}} {
			j.Spec.Project, j.Spec.Outputs = spec("x").Project, map[string]string{"out.json": "results"}
			j.State, j.FinishedAt, j.Outputs = contract.StateSucceeded, &at, f.blobs.keep(`{"p": [0.5]}`)
			if err := tx.PutJob(j); err != nil {
				return err
			}
		}
		return nil
	})
	must(t, err)
	f.know(t, metalForm, contract.FormResult{Shown: true})
	f.occupyHome(t)
	next := func() string {
		s := spec("python", "a.py", "--seed", "0")
		s.Outputs, s.After = map[string]string{"out.json": "results"}, from("second")
		return f.queue(t, s).ID
	}
	id, mac := next(), f.macs[0]
	f.round(t)
	if d := f.live[mac]; d == nil || d.Ref.Job != id {
		t.Fatalf("setup: %+v", d)
	}
	_, err = f.q.db.Write(func(tx *store.Tx) error { return tx.Delete(store.Jobs, "first") })
	must(t, err)
	f.restart(t)
	f.home.report(t, running(f.live[f.home].Ref))
	mac.report(t, running(f.live[mac].Ref))
	f.round(t)
	f.succeed(t, mac)
	if got := f.read(t, id); got.State != contract.StateSucceeded || len(got.RebuiltBy) != 1 {
		t.Fatalf("its result was thrown away: %s, %+v", got.State, got.RebuiltBy)
	}
	next()
	for range 3 {
		f.round(t)
		if d := f.live[mac]; d != nil {
			t.Fatalf("started rebuilt: %+v", d.Launch.Variant)
		}
	}
}

func forProductionAfter(job, piece string) contract.Spec {
	s := spec("python", "last.py")
	s.Class = "production"
	s.After = &contract.PieceDependency{Job: job, Piece: piece, Outputs: map[string]string{"in.json": "out.json"}}
	return s
}

// Production never takes a finished rebuilt or checked result, directly or
// through other work, and is told how to get one it can take.
func TestProductionRefusesRebuiltResults(t *testing.T) {
	t.Parallel()
	refused := func(t *testing.T, f *formRig, s contract.Spec, source string) {
		t.Helper()
		_, err := f.q.Submit(t.Context(), contract.SubmitRequest{Spec: s})
		var e *contract.APIError
		if !errors.As(err, &e) || e.Code != contract.CodeResultRebuilt || !strings.Contains(e.Error(), source) || !strings.Contains(e.Error(), "--platform xpu") {
			t.Fatalf("production got a rebuilt result: %v", err)
		}
	}
	t.Run("finished", func(t *testing.T) {
		f := newFormRig(t, 1)
		id := f.rebuiltRun(t)
		f.succeed(t, f.macs[0])
		refused(t, f, forProductionAfter(id, ""), id)
		f.restart(t)
		refused(t, f, forProductionAfter(id, ""), id)
		between := spec("python", "between.py")
		between.Outputs = map[string]string{"out.json": "results"}
		between.After = &contract.PieceDependency{Job: id, Outputs: map[string]string{"in.json": "out.json"}}
		next := f.queue(t, between).ID
		refused(t, f, forProductionAfter(next, ""), next)
	})
	t.Run("a check", func(t *testing.T) {
		f := newFormRig(t, 1)
		check := f.check(t, f.job(t))
		f.runCheck(t, check, right)
		refused(t, f, forProductionAfter(check, "metal"), check)
		f.queue(t, forProductionAfter(check, "written"))
	})
	t.Run("pieces", func(t *testing.T) {
		f := newFormRig(t, 1)
		f.know(t, metalForm, contract.FormResult{Shown: true})
		f.occupyHome(t)
		s := spec("python", "a.py", "--seed", "9")
		s.Outputs = map[string]string{"out.json": "results"}
		s.FanOut = &contract.FanOut{Pieces: []contract.FanOutPiece{{Key: "a"}, {Key: "b"}}}
		id := f.queue(t, s).ID
		f.round(t)
		d := f.live[f.macs[0]]
		if d == nil {
			t.Fatalf("setup: %+v", d)
		}
		piece := f.q.jobs[d.Ref.Job].Piece
		f.succeed(t, f.macs[0])
		refused(t, f, forProductionAfter(id, piece), id)
		whole := forProductionAfter(id, "")
		whole.After.Outputs = map[string]string{"in.json": piece + "/out.json"}
		refused(t, f, whole, id)
		f.q.cfg.RebuildFor = []string{} // the other piece runs as written
		f.succeed(t, f.home)
		for range 5 {
			f.round(t)
		}
		f.succeed(t, f.home)
		if p := f.q.storedJob(id); p.State != contract.StateSucceeded {
			t.Fatalf("setup: %+v", p)
		}
		refused(t, f, whole, id)
		refused(t, f, forProductionAfter(id, piece), id)
		written := map[string]string{"a": "b", "b": "a"}[piece]
		whole.After.Outputs = map[string]string{"in.json": written + "/out.json"}
		f.queue(t, whole)
		f.queue(t, forProductionAfter(id, written))
	})
}

// Resending a keyed command from an updated client finds the same job.
func TestNamingThePlatformKeepsTheKey(t *testing.T) {
	t.Parallel()
	f := newFormRig(t, 1)
	s := spec("python", "a.py")
	s.SubmissionKey = "same"
	first := f.queue(t, s)
	s.OnlyPlatform = true
	if again := f.queue(t, s); again.ID != first.ID {
		t.Fatalf("%s, then %s", first.ID, again.ID)
	}
}

// resumableRun is rebuiltRun for a job that saves checkpoints.
func (f *formRig) resumableRun(t *testing.T) string {
	t.Helper()
	f.know(t, metalForm, contract.FormResult{Shown: true})
	f.occupyHome(t)
	s := spec("python", "a.py", "--seed", "1")
	s.Outputs = map[string]string{"out.json": "results"}
	s.Resumable, s.Preemptible, s.CheckpointPolicy = true, true, "local_files"
	id := f.queue(t, s).ID
	f.runsOn(t, f.macs[0], id)
	return id
}

// runsOn waits a few rounds for job id to start on s.
func (f *formRig) runsOn(t *testing.T, s *station, id string) *contract.Directive {
	t.Helper()
	for range 6 {
		if d := f.live[s]; d != nil && d.Ref.Job == id {
			return d
		}
		f.round(t)
	}
	t.Fatalf("job %s doesn't run on %s: %+v", id, s.Machine, f.q.plan.Reasons[id])
	return nil
}

// save publishes generation n from the run on s as its worker would.
func (f *formRig) save(t *testing.T, s *station, n int64, portable bool) contract.CheckpointAck {
	t.Helper()
	dir := fmt.Sprintf("%s%d/", contract.CheckpointGenerationDir, n)
	name := dir + "state.pt"
	if portable {
		name = dir + contract.CheckpointPortableFile
	}
	ack, err := f.q.PublishCheckpoint(t.Context(), contract.CheckpointPublication{Ref: f.live[s].Ref, Machine: s.Machine, Session: s.Session, SaveSeconds: 1,
		Checkpoint: contract.FileCheckpoint{Generation: n, Files: contract.FileManifest{name: f.blobs.keep(fmt.Sprint("weights from ", s.Machine, n))["out.json"]}},
		Marker:     f.blobs.keep(fmt.Sprint("marker from ", s.Machine, n))["out.json"]})
	must(t, err)
	return ack
}

// moved is a run stopped to go on later.
var moved = contract.AttemptResult{Outcome: contract.OutcomePlanned, StopKind: contract.StopYield}

func resumes(d *contract.Directive) int64 {
	if d.Launch.Resume == nil {
		return 0
	}
	return d.Launch.Resume.Generation
}

// Work sent back to run as written starts from nothing its rebuilt run saved,
// and is not held to the machine that saved it.
func TestAWithdrawnFormsSavesAreOut(t *testing.T) {
	t.Parallel()
	refuse := func(f *formRig) {
		f.know(t, metalForm, contract.FormResult{Refused: "it gives a different answer there"})
	}
	for name, withdraw := range map[string]func(*formRig, string){
		"refused": func(f *formRig, _ string) { refuse(f) },
		"refused while it stopped for something else": func(f *formRig, id string) {
			f.q.mu.Lock()
			err := f.q.tx(func(w *txn) error {
				f.q.applyStop(w, contract.Stop{Ref: f.live[f.macs[0]].Ref, Cause: contract.StopYield, Save: true})
				return nil
			})
			f.q.mu.Unlock()
			must(t, err)
			refuse(f)
		},
		"production": func(f *formRig, id string) {
			f.queue(t, forProductionAfter(id, ""))
			f.plan(t)
		},
	} {
		for _, portable := range []bool{true, false} {
			t.Run(fmt.Sprintf("%s, portable %t", name, portable), func(t *testing.T) {
				f := newFormRig(t, 1)
				id := f.resumableRun(t)
				if !f.save(t, f.macs[0], 1, portable).Accepted {
					t.Fatal("setup: not saved")
				}
				withdraw(f, id)
				if ack := f.save(t, f.macs[0], 2, portable); ack.Accepted || ack.Generation != 2 { // the worker lets it be
					t.Errorf("a late save: %+v", ack)
				}
				if j := f.q.jobs[id]; len(j.FormSaves) != 0 || j.Checkpoint != nil {
					t.Errorf("still saved: %+v, %+v", j.FormSaves, j.Checkpoint)
				}
				f.end(t, f.macs[0], contract.AttemptResult{Outcome: contract.OutcomePlanned, StopKind: contract.StopForm})
				f.succeed(t, f.home)
				if d := f.runsOn(t, f.home, id); d.Launch.Resume != nil {
					t.Errorf("it goes on from the rebuilt program's save: %+v", d.Launch.Resume)
				}
				f.succeed(t, f.home)
				if j := f.q.storedJob(id); j.State != contract.StateSucceeded || len(j.MadeRebuilt()) > 0 {
					t.Errorf("%s, rebuilt %+v", j.State, j.MadeRebuilt())
				}
			})
		}
	}
}

// Each form goes on from its own save: a rebuilt run from where it was, or
// from where the job got as written, and a run as written only from its own.
func TestASaveBelongsToItsForm(t *testing.T) {
	t.Parallel()
	f := newFormRig(t, 1)
	mac := f.macs[0]
	id := f.resumableRun(t)
	f.save(t, mac, 1, true)
	f.end(t, mac, moved)
	f.restart(t)
	if n := resumes(f.runsOn(t, mac, id)); n != 1 {
		t.Fatalf("rebuilt again it goes on from save %d", n)
	}
	f.save(t, mac, 2, true)
	if held, err := f.q.LiveCheckpoints(); err != nil || len(held) != 2 {
		t.Errorf("files kept for it: %+v, %v", held, err)
	}

	// Its machine is lost, and the GPU it was written for is free.
	f.end(t, mac, moved)
	off := func(s *station, off bool) {
		_, err := f.q.SetHostOff(t.Context(), contract.HostOff{Machine: s.Machine, Off: off, Reason: "test"})
		must(t, err)
	}
	off(mac, true)
	f.succeed(t, f.home)
	if n := resumes(f.runsOn(t, f.home, id)); n != 0 {
		t.Fatalf("as written it goes on from save %d of its rebuilt run", n)
	}
	if !f.save(t, f.home, 1, true).Accepted {
		t.Error("its first save as written was refused")
	}
	if j := f.q.jobs[id]; j.FormSaves[metalForm].Generation != 2 || j.Checkpoint == nil || j.Checkpoint.Generation != 1 {
		t.Errorf("saves: rebuilt %+v, as written %+v", j.FormSaves, j.Checkpoint)
	}
	// Once it is as far as its rebuilt run was, that save is of no more use.
	f.save(t, f.home, 2, true)
	if j := f.q.jobs[id]; len(j.FormSaves) != 0 || j.Checkpoint.Generation != 2 {
		t.Errorf("saves: rebuilt %+v, as written %+v", j.FormSaves, j.Checkpoint)
	}

	// A rebuilt run that goes on from a save as written is still rebuilt, and
	// so are its saves.
	f.end(t, f.home, moved)
	off(f.home, true)
	off(mac, false)
	if n := resumes(f.runsOn(t, mac, id)); n != 2 {
		t.Fatalf("rebuilt it goes on from save %d", n)
	}
	f.save(t, mac, 3, true)
	if j := f.q.jobs[id]; j.FormSaves[metalForm].Generation != 3 || j.Checkpoint.Generation != 2 {
		t.Errorf("saves: rebuilt %+v, as written %+v", j.FormSaves, j.Checkpoint)
	}
	f.succeed(t, mac)
	if j := f.q.storedJob(id); j.State != contract.StateSucceeded || len(j.MadeRebuilt()) != 1 || j.MadeRebuilt()[0].Form != metalForm {
		t.Errorf("%s, rebuilt %+v", j.State, j.MadeRebuilt())
	}
}

// Every form keeps a save of its own, whichever of them ran last, and loses
// only that when it is refused or the job gets as far as written.
func TestEveryFormKeepsItsOwnSave(t *testing.T) {
	t.Parallel()
	f := newFormRig(t, 1, otherForm())
	id := f.resumableRun(t)
	mac := f.macs[0]
	off := func(s *station, off bool) {
		_, err := f.q.SetHostOff(t.Context(), contract.HostOff{Machine: s.Machine, Off: off, Reason: "test"})
		must(t, err)
	}
	saves := func(want map[string]int64) {
		t.Helper()
		got := map[string]int64{}
		for form, s := range f.q.jobs[id].FormSaves {
			got[form] = s.Generation
		}
		if !maps.Equal(got, want) {
			t.Errorf("saves %v, want %v", got, want)
		}
	}
	f.save(t, mac, 50, false)
	f.end(t, mac, moved)
	off(mac, true)
	f.know(t, cudaForm, contract.FormResult{Shown: true})
	other := gpuStation(f.rig, "other", "linux", "arm64", "cuda")
	other.report(t)
	f.macs = append(f.macs, other)
	if n := resumes(f.runsOn(t, other, id)); n != 0 {
		t.Errorf("a form that saved nothing goes on from %d", n)
	}
	f.save(t, other, 1, false)
	saves(map[string]int64{metalForm: 50, cudaForm: 1})
	if held, err := f.q.LiveCheckpoints(); err != nil || len(held) != 4 {
		t.Errorf("files kept for it: %+v, %v", held, err)
	}
	f.end(t, other, moved)
	off(other, true)
	off(mac, false)
	f.restart(t)
	for _, s := range append([]*station{f.home}, f.macs...) {
		if d := f.live[s]; d != nil {
			s.report(t, running(d.Ref))
		} else {
			s.report(t)
		}
	}
	if n := resumes(f.runsOn(t, mac, id)); n != 50 {
		t.Errorf("back on its first form it goes on from %d", n)
	}
	f.save(t, mac, 51, false)
	saves(map[string]int64{metalForm: 51, cudaForm: 1})

	f.end(t, mac, moved)
	off(mac, true)
	f.succeed(t, f.home)
	f.runsOn(t, f.home, id)
	f.save(t, f.home, 1, false)
	saves(map[string]int64{metalForm: 51})
	f.end(t, f.home, moved)
	off(f.home, true)
	off(mac, false)
	if n := resumes(f.runsOn(t, mac, id)); n != 51 { // though the save as written can go on only where it was made
		t.Errorf("rebuilt again it goes on from %d", n)
	}
	f.know(t, cudaForm, contract.FormResult{Refused: "different"})
	saves(map[string]int64{metalForm: 51})
	f.know(t, metalForm, contract.FormResult{Refused: "different"})
	saves(map[string]int64{})
	if c := f.q.jobs[id].Checkpoint; c == nil || c.Generation != 1 {
		t.Errorf("as written it saved %+v", c)
	}
}

// A job that gave up keeps what its rebuilt runs saved, unless a translation
// that had a part in it was refused meanwhile. Nothing drops it then, and a
// later translation would go on from it.
func TestAReopenedJobLeavesRefusedSaves(t *testing.T) {
	t.Parallel()
	for name, c := range map[string]struct {
		upgraded bool // a second translation went on from the first one's save
		refused  string
		goesOn   int64
	}{
		"nothing refused":                 {false, "", 1},
		"its translation refused":         {false, "one", 0},
		"another refused":                 {false, "older", 1},
		"the first of its two refused":    {true, "one", 0},
		"the last of its two refused":     {true, "two", 0},
		"two translations, none of which": {true, "older", 2},
	} {
		t.Run(name, func(t *testing.T) {
			f := newFormRig(t, 1)
			mac := f.macs[0]
			runs := func(version string) {
				f.replaceWorker(t, mac, version)
				f.know(t, metalForm, contract.FormResult{Shown: true})
			}
			runs("one")
			id := f.resumableRun(t)
			f.save(t, mac, 1, true)
			f.end(t, mac, moved)
			if c.upgraded {
				runs("two")
				f.runsOn(t, mac, id)
				// Its worker is replaced again while it runs.
				f.replaceWorker(t, mac, "three")
				f.save(t, mac, 2, true)
				f.end(t, mac, moved)
			}
			f.q.mu.Lock()
			err := f.q.tx(func(w *txn) error {
				f.q.finish(w, w.job(id), contract.StateFailed, "infrastructure_retries_exhausted", "")
				return nil
			})
			f.q.mu.Unlock()
			must(t, err)
			if c.refused != "" {
				f.know(t, metalForm, contract.FormResult{Refused: "different", Version: c.refused})
			}
			_, err = f.q.Resume(t.Context(), id, contract.ResumeJobRequest{IfRevision: f.q.storedJob(id).PauseRevision})
			must(t, err)
			runs("four")
			if n := resumes(f.runsOn(t, mac, id)); n != c.goesOn {
				t.Errorf("it goes on from save %d, want %d", n, c.goesOn)
			}
		})
	}
}

// Once a form is refused, the owner of what it made is told which results
// those were, directly or further up, and what to do.
func TestResultsOfARefusedFormAreFound(t *testing.T) {
	t.Parallel()
	f := newFormRig(t, 1)
	mac := f.macs[0]
	rebuilt := []string{f.rebuiltRun(t)}
	f.succeed(t, mac)
	f.replaceWorker(t, mac, "earlier")
	f.know(t, metalForm, contract.FormResult{Shown: true})
	other := f.job(t)
	f.runsOn(t, mac, other)
	f.end(t, mac, contract.AttemptResult{Success: true, ExitCode: new(int), Outputs: f.blobs.keep(`{"p": [0.51234]}`), Form: &contract.FormReport{Version: "earlier"}})
	f.replaceWorker(t, mac, "")
	f.know(t, metalForm, contract.FormResult{Shown: true})

	// Two pieces, one of them made as written.
	home := func(off bool) {
		_, err := f.q.SetHostOff(t.Context(), contract.HostOff{Machine: f.home.Machine, Off: off, Reason: "test"})
		must(t, err)
	}
	f.succeed(t, f.home) // what kept it busy
	home(true)
	s := spec("python", "a.py", "--seed", "1")
	s.Outputs = map[string]string{"out.json": "results"}
	s.FanOut = &contract.FanOut{Pieces: []contract.FanOutPiece{{Key: "a"}, {Key: "b"}}}
	fan := f.queue(t, s).ID
	for i := 0; i < 6 && f.live[mac] == nil; i++ {
		f.round(t)
	}
	if f.live[mac] == nil {
		t.Fatalf("setup: no piece runs rebuilt: %+v", f.q.plan.Reasons)
	}
	piece := f.q.jobs[f.live[mac].Ref.Job].Piece
	rebuilt = append(rebuilt, f.live[mac].Ref.Job, fan)
	f.succeed(t, mac)
	f.q.cfg.RebuildFor = []string{}
	home(false)
	written := map[string]string{"a": "b", "b": "a"}[piece]
	for range 6 {
		f.round(t)
	}
	f.succeed(t, f.home)

	// What takes the rebuilt piece is no better. What takes the other one is.
	after := func(piece string) string {
		s := spec("python", "last.py")
		s.After = &contract.PieceDependency{Job: fan, Outputs: map[string]string{"in.json": piece + "/out.json"}}
		id := f.queue(t, s).ID
		f.runsOn(t, f.home, id)
		f.succeed(t, f.home)
		return id
	}
	taker := after(piece)
	rebuilt = append(rebuilt, taker)
	after(written)

	found := func() map[string]contract.Job {
		t.Helper()
		v, err := f.q.View(t.Context())
		must(t, err)
		out := map[string]contract.Job{}
		for _, j := range v.Jobs {
			one, err := f.q.Job(t.Context(), j.ID)
			must(t, err)
			reason, next := j.RefusedResult()
			if alone, _ := one.RefusedResult(); alone != reason || one.Reason != j.Reason || j.Reason != reason || j.Next != next {
				t.Errorf("%s: listed %q, by itself %q; reasons %q and %q, next %q", j.ID, reason, alone, j.Reason, one.Reason, j.Next)
			}
			if reason != "" {
				out[j.ID] = j
			}
		}
		return out
	}
	if got := found(); len(got) != 0 {
		t.Errorf("nothing was refused, yet: %+v", got)
	}
	f.know(t, metalForm, contract.FormResult{Refused: "its answers differ by 3%"})
	slices.Sort(rebuilt)
	for _, when := range []string{"at once", "after a restart"} {
		got := found()
		if ids := slices.Sorted(maps.Keys(got)); !slices.Equal(ids, rebuilt) {
			t.Fatalf("%s: found %v, want %v", when, ids, rebuilt)
		}
		if r := got[fan].Reason; !strings.Contains(r, "the result of "+piece+" comes") || !strings.Contains(r, "rebuilt for metal") || !strings.Contains(r, "differ by 3%") {
			t.Errorf("%s: the fan-out says %q", when, r)
		}
		if n := got[fan].Next; !strings.Contains(n, "--platform xpu") {
			t.Errorf("%s: next %q", when, n)
		}
		if n := got[taker].Next; !strings.Contains(n, "myce status "+fan) {
			t.Errorf("%s: next for what took it %q", when, n)
		}
		if by := got[taker].RebuiltBy; len(by) != 1 || by[0].Form != metalForm || len(by[0].Pieces) != 0 {
			t.Errorf("%s: what took it was made by %+v", when, by)
		}
		f.restart(t)
	}
}

func (f *formRig) giveUp(t *testing.T, id string) {
	t.Helper()
	f.q.mu.Lock()
	defer f.q.mu.Unlock()
	must(t, f.q.tx(func(w *txn) error {
		f.q.finish(w, w.job(id), contract.StateFailed, "infrastructure_retries_exhausted", "")
		return nil
	}))
}

// queueSaving queues a job that saves, with the GPU it was written for busy.
func (f *formRig) queueSaving(t *testing.T) string {
	t.Helper()
	f.occupyHome(t)
	s := spec("python", "a.py", "--seed", "1")
	s.Outputs = map[string]string{"out.json": "results"}
	s.Resumable, s.Preemptible, s.CheckpointPolicy = true, true, "local_files"
	return f.queue(t, s).ID
}

func (f *formRig) succeedUnder(t *testing.T, s *station, version string) {
	t.Helper()
	zero := 0
	f.end(t, s, contract.AttemptResult{Success: true, ExitCode: &zero, Outputs: f.blobs.keep(`{"p": [0.51234]}`), Form: &contract.FormReport{Version: version}})
}

func yielded(version string) contract.AttemptResult {
	return contract.AttemptResult{Outcome: contract.OutcomePlanned, StopKind: contract.StopYield, Form: &contract.FormReport{Version: version}}
}

// replaceWorker succeeds the worker on s by a new process with another translation; it
// carries on what the old one ran.
func (f *formRig) replaceWorker(t *testing.T, s *station, version string) contract.CheckinReply {
	t.Helper()
	f.q.mu.Lock()
	inv := f.q.machines[s.Machine].rec.Inventory
	f.q.mu.Unlock()
	inv.FormVersion = version
	s.Inventory = &inv
	s.PreviousSession, s.Session = s.Session, s.Session+"+"
	var on []contract.AttemptReport
	if d := f.live[s]; d != nil {
		on = append(on, running(d.Ref))
	}
	return s.report(t, on...)
}

// An update replaces the worker while a rebuilt run goes on. The successor
// reports its own translation (worker/form.go formResult), not the one that ran.
func TestAResultNamesTheTranslationThatRan(t *testing.T) {
	t.Parallel()
	for _, saved := range []bool{false, true} {
		f := newFormRig(t, 1)
		mac := f.macs[0]
		f.replaceWorker(t, mac, "one")
		f.know(t, metalForm, contract.FormResult{Shown: true, Version: "one"})
		id := f.queueSaving(t)
		f.runsOn(t, mac, id)
		if saved {
			f.save(t, mac, 1, true)
		}
		f.replaceWorker(t, mac, "two")
		f.succeedUnder(t, mac, "two")
		f.know(t, metalForm, contract.FormResult{Refused: "its answers differ by 3%", Version: "one"})
		j, err := f.q.Job(t.Context(), id)
		must(t, err)
		if why, _ := j.RefusedResult(); why == "" {
			t.Errorf("saved %t: %s, made under translation one, which is refused; nothing says so: %+v", saved, j.State, j.RebuiltBy)
		}
	}
}

// Rebuilding is turned off while a run goes on that itself went on from an
// earlier translation's save.
func TestTurningRebuildsOffKeepsWhatARunCameFrom(t *testing.T) {
	t.Parallel()
	f := newFormRig(t, 1)
	mac := f.macs[0]
	f.replaceWorker(t, mac, "one")
	f.know(t, metalForm, contract.FormResult{Shown: true, Version: "one"})
	id := f.queueSaving(t)
	f.runsOn(t, mac, id)
	f.save(t, mac, 5, true)
	f.end(t, mac, yielded("one"))
	f.replaceWorker(t, mac, "two")
	f.know(t, metalForm, contract.FormResult{Shown: true, Version: "two"})
	if n := resumes(f.runsOn(t, mac, id)); n != 5 {
		t.Fatalf("setup: from %d", n)
	}
	f.cfg.RebuildFor = []string{}
	f.restart(t)
	for s, d := range f.live {
		s.report(t, running(d.Ref))
	}
	f.plan(t)
	f.succeedUnder(t, mac, "two")
	f.know(t, metalForm, contract.FormResult{Refused: "different", Version: "one"})
	j, err := f.q.Job(t.Context(), id)
	must(t, err)
	if why, _ := j.RefusedResult(); why == "" {
		t.Errorf("%s from save 5 of refused translation one; nothing says so: %+v", j.State, j.RebuiltBy)
	}
}

// One piece of a fan-out ends rebuilt, the other fails. Its result can still
// be taken with after, but the project's list has only the fan-out.
func TestARefusedPieceOfAFailedFanOutIsFound(t *testing.T) {
	t.Parallel()
	f := newFormRig(t, 1)
	mac := f.macs[0]
	f.know(t, metalForm, contract.FormResult{Shown: true})
	f.occupyHome(t)
	f.succeed(t, f.home)
	home := func(off bool) {
		_, err := f.q.SetHostOff(t.Context(), contract.HostOff{Machine: f.home.Machine, Off: off, Reason: "test"})
		must(t, err)
	}
	home(true)
	s := spec("python", "a.py", "--seed", "1")
	s.Outputs = map[string]string{"out.json": "results"}
	s.FanOut = &contract.FanOut{Pieces: []contract.FanOutPiece{{Key: "a"}, {Key: "b"}}}
	fan := f.queue(t, s).ID
	for i := 0; i < 6 && f.live[mac] == nil; i++ {
		f.round(t)
	}
	piece := f.live[mac].Ref.Job
	f.succeed(t, mac)
	f.q.cfg.RebuildFor = []string{}
	home(false)
	for i := 0; i < 8 && !f.q.storedJob(fan).State.Terminal(); i++ {
		f.round(t)
		if f.live[f.home] != nil {
			f.fail(t, f.home)
		}
	}
	f.know(t, metalForm, contract.FormResult{Refused: "different"})
	v, err := f.q.View(t.Context())
	must(t, err)
	listed, marked := false, false
	for _, j := range v.Jobs {
		why, _ := j.RefusedResult()
		if j.ID == piece {
			marked = why != ""
		}
		listed = listed || why != "" && j.Batch == nil
	}
	if p := f.q.storedJob(fan); p.State != contract.StateFailed || !marked || !listed {
		t.Errorf("fan-out %s; its refused piece is marked %t, listed %t", p.State, marked, listed)
	}
	p, err := f.q.Job(t.Context(), fan)
	must(t, err)
	if failure := f.q.storedJob(fan).Reason; !strings.Contains(p.Reason, failure) || !strings.Contains(p.Reason, "found wrong") {
		t.Errorf("the fan-out says %q, it failed for %q", p.Reason, failure)
	}
}

// A late refusal of the translation before this one takes this one's save too.
func TestALateRefusalLeavesANewerTranslationsWork(t *testing.T) {
	t.Parallel()
	f := newFormRig(t, 1)
	mac := f.macs[0]
	f.replaceWorker(t, mac, "two")
	f.know(t, metalForm, contract.FormResult{Shown: true, Version: "two"})
	id := f.queueSaving(t)
	f.runsOn(t, mac, id)
	f.save(t, mac, 50, true)
	f.know(t, metalForm, contract.FormResult{Refused: "different", Version: "one"})
	stopped := false
	for _, a := range f.q.attempts {
		stopped = stopped || a.Ref.Job == id && a.FormRefused
	}
	if len(f.q.jobs[id].FormSaves) == 0 || stopped {
		t.Errorf("save 50 of translation two, never refused: kept %t, run stopped %t", len(f.q.jobs[id].FormSaves) > 0, stopped)
	}
}

// What a job saved in each form is let go once it has ended and its files' time is up.
func TestFormSavesAreReleased(t *testing.T) {
	t.Parallel()
	for _, how := range []string{"live", "succeeded", "failed", "cancelled", "refused"} {
		f := newFormRig(t, 1, otherForm())
		mac := f.macs[0]
		id := f.resumableRun(t)
		f.save(t, mac, 50, true)
		f.q.mu.Lock()
		must(t, f.q.tx(func(w *txn) error {
			j := w.job(id)
			s := j.FormSaves[metalForm]
			extra := f.blobs.keep("the other form's save")["out.json"]
			s.Files, s.Marker = contract.FileManifest{"generation-9/checkpoint": extra}, extra
			j.FormSaves = map[string]store.FormSave{metalForm: j.FormSaves[metalForm], cudaForm: s}
			w.see = append(w.see, contract.OwnedFile{FileRef: extra})
			return nil
		}))
		f.q.mu.Unlock()
		files := f.q.jobs[id].SavedFiles()
		switch how {
		case "succeeded":
			f.succeed(t, mac)
		case "failed", "refused":
			f.end(t, mac, moved)
			if how == "failed" {
				f.giveUp(t, id)
			} else {
				f.know(t, metalForm, contract.FormResult{Refused: "x"})
				f.know(t, cudaForm, contract.FormResult{Refused: "x"})
			}
		case "cancelled":
			_, err := f.q.Cancel(t.Context(), id)
			must(t, err)
			f.end(t, mac, contract.AttemptResult{Outcome: contract.OutcomeCancelled})
		}
		sweep := func() (n int) {
			gone, err := f.q.CondemnFiles(t.Context(), f.clock.Now())
			must(t, err)
			for _, x := range files {
				if slices.ContainsFunc(gone, func(g contract.FileRef) bool { return g.SHA256 == x.SHA256 }) {
					n++
				}
			}
			return n
		}
		early := sweep()
		f.clock.Advance(DefaultFileRetention + time.Hour)
		late := sweep()
		t.Logf("%s: of %d save files, %d let go at once, %d after retention", how, len(files), early, late)
		if early != 0 || (how == "live") != (late == 0) {
			t.Errorf("%s: %d at once, %d after", how, early, late)
		}
	}
}

// A refusal that comes while a save's files are being checked.
func TestARefusalDuringASaveDropsIt(t *testing.T) {
	t.Parallel()
	f := newFormRig(t, 1)
	id := f.resumableRun(t)
	mac := f.macs[0]
	in, block := make(chan struct{}), make(chan struct{})
	file, mark, ref := f.blobs.keep("w")["out.json"], f.blobs.keep("m")["out.json"], f.live[mac].Ref
	f.blobs.mu.Lock()
	f.blobs.statEntered, f.blobs.block = in, block
	f.blobs.mu.Unlock()
	got := make(chan contract.CheckpointAck, 1)
	go func() {
		ack, _ := f.q.PublishCheckpoint(t.Context(), contract.CheckpointPublication{Ref: ref, Machine: mac.Machine, Session: mac.Session, SaveSeconds: 1, Marker: mark,
			Checkpoint: contract.FileCheckpoint{Generation: 1, Files: contract.FileManifest{contract.CheckpointGenerationDir + "1/state.pt": file}}})
		got <- ack
	}()
	<-in
	f.know(t, metalForm, contract.FormResult{Refused: "different"})
	f.blobs.mu.Lock()
	f.blobs.block = nil
	f.blobs.mu.Unlock()
	close(block)
	if ack := <-got; ack.Accepted || len(f.q.jobs[id].FormSaves) > 0 {
		t.Errorf("kept: %+v", ack)
	}
}

// A grant names the translation it was made for. A worker updated before it
// arrives has another, which may be refused, so the job is placed again.
func TestAGrantRunsUnderItsOwnTranslation(t *testing.T) {
	t.Parallel()
	f := newFormRig(t, 1)
	mac := f.macs[0]
	f.replaceWorker(t, mac, "one")
	f.know(t, metalForm, contract.FormResult{Shown: true, Version: "one"})
	f.know(t, metalForm, contract.FormResult{Refused: "different", Version: "two"})
	id := f.queueSaving(t)
	granted := false
	for i := 0; i < 5 && !granted; i++ {
		f.plan(t)
		for _, a := range f.q.attempts {
			granted = granted || a.Ref.Job == id && a.Unsent && a.Live()
		}
	}
	if !granted {
		t.Fatal("setup: nothing granted")
	}
	if d := find(f.replaceWorker(t, mac, "two"), contract.ActStart); d != nil {
		t.Fatalf("started under a refused translation: %+v", d.Ref)
	}
	for range 3 {
		if f.round(t); f.live[mac] != nil && f.live[mac].Ref.Job == id {
			t.Fatal("placed under a refused translation")
		}
	}
	f.replaceWorker(t, mac, "three")
	f.know(t, metalForm, contract.FormResult{Shown: true, Version: "three"})
	if d := f.runsOn(t, mac, id); d.Launch.FormVersion != "three" {
		t.Errorf("told to run under %q", d.Launch.FormVersion)
	}
	f.succeedUnder(t, mac, "four")
	j, err := f.q.Job(t.Context(), id)
	must(t, err)
	if len(j.RebuiltBy) != 1 || j.RebuiltBy[0].Version != "three" || j.Losses+j.InfrastructureRetries != 0 {
		t.Errorf("made by %+v; losses %d, retries %d", j.RebuiltBy, j.Losses, j.InfrastructureRetries)
	}
}

// Rebuilding nothing for a GPU drops what was saved there.
func TestTurningRebuildsOffDropsTheirSaves(t *testing.T) {
	t.Parallel()
	f := newFormRig(t, 1)
	id := f.resumableRun(t)
	f.save(t, f.macs[0], 1, false)
	f.cfg.RebuildFor = []string{}
	f.restart(t)
	f.end(t, f.macs[0], moved)
	f.plan(t)
	if j := f.q.jobs[id]; len(j.FormSaves) != 0 || j.Checkpoint != nil {
		t.Errorf("still saved: %+v, %+v", j.FormSaves, j.Checkpoint)
	}
	f.succeed(t, f.home)
	if d := f.runsOn(t, f.home, id); d.Launch.Resume != nil {
		t.Errorf("it goes on from %+v", d.Launch.Resume)
	}
}

// A form that ran out of memory gets more next time, whichever job of its
// kind tries it and however little that one uses as written.
func TestAFormLearnsFromItsLastRun(t *testing.T) {
	t.Parallel()
	const gib = uint64(1) << 30
	at := time.Date(2026, 12, 23, 9, 0, 0, 0, time.UTC)
	machine := func(id, platform string, kind contract.MachineKind, pools ...contract.Pool) contract.MachineView {
		kind.Platforms = []string{"cpu", platform}
		return contract.MachineView{ID: id, Session: "s", Role: "node", Fresh: true, Lending: true, Allowance: 5 * time.Second, SetupPermits: 4,
			Inventory: contract.Inventory{Kind: kind, LogicalCPUs: 12, RAMBytes: 32 * gib, Chassis: "server", Fingerprint: "fp", Forms: []string{contract.FormGPU},
				Devices: []contract.Device{{ID: platform + ":0", Platform: platform, MemoryBytes: 32 * gib, Unified: kind.MemoryLayout == "unified", Fingerprint: "f"}}},
			Sample: contract.Sample{FreeCPUs: 12, Pools: append(pools, contract.Pool{Name: "ram", CapacityBytes: 32 * gib, FreeBytes: 32 * gib})}}
	}
	home := machine("home", "cuda", contract.MachineKind{OS: "linux", Arch: "amd64", MemoryLayout: "discrete"}, contract.Pool{Name: "cuda:0", CapacityBytes: 32 * gib, FreeBytes: 32 * gib})
	mac := machine("mac", "metal", contract.MachineKind{OS: "darwin", Arch: "arm64", MemoryLayout: "unified"})
	ran := func(name string, m contract.MachineView, variant string, run time.Duration, outcome contract.Outcome, peak contract.PoolPeak) contract.Observation {
		o := contract.Observation{Job: name, Work: contract.WorkKey("sibling:" + name), MemoryWork: contract.WorkKey("recipe:" + name), Program: "prog", Variant: variant, Machine: m.ID,
			At: at, Platform: m.Inventory.Kind, Outcome: outcome, Run: run, CPUCores: 1, Peaks: map[string]contract.PoolPeak{"ram": peak}}
		if m.ID == "home" {
			o.Peaks["card"] = peak
		}
		return o
	}
	small := contract.PoolPeak{Bytes: gib / 2, Expected: gib, Clean: true}
	for _, again := range []bool{true, false} { // the same jobs still wait, or each day brings new ones
		seen := []contract.Observation{ran("long", home, "linux/amd64/cuda/1", 50*time.Minute, contract.OutcomeAccepted, small),
			ran("short", home, "linux/amd64/cuda/1", 5*time.Minute, contract.OutcomeAccepted, small),
			{At: at, Machine: "mac", Variant: "darwin/arm64/metal/1/gpu-from-cuda", Outcome: contract.OutcomePlanned, Form: &contract.FormResult{Program: "prog", Version: anygpu.Version(), Shown: true}}}
		var given []uint64
		for try := range 5 {
			at = at.Add(25 * time.Hour)
			home.Sample.At, mac.Sample.At = at, at
			s := contract.Snapshot{Now: at, Usage: map[string]float64{}, RebuildFor: []string{"metal"}, Machines: []contract.MachineView{mac}}
			for _, name := range []string{"long", "short"} {
				w := contract.Variant{Target: contract.ExecutionTarget{OS: "linux", Platform: "cuda"}, Cards: 1, CPUCores: 1}
				b := w
				b.Target, b.Form = contract.ExecutionTarget{OS: "darwin", Arch: "arm64", Platform: "metal"}, &contract.Form{Kind: contract.FormGPU, From: "cuda", Check: true}
				id := name
				if !again {
					id = fmt.Sprint(name, try)
				}
				s.Jobs = append(s.Jobs, contract.JobView{ID: id, Project: "p", Class: "experiment", State: contract.StateQueued, Ready: true, Queued: at,
					Work: contract.WorkKey("sibling:" + name), MemoryWork: contract.WorkKey("recipe:" + id), Program: "prog", Variants: []contract.Variant{w, b}})
			}
			fillEstimates(&s, learn.Build(nil, seen, at))
			pl := pour.New().Plan(s)
			if len(pl.Starts) == 0 {
				t.Fatalf("try %d: %+v, %+v", try, pl.Starts, pl.Reasons)
			}
			got := pl.Starts[0].Expected["ram"]
			if given = append(given, got>>30); got >= 6*gib {
				break
			}
			i := slices.IndexFunc(s.Jobs, func(j contract.JobView) bool { return j.ID == pl.Starts[0].Job })
			o := ran("before", mac, "darwin/arm64/metal/1/gpu-from-cuda", time.Minute, contract.OutcomeJobFault, contract.PoolPeak{Bytes: got, Expected: got, OverE: true})
			o.Work, o.MemoryWork = s.Jobs[i].Work, s.Jobs[i].MemoryWork
			seen = append(seen, o)
		}
		if !slices.Equal(given, []uint64{2, 5, 10}) {
			t.Errorf("the same jobs %t: GiB given, one try after another: %v", again, given)
		}
	}
}

// Jobs of one kind share the estimate of a form they may not use yet, but one
// that has run in it keeps what it learned there.
func TestAnUnprovenFormKeepsAJobsOwnHistory(t *testing.T) {
	t.Parallel()
	at := time.Date(2026, 12, 23, 9, 0, 0, 0, time.UTC)
	kind := contract.MachineKind{OS: "darwin", Arch: "arm64", Platforms: []string{"cpu", "metal"}, MemoryLayout: "unified"}
	mac := contract.MachineView{ID: "mac", Role: "node", Fresh: true, Inventory: contract.Inventory{Kind: kind, LogicalCPUs: 8, RAMBytes: 32 << 30,
		Devices: []contract.Device{{ID: "metal:0", Platform: "metal", MemoryBytes: 32 << 30, Unified: true}}, Forms: []string{contract.FormGPU}}}
	form := contract.Variant{Target: contract.ExecutionTarget{OS: "darwin", Arch: "arm64", Platform: "metal"}, Cards: 1, CPUCores: 1,
		Form: &contract.Form{Kind: contract.FormGPU, From: "cuda", Check: true}}
	s := contract.Snapshot{Now: at, RebuildFor: []string{"metal"}, Machines: []contract.MachineView{mac}}
	for _, name := range []string{"a", "b", "c"} {
		s.Jobs = append(s.Jobs, contract.JobView{ID: name, State: contract.StateQueued, Ready: true, Program: "prog", Work: contract.WorkKey("work " + name),
			MemoryWork: contract.WorkKey("recipe " + name), Variants: []contract.Variant{form}})
	}
	est := learn.Build(nil, []contract.Observation{{Job: "before", Work: "work b", MemoryWork: "recipe b", Program: "prog", Variant: contract.VariantKeyOn(form, kind), Machine: "mac",
		Platform: kind, At: at, Outcome: contract.OutcomeAccepted, Run: time.Hour, CPUCores: 3, Peaks: map[string]contract.PoolPeak{"ram": {Bytes: 9 << 30, Expected: 10 << 30, Clean: true}}}}, at)
	fillEstimates(&s, est)
	for i := range s.Jobs {
		j := &s.Jobs[i]
		got, want := j.Estimates[contract.RouteKey{Machine: "mac"}], est.Estimate(j.EstimateInput(nil), form, mac)
		if got.PeakHost != want.PeakHost || got.Duration != want.Duration || got.Cores != want.Cores {
			t.Errorf("%s: %+v, want %+v", j.ID, got, want)
		}
	}
}

// check asks for a check of a job's program on Apple GPUs.
func (f *formRig) check(t *testing.T, job string) string {
	t.Helper()
	j, err := f.q.Check(t.Context(), job, contract.CheckRequest{On: []string{"metal"}})
	must(t, err)
	return j.ID
}

const (
	asWrittenAnswer = `{"p": [0.51000, 0.7323]}`
	nearAnswer      = `{"p": [0.51012, 0.7323]}`
)

// right answers as the written program does, and moves with noise as it may.
func right(mode contract.FormMode, n int) contract.AttemptResult {
	return contract.AttemptResult{Success: true}
}

// runCheck runs whatever is ready until check ends. Its pieces end as say has
// them, by default with the written program's answer.
func (f *formRig) runCheck(t *testing.T, check string, say func(contract.FormMode, int) contract.AttemptResult) contract.Job {
	t.Helper()
	runs := map[contract.FormMode]int{}
	for range 40 {
		f.round(t)
		for _, s := range append([]*station{f.home}, f.macs...) {
			d := f.live[s]
			if d == nil {
				continue
			}
			r, zero := contract.AttemptResult{Success: true}, 0
			if j := f.q.jobs[d.Ref.Job]; j.Parent == check {
				mode := j.Spec.Form.Mode
				if on := d.Launch.Variant.Target.Platform; on != j.Spec.Form.On || (d.Launch.Variant.Form == nil) != (mode == contract.FormWritten) {
					t.Fatalf("%s runs on %s: %+v", j.Piece, on, d.Launch.Variant)
				}
				runs[mode]++
				r = say(mode, runs[mode])
			}
			if r.Success {
				if r.ExitCode = &zero; r.Outputs == nil {
					r.Outputs = f.blobs.keep(asWrittenAnswer)
				}
			}
			f.end(t, s, r)
		}
		f.q.startJudging(t.Context())
		for f.q.judging.Load() {
			time.Sleep(time.Millisecond)
		}
		if j := f.read(t, check); j.State.Terminal() {
			return j
		}
	}
	t.Fatalf("the check never ends: %+v", f.read(t, check))
	return contract.Job{}
}

// usesMac reports whether new work of the kind job() makes runs on the Mac
// while its own GPU is busy.
func (f *formRig) usesMac(t *testing.T) bool {
	t.Helper()
	f.occupyHome(t)
	id := f.job(t)
	for range 3 {
		f.round(t)
	}
	d := f.live[f.macs[0]]
	return d != nil && d.Ref.Job == id
}

// A check runs the program as written, rebuilt and with noise as ordinary jobs
// and compares them. A match lets the kind use that GPU, across a restart,
// until it is withdrawn; anything else leaves the kind as written and says why.
func TestACheckDecidesAForm(t *testing.T) {
	t.Parallel()
	code := 1
	give := func(out string, r contract.FormReport) contract.AttemptResult {
		return contract.AttemptResult{Success: true, Form: &r, Outputs: contract.FileManifest{"out.json": {SHA256: out}}}
	}
	fine := contract.FormReport{Version: anygpu.Version(), Checked: 3}
	noise := func(outs ...string) func(contract.FormMode, int) contract.AttemptResult {
		return func(mode contract.FormMode, n int) contract.AttemptResult {
			switch mode {
			case contract.FormChecked:
				return give(nearAnswer, fine)
			case contract.FormNoise:
				return give(outs[min(n, len(outs))-1], fine)
			}
			return contract.AttemptResult{Success: true}
		}
	}
	checked := func(r contract.AttemptResult) func(contract.FormMode, int) contract.AttemptResult {
		return func(mode contract.FormMode, _ int) contract.AttemptResult {
			if mode == contract.FormWritten {
				return contract.AttemptResult{Success: true}
			}
			return r
		}
	}
	for name, tc := range map[string]struct {
		say   func(contract.FormMode, int) contract.AttemptResult
		shown bool
		why   string
	}{
		"equal":                         {right, true, "matches on metal"},
		"close, and noise moves it":     {noise(`{"p": [0.51021, 0.7323]}`, `{"p": [0.51012, 0.7324]}`, `{"p": [0.51003, 0.7323]}`), true, "matches on metal"},
		"close, but noise does not":     {noise(`{"p": [0.51012001, 0.7323]}`, `{"p": [0.51012002, 0.7323]}`), false, "stays off metal"},
		"different":                     {checked(give(`{"p": [0.9, 0.1]}`, fine)), false, "a different answer"},
		"different, and part unseen":    {checked(give(`{"p": [0.9, 0.1]}`, contract.FormReport{Checked: 1, Unchecked: []string{"lstm", "sort"}})), false, "could not judge lstm, sort"},
		"equal, but a part unjudged":    {checked(give(asWrittenAnswer, contract.FormReport{Checked: 9, Unchecked: []string{"_cudnn_rnn"}})), false, "nothing could judge _cudnn_rnn"},
		"equal, with zeros on the way":  {checked(give(asWrittenAnswer, contract.FormReport{Checked: 9, Blank: []string{"zeros_like"}})), true, "matches on metal"},
		"a wrong step, the same answer": {checked(give(asWrittenAnswer, contract.FormReport{Mismatch: "aten.pad: error 1"})), false, "a step gave a wrong answer"},
		"random numbers":                {checked(give(`{"p": [0.9, 0.1]}`, contract.FormReport{Random: true, Checked: 1})), false, "draws random numbers"},
		"nothing on the GPU":            {checked(give(asWrittenAnswer, contract.FormReport{})), false, "none of its work"},
		"compiled kernels": {checked(contract.AttemptResult{Outcome: contract.OutcomeHostFault, Form: &contract.FormReport{Refused: "compiled kernels"},
			Cause: &contract.Cause{Operation: "form", Class: "form", Code: contract.CauseFormRefused, Reason: "compiled kernels"}}), false, "compiled kernels"},
		"the program failed there": {checked(contract.AttemptResult{ExitCode: &code, Outcome: contract.OutcomeJobFault,
			Cause: &contract.Cause{Operation: "command", Class: "command_exit", ExitCode: &code}}), false, "failed there"},
	} {
		t.Run(name, func(t *testing.T) {
			f := newFormRig(t, 1)
			say := func(mode contract.FormMode, n int) contract.AttemptResult {
				r := tc.say(mode, n)
				if ref, ok := r.Outputs["out.json"]; ok {
					r.Outputs = f.blobs.keep(ref.SHA256)
				}
				return r
			}
			src := f.job(t)
			got := f.runCheck(t, f.check(t, src), say)
			if (got.State == contract.StateSucceeded) != tc.shown || !strings.Contains(got.Reason, tc.why) {
				t.Fatalf("%s: %s, want %q", got.State, got.Reason, tc.why)
			}
			if j := f.read(t, src); j.State != contract.StateSucceeded || len(j.RebuiltBy) != 0 {
				t.Fatalf("the job itself is %s, %+v", j.State, j.RebuiltBy)
			}
			f.restart(t)
			f.home.report(t)
			f.macs[0].report(t)
			settled := tc.shown || tc.why != "none of its work" && !strings.HasPrefix(tc.why, "nothing could judge")
			if _, err := f.q.Check(t.Context(), src, contract.CheckRequest{}); (err != nil) != settled {
				t.Fatalf("asked again: %v", err)
			}
			if used := f.usesMac(t); used != tc.shown {
				t.Fatalf("its kind uses the Mac: %t", used)
			}
			if !tc.shown {
				return
			}
			_, err := f.q.Check(t.Context(), src, contract.CheckRequest{Withdraw: true})
			must(t, err)
			f.end(t, f.macs[0], contract.AttemptResult{Outcome: contract.OutcomePlanned, StopKind: contract.StopForm})
			for range 3 {
				if f.round(t); f.live[f.macs[0]] != nil {
					t.Fatal("still used after it was withdrawn")
				}
			}
		})
	}
}

// Asking twice is one check, and one of its pieces waits for its GPU like any
// low-priority job: real work goes first and nothing else is held up.
func TestACheckIsAnOrdinaryJob(t *testing.T) {
	t.Parallel()
	f := newFormRig(t, 1)
	src := f.job(t)
	check := f.check(t, src)
	if again := f.check(t, src); again != check {
		t.Fatalf("asked twice: %s and %s", check, again)
	}
	j := f.read(t, check)
	if j.Spec.JobPriority != "low" || !j.Spec.Preemptible || len(f.q.jobs[check].Children) != 2+noiseRuns {
		t.Fatalf("it is %s, preemptible %t, with %d pieces", j.Spec.JobPriority, j.Spec.Preemptible, len(f.q.jobs[check].Children))
	}
	f.round(t)
	if d := f.live[f.home]; d == nil || d.Ref.Job != src {
		t.Fatalf("a check went first: %+v", d)
	}
	_, err := f.q.Cancel(t.Context(), check)
	must(t, err)
	for _, s := range f.macs {
		if f.live[s] != nil {
			f.end(t, s, contract.AttemptResult{Outcome: contract.OutcomeCancelled, StopKind: contract.StopCancel})
		}
	}
	f.round(t)
	if j := f.read(t, check); j.State != contract.StateCancelled {
		t.Fatalf("cancelled, it is %s", j.State)
	}
	if slices.ContainsFunc(f.q.obs, func(o contract.Observation) bool { return o.Form != nil }) {
		t.Fatal("a cancelled check left a verdict")
	}
}

// Runs of two translations say nothing of either: a check's noise counts only
// under the translation its plain run had.
func TestNoiseOfAnotherTranslationIsNoEvidence(t *testing.T) {
	t.Parallel()
	for _, later := range []string{"one", "two"} {
		f := newFormRig(t, 1)
		pieces := map[string]*store.Job{}
		put := func(key, out, version string) {
			pieces[key] = &store.Job{ID: key, State: contract.StateSucceeded, Outputs: f.blobs.keep(out), FormReport: &contract.FormReport{Version: version, Checked: 3}}
		}
		put("written", asWrittenAnswer, "")
		put("metal", nearAnswer, "one")
		for n := range noiseRuns {
			put(fmt.Sprintf("metal-noise-%d", n+1), fmt.Sprintf(`{"p": [%.5f, 0.7323]}`, 0.50992+0.0001*float64(n)), later)
		}
		got, err := f.q.judge(t.Context(), pieces, "metal")
		if err != nil || got.Shown != (later == "one") || got.Refused != "" {
			t.Errorf("noise under %s: %+v, %v", later, got, err)
		}
	}
}

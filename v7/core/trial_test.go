package core

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"
	"slices"
	"strconv"
	"strings"
	"testing"

	"mycelium/v7/anygpu"
	"mycelium/v7/contract"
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
	return io.NopCloser(bytes.NewReader(b.data[r.SHA256])), nil
}

func (b contentBlobs) keep(s string) contract.FileManifest {
	sum := sha256.Sum256([]byte(s))
	r := contract.FileRef{SHA256: hex.EncodeToString(sum[:]), SizeBytes: int64(len(s))}
	b.data[r.SHA256] = []byte(s)
	b.add(r)
	return contract.FileManifest{"out.json": r}
}

// trialPlanner adds to the ordinary plan what the scheduler does with room
// nothing else wants: one check of each form that has no verdict.
type trialPlanner struct{ contract.Planner }

func (trialPlanner) Rebuilds() {}

func (p trialPlanner) Plan(s contract.Snapshot) contract.Plan {
	out := p.Planner.Plan(s)
	for _, m := range s.Machines {
		if len(m.Running) > 0 {
			continue
		}
		for _, j := range s.Jobs {
			for vi, v := range j.Variants {
				e := j.Estimates[contract.RouteKey{Variant: vi, Machine: m.ID}]
				lane, ok := m.Inventory.Lane(v.Target)
				if v.Form != nil && ok && lane.Kind.OS == v.Target.OS && e.FormLeft == 0 && e.Refused == "" {
					out.Trials = append(out.Trials, contract.Start{Job: j.ID, Machine: m.ID, Variant: vi, Devices: []string{m.Inventory.Devices[0].ID}, Cores: 1,
						Expected: map[string]uint64{"ram": 1 << 30}, Why: "check"})
					return out
				}
			}
		}
	}
	return out
}

func gpuStation(r *rig, name, os, arch, platform string) *station {
	s := r.station(name)
	s.Inventory.Kind = contract.MachineKind{OS: os, Arch: arch, Platforms: []string{"cpu", platform}, MemoryLayout: "unified"}
	s.Inventory.Devices = []contract.Device{{ID: name + "-0", Platform: platform, Fingerprint: "f", MemoryBytes: 32 << 30, Unified: true, Selector: "0"}}
	s.Inventory.Forms = []string{contract.FormGPU}
	return s
}

func TestFormTrial(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	blobs := contentBlobs{e.blobs, map[string][]byte{}}
	e.cfg.Blobs = blobs
	formVariants := func(contract.Spec, *contract.Extension) ([]contract.Variant, error) {
		return []contract.Variant{
			{Target: contract.ExecutionTarget{OS: "linux", Platform: "xpu"}, Cards: 1, CPUCores: 1},
			{Target: contract.ExecutionTarget{OS: "darwin", Arch: "arm64", Platform: "metal"}, Cards: 1, CPUCores: 1,
				Form: &contract.Form{Kind: contract.FormGPU, From: "xpu", Check: true}},
		}, nil
	}
	e.cfg.Variants = formVariants
	e.cfg.Planner, e.cfg.Learn = trialPlanner{plan.New()}, learn.Build
	must(t, e.q.Close())
	r := &rig{env: e}
	r.open(t)
	home, mac := gpuStation(r, "home", "linux", "amd64", "xpu"), gpuStation(r, "mac", "darwin", "arm64", "metal")
	home.report(t)
	mac.report(t)

	job := func(name string) contract.Job {
		s := spec("python", name)
		s.Outputs = map[string]string{"out.json": "results"}
		return r.queue(t, s)
	}
	begin := func(s *station) *contract.Directive {
		t.Helper()
		r.plan(t)
		d := find(s.report(t), contract.ActStart)
		if d == nil {
			t.Fatalf("nothing started on %s", s.Machine)
		}
		s.report(t, running(d.Ref))
		return d
	}
	done := func(s *station, ref contract.AttemptRef, out string, form *contract.FormReport) {
		t.Helper()
		zero := 0
		s.finish(t, contract.AttemptResult{Ref: ref, Success: true, ExitCode: &zero, Outputs: blobs.keep(out), Released: true, Form: form})
		s.report(t)
	}
	verdict := func(work string) contract.FormResult {
		t.Helper()
		must(t, r.q.judgeTrials(t.Context()))
		est := learn.BuildCommitted(r.q.learned, r.q.obs)
		s := spec("python", work)
		s.Outputs = map[string]string{"out.json": "results"}
		vs, _ := formVariants(s, nil)
		got := est.Estimate(contract.EstimateInput{Work: s.SiblingRecipe(), Program: s.ProgramRecipe()}, vs[1], contract.MachineView{ID: "mac", Inventory: contract.Inventory{Kind: contract.MachineKind{OS: "darwin", Arch: "arm64", Platforms: []string{"metal"}}}})

		return contract.FormResult{Shown: got.FormLeft > 0, Refused: got.Refused}
	}
	report := &contract.FormReport{Version: anygpu.Version(), Checked: 3}

	first := job("a.py")
	normal := begin(home)
	check := find(mac.report(t), contract.ActStart)
	if check == nil {
		check = begin(mac)
	}
	if check.Ref.Job == first.ID || check.Launch.Trial != contract.TrialCheck || check.Launch.Variant.Form == nil ||
		check.Launch.Class != "" {
		t.Fatalf("the check must be its own ordinary-class run: %+v", check)
	}
	mac.report(t, running(check.Ref))
	done(mac, check.Ref, `{"p": [0.51012, 0.7323]}`, report)
	if v := verdict("a.py"); v != (contract.FormResult{}) {
		t.Fatalf("verdict before the known-good result exists: %+v", v)
	}
	done(home, normal.Ref, `{"p": [0.51000, 0.7323]}`, nil)
	if got := r.read(t, first.ID); got.State != contract.StateSucceeded || e.stored(first.ID).Outputs["out.json"] != blobs.keep(`{"p": [0.51000, 0.7323]}`)["out.json"] {
		t.Fatalf("the check reached the job it checked: %+v", got)
	}
	if v := verdict("a.py"); v != (contract.FormResult{}) || len(r.q.trials) != 1 || !r.q.trials[0].NeedsNoise {
		t.Fatalf("close is not equal without a noise run: %+v, %+v", v, r.q.trials)
	}

	// The next job of the kind asks for the noise run, across a restart.
	r.restart(t)
	home.Inventory, mac.Inventory = gpuStation(r, "home", "linux", "amd64", "xpu").Inventory, gpuStation(r, "mac", "darwin", "arm64", "metal").Inventory
	home.report(t)
	mac.report(t)
	second := job("a.py")
	normal = begin(home)
	noise := find(mac.report(t), contract.ActStart)
	if noise == nil || noise.Launch.Trial != contract.TrialNoise || r.q.trials[1].Source != first.ID {
		t.Fatalf("noise run = %+v, trials %+v", noise, r.q.trials)
	}
	mac.report(t, running(noise.Ref))
	done(mac, noise.Ref, `{"p": [0.51021, 0.7323]}`, report)
	done(home, normal.Ref, `{"p": [0.51000, 0.7323]}`, nil)
	if v := verdict("a.py"); !v.Shown || len(r.q.trials) != 0 {
		t.Fatalf("an answer within its own movement = %+v, %+v", v, r.q.trials)
	}
	if got := r.read(t, second.ID); got.State != contract.StateSucceeded {
		t.Fatal(got.State)
	}

	// Shown: the same work now runs there like anywhere else.
	home.report(t)
	r.plan(t)
	blocker := job("b.py")
	held := begin(home)
	if held.Ref.Job != blocker.ID {
		t.Fatal("setup")
	}
	if trial := find(mac.report(t), contract.ActStart); trial != nil { // b.py's own check; let it be refused
		mac.report(t, running(trial.Ref))
		code := 1
		mac.finish(t, contract.AttemptResult{Ref: trial.Ref, ExitCode: &code, Outcome: contract.OutcomeJobFault, Released: true,
			Cause: &contract.Cause{Operation: "form", Class: "form", Code: contract.CauseFormRefused, Reason: "compiled NVIDIA kernels"}, Form: report})
		mac.report(t)
	} else {
		t.Fatal("no check of new work")
	}
	third := job("a.py")
	moved := begin(mac)
	if moved.Ref.Job != third.ID || moved.Launch.Trial != "" {
		t.Fatalf("shown work did not run there: %+v", moved)
	}

	// A failure there is not the job's: it runs again as written.
	code := 1
	mac.finish(t, contract.AttemptResult{Ref: moved.Ref, ExitCode: &code, Outcome: contract.OutcomeJobFault, Released: true,
		Cause: &contract.Cause{Operation: "command", Class: "command_exit", ExitCode: &code}, Form: report})
	mac.report(t)
	if got := r.read(t, third.ID); got.State != contract.StateQueued {
		t.Fatalf("after failing in its form the job is %s", got.State)
	}
	done(home, held.Ref, `{"p": [1.0]}`, nil)
	if v := verdict("b.py"); v.Shown || v.Refused != "compiled NVIDIA kernels" {
		t.Fatalf("refused form = %+v", v)
	}
	again := begin(home)
	if again.Ref.Job != third.ID {
		t.Fatalf("started %+v", again.Ref)
	}
	done(home, again.Ref, `{"p": [0.51234]}`, nil)
	if v := verdict("a.py"); v.Shown || !strings.Contains(v.Refused, "failed") {
		t.Fatalf("a form that failed where the original worked = %+v", v)
	}
}

// The pouring planner tries a form once its work recurs, on a machine nothing
// waiting can use, and gives it real work only after an equal answer.
func TestPourProvesThenUsesAForm(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	blobs := contentBlobs{e.blobs, map[string][]byte{}}
	e.cfg.Blobs, e.cfg.Planner, e.cfg.Learn = blobs, pour.New(), learn.Build
	e.cfg.Variants = func(contract.Spec, *contract.Extension) ([]contract.Variant, error) {
		return []contract.Variant{
			{Target: contract.ExecutionTarget{OS: "linux", Platform: "xpu"}, Cards: 1, CPUCores: 1, Exclusive: true},
			{Target: contract.ExecutionTarget{OS: "darwin", Arch: "arm64", Platform: "metal"}, Cards: 1, CPUCores: 1, Exclusive: true,
				Form: &contract.Form{Kind: contract.FormGPU, From: "xpu", Check: true}},
		}, nil
	}
	must(t, e.q.Close())
	r := &rig{env: e}
	r.open(t)
	home, mac := gpuStation(r, "home", "linux", "amd64", "xpu"), gpuStation(r, "mac", "darwin", "arm64", "metal")
	home.report(t)
	mac.report(t)
	report := &contract.FormReport{Version: anygpu.Version(), Checked: 3}
	live := map[*station]*contract.Directive{}
	round := func() {
		t.Helper()
		r.plan(t)
		for _, s := range []*station{home, mac} {
			var on []contract.AttemptReport
			if d := live[s]; d != nil {
				on = append(on, running(d.Ref))
			}
			if d := find(s.report(t, on...), contract.ActStart); d != nil {
				live[s] = d
				s.report(t, running(d.Ref))
			}
		}
	}
	finish := func(s *station, form *contract.FormReport) {
		t.Helper()
		zero := 0
		s.finish(t, contract.AttemptResult{Ref: live[s].Ref, Success: true, ExitCode: &zero, Outcome: contract.OutcomeAccepted,
			Outputs: blobs.keep(`{"p": [0.51234]}`), Released: true, Run: 60e9, Form: form})
		delete(live, s)
		s.report(t)
	}
	seed := 0
	job := func() string {
		seed++ // every job is new work of the same kind
		s := spec("python", "a.py", "--seed", strconv.Itoa(seed))
		s.Outputs = map[string]string{"out.json": "results"}
		return r.queue(t, s).ID
	}
	first := job()
	round()
	if live[home] == nil || live[mac] != nil {
		t.Fatalf("work seen once: home %+v, mac %+v", live[home], live[mac])
	}
	second := job()
	round()
	if live[mac] == nil || live[mac].Launch.Trial != contract.TrialCheck {
		view, _ := r.View(t.Context())
		t.Fatalf("recurring work got no check: %+v; %+v", live[mac], view.Plan.Reasons)
	}
	finish(mac, report)
	finish(home, nil)
	round()
	finish(home, nil) // the known-good result: the second job as written
	must(t, r.q.judgeTrials(t.Context()))
	third, fourth := job(), job()
	round()
	if live[home] == nil || live[mac] == nil || live[mac].Launch.Trial != "" || live[mac].Launch.Variant.Form == nil {
		t.Fatalf("a shown form took no real work: home %+v, mac %+v", live[home], live[mac])
	}
	finish(home, nil)
	finish(mac, report)
	for _, id := range []string{first, second, third, fourth} {
		if got := r.read(t, id); got.State != contract.StateSucceeded {
			t.Errorf("%s ended as %s", id, got.State)
		}
	}

	// One matched check carries two results. Then the form is checked again.
	job()
	job()
	round()
	if live[mac] == nil || live[mac].Launch.Trial != "" {
		t.Fatalf("second result: %+v", live[mac])
	}
	finish(mac, report)
	finish(home, nil)
	job()
	job()
	round()
	if live[mac] == nil || live[mac].Launch.Trial != contract.TrialCheck {
		t.Fatalf("no second check: %+v", live[mac])
	}
	finish(mac, report)
	for len(r.q.trials) > 0 {
		finish(home, nil)
		must(t, r.q.judgeTrials(t.Context()))
		round()
	}

	// A job fails in the form and works as written. The kind stops using the
	// form, and the job still running in it goes back to run as written.
	failed := live[mac]
	if failed == nil {
		job()
		job()
		round()
		failed = live[mac]
	}
	if failed == nil || failed.Launch.Trial != "" {
		t.Fatalf("checked again, but no real work: %+v", failed)
	}
	code := 1
	mac.finish(t, contract.AttemptResult{Ref: failed.Ref, ExitCode: &code, Outcome: contract.OutcomeJobFault, Released: true,
		Cause: &contract.Cause{Operation: "command", Class: "command_exit", ExitCode: &code}, Form: report})
	delete(live, mac)
	mac.report(t)
	if live[home] != nil {
		finish(home, nil)
	}
	job()
	round()
	other := live[mac]
	if other == nil || other.Launch.Trial != "" || live[home] == nil || live[home].Ref.Job != failed.Ref.Job {
		t.Fatalf("home %+v, mac %+v", live[home], other)
	}
	finish(home, nil)
	if find(mac.report(t, running(other.Ref)), contract.ActStop) == nil {
		t.Fatal("work goes on in a form that has been shown wrong")
	}
	delete(live, mac)
	mac.finish(t, contract.AttemptResult{Ref: other.Ref, Outcome: contract.OutcomePlanned, StopKind: contract.StopForm, Released: true})
	mac.report(t)
	round()
	if live[mac] != nil || live[home] == nil {
		t.Fatalf("after the form was shown wrong: home %+v, mac %+v", live[home], live[mac])
	}
}

func TestTrialVerdicts(t *testing.T) {
	t.Parallel()
	t.Run("an extension's own check", func(t *testing.T) {
		// Outputs may name the run, so the check that passed first decides.
		e := newEnv(t)
		blobs := contentBlobs{e.blobs, map[string][]byte{}}
		e.q.cfg.Blobs = blobs
		_, err := e.q.db.Write(func(tx *store.Tx) error {
			for _, id := range []string{"source", "run"} {
				j := &store.Job{ID: id, State: contract.StateSucceeded, Outputs: blobs.keep(`{"job":"` + id + `"}`)}
				j.Spec.Extension = "speech"
				if err := tx.PutJob(j); err != nil {
					return err
				}
			}
			return nil
		})
		must(t, err)
		got, _, err := e.q.judge(t.Context(), store.Trial{Job: "run", Source: "source", Report: &contract.FormReport{}})
		if err != nil || !got.Shown {
			t.Errorf("passed there = %+v, %v", got, err)
		}
		got, _, err = e.q.judge(t.Context(), store.Trial{Job: "run", Source: "source", Failed: "the extension's own check does not pass there"})
		if err != nil || got.Shown || !strings.Contains(got.Refused, "own check") {
			t.Errorf("failed there = %+v, %v", got, err)
		}
	})
	for _, tc := range []struct {
		name, ref, got string
		trial          store.Trial
		want           string
	}{
		{"wrong step", `{"p":0.5}`, `{"p":0.5}`, store.Trial{Report: &contract.FormReport{Mismatch: "aten.pad: error 1"}}, "a step gave a wrong answer"},
		{"failed", `{"p":0.5}`, `{}`, store.Trial{Failed: "the command exited with code 1"}, "exited with code 1"},
		{"random", `{"p":0.5}`, `{"p":0.9}`, store.Trial{Kind: contract.TrialNoise, Report: &contract.FormReport{Random: true, Checked: 1}}, "draws random numbers"},
		{"different", `{"p":0.5}`, `{"p":0.9}`, store.Trial{Kind: contract.TrialNoise, Report: &contract.FormReport{Checked: 1}}, "a different answer"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := newEnv(t)
			blobs := contentBlobs{e.blobs, map[string][]byte{}}
			e.q.cfg.Blobs = blobs
			_, err := e.q.db.Write(func(tx *store.Tx) error {
				for id, out := range map[string]string{"source": tc.ref, "run": tc.got} {
					if err := tx.PutJob(&store.Job{ID: id, State: contract.StateSucceeded, Outputs: blobs.keep(out)}); err != nil {
						return err
					}
				}
				return nil
			})
			must(t, err)
			tc.trial.Job, tc.trial.Source, tc.trial.Check = "run", "source", "run"
			got, noise, err := e.q.judge(t.Context(), tc.trial)
			if err != nil || noise || got.Shown || !strings.Contains(got.Refused, tc.want) {
				t.Errorf("verdict = %+v, %v, %v; want %q", got, noise, err, tc.want)
			}
		})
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

func newFormRig(t *testing.T, macs int, others ...contract.Variant) *formRig {
	t.Helper()
	e := newEnv(t)
	f := &formRig{rig: &rig{env: e}, blobs: contentBlobs{e.blobs, map[string][]byte{}}, live: map[*station]*contract.Directive{}}
	e.cfg.Blobs, e.cfg.Planner, e.cfg.Learn = f.blobs, pour.New(), learn.Build
	e.cfg.Variants = func(s contract.Spec, _ *contract.Extension) ([]contract.Variant, error) {
		out := []contract.Variant{{Target: contract.ExecutionTarget{OS: "linux", Platform: "xpu"}, Cards: 1, CPUCores: 1, Exclusive: true}}
		if s.Class == "production" {
			return out, nil
		}
		return append(append(out, contract.Variant{Target: contract.ExecutionTarget{OS: "darwin", Arch: "arm64", Platform: "metal"}, Cards: 1, CPUCores: 1, Exclusive: true,
			Form: &contract.Form{Kind: contract.FormGPU, From: "xpu", Check: true}}), others...), nil
	}
	must(t, e.q.Close())
	f.open(t)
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
	must(t, f.q.tx(func(w *txn) error { w.formVerdict("earlier", "mac0", s.SiblingRecipe(), variant, r); return nil }))
}

const metalForm = "darwin/arm64/metal/1/gpu-from-xpu"

// One match lets two results through, however many jobs could start at once.
func TestOneMatchCarriesTwoRunningJobs(t *testing.T) {
	t.Parallel()
	f := newFormRig(t, 4)
	f.know(t, metalForm, contract.FormResult{Shown: true})
	for range 6 {
		f.job(t)
	}
	for round := range 3 {
		f.round(t)
		for _, st := range f.q.plan.Starts {
			if round > 0 && f.q.variants[st.Job][st.Variant].Form != nil {
				t.Fatalf("planned a third job on one match: %+v", st)
			}
		}
		n := 0
		for _, s := range f.macs {
			if d := f.live[s]; d != nil && d.Launch.Trial == "" {
				n++
			}
		}
		if n != 2 {
			t.Fatalf("%d rebuilt jobs run on one match, want 2", n)
		}
	}
	for _, s := range f.macs {
		if f.live[s] != nil {
			f.succeed(t, s)
		}
	}
	f.round(t)
	for _, s := range f.macs {
		if d := f.live[s]; d != nil && d.Launch.Trial == "" {
			t.Fatal("a third result on one match")
		}
	}
}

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
					if d := f.live[s]; d != nil && d.Launch.Trial == "" && d.Ref.Job == id {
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
			rests := slices.ContainsFunc(f.q.obs, func(o contract.Observation) bool { return o.Form != nil && o.Form.Unsettled != "" })
			if rests != tc.room {
				t.Fatalf("the form rests: %t", rests)
			}
		})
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
	if d := f.live[mac]; d == nil || d.Ref.Job != first || d.Launch.Trial != "" {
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
		if d := f.live[mac]; d != nil && d.Launch.Trial == "" {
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

type brokenBlobs struct{ contentBlobs }

func (brokenBlobs) Open(context.Context, contract.FileRef) (io.ReadCloser, error) {
	return nil, errors.New("the file is gone")
}

// Intel waits for its own proof that rebuilt programs work there, and a
// planner that can't use rebuilt forms is given none.
func TestRebuiltForIntelOnlyWhenAsked(t *testing.T) {
	t.Parallel()
	f := newFormRig(t, 1)
	for _, tc := range []struct {
		planner contract.Planner
		on      []string
		want    []string
	}{{pour.New(), nil, []string{"cuda", "metal"}}, {pour.New(), []string{"xpu"}, []string{"xpu"}}, {pour.New(), []string{}, []string{}}, {plan.New(), []string{"metal"}, nil}} {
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

// droppingBlobs drops the trial while its results are being read.
type droppingBlobs struct {
	contentBlobs
	q *Queue
}

func (b droppingBlobs) Open(ctx context.Context, r contract.FileRef) (io.ReadCloser, error) {
	b.q.mu.Lock()
	err := b.q.tx(func(w *txn) error { w.trials = []store.Trial{}; return nil })
	b.q.mu.Unlock()
	if err != nil {
		return nil, err
	}
	return b.contentBlobs.Open(ctx, r)
}

// A trial counts once, and only if it still stands when its verdict is in.
func TestADroppedTrialGetsNoVerdict(t *testing.T) {
	t.Parallel()
	f := newFormRig(t, 1)
	f.job(t)
	f.job(t)
	f.round(t)
	f.succeed(t, f.macs[0])
	f.succeed(t, f.home)
	if len(f.q.trials) != 1 {
		t.Fatalf("setup: %+v", f.q.trials)
	}
	f.q.cfg.Blobs = droppingBlobs{f.blobs, f.q}
	must(t, f.q.judgeTrials(t.Context()))
	if slices.ContainsFunc(f.q.obs, func(o contract.Observation) bool { return o.Form != nil }) {
		t.Fatal("a dropped trial was counted")
	}
}

// A check that can't be finished is dropped and begun again, and costs the
// project none of its share.
func TestAStuckCheckStartsOver(t *testing.T) {
	t.Parallel()
	f := newFormRig(t, 1)
	first := f.job(t)
	f.job(t)
	program := f.q.program(f.q.jobs[first])
	f.q.mu.Lock()
	must(t, f.q.tx(func(w *txn) error {
		w.trials = []store.Trial{{Job: "expired", Source: "gone", Program: program, Variant: metalForm, Machine: "mac0", Kind: contract.TrialCheck, NeedsNoise: true}}
		return nil
	}))
	f.q.mu.Unlock()
	f.round(t)
	f.round(t)
	d := f.live[f.macs[0]]
	if d == nil || d.Launch.Trial != contract.TrialCheck || len(f.q.trials) != 1 || f.q.trials[0].Job != d.Ref.Job {
		t.Fatalf("no new check: %+v, pending %+v", d, f.q.trials)
	}
	before := f.q.usage
	f.succeed(t, f.macs[0])
	if len(f.q.usage) != len(before) || f.q.usage[f.q.jobs[first].Spec.Project].Seconds != 0 {
		t.Fatalf("a check used the project's share: %+v", f.q.usage)
	}
	f.succeed(t, f.home)
	f.q.cfg.Blobs = brokenBlobs{f.blobs}
	if err := f.q.judgeTrials(t.Context()); err == nil {
		t.Fatal("an unreadable result went unreported")
	}
	if last := f.q.obs[len(f.q.obs)-1]; len(f.q.trials) != 0 || last.Form == nil || last.Form.Unsettled == "" {
		t.Fatalf("still pending: %+v, last %+v", f.q.trials, last)
	}
}

// A result made in a rebuilt form never becomes the known-good one.
func TestARebuiltResultProvesNothing(t *testing.T) {
	t.Parallel()
	f := newFormRig(t, 1)
	f.know(t, metalForm, contract.FormResult{Shown: true})
	busy := spec("python", "other.py")
	busy.Class = "production"
	f.queue(t, busy)
	f.round(t)
	id := f.job(t)
	f.round(t)
	d := f.live[f.macs[0]]
	if d == nil || d.Ref.Job != id || d.Launch.Trial != "" {
		t.Fatalf("setup: %+v", d)
	}
	// A check against it was already pending when it was sent there.
	f.q.mu.Lock()
	must(t, f.q.tx(func(w *txn) error {
		w.trials = []store.Trial{{Job: "check", Source: id, Program: f.q.program(f.q.jobs[id]), Variant: metalForm, Machine: "mac0", Kind: contract.TrialCheck}}
		return nil
	}))
	f.q.mu.Unlock()
	f.succeed(t, f.macs[0])
	if len(f.q.trials) != 0 {
		t.Fatalf("still to be judged against a rebuilt result: %+v", f.q.trials)
	}
}

// Verdicts go to the version of the translation that ran, and an answer that
// says nothing, or a GPU that did nothing, settles nothing.
func TestJudgeCreditsWhatRan(t *testing.T) {
	t.Parallel()
	for name, tc := range map[string]struct {
		out     string
		checked int
		shown   bool
	}{
		"an answer":             {`{"p": 0.51234}`, 3, true},
		"nothing said":          {`{"done": true}`, 3, false},
		"nothing ran on a GPU":  {`{"p": 0.51234}`, 0, false},
		"an empty set of words": {`{"text": ""}`, 3, false},
	} {
		e := newEnv(t)
		blobs := contentBlobs{e.blobs, map[string][]byte{}}
		e.q.cfg.Blobs = blobs
		_, err := e.q.db.Write(func(tx *store.Tx) error {
			for _, id := range []string{"source", "run"} {
				if err := tx.PutJob(&store.Job{ID: id, State: contract.StateSucceeded, Outputs: blobs.keep(tc.out)}); err != nil {
					return err
				}
			}
			return nil
		})
		must(t, err)
		got, _, err := e.q.judge(t.Context(), store.Trial{Job: "run", Source: "source", Report: &contract.FormReport{Version: "older", Checked: tc.checked}})
		if err != nil || got.Version != "older" || got.Shown != tc.shown || got.Refused != "" || (got.Unsettled == "") != tc.shown {
			t.Errorf("%s: %+v, %v", name, got, err)
		}
	}
}

// The environment a trial needs is rebuilt in idle time. A failure there
// costs the job nothing: it says the form can't be, or waits to be tried again.
func TestRebuildsAreNotTheJobsProblem(t *testing.T) {
	t.Parallel()
	for name, tc := range map[string]struct {
		cause   contract.Cause
		refused bool
	}{
		"no such package": {contract.Cause{Operation: "form", Class: "form", Code: contract.CauseFormRefused, Reason: "its packages have no build for Apple"}, true},
		"no network":      {contract.Cause{Operation: "environment", Class: "host", Code: contract.CauseEnvironmentBuildFailed, DetailCode: contract.BuildDiagnosticSetup, Reason: "download failed"}, false},
		"an odd lock":     {contract.Cause{Operation: "environment", Class: "job", Code: "job_environment_invalid", Reason: "bad lock"}, false},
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
			first := f.job(t)
			second := f.job(t)
			f.plan(t)
			f.home.report(t)
			reply := mac.report(t)
			if reply.Recipe == nil || reply.Recipe.Key != "env1" {
				t.Fatalf("no rebuild was asked for: %+v", reply)
			}
			mac.Environments = map[string]contract.EnvironmentPreparation{"env1": {State: contract.EnvironmentBuilding, PrepareID: reply.PrepareID}}
			if r := mac.report(t); r.ReleasePreparations["env1"] != "" {
				t.Fatal("the rebuild was called off with nothing else to do")
			}
			mac.Environments = map[string]contract.EnvironmentPreparation{"env1": {State: contract.EnvironmentFailed, PrepareID: reply.PrepareID, Cause: &tc.cause}}
			mac.report(t)
			f.plan(t)
			for _, id := range []string{first, second} {
				if j := f.q.jobs[id]; j == nil || j.State.Terminal() || j.Cause != nil || len(j.LaunchFailures) != 0 || j.Refused["mac0"] != 0 {
					t.Fatalf("a rebuild's failure was charged to a job: %+v", j)
				}
			}
			mac.Environments = nil
			if r := mac.report(t); r.Recipe != nil {
				t.Fatalf("asked for again at once: %+v, %+v, plan %+v", r.Recipe, f.q.obs, f.q.plan.Builds["mac0"])
			}
			vs, _ := f.cfg.Variants(spec("python", "a.py"), nil)
			est := learn.BuildCommitted(f.q.learned, f.q.obs).Estimate(contract.EstimateInput{Program: f.q.program(f.q.jobs[second])}, vs[1],
				contract.MachineView{ID: "mac0", Inventory: f.q.machines["mac0"].rec.Inventory})
			if (est.Refused != "") != tc.refused || est.TryAfter.IsZero() != tc.refused {
				t.Fatalf("refused %q, next try %v", est.Refused, est.TryAfter)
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
		must(t, f.q.Close())
		f.cfg.Planner = planner
		f.open(t)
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
	if d := f.live[f.macs[0]]; d == nil || d.Ref.Job != id || d.Launch.Trial != "" {
		t.Fatalf("setup: %+v", d)
	}
	return id
}

func forProductionAfter(job, piece string) contract.Spec {
	s := spec("python", "last.py")
	s.Class = "production"
	s.After = &contract.PieceDependency{Job: job, Piece: piece, Outputs: map[string]string{"in.json": "out.json"}}
	return s
}

// Production never takes a finished rebuilt or trial result, directly or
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
	t.Run("trial", func(t *testing.T) {
		f := newFormRig(t, 1)
		first := f.job(t)
		second := f.job(t)
		f.round(t)
		d := f.live[f.macs[0]]
		if d == nil || d.Launch.Trial == "" {
			t.Fatal("setup: no trial")
		}
		source := f.q.jobs[d.Ref.Job].Trial.Source
		if source != first && source != second {
			t.Fatal("setup: whose trial is it?")
		}
		refused(t, f, forProductionAfter(d.Ref.Job, ""), source)
		f.succeed(t, f.macs[0])
		refused(t, f, forProductionAfter(d.Ref.Job, ""), source)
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
		if d == nil || d.Launch.Trial != "" {
			t.Fatalf("setup: %+v", d)
		}
		piece := f.q.jobs[d.Ref.Job].Piece
		f.succeed(t, f.macs[0])
		refused(t, f, forProductionAfter(id, piece), id)
		whole := forProductionAfter(id, "")
		whole.After.Outputs = map[string]string{"in.json": piece + "/out.json"}
		refused(t, f, whole, id)
	})
}

// A trial that fills its machine's disk or memory waits before it tries again.
func TestATrialShortOfRoomWaits(t *testing.T) {
	t.Parallel()
	for _, code := range []string{contract.CauseDiskHeadroom, contract.CauseMemoryHeadroom} {
		f := newFormRig(t, 1)
		f.job(t)
		f.job(t)
		tries := 0
		for range 12 {
			f.round(t)
			if d := f.live[f.macs[0]]; d != nil && d.Launch.Trial != "" {
				tries++
				f.end(t, f.macs[0], contract.AttemptResult{Outcome: contract.OutcomeHostFault, Cause: &contract.Cause{Operation: "run", Class: "host", Code: code}})
			}
		}
		if tries != 1 {
			t.Errorf("%s: %d tries in %d seconds", code, tries, 12)
		}
	}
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

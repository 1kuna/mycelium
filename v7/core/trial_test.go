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

	// The next jobs of the kind ask for the noise runs, across a restart.
	r.restart(t)
	home.Inventory, mac.Inventory = gpuStation(r, "home", "linux", "amd64", "xpu").Inventory, gpuStation(r, "mac", "darwin", "arm64", "metal").Inventory
	home.report(t)
	mac.report(t)
	for i, out := range []string{`{"p": [0.51021, 0.7323]}`, `{"p": [0.51012, 0.7324]}`, `{"p": [0.51003, 0.7323]}`} {
		if v := verdict("a.py"); v != (contract.FormResult{}) {
			t.Fatalf("verdict after %d noise runs: %+v", i, v)
		}
		next := job("a.py")
		normal = begin(home)
		noise := find(mac.report(t), contract.ActStart)
		if noise == nil || noise.Launch.Trial != contract.TrialNoise || r.q.trials[1].Source != first.ID {
			t.Fatalf("noise run = %+v, trials %+v", noise, r.q.trials)
		}
		mac.report(t, running(noise.Ref))
		done(mac, noise.Ref, out, report)
		done(home, normal.Ref, `{"p": [0.51000, 0.7323]}`, nil)
		if got := r.read(t, next.ID); got.State != contract.StateSucceeded {
			t.Fatal(got.State)
		}
	}
	if v := verdict("a.py"); !v.Shown || len(r.q.trials) != 0 {
		t.Fatalf("an answer within its own movement = %+v, %+v", v, r.q.trials)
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

// A noise run that says too little is followed by another, across restarts,
// until together they settle it. No later job of the kind has to come, and a
// job that wants the machine gets it at once.
func TestFormTrialAsksForMoreNoise(t *testing.T) {
	t.Parallel()
	for name, tc := range map[string]struct {
		noise []string
		shown bool
	}{
		"right": {[]string{`{"p": [0.51012001, 0.7323]}`, `{"p": [0.5101201, 0.7323]}`, `{"p": [0.5104, 0.7323]}`}, true},
		"wrong": {[]string{`{"p": [0.51012001, 0.7323]}`, `{"p": [0.51012002, 0.7323]}`, `{"p": [0.51012001, 0.7323]}`, `{"p": [0.51012003, 0.7323]}`, `{"p": [0.51012001, 0.7323]}`}, false},
	} {
		f := newFormRig(t, 1)
		mac, zero := f.macs[0], 0
		forms := f.cfg.Variants
		f.cfg.Variants = func(s contract.Spec, x *contract.Extension) ([]contract.Variant, error) {
			v, err := forms(s, x)
			if slices.Contains(s.Run.Command, "own.py") { // written for this GPU
				v = v[1:]
				v[0].Form = nil
			}
			return v, err
		}
		f.restart(t)
		f.home.report(t)
		mac.report(t)
		f.job(t)
		f.job(t)
		seen := map[string]bool{}
		for i, out := range append([]string{`{"p": [0.51012, 0.7323]}`}, tc.noise...) {
			if i == 2 { // a real job for this machine goes first
				own := spec("python", "own.py")
				id := f.queue(t, own).ID
				for range 8 {
					if f.live[mac] == nil {
						f.round(t)
					}
				}
				if d := f.live[mac]; d == nil || d.Ref.Job != id {
					t.Fatalf("%s: a noise run went before a job: %+v", name, d)
				}
				f.end(t, mac, contract.AttemptResult{Success: true, ExitCode: &zero})
			}
			for range 8 {
				if f.live[mac] == nil {
					f.round(t)
				}
			}
			kind := contract.TrialNoise
			if i == 0 {
				kind = contract.TrialCheck
			}
			d := f.live[mac]
			if d == nil || d.Launch.Trial != kind || seen[d.Ref.Job] {
				t.Fatalf("%s: run %d = %+v, trials %+v", name, i, d, f.q.trials)
			}
			seen[d.Ref.Job] = true
			f.end(t, mac, contract.AttemptResult{Success: true, ExitCode: &zero, Outputs: f.blobs.keep(out)})
			for f.live[f.home] != nil {
				f.end(t, f.home, contract.AttemptResult{Success: true, ExitCode: &zero, Outputs: f.blobs.keep(`{"p": [0.51000, 0.7323]}`)})
				f.round(t)
			}
			must(t, f.q.judgeTrials(t.Context()))
			if left := len(tc.noise) - i; left > 0 && (len(f.q.trials) == 0 || !f.q.trials[0].NeedsNoise || len(f.q.trials[0].Noise) != i) {
				t.Fatalf("%s: after run %d: %+v", name, i, f.q.trials)
			}
			f.restart(t)
			f.home.report(t)
			if d := f.live[mac]; d != nil { // the next one is under way already
				mac.report(t, running(d.Ref))
			} else {
				mac.report(t)
			}
		}
		shown, refused := false, ""
		for _, o := range f.q.obs {
			if o.Form != nil {
				shown, refused = shown || o.Form.Shown, refused+o.Form.Refused
			}
		}
		if len(f.q.trials) != 0 || shown != tc.shown || (refused != "") == tc.shown {
			t.Errorf("%s: shown %t, refused %q, pending %+v", name, shown, refused, f.q.trials)
		}
	}
}

// unsettled is a rig whose first check needs noise runs and whose jobs are done.
func unsettled(t *testing.T) (*formRig, *station) {
	t.Helper()
	f := newFormRig(t, 1)
	mac := f.macs[0]
	f.job(t)
	f.job(t)
	for range 8 {
		if f.live[mac] == nil {
			f.round(t)
		}
	}
	zero := 0
	f.end(t, mac, contract.AttemptResult{Success: true, ExitCode: &zero, Outputs: f.blobs.keep(`{"p": [0.51012, 0.7323]}`)})
	for f.live[f.home] != nil {
		f.end(t, f.home, contract.AttemptResult{Success: true, ExitCode: &zero, Outputs: f.blobs.keep(`{"p": [0.51000, 0.7323]}`)})
		f.round(t)
	}
	must(t, f.q.judgeTrials(t.Context()))
	if len(f.q.trials) == 0 || !f.q.trials[0].NeedsNoise {
		t.Fatalf("setup: %+v", f.q.trials)
	}
	return f, mac
}

// noisy is that rig with a noise run under way.
func noisy(t *testing.T) (*formRig, *station) {
	t.Helper()
	f, mac := unsettled(t)
	for range 8 {
		if f.live[mac] == nil {
			f.round(t)
		}
	}
	if d := f.live[mac]; d == nil || d.Launch.Trial != contract.TrialNoise {
		t.Fatalf("setup: %+v", d)
	}
	return f, mac
}

// The queue's own runs take nothing from the project whose work they repeat:
// neither its share nor one of the jobs it may run at once.
func TestTrialsCountForNoProject(t *testing.T) {
	t.Parallel()
	f, mac := noisy(t)
	f.q.policy.Limits = map[string]int{"p": 1}
	usage := func() float64 {
		f.q.mu.Lock()
		defer f.q.mu.Unlock()
		return f.q.snapshot().Usage["p"]
	}
	before := usage()
	for range 60 {
		f.clock.Advance(time.Minute)
		f.home.report(t)
		mac.report(t, running(f.live[mac].Ref))
	}
	if after := usage(); after > before {
		t.Errorf("an hour of noise raised its project's use from %.0f to %.0f", before, after)
	}
	id := f.job(t)
	for range 4 {
		f.round(t)
	}
	if d := f.live[f.home]; d == nil || d.Ref.Job != id {
		t.Errorf("a job waits beside an idle machine: %+v", f.q.plan.Reasons[id])
	}

	// Nor does the limit keep a check from starting while a job runs.
	f, mac = unsettled(t)
	f.q.policy.Limits = map[string]int{"p": 1}
	own := spec("python", "other.py")
	f.queue(t, own)
	for range 8 {
		f.round(t)
	}
	if f.live[f.home] == nil || f.live[mac] == nil {
		t.Errorf("home runs %+v, the other machine %+v", f.live[f.home], f.live[mac])
	}
}

// A check that waits for a noise run costs a pass nothing while no form may
// run, and goes away once its files have.
func TestPendingChecksCostNothing(t *testing.T) {
	t.Parallel()
	for _, off := range []bool{true, false} {
		f, mac := unsettled(t)
		if off {
			f.cfg.RebuildFor = []string{}
		}
		compiled, forms := 0, f.cfg.Variants
		f.cfg.Variants = func(s contract.Spec, x *contract.Extension) ([]contract.Variant, error) {
			compiled++
			return forms(s, x)
		}
		f.restart(t)
		look := func() (due int) {
			f.q.mu.Lock()
			defer f.q.mu.Unlock()
			compiled = 0
			for range 10 {
				due = len(f.q.snapshot().Rechecks)
			}
			return due
		}
		if off {
			if due := look(); due != 0 || compiled != 0 {
				t.Errorf("nothing may be rebuilt, and 10 passes compiled %d and offered %d", compiled, due)
			}
			continue
		}
		f.clock.Advance(DefaultFileRetention + time.Hour)
		f.home.report(t)
		mac.report(t)
		if due := look(); due != 0 || compiled > 1 {
			t.Errorf("its files are gone, and 10 passes compiled %d and offered %d", compiled, due)
		}
		if must(t, f.q.judgeTrials(t.Context())); len(f.q.trials) != 0 {
			t.Errorf("still pending: %+v", f.q.trials)
		}
	}
}

// Only a machine with the translation that made a check goes on with it. Once
// none has it, the check starts over.
func TestACheckStaysWithItsTranslation(t *testing.T) {
	t.Parallel()
	for _, waiting := range []bool{false, true} { // whether jobs of the kind keep coming
		f := newFormRig(t, 2)
		f.replaceWorker(t, f.macs[1], "newer")
		f.job(t)
		f.job(t)
		runs, zero := map[string]int{}, 0
		settled := func() (versions []string) {
			for _, o := range f.q.obs {
				if o.Form != nil && (o.Form.Shown || o.Form.Refused != "") {
					versions = append(versions, o.Form.Version)
				}
			}
			return versions
		}
		for i := 0; i < 40 && len(settled()) < 2; i++ {
			if waiting {
				f.job(t)
			}
			f.round(t)
			for _, s := range f.macs {
				if d := f.live[s]; d != nil {
					if d.Launch.Trial != "" {
						runs[s.Machine+" "+d.Launch.Trial]++
					}
					f.end(t, s, contract.AttemptResult{Success: true, ExitCode: &zero, Form: &contract.FormReport{Version: f.q.machineForms(s.Machine), Checked: 3},
						Outputs: f.blobs.keep(fmt.Sprintf(`{"p": [0.5101%d, 0.7323]}`, i%7))})
				}
			}
			for f.live[f.home] != nil {
				f.end(t, f.home, contract.AttemptResult{Success: true, ExitCode: &zero, Outputs: f.blobs.keep(`{"p": [0.51000, 0.7323]}`)})
			}
			must(t, f.q.judgeTrials(t.Context()))
			// They take turns at being too busy.
			f.q.machines["mac0"].rec.Off, f.q.machines["mac1"].rec.Off = "", ""
			f.q.machines[fmt.Sprintf("mac%d", i%2)].rec.Off = "busy"
		}
		if got := settled(); len(got) == 0 || runs["mac0 "+contract.TrialCheck] > 1 || runs["mac1 "+contract.TrialCheck] > 1 {
			t.Errorf("jobs keep coming=%t: runs %v, settled for %v, pending %+v", waiting, runs, got, f.q.trials)
		}
	}

	f, mac := unsettled(t)
	first := f.q.trials[0].Job
	f.replaceWorker(t, mac, "newer")
	for range 12 {
		if d := f.live[mac]; d == nil {
			f.round(t)
		} else if d.Launch.Trial == contract.TrialCheck {
			break
		} else { // planned just before that
			f.end(t, mac, contract.AttemptResult{Outcome: contract.OutcomePlanned, Cause: &contract.Cause{Code: "stopped"}})
		}
		f.clock.Advance(time.Hour) // such a run is tried again later
		f.home.report(t)
		if f.live[mac] == nil {
			mac.report(t)
		} else {
			mac.report(t, running(f.live[mac].Ref))
		}
	}
	if d := f.live[mac]; d == nil || d.Launch.Trial != contract.TrialCheck || slices.ContainsFunc(f.q.trials, func(p store.Trial) bool { return p.Job == first }) {
		t.Errorf("no machine has its translation any more: %+v, pending %+v", d, f.q.trials)
	}
}

// Turning a machine off lets jobs there finish, and stops a trial at once.
func TestTurningAMachineOffStopsItsTrial(t *testing.T) {
	t.Parallel()
	for _, device := range []string{"", "mac0-0"} {
		f, mac := noisy(t)
		own := f.job(t)
		for range 4 {
			if f.live[f.home] == nil {
				f.round(t)
			}
		}
		if d := f.live[f.home]; d == nil || d.Ref.Job != own {
			t.Fatalf("setup: %+v", d)
		}
		for _, h := range []contract.HostOff{{Machine: mac.Machine, Device: device, Off: true}, {Machine: f.home.Machine, Off: true}} {
			if _, err := f.q.SetHostOff(t.Context(), h); err != nil {
				t.Fatal(err)
			}
		}
		f.plan(t)
		if find(mac.report(t, running(f.live[mac].Ref)), contract.ActStop) == nil {
			t.Errorf("device %q: the trial goes on", device)
		}
		if find(f.home.report(t, running(f.live[f.home].Ref)), contract.ActStop) != nil {
			t.Errorf("device %q: the job was stopped", device)
		}
	}
}

// A check whose files expired before its next noise run ends without a word,
// and the next job of the kind starts it over.
func TestFormTrialStartsOverOnceItsFilesExpire(t *testing.T) {
	t.Parallel()
	f := newFormRig(t, 1)
	mac, zero := f.macs[0], 0
	f.cfg.Planner = trialPlanner{plan.New()}
	f.restart(t)
	f.home.report(t)
	for i, kind := range []string{contract.TrialCheck, contract.TrialNoise, contract.TrialCheck} {
		f.job(t)
		for range 8 {
			if f.live[mac] == nil {
				f.round(t)
			}
		}
		if d := f.live[mac]; d == nil || d.Launch.Trial != kind {
			t.Fatalf("run %d = %+v, trials %+v", i, d, f.q.trials)
		}
		if i == 1 { // the check's files go while its noise run is under way
			f.clock.Advance(DefaultFileRetention + time.Hour)
			mac.report(t, running(f.live[mac].Ref))
			f.home.report(t, running(f.live[f.home].Ref))
		}
		f.end(t, mac, contract.AttemptResult{Success: true, ExitCode: &zero, Outputs: f.blobs.keep(`{"p": [0.51012, 0.7323]}`)})
		f.end(t, f.home, contract.AttemptResult{Success: true, ExitCode: &zero, Outputs: f.blobs.keep(`{"p": [0.51000, 0.7323]}`)})
		must(t, f.q.judgeTrials(t.Context()))
		for _, o := range f.q.obs {
			if o.Form != nil {
				t.Fatalf("after run %d a verdict: %+v", i, *o.Form)
			}
		}
	}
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
			want := false
			for range 3 {
				f.seed++
				s := spec("python", "a.py", "--seed", strconv.Itoa(f.seed))
				s.Outputs = map[string]string{"out.json": "results"}
				want = !private(f, &s)
				f.queue(t, s)
			}
			started := false
			for range 6 {
				f.round(t)
				started = started || f.live[f.macs[0]] != nil
			}
			if started != want {
				t.Errorf("%s, form shown %t: ran on the other GPU %t, want %t", name, shown, started, want)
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
		w.trials = []store.Trial{{Job: "expired", Source: "gone", Program: program, Variant: metalForm, Machine: "mac0", Kind: contract.TrialCheck, NeedsNoise: true, Report: &contract.FormReport{Version: anygpu.Version()}}}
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
	f.replaceWorker(t, f.macs[0], "two") // which had no part in it
	f.q.cfg.Blobs = brokenBlobs{f.blobs}
	if err := f.q.judgeTrials(t.Context()); err == nil {
		t.Fatal("an unreadable result went unreported")
	}
	if last := f.q.obs[len(f.q.obs)-1]; len(f.q.trials) != 0 || last.Form == nil || last.Form.Unsettled == "" || last.Form.Version != anygpu.Version() {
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
		updated bool
	}{
		"no such package":         {contract.Cause{Operation: "form", Class: "form", Code: contract.CauseFormRefused, Reason: "its packages have no build for Apple"}, true, false},
		"told by the next worker": {contract.Cause{Operation: "form", Class: "form", Code: contract.CauseFormRefused, Reason: "its packages have no build for Apple"}, false, true},
		"no network":              {contract.Cause{Operation: "environment", Class: "host", Code: contract.CauseEnvironmentBuildFailed, DetailCode: contract.BuildDiagnosticSetup, Reason: "download failed"}, false, false},
		"an odd lock":             {contract.Cause{Operation: "environment", Class: "job", Code: "job_environment_invalid", Reason: "bad lock"}, false, false},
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
			if tc.updated {
				// The build was the last worker's, and says nothing of this one's translation.
				f.replaceWorker(t, mac, "two")
				mac.report(t)
				f.plan(t)
				if slices.ContainsFunc(f.q.obs, func(o contract.Observation) bool { return o.Form != nil }) {
					t.Fatalf("a verdict from a build of the worker before: %+v", f.q.obs)
				}
				return
			}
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
	if d := f.live[mac]; d == nil || d.Ref.Job != id || d.Launch.Trial != "" {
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
		if d := f.live[s]; d != nil && d.Ref.Job == id && d.Launch.Trial == "" {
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
			w.see = append(w.see, extra)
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

// A trial proves, or refuses, the translation it ran under, whatever its
// worker was updated to before it ended.
func TestATrialProvesTheTranslationThatRan(t *testing.T) {
	t.Parallel()
	for _, right := range []bool{true, false} {
		f := newFormRig(t, 1)
		mac := f.macs[0]
		f.replaceWorker(t, mac, "one")
		f.job(t)
		f.job(t)
		for i := 0; i < 6 && (f.live[mac] == nil || f.live[f.home] == nil); i++ {
			f.round(t)
		}
		if f.live[mac] == nil || f.live[mac].Launch.Trial == "" {
			t.Fatal("setup: no trial")
		}
		f.replaceWorker(t, mac, "two")
		zero := 0
		fine := contract.AttemptResult{Success: true, ExitCode: &zero, Outputs: f.blobs.keep(`{"p": [0.51234, 0.7323, 0.1177, 0.9021]}`), Form: &contract.FormReport{Version: "two", Checked: 3}}
		if right {
			f.end(t, mac, fine)
		} else {
			f.end(t, mac, contract.AttemptResult{Outcome: contract.OutcomeHostFault, Form: &contract.FormReport{Version: "two", Refused: "compiled kernels"},
				Cause: &contract.Cause{Operation: "form", Class: "form", Code: contract.CauseFormRefused, Reason: "compiled kernels"}})
		}
		for i := 0; i < 4 && len(f.q.trials) > 0; i++ {
			if f.live[f.home] != nil {
				f.end(t, f.home, fine)
			}
			must(t, f.q.judgeTrials(t.Context()))
		}
		var got []contract.FormResult
		for _, o := range f.q.obs {
			if o.Form != nil && (o.Form.Shown || o.Form.Refused != "") {
				got = append(got, *o.Form)
			}
		}
		if len(got) != 1 || got[0].Version != "one" || got[0].Shown != right {
			t.Errorf("right answer %t: verdicts %+v; still pending %+v", right, got, f.q.trials)
		}
	}
}

// A check that is only close asks for a second run, to see how far noise moves
// the answer. After an update that run would be another translation's, so the
// new one is checked from the start and judged by its own runs alone.
func TestATrialStartsOverUnderANewTranslation(t *testing.T) {
	t.Parallel()
	const written, near, far = `{"p": [0.51000, 0.7323]}`, `{"p": [0.51012, 0.7323]}`, `{"p": [0.9, 0.1]}`
	for name, c := range map[string]struct {
		one, two string
		shown    bool
	}{
		"one was close, two is right": {near, written, true},
		"one was close, two is close": {near, `{"p": [0.51021, 0.7323]}`, false}, // its own second run is next
	} {
		f := newFormRig(t, 1)
		mac := f.macs[0]
		f.cfg.Planner = trialPlanner{plan.New()}
		f.restart(t)
		f.home.report(t)
		run := func(version, out string) {
			f.replaceWorker(t, mac, version)
			s := spec("python", "a.py", "--seed", "0")
			s.Outputs = map[string]string{"out.json": "results"}
			f.queue(t, s)
			for i := 0; i < 8 && f.live[mac] == nil; i++ {
				f.round(t)
			}
			if d := f.live[mac]; d == nil || d.Launch.Trial != contract.TrialCheck || d.Launch.FormVersion != version {
				t.Fatalf("%s: no first check under %s: %+v, trials %+v", name, version, d, f.q.trials)
			}
			zero := 0
			f.end(t, mac, contract.AttemptResult{Success: true, ExitCode: &zero, Outputs: f.blobs.keep(out)})
			if f.live[f.home] != nil {
				f.end(t, f.home, contract.AttemptResult{Success: true, ExitCode: &zero, Outputs: f.blobs.keep(written)})
			}
			must(t, f.q.judgeTrials(t.Context()))
		}
		run("one", c.one)
		if len(f.q.trials) != 1 || !f.q.trials[0].NeedsNoise {
			t.Fatalf("%s: setup: %+v", name, f.q.trials)
		}
		run("two", c.two)
		shown := false
		for _, o := range f.q.obs {
			if o.Form == nil {
				continue
			}
			if o.Form.Refused != "" || o.Form.Shown && o.Form.Version != "two" {
				t.Errorf("%s: verdict %+v", name, *o.Form)
			}
			shown = shown || o.Form.Shown
		}
		if shown != c.shown {
			t.Errorf("%s: shown %t; pending %+v", name, shown, f.q.trials)
		}
	}

	// However two such runs came together, they are never compared.
	for _, second := range []string{"one", "two"} {
		e := newEnv(t)
		blobs := contentBlobs{e.blobs, map[string][]byte{}}
		e.q.cfg.Blobs = blobs
		by := func(version string) []contract.RebuiltBy {
			return []contract.RebuiltBy{{Form: metalForm, Program: "p", Version: version}}
		}
		_, err := e.q.db.Write(func(tx *store.Tx) error {
			for _, j := range []*store.Job{{ID: "source", Outputs: blobs.keep(written)}, {ID: "first", Outputs: blobs.keep(near), RebuiltBy: by("one")}, {ID: "second", Outputs: blobs.keep(far), RebuiltBy: by(second)}} {
				j.State = contract.StateSucceeded
				if err := tx.PutJob(j); err != nil {
					return err
				}
			}
			return nil
		})
		must(t, err)
		got, noise, err := e.q.judge(t.Context(), store.Trial{Job: "second", Source: "source", Check: "first", Kind: contract.TrialNoise, Report: &contract.FormReport{Version: second, Checked: 3}})
		if err != nil || got != (contract.FormResult{}) || noise != (second == "one") {
			t.Errorf("first run under one, second under %s: %+v, noise %t, %v", second, got, noise, err)
		}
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
func TestATrialLearnsFromTheLastOne(t *testing.T) {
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
			ran("short", home, "linux/amd64/cuda/1", 5*time.Minute, contract.OutcomeAccepted, small)}
		var given []uint64
		for try := range 5 {
			at = at.Add(25 * time.Hour)
			home.Sample.At, mac.Sample.At = at, at
			s := contract.Snapshot{Now: at, Usage: map[string]float64{}, RebuildFor: []string{"metal"}, Machines: []contract.MachineView{home, mac}}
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
			if len(pl.Trials) != 1 {
				t.Fatalf("try %d: %+v, %+v", try, pl.Trials, pl.Reasons)
			}
			got := pl.Trials[0].Expected["ram"]
			if given = append(given, got>>30); got >= 6*gib {
				break
			}
			i := slices.IndexFunc(s.Jobs, func(j contract.JobView) bool { return j.ID == pl.Trials[0].Job })
			o := ran("trial", mac, "darwin/arm64/metal/1/gpu-from-cuda", time.Minute, contract.OutcomeJobFault, contract.PoolPeak{Bytes: got, Expected: got, OverE: true})
			o.Work, o.MemoryWork = s.Jobs[i].Work, s.Jobs[i].MemoryWork
			seen = append(seen, o)
		}
		if !slices.Equal(given, []uint64{1, 2, 4, 8}) {
			t.Errorf("the same jobs %t: GiB given, one trial after another: %v", again, given)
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
	est := learn.Build(nil, []contract.Observation{{Job: "trial", Work: "work b", MemoryWork: "recipe b", Program: "prog", Variant: contract.VariantKeyOn(form, kind), Machine: "mac",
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

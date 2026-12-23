package core

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"io"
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
				if v.Form != nil && ok && lane.Kind.OS == v.Target.OS && !e.Shown && e.Refused == "" {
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
		s.Class, s.Outputs = "production", map[string]string{"out.json": "results"}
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
		s.Class, s.Outputs = "production", map[string]string{"out.json": "results"}
		vs, _ := formVariants(s, nil)
		got := est.Estimate(contract.EstimateInput{Work: s.SiblingRecipe()}, vs[1], contract.MachineView{ID: "mac", Inventory: contract.Inventory{Kind: contract.MachineKind{OS: "darwin", Arch: "arm64", Platforms: []string{"metal"}}}})
		return contract.FormResult{Shown: got.Shown, Refused: got.Refused}
	}
	report := &contract.FormReport{Version: anygpu.Version()}

	first := job("a.py")
	normal := begin(home)
	check := find(mac.report(t), contract.ActStart)
	if check == nil {
		check = begin(mac)
	}
	if check.Ref.Job == first.ID || check.Launch.Trial != contract.TrialCheck || check.Launch.Variant.Form == nil ||
		check.Launch.Class != "" || check.Launch.WorkerData != contract.WorkerDataEphemeral {
		t.Fatalf("the check must be its own private, ordinary-class run: %+v", check)
	}
	mac.report(t, running(check.Ref))
	done(mac, check.Ref, `{"p": [0.5001]}`, report)
	if v := verdict("a.py"); v != (contract.FormResult{}) {
		t.Fatalf("verdict before the known-good result exists: %+v", v)
	}
	done(home, normal.Ref, `{"p": [0.5000]}`, nil)
	if got := r.read(t, first.ID); got.State != contract.StateSucceeded || e.stored(first.ID).Outputs["out.json"] != blobs.keep(`{"p": [0.5000]}`)["out.json"] {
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
	done(mac, noise.Ref, `{"p": [0.5002]}`, report)
	done(home, normal.Ref, `{"p": [0.5000]}`, nil)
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
	if moved.Ref.Job != third.ID || moved.Launch.Trial != "" || moved.Launch.Class != "production" {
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
	done(home, again.Ref, `{"p": [0.5]}`, nil)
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
	report := &contract.FormReport{Version: anygpu.Version()}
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
			Outputs: blobs.keep(`{"p": [0.5]}`), Released: true, Run: 60e9, Form: form})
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
		{"random", `{"p":0.5}`, `{"p":0.9}`, store.Trial{Kind: contract.TrialNoise, Report: &contract.FormReport{Random: true}}, "draws random numbers"},
		{"different", `{"p":0.5}`, `{"p":0.9}`, store.Trial{Kind: contract.TrialNoise, Report: &contract.FormReport{}}, "a different answer"},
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

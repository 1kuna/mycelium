package core

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"mycelium/v7/contract"
	"mycelium/v7/learn"
	"mycelium/v7/store"
)

// Run with MYCE_LEGACY_FORM_DB set to the same disposable path in the old,
// new and old trees, in that order. Only the first run creates the records.
func TestLegacyGPUTranslationRecords(t *testing.T) {
	path := os.Getenv("MYCE_LEGACY_FORM_DB")
	if path == "" {
		path = filepath.Join(t.TempDir(), "queue.db")
	}
	_, statErr := os.Stat(path)
	q := envFromDB(t, path)
	q.cfg.Learn = learn.Build
	q.reopen()
	ctx := t.Context()
	at := q.clock.Now()
	form := contract.RebuiltBy{Form: "darwin/arm64/metal/gpu-from-cuda", Program: "program", Version: "legacy"}
	trial := store.Trial{Job: "trial", Source: "translated", Program: form.Program, Variant: form.Form, Kind: contract.TrialCheck,
		Report: &contract.FormReport{Version: form.Version, Checked: 3}}
	result := contract.FileRef{SHA256: strings.Repeat("a", 64), SizeBytes: 1}
	producer := spec("python", "calculate.py")
	producer.Outputs = map[string]string{"out.json": "out.json"}

	if os.IsNotExist(statErr) {
		_, err := q.q.db.Write(func(tx *store.Tx) error {
			for _, j := range []*store.Job{
				{ID: "translated", Spec: producer, State: contract.StateSucceeded, RebuiltBy: []contract.RebuiltBy{form},
					Attempt: 1, LastGranted: 1, FinishedAt: &at, Outputs: contract.FileManifest{"out.json": result}},
				{ID: trial.Job, Spec: producer, State: contract.StateSucceeded, Trial: &trial, FinishedAt: &at},
			} {
				if err := tx.PutJob(j); err != nil {
					return err
				}
			}
			a := &store.Attempt{Ref: contract.AttemptRef{Job: "translated", Attempt: 1},
				VariantKey: form.Form, RebuiltBy: []contract.RebuiltBy{form}, EndedAt: &at, Released: true, Outcome: contract.OutcomeAccepted}
			if err := tx.PutAttempt(a); err != nil {
				return err
			}
			return tx.Observe(contract.Observation{Job: "translated", Work: "work", Variant: form.Form, At: at, Outcome: contract.OutcomePlanned,
				Form: &contract.FormResult{Program: form.Program, Version: form.Version, Refused: "legacy mismatch"}})
		})
		must(t, err)
		q.reopen()
	} else {
		must(t, statErr)
	}

	reply, err := q.q.Job(ctx, "translated")
	must(t, err)
	if len(reply.RebuiltBy) != 1 || !reply.RebuiltBy[0].Same(form) || reply.RebuiltBy[0].Refused != "legacy mismatch" {
		t.Fatalf("historical result lost its proof: %+v", reply.RebuiltBy)
	}
	must(t, q.q.db.Read(func(tx *store.Tx) error {
		var a store.Attempt
		ok, err := tx.Get(store.Attempts, "translated/1", &a)
		if err != nil {
			return err
		}
		if !ok || len(a.RebuiltBy) != 1 || !a.RebuiltBy[0].Same(form) {
			t.Fatalf("historical attempt lost its provenance: %+v", a.RebuiltBy)
		}
		j, err := tx.Job(trial.Job)
		if err == nil && (j == nil || j.Trial == nil || j.Trial.Report == nil || *j.Trial.Report != *trial.Report) {
			t.Fatalf("historical trial lost its report: %+v", j)
		}
		return err
	}))
	for _, source := range []string{"translated", trial.Job} {
		consumer := spec("python", "consume.py")
		consumer.Class = "production"
		consumer.After = &contract.PieceDependency{Job: source, Outputs: map[string]string{"in.json": "out.json"}}
		_, err := q.q.Submit(ctx, contract.SubmitRequest{Spec: consumer})
		if code(err) != contract.CodeResultRebuilt {
			t.Fatalf("production dependency on %s: %v", source, err)
		}
	}

	job := q.submit(spec("true"))
	if _, err := q.q.Job(ctx, job.ID); err != nil {
		t.Fatal(err)
	}
}

// A translated attempt granted by the old release is still running at the upgrade.
func TestLegacyTranslatedAttemptAcrossUpgrade(t *testing.T) {
	const key = "linux/amd64/cuda/1/gpu-from-xpu"
	by := []contract.RebuiltBy{{Form: key, Program: "p", Version: "old"}}
	for _, mode := range []string{"finishes", "production waits", "job fault"} {
		t.Run(mode, func(t *testing.T) {
			r := liveRig(t)
			s := r.station("m")
			s.report(t)
			p := spec("true")
			p.Outputs = map[string]string{"out.json": "out.json"}
			id := r.queue(t, p).ID
			r.plan(t)
			ref := s.start(t)
			s.report(t, running(ref))
			_, err := r.env.q.db.Write(func(tx *store.Tx) error {
				var a store.Attempt
				if ok, err := tx.Get(store.Attempts, store.AttemptID(ref), &a); err != nil {
					return err
				} else if !ok {
					return fmt.Errorf("missing running attempt %v", ref)
				}
				a.Variant, a.VariantKey, a.RebuiltBy = 1, key, by // index past the authored variants
				return tx.PutAttempt(&a)
			})
			must(t, err)
			r.restart(t)
			inv := inventory
			s.Inventory = &inv
			s.report(t, running(ref))
			r.plan(t)
			s.report(t, running(ref))
			if mode == "production waits" {
				r.queue(t, forProductionAfter(id, ""))
				r.plan(t)
			}
			res := contract.AttemptResult{Ref: ref, Success: mode != "job fault", ExitCode: new(int), Outputs: legacyFormOutput(r)}
			if mode == "job fault" {
				one := 1
				res.ExitCode, res.Outputs, res.Outcome = &one, nil, contract.OutcomeJobFault
				at := r.clock.Now()
				res.StartedAt = &at
			}
			s.finish(t, res)
			j := r.read(t, id)
			stored := r.env.q.storedJob(id)
			if mode != "finishes" {
				if j.State == contract.StateSucceeded || j.State == contract.StateFailed || len(stored.Outputs) != 0 {
					t.Fatal("translated outcome settled the job")
				}
				return
			}
			if j.State != contract.StateSucceeded || len(j.RebuiltBy) != 1 {
				t.Fatal("provenance lost")
			}
			refuse := func(id string) {
				_, err := r.Submit(t.Context(), contract.SubmitRequest{Spec: forProductionAfter(id, "")})
				if code(err) != contract.CodeResultRebuilt {
					t.Fatalf("production took it: %v", err)
				}
			}
			refuse(id)
			mid := spec("true")
			mid.Outputs = p.Outputs
			mid.After = &contract.PieceDependency{Job: id, Outputs: map[string]string{"in.json": "out.json"}}
			refuse(r.queue(t, mid).ID)
			r.restart(t)
			refuse(id)
		})
	}
}

// Fan-out pieces are judged one by one, from records alone.
func TestLegacyTranslatedFanOutPieces(t *testing.T) {
	r := liveRig(t)
	r.env.cfg.Learn = learn.Build
	form := contract.RebuiltBy{Form: "darwin/arm64/metal/1/gpu-from-xpu", Program: "p", Version: "legacy"}
	at := r.clock.Now()
	p := spec("true")
	p.Outputs = map[string]string{"out.json": "out.json"}
	p.FanOut = &contract.FanOut{Pieces: []contract.FanOutPiece{{Key: "a"}, {Key: "b"}}}
	id := r.queue(t, p).ID
	_, err := r.env.q.db.Write(func(tx *store.Tx) error {
		parent, err := tx.Job(id)
		if err != nil {
			return err
		}
		out := legacyFormOutput(r)
		parent.Outputs = contract.FileManifest{}
		for _, c := range parent.Children {
			j, err := tx.Job(c)
			if err != nil {
				return err
			}
			j.State, j.FinishedAt, j.Outputs = contract.StateSucceeded, &at, out
			parent.Outputs[j.Piece+"/out.json"] = out["out.json"]
			if j.Piece == "a" {
				j.RebuiltBy = []contract.RebuiltBy{form}
				parent.RebuiltBy = []contract.RebuiltBy{form}
				parent.RebuiltBy[0].Pieces = []string{"a"}
			}
			if err := tx.PutJob(j); err != nil {
				return err
			}
		}
		parent.State, parent.FinishedAt = contract.StateSucceeded, &at
		return tx.PutJob(parent)
	})
	must(t, err)
	r.restart(t)
	for _, c := range []struct {
		piece, output string
		refused       bool
	}{{"a", "out.json", true}, {"b", "out.json", false}, {"", "a/out.json", true}, {"", "b/out.json", false}} {
		s := forProductionAfter(id, c.piece)
		s.After.Outputs = map[string]string{"in.json": c.output}
		_, err := r.Submit(t.Context(), contract.SubmitRequest{Spec: s})
		if (code(err) == contract.CodeResultRebuilt) != c.refused || !c.refused && err != nil {
			t.Errorf("%+v: %v", c, err)
		}
	}
	_, err = r.env.q.db.Write(func(tx *store.Tx) error {
		return tx.Observe(contract.Observation{Job: id, Work: "work", Variant: form.Form, At: at, Outcome: contract.OutcomePlanned,
			Form: &contract.FormResult{Program: form.Program, Version: form.Version, Refused: "legacy mismatch"}})
	})
	must(t, err)
	r.restart(t)
	reply := r.read(t, id)
	if len(reply.RebuiltBy) != 1 || reply.RebuiltBy[0].Refused != "legacy mismatch" ||
		!strings.Contains(reply.Reason, "result of a") || !strings.Contains(reply.Reason, "legacy mismatch") {
		t.Fatalf("the parent lost the later refusal for piece a: %+v", reply)
	}

}

func legacyFormOutput(r *rig) contract.FileManifest {
	ref := contract.FileRef{SHA256: strings.Repeat("a", 64), SizeBytes: 7}
	r.blobs.have[ref.SHA256] = true
	return contract.FileManifest{"out.json": ref}
}

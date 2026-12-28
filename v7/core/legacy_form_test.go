package core

import (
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

package core

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"mycelium/v7/contract"
	environment "mycelium/v7/env"
	"mycelium/v7/internal/paged"
	"mycelium/v7/plan"
	"mycelium/v7/pour"
	"mycelium/v7/store"
)

// sameQueue writes the paged queue to a plain database, and proves that it
// says what was says about every record.
func sameQueue(t *testing.T, ctx context.Context, was contract.Queue, data *paged.Store, cfg Config) string {
	t.Helper()
	cfg.DB = filepath.Join(t.TempDir(), "queue.db")
	var q *Queue
	must(t, data.Freeze(ctx, func(v *paged.View, _ func() error) error {
		if err := ImportPaged(ctx, cfg.DB, cfg.Clock, v); err != nil {
			return err
		}
		var err error
		if q, err = Open(cfg); err != nil {
			return err
		}
		_, _, err = SameRows(ctx, v, q)
		return errors.Join(err, v.Context().Err())
	}))
	_, err := SameAnswers(ctx, was, q)
	must(t, errors.Join(err, q.Close()))
	return cfg.DB
}

func (r *rig) convert(t *testing.T, ctx context.Context) string {
	t.Helper()
	m := r.Queue.(*Member)
	must(t, m.SetSetting(ctx, custodyModelVersion, []byte("true"))) // the first conversion wrote it
	return sameQueue(t, ctx, m, m.exec.data, r.env.cfg)
}

// move replaces the paged engine with the plain one, as `myce queue move`
// does, and opens it.
func (r *rig) move(t *testing.T) {
	t.Helper()
	path := r.convert(t, t.Context())
	r.closeQueue()
	db, err := store.Open(path, r.clock)
	must(t, err)
	pub, key, err := ed25519.GenerateKey(rand.Reader)
	must(t, err)
	record := contract.QueueMoveRecord{QueueMove: contract.QueueMove{Cluster: r.generation.Cluster, Term: r.generation.Term, Queue: contract.QueueID(db.ID())}, SealKey: pub}
	record.Signature = ed25519.Sign(key, record.SigningBytes())
	_, err = db.Write(func(tx *store.Tx) error { return tx.Put(store.Settings, contract.SettingQueueMove, record) })
	must(t, err)
	must(t, db.Close())
	// The background check of a database just opened may have finished by now.
	must(t, os.WriteFile(path+".checked", nil, 0o600))
	r.env.cfg.DB, r.returned = path, false
	r.open(t)
}

// The move is the same whichever planner is in charge. Each job takes all the
// machine's cores, so either starts one at a time.
func TestMoveToPlainQueue(t *testing.T) {
	t.Parallel()
	for name, planner := range map[string]contract.Planner{"plan": plan.New(), "pour": pour.New()} {
		t.Run(name, func(t *testing.T) { t.Parallel(); moveToPlainQueue(t, planner) })
	}
}

func moveToPlainQueue(t *testing.T, planner contract.Planner) {
	ctx := t.Context()
	e := newEnv(t)
	e.cfg.Variants, e.cfg.Register, e.cfg.Planner = environment.Variants, environment.Register, planner
	r := newRig(t, e, true)
	must(t, r.SetReceiver(ctx, "p", "done", contract.Receiver{URL: "https://example.invalid/hook"}))

	common := contract.FileManifest{}
	for i := range 40 {
		common[fmt.Sprintf("in/%02d", i)] = ref(i + 1)
		e.blobs.add(ref(i + 1))
	}
	e.blobs.add(ref(90), ref(91), ref(92), ref(93))
	s := spec("true")
	s.SubmissionKey, s.Files, s.Needs.CPUCores = "fan", common, 8
	s.Files[piecePrefix+"b/in/00"], s.Files[piecePrefix+"b/own"] = ref(90), ref(91)
	s.FanOut = &contract.FanOut{Pieces: []contract.FanOutPiece{{Key: "a"}, {Key: "b", Args: []string{"-b"}}, {Key: "c"}}}
	s.Outputs = map[string]string{"out": "out/out"}
	fan, err := r.Submit(ctx, contract.SubmitRequest{Spec: s, NotifyTarget: "done"})
	must(t, err)
	next := spec("next")
	next.Needs.CPUCores = 8
	next.After = &contract.PieceDependency{Job: fan.ID}
	next.After.Outputs = map[string]string{"got": "a/out"}
	r.queue(t, next)
	paused := r.queue(t, spec("paused"))
	_, err = r.Pause(ctx, paused.ID, contract.PauseJobRequest{Reason: strings.Repeat("later ", 2000)})
	must(t, err)
	_, err = r.CancelKey(ctx, "p", "never")
	must(t, err)

	w := r.station("m")
	w.report(t)
	r.plan(t)
	first := w.start(t)
	log := func(ref contract.AttemptRef, offset int64, text string) error {
		return r.AppendLogs(ctx, contract.LogBatch{Machine: w.Machine, Session: w.Session, Chunks: []contract.LogChunk{{
			Ref: ref, Span: &contract.LogSpan{Stream: "combined", Offset: offset, Count: int64(len(text)), Data: []byte(text)}}}})
	}
	must(t, log(first, 0, "one\n"))
	w.finish(t, contract.AttemptResult{Ref: first, Success: true, Outputs: contract.FileManifest{"out": ref(92)}})
	w.report(t)
	r.plan(t)
	live := w.start(t)
	w.report(t, running(live))
	must(t, log(live, 0, "two \xff"))
	must(t, log(live, 5, "\xfe three"))

	r.move(t)

	// The worker learns of the move, keeps its attempt and goes on.
	if reply := w.report(t, running(live)); reply.Moved == nil || reply.Moved.Session != w.Session {
		t.Fatalf("numbered round: %+v", reply)
	}
	w.Round, w.TerminalGeneration, w.ControlBytes = 0, "", 0
	report := func(attempts ...contract.AttemptReport) contract.CheckinReply {
		t.Helper()
		reply := w.report(t, attempts...)
		return reply
	}
	w.moved = true
	if reply := report(running(live)); len(reply.Directives) != 0 {
		t.Fatalf("after the move: %+v", reply.Directives)
	}
	if err := log(live, 5, "\xfe three"); code(err) != contract.LogCursorConflict {
		t.Fatalf("repeated log chunk: %v", err)
	}
	must(t, log(live, 12, " four"))
	w.finish(t, contract.AttemptResult{Ref: live, Success: true, Outputs: contract.FileManifest{"out": ref(93)}})
	report()
	r.plan(t)
	last := w.start(t)
	if last.Job == first.Job || last.Job == live.Job {
		t.Fatalf("%s started twice", last.Job)
	}
	w.finish(t, contract.AttemptResult{Ref: last, Success: true, Outputs: contract.FileManifest{"out": ref(93)}})
	if j := r.read(t, fan.ID); j.State != contract.StateSucceeded {
		t.Fatalf("fan-out: %+v", j)
	}
	if again := r.queue(t, s); again.ID != fan.ID {
		t.Fatalf("the submission key ran again as %s", again.ID)
	}
	never := spec("true")
	never.SubmissionKey = "never"
	if j := r.queue(t, never); j.State != contract.StateCancelled {
		t.Fatalf("a cancelled key ran: %s", j.State)
	}
	heads, _, err := r.CompletionHeads(ctx, r.clock.Now().Add(time.Minute))
	must(t, err)
	if len(heads) != 1 {
		t.Fatalf("completion notices: %+v", heads)
	}
	r.restart(t)
	if j := r.read(t, live.Job); j.State != contract.StateSucceeded {
		t.Fatalf("after a restart: %+v", j)
	}
}

// The paged queue also stores its last plan and the workers' latest samples.
// The new one has neither until it serves, so a job that is quiet, stopping
// or has advice must not refuse the move.
func TestMoveIgnoresPlanAndSamples(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	r := newRig(t, newEnv(t), true)
	w, off := r.station("m"), r.station("off")
	off.report(t)
	w.report(t)
	_, err := r.SetHostOff(ctx, contract.HostOff{Machine: "off", Off: true, Reason: "test"})
	must(t, err)
	small := func(name string) contract.Spec {
		s := spec(name)
		s.Needs.CPUCores, s.Needs.HostMemoryGB = 1, 1
		return s
	}
	r.queue(t, small("quiet"))
	r.plan(t)
	quiet := w.start(t)
	r.queue(t, small("stopping"))
	r.plan(t)
	stopping := w.start(t, running(quiet))
	w.Sample.Attempts = []contract.AttemptReading{{Ref: quiet, Quiet: time.Minute}}
	w.report(t, running(quiet), running(stopping))
	pinned := small("pinned")
	pinned.AllowedMachines = []string{"off"}
	waiting := r.queue(t, pinned)
	_, err = r.Pause(ctx, stopping.Job, contract.PauseJobRequest{Reason: "test", Project: "p", Yield: true, ConfirmRestart: true, IfAttempt: &stopping.Attempt})
	must(t, err)
	r.plan(t)
	w.report(t, running(quiet), running(stopping))
	r.plan(t)
	if j := r.read(t, quiet.Job); j.QuietSeconds == 0 {
		t.Fatalf("not quiet: %+v", j)
	}
	if j := r.read(t, stopping.Job); j.State != contract.StateStopping || j.Hold == nil {
		t.Fatalf("not stopping: %+v", j)
	}
	if j := r.read(t, waiting.ID); len(j.VariantAdvice) == 0 {
		t.Fatalf("no advice: %+v", j)
	}
	r.convert(t, ctx)
}

// A move is refused if any row of any table is missing, changed or extra.
func TestSameRowsFindsAnyDamage(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	e := newEnv(t)
	r := newRig(t, e, true)
	must(t, r.SetReceiver(ctx, "p", "done", contract.Receiver{URL: "https://example.invalid/hook"}))
	common := contract.FileManifest{}
	for i := range 40 {
		common[fmt.Sprintf("in/%02d", i)] = ref(i + 1)
		e.blobs.add(ref(i + 1))
	}
	e.blobs.add(ref(92))
	s := spec("true")
	s.SubmissionKey, s.Files, s.Needs.CPUCores = "fan", common, 8 // one at a time
	s.FanOut = &contract.FanOut{Pieces: []contract.FanOutPiece{{Key: "a"}, {Key: "b"}}}
	s.Outputs = map[string]string{"out": "out/out"}
	_, err := r.Submit(ctx, contract.SubmitRequest{Spec: s, NotifyTarget: "done"})
	must(t, err)
	w := r.station("m")
	w.report(t)
	r.plan(t)
	first := w.start(t)
	w.finish(t, contract.AttemptResult{Ref: first, Success: true, Outputs: contract.FileManifest{"out": ref(92)}})
	w.report(t)
	r.plan(t)
	live := w.start(t)
	w.report(t, running(live))
	must(t, r.AppendLogs(ctx, contract.LogBatch{Machine: w.Machine, Session: w.Session, Chunks: []contract.LogChunk{{
		Ref: live, Span: &contract.LogSpan{Stream: "combined", Count: 4, Data: []byte("one\n")}}}}))
	m := r.Queue.(*Member)
	must(t, m.SetSetting(ctx, custodyModelVersion, []byte("true")))
	// The other tables get a row directly.
	base := m.exec.data.Current()
	next := paged.Position{Index: base.Index + 1, Term: base.Term, Sequence: base.Sequence + 1}
	must(t, m.exec.data.Update(ctx, base, next, func(b *paged.Batch) error {
		_, err := store.EditPaged(b, next.Sequence, 1, &paged.Cursor{}, func(tx *store.PagedTx) (bool, error) {
			row := []byte(`{"at":"2026-01-01T00:00:00Z","n":1}`)
			_, err := tx.Append(store.CapacityMisses, int64(len(row)), bytes.NewReader(row), int64(1))
			if _, oerr := tx.Append(store.Observations, int64(len(row)), bytes.NewReader(row), int64(1)); oerr != nil {
				err = errors.Join(err, oerr)
			}
			// All but the first of these files still have a later time to record.
			for i := range 45 {
				f := store.File{FileRef: ref(200 + i), Seen: r.clock.Now()}
				err = errors.Join(err, writeRow(tx, store.Files, f.SHA256, f, f.Seen.UnixNano()))
				if f.Seen = f.Seen.Add(time.Hour); i > 0 {
					err = errors.Join(err, putJSON(b, maintenanceKey(sweepItems, uint64(i)), sweepItem{File: f}))
				}
			}
			return true, errors.Join(err,
				writeRow(tx, store.Policies, "current", map[string]any{"revision": 1}),
				writeRow(tx, store.Usage, "u", map[string]any{"n": 1}),
				writeRow(tx, store.Parity, "k", map[string]any{"key": "k"}),
				writeRow(tx, store.Extensions, "x", map[string]any{"name": "x", "digest": "x"}),
				writeRow(tx, store.SubmissionDeliveries, "s", contract.SubmissionDelivery{Payload: contract.SubmissionWebhook{ID: "s", Project: "p"}, ReceiverName: "done"}),
				writeRow(tx, store.CompletionDeliveries, live.Job, contract.WebhookOutcome{}, "p/done", "1970-01-01T00:00:01"))
		})
		return err
	}))

	// The later rows take each other's old numbers in some imports.
	for range 10 {
		sameQueue(t, ctx, m, m.exec.data, e.cfg)
	}

	whole := filepath.Join(t.TempDir(), "whole.db")
	must(t, m.exec.data.Freeze(ctx, func(v *paged.View, _ func() error) error {
		if err := ImportPaged(ctx, whole, r.clock, v); err != nil {
			return err
		}
		db, err := store.Open(whole, r.clock) // registers the checksums
		if err != nil {
			return err
		}
		defer db.Close()
		raw, err := sql.Open("sqlite", whole)
		if err != nil {
			return err
		}
		defer raw.Close()

		// try damages a copy, which must then fail to open or to compare.
		try := func(damage string, args ...any) error {
			cfg := e.cfg
			cfg.DB = filepath.Join(t.TempDir(), "queue.db")
			if _, err := raw.Exec("VACUUM INTO ?", cfg.DB); err != nil {
				return err
			}
			if damage != "" {
				db, err := sql.Open("sqlite", cfg.DB)
				if err != nil {
					return err
				}
				done, err := db.Exec(damage, args...)
				if err := errors.Join(err, db.Close()); err != nil {
					return fmt.Errorf("%s: %w", damage, err)
				}
				if n, _ := done.RowsAffected(); n == 0 && !strings.HasPrefix(damage, "CREATE") {
					return fmt.Errorf("%s: changed nothing", damage)
				}
			}
			q, err := Open(cfg)
			if err == nil {
				_, _, err = SameRows(ctx, v, q)
				err = errors.Join(err, q.Close())
			}
			if damage == "" {
				return err
			}
			if err == nil {
				t.Errorf("not noticed: %s %.80q", damage, args)
			}
			return nil
		}
		if err := try(""); err != nil {
			return err
		}
		errs := []error{
			try("CREATE TABLE surprise(id TEXT)"),
			try("UPDATE meta SET value=value-1 WHERE key='seq'"),
			try("DELETE FROM meta WHERE key='seq'"),
			try("DELETE FROM manifests"),
			try("UPDATE manifests SET data=json_remove(data,'$.\"in/00\"')"),
			try("INSERT INTO manifests(id,data) VALUES('unused','{}')"),
			try("INSERT INTO changes(seq,n,at,tbl,id,op) VALUES(1,0,1,'jobs','x','put')"),
			try("INSERT INTO receipts(id,data) VALUES('x','{}')"),
			try("INSERT INTO migration_journal(seq,batch) VALUES(1,'x')"),
			try("INSERT INTO migration_pins(id,applied) VALUES('x',1)"),
		}
		for _, table := range store.PagedTables() {
			rows, err := raw.Query("SELECT * FROM " + table + " LIMIT 1")
			if err != nil {
				return err
			}
			names, err := rows.Columns()
			values, dest := make([]any, len(names)), make([]any, len(names))
			for i := range values {
				dest[i] = &values[i]
			}
			if !rows.Next() {
				t.Errorf("%s has no row to damage", table)
				rows.Close()
				continue
			}
			if err := errors.Join(err, rows.Scan(dest...), rows.Close()); err != nil {
				return err
			}
			where := " WHERE " + names[0] + "=?"
			errs = append(errs, try("DELETE FROM "+table+where, values[0]))
			if names[0] == "n" {
				errs = append(errs, try("UPDATE sqlite_sequence SET seq=seq+1 WHERE name=?", table))
			}
			for i, name := range names {
				switch value := values[i].(type) {
				case string:
					errs = append(errs, try("UPDATE "+table+" SET "+name+"=?"+where, value+"x", values[0]))
				case int64:
					errs = append(errs, try("UPDATE "+table+" SET "+name+"=?"+where, value+1000, values[0]))
				case []byte:
					if name != "data" { // the checksum follows
						continue
					}
					var fields map[string]any
					if json.Unmarshal(value, &fields) != nil {
						errs = append(errs, try("UPDATE "+table+" SET data='\"other\"'"+where, values[0]))
					}
					for field, value := range fields {
						at := `$."` + field + `"`
						errs = append(errs, try("UPDATE "+table+" SET data=json_remove(data,?)"+where, at, values[0]))
						switch value := value.(type) {
						case float64:
							errs = append(errs, try("UPDATE "+table+" SET data=json_set(data,?,?)"+where, at, int64(value)+1, values[0]))
						case string:
							errs = append(errs, try("UPDATE "+table+" SET data=json_set(data,?,?)"+where, at, value+"x", values[0]))
						}
					}
				}
			}
		}
		return errors.Join(errs...)
	}))
}

// An older registration holds its files once, beside its environments.
func TestOpenRestoresExtensionFiles(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	x := contract.Extension{Name: "tool", Version: "1", Digest: "old", Files: map[string][]byte{"env/uv.lock": []byte("lock"), "env/pyproject.toml": []byte("project")},
		Variants: []contract.ExtensionVariant{{Environments: map[string]contract.EnvironmentRecipe{"main": {Backend: "uv", LockFile: "env/uv.lock"}}}}}
	must(t, e.q.write(func(tx *store.Tx) error {
		return tx.Put(store.Extensions, x.Digest, store.RegisteredExtension{Extension: x, RegistrationOrder: 1})
	}))
	must(t, e.q.Close())
	e.open()
	got, err := e.q.Extension(t.Context(), x.Digest)
	must(t, err)
	if files := got.Variants[0].Environments["main"].Files; string(files["uv.lock"]) != "lock" {
		t.Fatalf("the environment has %d files", len(files))
	}
}

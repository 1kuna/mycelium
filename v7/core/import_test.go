package core

import (
	"crypto/ed25519"
	"crypto/rand"
	"encoding/json"
	"fmt"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"mycelium/v7/contract"
	environment "mycelium/v7/env"
	"mycelium/v7/internal/paged"
	"mycelium/v7/store"
)

// answers is everything the public reads say about each job.
func (r *rig) answers(t *testing.T, ids []string) map[string]string {
	t.Helper()
	out := map[string]string{}
	add := func(name string, value any, err error) {
		must(t, err)
		data, err := json.MarshalIndent(value, "", " ")
		must(t, err)
		out[name] = string(data)
	}
	for _, id := range ids {
		j, err := r.Job(t.Context(), id)
		j.Portability = nil // from the current plan, like why a job waits
		if j.State == contract.StateQueued || j.State == contract.StateRunning {
			j.Reason, j.Hold, j.PieceHolds, j.Next = "", nil, nil, ""
		}
		add("job "+id, j, err)
		logs, err := r.Logs(t.Context(), id, 0)
		add("logs "+id, logs, err)
		page, err := r.Ledger(t.Context(), id, 0, -1, 1000)
		add("ledger "+id, page, err)
	}
	policy, _, err := r.Policy(t.Context())
	add("policy", policy, err)
	return out
}

// move replaces the paged engine with the plain one, as `myce queue move`
// does, and opens it.
func (r *rig) move(t *testing.T) {
	t.Helper()
	m := r.Queue.(*Member)
	path := filepath.Join(t.TempDir(), "queue.db")
	must(t, m.exec.data.Freeze(t.Context(), func(v *paged.View, _ func() error) error {
		return ImportPaged(t.Context(), path, r.clock, v)
	}))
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
	r.env.cfg.DB, r.returned = path, false
	r.open(t)
}

func TestMoveToPlainQueue(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	e := newEnv(t)
	e.cfg.Variants, e.cfg.Register = environment.Variants, environment.Register
	r := newRig(t, e, true)
	must(t, r.SetSetting(ctx, custodyModelVersion, []byte("true"))) // the first conversion brought it
	must(t, r.SetReceiver(ctx, "p", "done", contract.Receiver{URL: "https://example.invalid/hook"}))

	common := contract.FileManifest{}
	for i := range 40 {
		common[fmt.Sprintf("in/%02d", i)] = ref(i + 1)
		e.blobs.add(ref(i + 1))
	}
	e.blobs.add(ref(90), ref(91), ref(92), ref(93))
	s := spec("true")
	s.SubmissionKey, s.Files = "fan", common
	s.Files[piecePrefix+"b/in/00"], s.Files[piecePrefix+"b/own"] = ref(90), ref(91)
	s.FanOut = &contract.FanOut{Pieces: []contract.FanOutPiece{{Key: "a"}, {Key: "b", Args: []string{"-b"}}, {Key: "c"}}}
	s.Outputs = map[string]string{"out": "out/out"}
	fan, err := r.Submit(ctx, contract.SubmitRequest{Spec: s, NotifyTarget: "done"})
	must(t, err)
	next := spec("next")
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

	var ids []string
	must(t, r.Queue.(*Member).exec.data.Read(ctx, func(v *paged.View) error {
		return planRows(v, store.Jobs, func(v *paged.View, row int64) error {
			id, err := deliveryColumn(v, store.Jobs, row, "id")
			ids = append(ids, id)
			return err
		})
	}))
	if len(ids) != 6 {
		t.Fatalf("%d jobs", len(ids))
	}
	before := r.answers(t, ids)
	r.move(t)
	for name, got := range r.answers(t, ids) {
		is, was := strings.Split(got, "\n"), strings.Split(before[name], "\n")
		for i := range max(len(is), len(was)) {
			if i >= len(is) || i >= len(was) || is[i] != was[i] {
				t.Errorf("%s line %d changed to %q from %q", name, i, is[i:min(i+4, len(is))], was[i:min(i+4, len(was))])
				break
			}
		}
	}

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

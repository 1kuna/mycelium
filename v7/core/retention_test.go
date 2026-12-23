package core

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/internal/command"
	"mycelium/v7/internal/paged"
	"mycelium/v7/learn"
	"mycelium/v7/store"
)

// Paged members expire the same records as the standalone queue, in
// bounded decisions: the finished job with its attempt, logs and
// observation goes; the recent and live jobs and the learning stay.
// A removal cut short by a decision's budget resumes in the next one, and
// a cancel succeeds between any two decisions.
func TestCommandRecordRetention(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	// Imported observations are not in time order: a young row leads.
	young := contract.Observation{Machine: "m2", At: e.clock.Now().Add(RecordRetention + time.Hour), Outcome: contract.OutcomeAccepted, Work: "w", Run: time.Minute}
	_, err := e.q.db.Write(func(tx *store.Tx) error {
		_, err := tx.Append(store.Observations, young, young.At.UnixNano())
		return err
	})
	must(t, err)
	split := spec("split")
	split.FanOut = &contract.FanOut{Pieces: []contract.FanOutPiece{{Key: "a"}, {Key: "b"}, {Key: "c"}}}
	family := e.submit(split)
	_, err = e.q.Cancel(e.ctx, family.ID)
	must(t, err)
	gone := append([]string{family.ID}, family.FanOut.Children...)
	var done contract.Job
	for range 5 {
		done = e.submit(spec("x"))
		ran := e.start("m1", "s1")
		must(t, e.complete("m1", "s1", ran, true, contract.OutcomeAccepted, nil))
		e.checkin("m1", "s1")
		e.checkin("m1", "s1")
		gone = append(gone, done.ID)
	}
	at := *e.stored(done.ID).FinishedAt
	_, err = e.q.db.Write(func(tx *store.Tx) error {
		for range 3 * pruneDecision {
			if _, err := tx.Append(store.Logs, store.LogRow{Job: done.ID, At: at, Text: "line"}, done.ID, at.UnixNano()); err != nil {
				return err
			}
		}
		return nil
	})
	must(t, err)
	e.clock.Advance(time.Hour)
	recent := e.submit(spec("y"))
	_, err = e.q.Cancel(e.ctx, recent.ID)
	must(t, err)
	live := e.submit(spec("z"))
	var spare []string
	for range 64 {
		spare = append(spare, e.submit(spec("z")).ID)
	}
	e.clock.Advance(RecordRetention - 30*time.Minute)
	r, _, _ := migrateCommands(t, e)
	cutoff := e.clock.Now().Add(-RecordRetention).UnixNano()
	decisions := 0
	// A second pass must not fold an observation twice.
	for range 2 {
		for _, phase := range pruneOrder {
			var next uint64
			for {
				got := applyEvent(t, r, command.Event{Op: command.Prune, Phase: phase, Cutoff: cutoff, Ordinal: next}, testChoices(r))
				decisions++
				var res pruneResult
				must(t, json.Unmarshal(got.Result, &res))
				if res.Removed > pruneDecision {
					t.Fatalf("phase %d removed %d in one decision", phase, res.Removed)
				}
				if phase == pruneDetached && len(spare) > 0 {
					f := testChoices(r)
					f.Clock = e.clock.Now().UnixNano()
					jobCommandAt(t, r, command.Request{Op: command.Cancel, First: spare[0]}, nil, f)
					spare = spare[1:]
				}
				if phase == pruneDetached || phase == pruneObservations {
					if next = res.Next; next == 0 {
						break
					}
				} else if res.Removed == 0 {
					break
				}
			}
		}
	}
	if decisions < 4 {
		t.Fatalf("%d decisions: the logs alone need several", decisions)
	}
	must(t, r.data.Read(e.ctx, func(v *paged.View) error {
		kept := map[string]bool{recent.ID: true, live.ID: true}
		for _, id := range gone {
			kept[id] = false
		}
		for id, want := range kept {
			_, err := store.PagedData(v, store.Jobs, id)
			if found := err == nil; found != want || err != nil && !errors.Is(err, paged.ErrMissing) {
				t.Errorf("job %s kept %v, want %v (%v)", id, found, want, err)
			}
		}
		for _, table := range []string{store.Attempts, store.Logs, store.Ledger} {
			n, err := firstRow(v, table, "job", done.ID)
			if err != nil || n != 0 {
				t.Errorf("%s row %d of the expired job remains (%v)", table, n, err)
			}
		}
		n, more, err := store.NextRow(v, store.Observations, paged.Key{})
		if err != nil || !more {
			t.Fatalf("young observation gone: %v", err)
		}
		if _, more, err := store.NextRow(v, store.Observations, store.AfterRow(store.Observations, n)); err != nil || more {
			t.Errorf("expired observation kept: %v", err)
		}
		var state learn.State
		if _, err := pagedRow(v, store.Settings, learnedSetting, &state); err != nil || state.Folded != 5 {
			t.Errorf("learned state folded %d (%v)", state.Folded, err)
		}
		return nil
	}))
}

func TestDetachedSharedInput(t *testing.T) {
	t.Parallel()
	t.Run("native", func(t *testing.T) { checkDetachedSharedInput(t, false) })
	t.Run("imported", func(t *testing.T) { checkDetachedSharedInput(t, true) })
}

func TestDetachedNativeFamilyPayloads(t *testing.T) {
	t.Parallel()
	env := newEnv(t)
	e, _, _ := migrateCommands(t, env)
	now := t0
	choices := func() command.Facts {
		f := workerChoices(e, 2)
		f.Clock, f.Arrival = now.UnixNano(), now.UnixNano()
		return f
	}
	submit := func(s contract.Spec) string {
		got, _ := jobCommandAt(t, e, command.Request{Op: command.Submit}, s, choices())
		var id string
		must(t, json.Unmarshal(got.Result, &id))
		return id
	}
	s := spec("split")
	s.SubmissionKey = "native-family"
	s.FanOut = &contract.FanOut{Pieces: []contract.FanOutPiece{{Key: "one"}}}
	s.Files = contract.FileManifest{"shared": ref(7), piecePrefix + "one/shared": ref(8)}
	s.SharedInputs = map[string]contract.SharedInput{"data": {NAS: "archive", Manifest: contract.FileManifest{"input": ref(6)}}}
	s.Outputs = map[string]string{"out": "out"}
	parent := submit(s)
	round := workerRound(1)
	round.ControlBytes, round.SetupPermits = contract.ControlBytes, 1
	check := func() contract.CheckinReply {
		round.Sample.At = now
		got, root, err := workerCommandAt(t, e, command.Checkin, round, choices())
		must(t, err)
		var reply contract.CheckinReply
		must(t, e.data.Read(t.Context(), func(v *paged.View) error {
			var err error
			reply, err = got.checkinReply(v, contract.CheckinBinding{Cluster: "test", Term: 2}, root)
			return err
		}))
		round.Round++
		round.Sample.Sequence++
		return reply
	}
	check()
	applyEvent(t, e, command.Event{Op: command.Plan}, choices())
	round.Staged = check().Offers
	if len(round.Staged) != 1 {
		t.Fatalf("expected one staged piece, got %d", len(round.Staged))
	}
	start := find(check(), contract.ActStart)
	if start == nil {
		t.Fatal("piece did not start")
	}
	code := 0
	out := ref(9)
	_, _, err := workerCommandAt(t, e, command.Complete, contract.AttemptResult{
		Ref: start.Ref, Machine: round.Machine, Session: round.Session, Released: true,
		Success: true, ExitCode: &code, Outcome: contract.OutcomeAccepted, Outputs: contract.FileManifest{"out": out},
	}, choices())
	must(t, err)
	drainFileRenewals(t, e)
	consumerSpec := spec("consume")
	consumerSpec.After = &contract.PieceDependency{Job: parent, Outputs: map[string]string{"input": "one/out"}}
	consumer := submit(consumerSpec)
	otherSpec := spec("other")
	otherSpec.Files = contract.FileManifest{"distinct": ref(10)}
	other := submit(otherSpec)

	var ranges []paged.Key
	must(t, e.data.Read(t.Context(), func(v *paged.View) error {
		p, err := loadJob(v, parent)
		if err != nil {
			return err
		}
		child, err := loadJob(v, start.Ref.Job)
		if err != nil {
			return err
		}
		if p.State != contract.StateSucceeded || p.SpecRef == 0 || child.SpecRef != p.SpecRef ||
			p.OutputRef != p.SpecRef || p.Outputs["one/out"] != out || child.Outputs["out"] != out {
			t.Fatal("missing native family spec or accepted outputs")
		}
		ranges = []paged.Key{
			{Space: paged.JobSpec, Owner: p.SpecRef}, {Space: paged.Manifest, Owner: p.SpecRef},
			{Space: paged.SharedInput, Owner: p.SpecRef},
			{Space: paged.Shadow, Owner: p.SpecRef}, {Space: paged.LaunchFiles, Owner: p.SpecRef},
			{Space: paged.Output, Owner: p.OutputRef}, {Space: paged.Name, Owner: p.OutputRef},
			{Space: paged.Output, Owner: child.OutputRef}, {Space: paged.Name, Owner: child.OutputRef},
		}
		return nil
	}))
	checkRanges := func(present bool) {
		must(t, e.data.Read(t.Context(), func(v *paged.View) error {
			for _, key := range ranges {
				entry, err := v.Seek(key)
				if err != nil && err != io.EOF {
					return err
				}
				if found := entry.Space == key.Space && entry.Owner == key.Owner; found != present {
					t.Errorf("range %v present=%t, wanted %t", key, found, present)
				}
			}
			live, err := loadJob(v, other)
			if err != nil {
				return err
			}
			count := 0
			err = live.streamFiles(v, func(name string, got contract.FileRef) error {
				if name != "distinct" || got != ref(10) {
					t.Fatalf("unrelated retained input %q: %v", name, got)
				}
				count++
				return nil
			})
			if count != 1 {
				t.Errorf("unrelated retained manifest contains %d files, want 1", count)
			}
			return err
		}))
	}
	now = now.Add(RecordRetention + time.Hour)
	drainExpired(t, e)
	checkRanges(true)
	jobCommandAt(t, e, command.Request{Op: command.Cancel, First: consumer}, nil, choices())
	drainFileRenewals(t, e)
	drainExpired(t, e)
	checkRanges(false)
}

func checkDetachedSharedInput(t *testing.T, imported bool) (*executor, command.Event) {
	e := newEnv(t)
	protected := e.submit(spec("protected"))
	expired := e.submit(spec("expired"))
	for _, id := range []string{protected.ID, expired.ID} {
		_, err := e.q.Cancel(e.ctx, id)
		must(t, err)
	}
	e.clock.Advance(RecordRetention + time.Hour)
	s := spec("live")
	s.Supersedes = protected.ID
	s.FanOut = &contract.FanOut{}
	for i := range 128 {
		s.FanOut.Pieces = append(s.FanOut.Pieces, contract.FanOutPiece{Key: fmt.Sprintf("piece-%d", i)})
	}
	files := contract.FileManifest{}
	// A multi-page manifest makes an accidental payload read observable
	// in either storage layout.
	const pathBytes = 8 << 10
	const entries = 4 * paged.PageSize / pathBytes
	suffix := strings.Repeat("x", pathBytes)
	for i := range entries {
		files[fmt.Sprintf("%04d/%s", i, suffix)] = ref(i + 1)
	}
	s.SharedInputs = map[string]contract.SharedInput{"data": {NAS: "archive", Manifest: files}}
	var live string
	if imported {
		live = e.submit(s).ID
	}
	r, _, _ := migrateCommands(t, e)
	startPrime := time.Now()
	t.Logf("initial index %s", time.Since(startPrime))
	if !imported {
		got, _ := jobCommandAt(t, r, command.Request{Op: command.Submit}, s, workerChoices(r, 2))
		must(t, json.Unmarshal(got.Result, &live))
	}
	// Each live row contributes the eight-byte lookup value and three
	// SHA-256 links. Neither import layout nor input size may add reads.
	var meter paged.ReadMeter
	must(t, r.data.ReadControl(meter.Context(t.Context()), func(v *paged.View) error {
		named, err := liveReferences(v)
		if err == nil && !named[linkDigest(protected.ID)] {
			t.Fatal("missing supersession target")
		}
		return err
	}))
	const referenceBytes = (128 + 1) * (8 + 3*32)
	if copied := meter.Bytes.Load(); copied != referenceBytes {
		t.Fatalf("reference scan copied %d bytes, want %d", copied, referenceBytes)
	}
	a := adminCommand{event: command.Event{Op: command.Prune, Phase: pruneDetached, Cutoff: e.clock.Now().Add(-RecordRetention).UnixNano()}}
	start := time.Now()
	must(t, a.preparePrune(t.Context(), r, r.data.Current()))
	t.Logf("128 pieces, %d shared entries, expiry preparation %s", entries, time.Since(start))
	family := a.value.(*jobExpiry).family
	if len(family) != 1 || a.value.(*jobExpiry).root.ID != expired.ID {
		t.Fatal("lost live supersession reference or failed to detach unrelated job")
	}
	must(t, r.data.Read(t.Context(), func(v *paged.View) error {
		j, err := loadControl(v, live)
		if err != nil {
			return err
		}
		if len(j.Children) != 128 || j.SpecRef == 0 {
			t.Fatal("missing external family spec")
		}
		for _, id := range append(j.Children, live) {
			key, err := store.PagedData(v, store.Jobs, id)
			if err != nil {
				return err
			}
			links, err := readLinks(v, store.RowNumber(key))
			if err != nil {
				return err
			}
			if string(links[2][:]) != linkDigest(protected.ID) {
				t.Fatal("lost supersession link")
			}
		}
		return nil
	}))
	return r, a.event
}

// The executor may replace or clear a pointer before the job expires.
// Exercise every immutable payload namespace, then clear the current
// pointers. Only the publication index can still find these allocations.
func TestDetachedOwners(t *testing.T) {
	t.Parallel()
	r, _, _ := migrateCommands(t, newEnv(t))
	got, _ := jobCommandAt(t, r, command.Request{Op: command.Submit}, spec("ledger"), workerChoices(r, 2))
	var id string
	must(t, json.Unmarshal(got.Result, &id))
	jobCommandAt(t, r, command.Request{Op: command.Cancel, First: id}, nil, workerChoices(r, 2))
	base := r.data.Current()
	next := base.Position
	next.Index++
	next.Sequence++
	var keys []paged.Key
	var independent paged.Key
	must(t, r.data.Update(t.Context(), base, next, func(b *paged.Batch) error {
		_, err := store.EditPaged(b, next.Sequence, t0.UnixNano(), &paged.Cursor{}, func(tx *store.PagedTx) (bool, error) {
			data, err := store.PagedData(b.View(), store.Jobs, id)
			if err != nil {
				return false, err
			}
			independent = store.DeliveryPrefix(store.RowNumber(data))
			if err := putJSON(b, independent, "unrelated"); err != nil {
				return false, err
			}
			seq := next.Sequence
			j := pagedJob{Job: store.Job{ID: id}, SpecRef: seq, OutputRef: seq, CheckpointRef: seq, DependencyRef: seq, PauseRef: seq, FamilyRef: seq, TargetRef: seq, ProjectRef: seq}
			step := jobStep{v: b.View(), tx: tx, f: command.Facts{Sequence: seq - 1}}
			if err := step.recordPayloads(&j); err != nil {
				return false, err
			}
			for space := paged.Configuration; space <= paged.Maintenance; space++ {
				owner := seq
				switch space {
				case paged.History, paged.Piece:
					owner = data.Seq
				case paged.Configuration, paged.Fact, paged.Receipt, paged.Fence, paged.Event, paged.Log, paged.Counter, paged.Column, paged.Lookup, paged.Delivery, paged.Receiver, paged.Fragment, paged.Work, paged.RetiredSession, paged.Extension, paged.Demand, paged.DemandMember, paged.Expiry, paged.Maintenance:
					continue
				case paged.Attempt, paged.Worker:
					continue // exercised by the staged worker cycles
				}
				key := paged.Key{Space: space, Owner: owner, Seq: 9, Ordinal: 7}
				keys = append(keys, key)
				if err := putJSON(b, key, "owned"); err != nil {
					return false, err
				}
			}
			return true, nil
		})
		return err
	}))
	event := command.Event{Op: command.Prune, Phase: pruneDetached, Cutoff: t0.Add(time.Hour).UnixNano()}
	for {
		got := applyEvent(t, r, event, workerChoices(r, 2))
		var out pruneResult
		must(t, json.Unmarshal(got.Result, &out))
		event.Ordinal = out.Next
		if out.Next == 0 {
			break
		}
	}
	must(t, r.data.Read(t.Context(), func(v *paged.View) error {
		for _, key := range keys {
			if err := v.Copy(key, io.Discard); !errors.Is(err, paged.ErrMissing) {
				t.Fatalf("owned payload survived: %v %v", key, err)
			}
		}
		var payload string
		if err := readJSON(v, independent, &payload); err != nil || payload != "unrelated" {
			t.Fatalf("delivery damaged: %q %v", payload, err)
		}
		return v.Verify()
	}))
}

// Restore every committed intermediate state into a new owner.
func TestDetachedRecovery(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	s := spec("accepted")
	s.Outputs = map[string]string{"out": "out"}
	s.SubmissionKey = "key"
	old := e.submit(s)
	ran := e.start("m", "s")
	e.blobs.add(ref(7))
	code := 0
	result := contract.AttemptResult{Ref: ran, Machine: "m", Session: "s", Success: true, ExitCode: &code, Outcome: contract.OutcomeAccepted, Released: true, Run: time.Minute, Outputs: contract.FileManifest{"out": ref(7)}}
	must(t, e.q.Complete(e.ctx, result))
	e.checkin("m", "s")
	e.checkin("m", "s")
	_, err := e.q.db.Write(func(tx *store.Tx) error {
		// Multiple migrated attempts exercise cleanup of separate source rows.
		var a store.Attempt
		if _, err := tx.Get(store.Attempts, store.AttemptID(ran), &a); err != nil {
			return err
		}
		for range 2 {
			a.Ref.Attempt++
			if err := tx.PutAttempt(&a); err != nil {
				return err
			}
		}
		for range 3 * pruneDecision {
			if _, err := tx.Append(store.Logs, store.LogRow{Job: old.ID, At: t0, Text: "line"}, old.ID, t0.UnixNano()); err != nil {
				return err
			}
		}
		return nil
	})
	must(t, err)
	split := spec("split")
	split.FanOut = &contract.FanOut{Pieces: []contract.FanOutPiece{{Key: "a"}, {Key: "b"}}}
	// Keep background planning from granting a piece between submission
	// and cancellation. The accepted attempt is the only old observation.
	split.Needs.Tools = []string{"absent"}
	expired := e.submit(split)
	_, err = e.q.Cancel(e.ctx, expired.ID)
	must(t, err)
	e.clock.Advance(RecordRetention + time.Hour)
	keep := spec("keep")
	keep.Outputs = s.Outputs
	recent := e.submit(keep)
	active := e.start("m", "s")
	e.blobs.add(ref(9))
	retry := result
	retry.Ref = active
	retry.Outputs = contract.FileManifest{"out": ref(9)}
	family := e.submit(split)
	legacyReceipt := completePrefix + store.AttemptID(ran)
	batch, _, err := e.q.db.Prepare(store.Operation{ID: legacyReceipt}, func(*store.Tx) ([]byte, error) { return nil, nil })
	must(t, err)
	_, err = e.q.db.ApplyBatch(batch)
	must(t, err)
	r, _, _ := migrateCommands(t, e)
	must(t, r.data.Read(e.ctx, func(v *paged.View) error {
		_, err := store.PagedData(v, "receipts", legacyReceipt)
		return err
	}))
	term := uint64(2)
	choices := func() command.Facts {
		f := workerChoices(r, term)
		f.Clock = e.clock.Now().UnixNano()
		return f
	}
	_, _, err = workerCommandAt(t, r, command.Complete, retry, choices())
	must(t, err)
	drainFileRenewals(t, r)
	cutoff := e.clock.Now().Add(-RecordRetention).UnixNano()
	prune := func(phase, next uint64) pruneResult {
		receipt := applyEvent(t, r, command.Event{Op: command.Prune, Phase: phase, Cutoff: cutoff, Ordinal: next}, choices())
		var out pruneResult
		must(t, json.Unmarshal(receipt.Result, &out))
		return out
	}
	prune(pruneObservations, 0)
	var next uint64
	interruptions := 0
	for {
		out := prune(pruneDetached, next)
		prior := r
		r = planCopy(t, prior)
		must(t, prior.data.Close())
		term++
		interruptions++
		before := r.data.Current()
		_, changed, err := workerCommandAt(t, r, command.Complete, result, choices())
		if !errors.Is(err, contract.ErrStale) || changed != nil {
			t.Fatalf("expired attempt accepted: %v", err)
		}
		_, changed, err = workerCommandAt(t, r, command.Complete, retry, choices())
		must(t, err)
		if changed != nil || r.data.Current() != before {
			t.Fatal("completion retry committed twice")
		}
		jobCommandAt(t, r, command.Request{Op: command.Cancel, First: family.ID}, nil, choices())
		must(t, r.data.Read(e.ctx, func(v *paged.View) error {
			if err := v.Verify(); err != nil {
				return err
			}
			if _, err := loadControl(v, old.ID); !errors.Is(err, paged.ErrMissing) {
				t.Fatalf("expired job visible: %v", err)
			}
			if _, ok, err := readCustodyAttempt(v, ran); err != nil || ok {
				t.Fatalf("expired attempt visible: %v", err)
			}
			kept, err := loadJob(v, recent.ID)
			if err != nil {
				return err
			}
			if kept.Outputs["out"] != ref(9) {
				t.Fatal("lost accepted digest")
			}
			a, ok, err := readCustodyAttempt(v, active)
			if err != nil || !ok || !a.Released {
				t.Fatalf("lost release: %v", err)
			}
			var learned learn.State
			if _, err := pagedRow(v, store.Settings, learnedSetting, &learned); err != nil || learned.Folded != 1 {
				t.Fatalf("folded %d: %v", learned.Folded, err)
			}
			_, err = loadJob(v, expired.ID)
			if err != nil && !errors.Is(err, paged.ErrMissing) {
				return err
			}
			detached := err != nil
			for _, child := range expired.FanOut.Children {
				_, err := loadJob(v, child)
				if errors.Is(err, paged.ErrMissing) != detached || !detached && err != nil {
					t.Fatalf("partial family: %v", err)
				}
			}
			for _, id := range append([]string{family.ID}, family.FanOut.Children...) {
				j, err := loadJob(v, id)
				if err != nil || !j.State.Terminal() {
					t.Fatalf("incomplete cancel %s: %v", id, err)
				}
			}
			return nil
		}))
		if out.Next == 0 {
			break
		}
		// Simulate losing the reply and the caller's scan position once.
		next = out.Next
		if interruptions == 1 {
			next = 0
		}
	}
	if interruptions < 4 {
		t.Fatalf("only %d boundaries", interruptions)
	}
	must(t, r.data.Read(e.ctx, func(v *paged.View) error {
		_, err := store.PagedData(v, "receipts", legacyReceipt)
		if !errors.Is(err, paged.ErrMissing) {
			t.Fatalf("imported completion receipt survived cleanup: %v", err)
		}
		return nil
	}))
	t.Logf("restored %d successive expiry decisions", interruptions)
}

func TestDetachedFamilyBatches(t *testing.T) {
	t.Parallel()
	env := newEnv(t)
	s := spec("large-family")
	s.SubmissionKey = "family-key"
	s.FanOut = &contract.FanOut{}
	// Leave physical rows for a partial batch after both cursor resets.
	for i := range 2 * pruneDecision {
		s.FanOut.Pieces = append(s.FanOut.Pieces, contract.FanOutPiece{Key: fmt.Sprint(i)})
	}
	family := env.submit(s)
	ids := append([]string{family.ID}, family.FanOut.Children...)
	_, err := env.q.Cancel(env.ctx, family.ID)
	must(t, err)
	env.clock.Advance(RecordRetention + time.Hour)
	e, _, _ := migrateCommands(t, env)
	must(t, e.ensureRetention(t.Context()))
	event := command.Event{Op: command.Prune, Phase: pruneDetached, Cutoff: env.clock.Now().Add(-RecordRetention).UnixNano()}
	prune := func() {
		t.Helper()
		receipt := applyEvent(t, e, event, workerChoices(e, 2))
		var result pruneResult
		must(t, json.Unmarshal(receipt.Result, &result))
		event.Ordinal = result.Next
	}
	var rows []int64
	countPhysical := func(v *paged.View) int {
		t.Helper()
		var count int
		for _, row := range rows {
			key := store.Column(store.Jobs, row, "id")
			rec, err := v.Seek(key)
			if err != io.EOF {
				must(t, err)
				if rec.Key == key {
					count++
				}
			}
		}
		return count
	}
	must(t, e.data.Read(t.Context(), func(old *paged.View) error {
		for _, id := range ids {
			key, err := store.PagedData(old, store.Jobs, id)
			must(t, err)
			rows = append(rows, store.RowNumber(key))
		}
		prune()
		image := e.retention.image.Load()
		for _, id := range ids {
			if image.byID[id] != 0 || len(image.byJob[id]) != 0 {
				t.Fatalf("retention image still owns %s", id)
			}
		}
		must(t, e.data.Read(t.Context(), func(v *paged.View) error {
			if got := countPhysical(v); got != len(ids) {
				t.Fatalf("logical detachment retired %d physical rows", len(ids)-got)
			}
			for _, id := range ids {
				if _, err := loadControl(v, id); !errors.Is(err, paged.ErrMissing) {
					t.Fatalf("logical detachment left %s visible: %v", id, err)
				}
			}
			if _, err := store.PagedData(v, store.Submissions, store.SubmissionID(s.Project, s.SubmissionKey)); !errors.Is(err, paged.ErrMissing) {
				t.Fatalf("logical detachment left submission binding visible: %v", err)
			}
			return nil
		}))
		// The prior reader retains the entire family and its original keys.
		for _, id := range ids {
			if _, err := loadControl(old, id); err != nil {
				return err
			}
		}
		return nil
	}))
	m := readMember(t, env, e)
	for _, id := range []string{ids[0], ids[len(ids)-1]} {
		if _, err := m.Job(t.Context(), id); err == nil {
			t.Fatalf("Job returned detached member %s", id)
		}
		if _, err := m.Logs(t.Context(), id, 0); err == nil {
			t.Fatalf("Logs returned detached member %s", id)
		}
		if _, err := m.Ledger(t.Context(), id, 0, 0, 10); err == nil {
			t.Fatalf("Ledger returned detached member %s", id)
		}
	}
	remaining := len(ids)
	const restarts = 2
	turn := 0
	for ; remaining != 0; turn++ {
		if turn < restarts {
			e = planCopy(t, e)
			must(t, e.ensureRetention(t.Context()))
			event.Ordinal = 0 // Restart can lose the caller's scan cursor.
		}
		if event.Ordinal == 0 && turn >= restarts {
			t.Fatal("retirement lost its continuation")
		}
		prune()
		must(t, e.data.Read(t.Context(), func(v *paged.View) error {
			count := countPhysical(v)
			if retired := remaining - count; retired < 1 || retired > pruneDecision {
				t.Fatalf("retired %d physical rows in one decision", retired)
			}
			remaining = count
			for _, id := range []string{ids[0], ids[len(ids)-1]} {
				if _, err := loadControl(v, id); !errors.Is(err, paged.ErrMissing) {
					t.Fatalf("partial retirement made %s visible: %v", id, err)
				}
			}
			return nil
		}))
	}
	if turn <= restarts {
		t.Fatalf("retirement finished in %d batches before continuing from a saved cursor", turn)
	}
}

// Original seed controls omit deletion receipts. A young receipt on a
// piece protects both the piece and the shared family dictionaries.
func TestDetachedPieceReceipt(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	split := spec("family")
	split.FanOut = &contract.FanOut{Pieces: []contract.FanOutPiece{{Key: "a"}, {Key: "b"}}}
	family := e.submit(split)
	_, err := e.q.Cancel(e.ctx, family.ID)
	must(t, err)
	e.clock.Advance(RecordRetention + time.Hour)
	receipt := e.clock.Now()
	_, err = e.q.db.Write(func(tx *store.Tx) error {
		return tx.PutAttempt(&store.Attempt{
			Ref:     contract.AttemptRef{Job: family.FanOut.Children[0], Attempt: 1},
			EndedAt: &t0, Released: true, Deletion: &contract.DeletionReceipt{At: receipt, Verified: true},
		})
	})
	must(t, err)
	r, _, _ := migrateCommands(t, e)
	for _, expired := range []bool{false, true} {
		event := command.Event{Op: command.Prune, Phase: pruneDetached, Cutoff: e.clock.Now().Add(-RecordRetention).UnixNano()}
		if expired {
			replayInterruptedDetach(t, r, event)
		} else {
			applyEvent(t, r, event, workerChoices(r, 2))
		}
		must(t, r.data.Read(t.Context(), func(v *paged.View) error {
			for _, id := range append([]string{family.ID}, family.FanOut.Children...) {
				_, err := loadJob(v, id)
				if expired && !errors.Is(err, paged.ErrMissing) || !expired && err != nil {
					t.Fatalf("expired=%t id=%s err=%v", expired, id, err)
				}
			}
			return nil
		}))
		e.clock.Advance(RecordRetention + time.Hour)
	}
}

// Restart a follower between every private edit of the family. Its
// visible root must jump directly from the original to the leader's.
func replayInterruptedDetach(t *testing.T, r *executor, event command.Event) {
	t.Helper()
	ctx := t.Context()
	other := planCopy(t, r)
	base := other.data.Current()
	in, err := event.Input()
	must(t, err)
	x, _, err := r.begin(ctx, in, bytes.NewReader(nil), workerChoices(r, 2), false)
	must(t, err)
	f := finishCommand(t, x)
	must(t, x.publish(ctx, in, f))
	for step := uint64(1); step <= f.Steps; step++ {
		replay, _, err := other.begin(ctx, in, bytes.NewReader(nil), f, true)
		must(t, err)
		_, done, err := replay.step(ctx)
		must(t, err)
		if other.data.Current() != base || done != (step == f.Steps) {
			t.Fatalf("unexpected publication or progress at step %d of %d", step, f.Steps)
		}
		if done {
			must(t, replay.publish(ctx, in, f))
			if other.data.Current() != r.data.Current() {
				t.Fatal("different family on follower")
			}
			return
		}
		replay.request.close()
		dir := other.scratch
		must(t, other.data.Close())
		other = testExecutor(t, dir)
	}
	t.Fatal("empty detach")
}

// A new submit may reuse a key immediately, even when the detached job
// occupied the highest row and its dictionaries have not drained yet.
func TestDetachedRebind(t *testing.T) {
	t.Parallel()
	r, _, _ := migrateCommands(t, newEnv(t))
	s := spec("again")
	s.SubmissionKey = "rebind"
	now := t0
	choices := func() command.Facts {
		f := workerChoices(r, 2)
		f.Clock = now.UnixNano()
		return f
	}
	submit := func() string {
		got, _ := jobCommandAt(t, r, command.Request{Op: command.Submit}, s, choices())
		var id string
		must(t, json.Unmarshal(got.Result, &id))
		return id
	}
	old := submit()
	jobCommandAt(t, r, command.Request{Op: command.Cancel, First: old}, nil, choices())
	now = now.Add(RecordRetention + time.Hour)
	event := command.Event{Op: command.Prune, Phase: pruneDetached, Cutoff: now.Add(-RecordRetention).UnixNano()}
	var current string
	for {
		got := applyEvent(t, r, event, choices())
		var out pruneResult
		must(t, json.Unmarshal(got.Result, &out))
		if current == "" {
			current = submit()
			if current == old {
				t.Fatal("old submission still bound")
			}
			must(t, r.data.Read(t.Context(), func(v *paged.View) error {
				key, err := store.PagedData(v, store.Jobs, current)
				if err != nil {
					return err
				}
				fence, err := store.ReadDetachingRows(v)
				if err != nil || len(fence.Jobs) != 1 || fence.Jobs[0] != 1 || store.RowNumber(key) <= 1 {
					t.Fatalf("row reused before cleanup: %v %+v %v", key, fence, err)
				}
				return nil
			}))
		}
		if out.Next == 0 {
			break
		}
		event.Ordinal = out.Next
	}
	if submit() != current {
		t.Fatal("cleanup erased new binding")
	}
	must(t, r.data.Read(t.Context(), func(v *paged.View) error {
		_, err := loadJob(v, current)
		return err
	}))
}

// Keep the input and the retained window constant while the cumulative
// number of admissions grows. Verify both logical records and SQLite reuse.
func TestDetachedSpace(t *testing.T) {
	t.Parallel()
	env := newEnv(t)
	r, _, _ := migrateCommands(t, env)
	m := readMember(t, env, r)
	now := t0
	choices := func() command.Facts {
		f := workerChoices(r, 2)
		f.Clock = now.UnixNano()
		return f
	}
	var prior contract.AttemptRef
	report := workerRound(0)
	report.ControlBytes = contract.ControlBytes
	report.SetupPermits = 1
	check := func() contract.CheckinReply {
		report.Round++
		report.Sample.Sequence++
		report.Sample.At = now
		f := choices()
		f.Arrival = f.Clock
		receipt, root, err := workerCommandAt(t, r, command.Checkin, report, f)
		must(t, err)
		var reply contract.CheckinReply
		must(t, r.data.Read(t.Context(), func(v *paged.View) error {
			var err error
			reply, err = receipt.checkinReply(v, contract.CheckinBinding{Cluster: "test", Term: 2}, root)
			return err
		}))
		return reply
	}
	verify := observeAssets(t, r)
	var warm paged.Stats
	var count int64
	for cycle := range 10 {
		now = now.Add(RecordRetention + time.Hour)
		for i := range 2 {
			s := spec("cancel")
			s.SubmissionKey = fmt.Sprintf("key-%d-%d", cycle, i)
			s.FanOut = &contract.FanOut{Pieces: []contract.FanOutPiece{{Key: "a"}, {Key: "b"}}}
			got, _ := jobCommandAt(t, r, command.Request{Op: command.Submit}, s, choices())
			var id string
			must(t, json.Unmarshal(got.Result, &id))
			jobCommandAt(t, r, command.Request{Op: command.Pause, First: id}, contract.PauseJobRequest{Reason: strings.Repeat("maintenance", 8192)}, choices())
			if i == 0 {
				jobCommandAt(t, r, command.Request{Op: command.Resume, First: id}, contract.ResumeJobRequest{IfRevision: 1}, choices())
			}
			jobCommandAt(t, r, command.Request{Op: command.Cancel, First: id}, nil, choices())
		}
		report.Staged = nil
		check()
		jobCommandAt(t, r, command.Request{Op: command.Submit}, spec("run"), choices())
		applyEvent(t, r, command.Event{Op: command.Plan}, choices())
		offers := check().Offers
		if len(offers) != 1 {
			t.Fatalf("cycle %d offers: %v", cycle, offers)
		}
		report.Staged = offers
		start := find(check(), contract.ActStart)
		if start == nil || start.Ref != offers[0].Ref {
			t.Fatal("staged offer did not start")
		}
		var orphan uint64
		for gen := int64(1); gen <= 2; gen++ {
			_, _, err := workerCommandAt(t, r, command.PublishCheckpoint, contract.CheckpointPublication{
				Ref: start.Ref, Machine: report.Machine, Session: report.Session, Marker: ref(12),
				Checkpoint: contract.FileCheckpoint{Generation: gen, Files: contract.FileManifest{"resume": ref(13)}},
			}, choices())
			must(t, err)
			if gen == 1 {
				orphan = r.data.Current().Sequence
			}
		}
		code := 0
		_, _, err := workerCommandAt(t, r, command.Complete, contract.AttemptResult{Ref: start.Ref, Machine: report.Machine, Session: report.Session, Success: true, ExitCode: &code, Outcome: contract.OutcomeAccepted, Released: true, Run: time.Minute}, choices())
		must(t, err)
		drainFileRenewals(t, r)
		verify()
		for _, phase := range []uint64{pruneEvents, pruneObservations, pruneDetached} {
			event := command.Event{Op: command.Prune, Phase: phase, Cutoff: now.Add(-RecordRetention).UnixNano()}
			for {
				got := applyEvent(t, r, event, choices())
				var out pruneResult
				must(t, json.Unmarshal(got.Result, &out))
				if phase == pruneDetached || phase == pruneObservations {
					event.Ordinal = out.Next
					if out.Next == 0 {
						break
					}
				} else if out.Removed == 0 {
					break
				}
			}
		}
		must(t, m.reclaimCheckpointPayloads(t.Context(), 2))
		must(t, r.data.Read(t.Context(), func(v *paged.View) error {
			checkpoint := paged.Key{Space: paged.Checkpoint, Owner: orphan}
			if files, err := readFileRange(v, checkpoint); err != nil || len(files) != 0 {
				t.Fatalf("cycle %d retained %d unreachable checkpoint files: %v", cycle, len(files), err)
			}
			kept, err := loadJob(v, start.Ref.Job)
			if err != nil || kept.Checkpoint == nil || kept.Checkpoint.Generation != 2 || kept.Checkpoint.Files["resume"] != ref(13) {
				t.Fatalf("cycle %d lost the accepted checkpoint: %v", cycle, err)
			}
			for _, ref := range []contract.AttemptRef{start.Ref, prior} {
				if ref.Job == "" {
					continue
				}
				id := completePrefix + store.AttemptID(ref)
				receipt, err := workerPrior(v, workerKey(workerReceipt, id), []byte(id), nil, now)
				if err != nil || (receipt.Sequence != 0) != (ref == start.Ref) {
					t.Fatalf("completion receipt %v: %d, %v", ref, receipt.Sequence, err)
				}
			}
			var pauses int
			for record, err := v.Seek(paged.Key{Space: paged.Pause}); ; record, err = v.Next(record.Key) {
				if err == io.EOF || err == nil && record.Space != paged.Pause {
					break
				}
				if err != nil {
					return err
				}
				pauses++
			}
			if pauses != 2 {
				t.Fatalf("kept %d streamed pause payloads, want the two current families", pauses)
			}
			var record launchRecord
			if err := readJSON(v, workerKey(workerLaunch, store.AttemptID(start.Ref)), &record); err != nil {
				return err
			}
			if cycle > 0 {
				if err := readJSON(v, workerKey(workerLaunch, store.AttemptID(prior)), &record); !errors.Is(err, paged.ErrMissing) {
					t.Fatalf("expired launch %v survived: %v", prior, err)
				}
			}
			return nil
		}))
		prior = start.Ref
		must(t, r.data.CollectCycle(t.Context()))
		stats := r.data.Stats()
		root := r.data.Current()
		t.Logf("cycle=%d facts=%d allocated=%d reusable=%d", cycle, root.Count, stats.AllocatedBytes, stats.ReusableBytes)
		if cycle == 4 {
			warm, count = stats, root.Count
		}
		if cycle > 4 && (root.Count != count || stats.ReusableBytes == 0 || stats.AllocatedBytes-warm.AllocatedBytes > warm.ReusableBytes/10 || stats.ReusableBytes < warm.ReusableBytes*9/10) {
			t.Fatalf("projection did not stabilize within 10%% of warm reusable space")
		}
	}
}

func readMember(t *testing.T, env *env, e *executor) *Member {
	owner := &terminalOwner{clock: env.clock, ctx: t.Context(), term: 2, exec: e}
	return &Member{opened: readiness{2, workerChoices(e, 2).OpenedAt}, memberOwner: owner, clock: env.clock, config: env.cfg, exec: e}
}

func TestPruneReadOnlyBatches(t *testing.T) {
	t.Parallel()
	env := newEnv(t)
	for i := range 3 * pruneDecision {
		j := env.submit(spec(fmt.Sprint(i)))
		if i%2 == 0 {
			_, err := env.q.Cancel(t.Context(), j.ID)
			must(t, err)
		}
	}
	e, _, _ := migrateCommands(t, env)
	must(t, e.ensureRetention(t.Context()))
	m := readMember(t, env, e)
	m.cluster = "test"
	before := e.data.Current()
	var meter paged.ReadMeter
	for next := uint64(0); ; {
		var r pruneResult
		must(t, m.decideEvent(meter.Context(t.Context()), 2,
			command.Event{Op: command.Prune, Phase: pruneDetached, Ordinal: next, Cutoff: t0.Add(-RecordRetention).UnixNano()}, nil, &r))
		if next = r.Next; next == 0 {
			break
		}
	}
	if meter.Bytes.Load() != 0 || e.data.Current() != before {
		t.Fatalf("read-only scans copied %d bytes or advanced the root", meter.Bytes.Load())
	}
}

func TestLegacyJobReads(t *testing.T) {
	t.Parallel()
	env := newEnv(t)
	s := spec("done")
	s.Logs = "none"
	s.ExpectedMinutes = 17
	_, err := env.q.db.Write(func(tx *store.Tx) error {
		if err := tx.PutJob(&store.Job{ID: "paused", State: contract.StatePaused, Spec: s, Queued: t0, Revision: 2, PauseRevision: 2, Pause: &contract.JobPause{Reason: "held"}}); err != nil {
			return err
		}
		return tx.PutJob(&store.Job{ID: "failed", Spec: s, Attempt: 1, Notify: "finish", State: contract.StateFailed, Queued: t0, FinishedAt: tptr(t0), Revision: 3, Reason: "stopped", Diagnostic: "infrastructure_retries_exhausted", Checkpoint: &store.Checkpoint{Generation: 3, Files: contract.FileManifest{"saved": ref(1)}}})
	})
	must(t, err)
	e, _, _ := migrateCommands(t, env)
	applyEvent(t, e, command.Event{Op: command.Plan}, workerChoices(e, 2))
	read := func() {
		m := readMember(t, env, e)
		reply, err := m.Wait(t.Context(), contract.WaitRequest{IDs: []string{"failed", "paused"}})
		must(t, err)
		if len(reply.Jobs) != 2 || reply.Jobs[1].Hold == nil || reply.Jobs[1].Hold.Detail != "held" || reply.Jobs[0].Reason != "stopped" || reply.Jobs[0].Spec.ExpectedMinutes != 17 {
			t.Fatalf("reply: %+v", reply)
		}
		job, err := m.Job(t.Context(), "failed")
		must(t, err)
		if job.ResumeFiles == nil || job.ResumeFiles.Generation != 3 || job.ResumeFiles.Files["saved"] != ref(1) || len(job.Spec.Run.Command) == 0 {
			t.Fatalf("job lost checkpoint or command: %+v", job)
		}
		must(t, e.data.Read(t.Context(), func(v *paged.View) error {
			j, err := e.deliveries.waitJob(v, "failed")
			if err != nil {
				return err
			}
			if j.Checkpoint == nil || j.Checkpoint.Generation != 3 {
				t.Fatalf("completion checkpoint: %+v", j.Checkpoint)
			}
			return nil
		}))
		heads, _, err := m.CompletionHeads(t.Context(), t0)
		must(t, err)
		if len(heads) != 1 || heads[0].ReceiverName != "finish" || heads[0].Payload.JobID != "failed" || heads[0].Payload.Reason != "stopped" || !strings.Contains(heads[0].Payload.Next, "retained checkpoint") {
			t.Fatalf("delivery: %+v", heads)
		}
	}
	read()
	e = planCopy(t, e)
	read()
}

func TestSupersededCompletionRetryWindow(t *testing.T) {
	t.Parallel()
	env := newEnv(t)
	env.cfg.FileRetention = time.Hour
	env.reopen()
	// The replacement finished before the original. Only the original is
	// inside result retention, but both are inside the webhook window.
	_, err := env.q.db.Write(func(tx *store.Tx) error {
		original := &store.Job{ID: "original", Spec: spec("original"), State: contract.StateSucceeded, FinishedAt: tptr(t0), Notify: "done"}
		if err := tx.PutJob(original); err != nil {
			return err
		}
		if err := tx.RecordCompletion(original.ID, contract.WebhookOutcome{Failures: 1, Error: "receiver_unreachable"}); err != nil {
			return err
		}
		replacement := spec("replacement")
		replacement.Supersedes = original.ID
		return tx.PutJob(&store.Job{ID: "replacement", Spec: replacement, State: contract.StateSucceeded, FinishedAt: tptr(t0.Add(-2 * time.Hour))})
	})
	must(t, err)
	e, _, _ := migrateCommands(t, env)
	applyEvent(t, e, command.Event{Op: command.Plan}, workerChoices(e, 2))
	for name, q := range map[string]contract.Queue{"standalone": env.q, "member": readMember(t, env, e)} {
		heads, _, err := q.CompletionHeads(t.Context(), t0)
		must(t, err)
		causes, err := q.FailedCompletions(t.Context(), t0)
		must(t, err)
		if len(heads) != 0 || causes.Total() != 0 {
			t.Errorf("%s: superseded completion has %d heads, retries %v", name, len(heads), causes)
		}
	}
}

func TestPartialDelivery(t *testing.T) {
	t.Parallel()
	for _, plain := range []bool{true, false} {
		t.Run(fmt.Sprintf("plain=%t", plain), func(t *testing.T) { testPartialDelivery(t, plain) })
	}
}

func testPartialDelivery(t *testing.T, plain bool) {
	t.Parallel()
	env := newEnv(t)
	_, err := env.q.db.Write(func(tx *store.Tx) error {
		old := t0.Add(-2 * RecordRetention)
		if err := tx.PutJob(&store.Job{ID: "expired", Spec: spec("old"), State: contract.StateCancelled, Queued: old, FinishedAt: &old, Revision: 2}); err != nil {
			return err
		}
		for range pruneDecision - 1 {
			if _, err := tx.Append(store.Logs, store.LogRow{Job: "expired", At: old, Text: "line"}, "expired", old.UnixNano()); err != nil {
				return err
			}
		}
		failed := spec("failed")
		failed.Logs = "none"
		if err := tx.PutJob(&store.Job{ID: "failed", Spec: failed, State: contract.StateFailed, Attempt: 1, Queued: t0, FinishedAt: tptr(t0), Notify: "failed", Revision: 2}); err != nil {
			return err
		}
		if err := tx.PutAttempt(&store.Attempt{Ref: contract.AttemptRef{Job: "failed", Attempt: 1}, Released: true, EndedAt: tptr(t0)}); err != nil {
			return err
		}
		fresh := spec("fresh")
		fresh.Files = contract.FileManifest{}
		for i := range 256 {
			fresh.Files[fmt.Sprint(i)] = ref(1)
		}
		return tx.PutJob(&store.Job{ID: "pending", Spec: fresh, State: contract.StateSucceeded, Queued: t0, FinishedAt: tptr(t0), Notify: "done", Outputs: contract.FileManifest{"out": ref(2)}, Revision: 2})
	})
	must(t, err)
	var m interface {
		CompletionHeads(context.Context, time.Time) ([]contract.CompletionDelivery, time.Time, error)
		RecordCompletionDelivery(context.Context, string, contract.WebhookOutcome) error
		FailedCompletions(context.Context, time.Time) (contract.WebhookRetries, error)
		View(context.Context) (contract.View, error)
	} = env.q
	if plain {
		env.reopen()
		m = env.q
		must(t, env.q.PruneRecords(t.Context()))
	} else {
		e, _, _ := migrateCommands(t, env)
		applyEvent(t, e, command.Event{Op: command.Prune, Phase: pruneDetached, Cutoff: t0.Add(-RecordRetention).UnixNano()}, workerChoices(e, 2))
		m = readMember(t, env, e)
	}
	var meter paged.ReadMeter
	heads, _, err := m.CompletionHeads(meter.Context(t.Context()), t0)
	must(t, err)
	if meter.Pages.Load() > 32 {
		t.Fatalf("delivery read input manifests: %d pages", meter.Pages.Load())
	}
	if len(heads) == 2 && heads[0].Payload.JobID == "failed" {
		heads[0], heads[1] = heads[1], heads[0]
	}
	if len(heads) != 2 || heads[1].Payload.JobID != "failed" || strings.Contains(heads[1].Payload.Next, "myce logs") || heads[0].Payload.JobID != "pending" || heads[0].ReceiverName != "done" || heads[0].Payload.ResultReference["out"] != ref(2) {
		t.Fatalf("heads: %+v", heads)
	}
	for _, head := range heads {
		result := head.Outcome.AfterPost(t0, "", "receiver_unreachable", time.Time{})
		result.Fence = head.Outcome.Fence
		must(t, m.RecordCompletionDelivery(t.Context(), head.Payload.JobID, result))
	}
	causes, err := m.FailedCompletions(t.Context(), t0)
	must(t, err)
	if causes.Total() != 2 || causes["receiver_unreachable"] != 2 {
		t.Fatalf("completion failure causes: %v", causes)
	}
	_, err = m.View(t.Context())
	must(t, err)
}

type waitSubscription struct {
	memberOwner
	beforeSubscribe func()
}

func (o waitSubscription) Leadership(term uint64) (context.Context, error) {
	o.beforeSubscribe()
	return o.memberOwner.Leadership(term)
}

func TestWaitWithBusyWriter(t *testing.T) {
	t.Parallel()
	synctest.Test(t, waitWithBusyWriter)
}

func waitWithBusyWriter(t *testing.T) {
	env := newEnv(t)
	_, err := env.q.db.Write(func(tx *store.Tx) error {
		return tx.PutJob(&store.Job{ID: "queued", State: contract.StateQueued, Spec: spec("work"), Queued: t0, WaitingSince: t0, Revision: 3})
	})
	must(t, err)
	e, _, _ := migrateCommands(t, env)
	checkinCommand(t, e, workerRound(1), 2)
	m := readMember(t, env, e)
	// Commit revision four between the initial read and event replay.
	// Keep the next private transaction open through the wake-up and reread.
	m.memberOwner = waitSubscription{m.memberOwner, func() {
		jobCommandAt(t, e, command.Request{Op: command.Cancel, First: "queued"}, nil, workerChoices(e, 2))
		base := e.data.Current()
		binding := paged.Binding{Base: base, Next: paged.Position{Index: base.Index + 1, Term: base.Term, Sequence: base.Sequence + 1}, Command: [32]byte{1}}
		entered, release := make(chan struct{}), make(chan struct{})
		done := make(chan error, 1)
		go func() {
			_, _, err := e.data.AdvanceIndexed(t.Context(), binding, 0, func(*paged.Batch, *paged.Cursor) (bool, error) {
				close(entered)
				<-release
				return false, context.Canceled
			})
			done <- err
		}()
		select {
		case <-entered:
			t.Cleanup(func() {
				close(release)
				if err := <-done; !errors.Is(err, context.Canceled) {
					t.Errorf("writer: %v", err)
				}
			})
		case err := <-done:
			t.Fatalf("writer exited early: %v", err)
		}
	}}
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	reply, err := m.Wait(ctx, contract.WaitRequest{IDs: []string{"queued"}, After: map[string]uint64{"queued": 3}, Seconds: 30})
	must(t, err)
	if len(reply.Jobs) != 1 || reply.Jobs[0].Revision != 4 || reply.Jobs[0].State != contract.StateCancelled {
		t.Fatal(reply)
	}
	// Wait cancels its subscription when it returns. Let the subscriber
	// release the read slot before the store cleanup tries to close it.
	synctest.Wait()
}

func TestWaitPieces(t *testing.T) {
	t.Parallel()
	env := newEnv(t)
	_, err := env.q.db.Write(func(tx *store.Tx) error {
		p := &store.Job{ID: "parent", Spec: spec("work"), State: contract.StateQueued, Queued: t0, WaitingSince: t0, Revision: 1}
		for k := range 33 {
			id := fmt.Sprintf("piece%03d", k)
			child := &store.Job{ID: id, Spec: p.Spec, State: contract.StateSucceeded, Queued: t0, FinishedAt: tptr(t0), Parent: p.ID, Piece: id, Revision: 1}
			switch k {
			case 31:
				child.State = contract.StateCancelled
			case 32:
				child.State = contract.StatePaused
				child.FinishedAt = nil
			default:
				child.Outputs = contract.FileManifest{}
				for i := range 256 {
					child.Outputs[fmt.Sprint(i)] = ref(1)
				}
			}
			p.Children = append(p.Children, id)
			if err := tx.PutJob(child); err != nil {
				return err
			}
		}
		return tx.PutJob(p)
	})
	must(t, err)
	env.reopen()
	e, _, _ := migrateCommands(t, env)
	applyEvent(t, e, command.Event{Op: command.Prune, Phase: pruneEvents}, workerChoices(e, 2))
	m := readMember(t, env, e)
	for round := range 2 {
		var meter paged.ReadMeter
		got, err := m.Wait(meter.Context(t.Context()), contract.WaitRequest{IDs: []string{"parent", "piece031"}})
		must(t, err)
		if len(got.Jobs) != 2 || got.Jobs[0].Reason != "31/33 pieces accepted, 1 paused, 1 cancelled" {
			t.Fatalf("wait: %+v", got)
		}
		t.Logf("round %d read %d pages", round, meter.Pages.Load())
		if round == 1 && meter.Pages.Load() > 15 {
			t.Fatal("warm wait reread finished pieces")
		}
		checkinCommand(t, e, workerRound(uint64(round+1)), 2)
	}
	for _, q := range []contract.Queue{env.q, m} {
		got, err := q.Wait(t.Context(), contract.WaitRequest{IDs: []string{"parent", "piece031"}})
		must(t, err)
		detail, err := q.Job(t.Context(), "parent")
		must(t, err)
		if want := "31/33 pieces accepted, 1 paused, 1 cancelled"; len(got.Jobs) != 2 || got.Jobs[0].Reason != want || detail.Reason != want {
			t.Fatalf("%T wait %+v, detail %q", q, got.Jobs, detail.Reason)
		}
	}
}

func TestLegacyDeliveryChange(t *testing.T) {
	t.Parallel()
	env := newEnv(t)
	specJob := spec("work")
	const doneJobs, readBudget = 62, 256 << 10
	outputs := contract.FileManifest{}
	// Long paths make the finished jobs exceed the read budget with
	// fewer indexed files per job.
	prefix := strings.Repeat("outputs/", 136)
	for i := range 8 {
		outputs[fmt.Sprint(prefix, i)] = ref(i + 1)
	}
	wire, err := json.Marshal(outputs)
	must(t, err)
	if doneJobs*len(wire) <= 2*readBudget {
		t.Fatal("unrelated output payloads would fit inside the delivery read budget")
	}
	_, err = env.q.db.Write(func(tx *store.Tx) error {
		if err := tx.PutJob(&store.Job{ID: "unrelated", Spec: specJob, State: contract.StateQueued, Queued: t0, WaitingSince: t0, Revision: 1}); err != nil {
			return err
		}
		for i := range doneJobs {
			if err := tx.PutJob(&store.Job{ID: fmt.Sprintf("done%02d", i), Spec: specJob, State: contract.StateSucceeded, Queued: t0, FinishedAt: tptr(t0), Outputs: outputs, Revision: 2}); err != nil {
				return err
			}
		}
		if err := tx.PutJob(&store.Job{ID: "pending", Spec: specJob, State: contract.StateSucceeded, Queued: t0, FinishedAt: tptr(t0), Notify: "done", Revision: 2}); err != nil {
			return err
		}
		return nil
	})
	must(t, err)
	e, _, _ := migrateCommands(t, env)

	e = planCopy(t, e)
	must(t, e.data.PrepareIndex(t.Context()))
	applyEvent(t, e, command.Event{Op: command.Prune, Phase: pruneEvents}, workerChoices(e, 2))
	m := readMember(t, env, e)
	for pass := range 3 {
		if pass == 2 {
			jobCommandAt(t, e, command.Request{Op: command.Reprioritize, First: "unrelated"}, contract.PriorityRequest{Project: specJob.Project, Priority: "urgent"}, workerChoices(e, 2))
		}
		var meter paged.ReadMeter
		heads, _, err := m.CompletionHeads(meter.Context(t.Context()), t0)
		must(t, err)
		if len(heads) != 1 || heads[0].Payload.JobID != "pending" {
			t.Fatalf("delivery: %+v", heads)
		}
		t.Logf("pass=%d pages=%d bytes=%d", pass, meter.Pages.Load(), meter.Bytes.Load())
		if pass == 1 && meter.Pages.Load() > 16 {
			t.Errorf("warm delivery reread group")
		}
		if meter.Bytes.Load() > readBudget {
			t.Errorf("delivery read unrelated payloads")
		}
	}
}

func TestWaitBuildProgress(t *testing.T) {
	t.Parallel()
	env := newEnv(t)
	s := spec("build")
	s.Class = "production"
	_, err := env.q.db.Write(func(tx *store.Tx) error {
		for _, id := range []string{"build", "old"} {
			j := &store.Job{ID: id, State: contract.StateQueued, Spec: s, StartWait: tptr(t0), StartBy: tptr(t0.Add(time.Hour)), StartBuildWait: &store.BuildWait{Machine: "builder", Receipt: id}, Queued: t0, WaitingSince: t0, Revision: 1}
			if err := tx.PutJob(j); err != nil {
				return err
			}
		}
		return tx.PutMachine(&store.Machine{ID: "builder", Preparations: []*store.Preparation{{ID: "build", Key: "recipe", ProgressUntil: t0.Add(15 * time.Minute)}}})
	})
	must(t, err)
	env.clock.Advance(20 * time.Minute)
	env.reopen()
	e, _, _ := migrateCommands(t, env)
	applyEvent(t, e, command.Event{Op: command.Prune, Phase: pruneEvents}, workerChoices(e, 2))
	for _, mode := range []string{"plain", "seed", "restored"} {
		q := contract.Queue(env.q)
		if mode != "plain" {
			if mode == "restored" {
				e = planCopy(t, e)
			}
			q = readMember(t, env, e)
		}
		reply, err := q.Wait(t.Context(), contract.WaitRequest{IDs: []string{"build", "old"}})
		must(t, err)
		if len(reply.Jobs) != 2 {
			t.Fatal(reply)
		}
		for _, job := range reply.Jobs {
			want := t0.Add(time.Hour)
			if job.ID == "build" {
				want = want.Add(15 * time.Minute)
			}
			if job.Spec.StartBy == nil || !job.Spec.StartBy.Equal(want) {
				t.Errorf("%s %s start_by=%v want %v", mode, job.ID, job.Spec.StartBy, want)
			}
		}
	}
}

func TestStatusRecipe(t *testing.T) {
	t.Parallel()
	e, _, _ := migrateCommands(t, newEnv(t))
	s := spec("./run")
	s.Files = contract.FileManifest{"run": ref(1), ".myce-source.tar": ref(2), "input": ref(3)}
	s.FanOut = &contract.FanOut{Pieces: []contract.FanOutPiece{{Key: "first"}, {Key: "second"}}}
	result, _ := jobCommandAt(t, e, command.Request{Op: command.Submit}, s, workerChoices(e, 2))
	var id string
	must(t, json.Unmarshal(result.Result, &id))
	must(t, e.data.Read(t.Context(), func(v *paged.View) error {
		parent, err := loadJob(v, id)
		if err != nil {
			return err
		}
		parent.Spec.Files = contract.FileManifest{}
		if err := parent.streamFiles(v, func(name string, ref contract.FileRef) error { parent.Spec.Files[name] = ref; return nil }); err != nil {
			return err
		}
		want := parent.Spec.SiblingRecipe()
		cache := map[string]contract.WorkKey{}
		for _, child := range parent.Children {
			got, err := statusRecipe(v, cache, child)
			if err != nil || got != want {
				t.Fatalf("recipe %s want %s: %v", got, want, err)
			}
		}
		if len(cache) != 1 {
			t.Fatalf("shared family recipes: %d", len(cache))
		}
		return nil
	}))
}

func TestWaitDuringAttemptExpiry(t *testing.T) {
	t.Parallel()
	env := newEnv(t)
	old := t0.Add(-2 * RecordRetention)
	_, err := env.q.db.Write(func(tx *store.Tx) error {
		if err := tx.PutJob(&store.Job{ID: "failed", State: contract.StateFailed, Spec: spec("task"), Attempt: 3, Revision: 3, Queued: old, FinishedAt: &old}); err != nil {
			return err
		}
		for n := 1; n <= 3; n++ {
			if err := tx.PutAttempt(&store.Attempt{Ref: contract.AttemptRef{Job: "failed", Attempt: n}, StartedAt: &old, EndedAt: &old, Released: true}); err != nil {
				return err
			}
		}
		return nil
	})
	must(t, err)
	e, _, _ := migrateCommands(t, env)
	event := command.Event{Op: command.Prune, Phase: pruneDetached, Cutoff: t0.Add(-RecordRetention).UnixNano()}
	applyEvent(t, e, event, workerChoices(e, 2))
	applyEvent(t, e, event, workerChoices(e, 2))
	must(t, e.data.Read(t.Context(), func(v *paged.View) error {
		_, ok, err := readCustodyAttempt(v, contract.AttemptRef{Job: "failed", Attempt: 3})
		if ok || err != nil {
			t.Fatalf("detached custody visible: %v %v", ok, err)
		}
		return nil
	}))
	_, err = readMember(t, env, e).Wait(t.Context(), contract.WaitRequest{IDs: []string{"failed"}})
	if err == nil {
		t.Fatal("detached job visible to wait")
	}

}

func TestStatusPeakExpiry(t *testing.T) {
	t.Parallel()
	env := newEnv(t)
	old := t0.Add(-2 * RecordRetention)
	s := spec("work")
	s.ExcludedMachines = []string{"worker"}
	_, err := env.q.db.Write(func(tx *store.Tx) error {
		for _, id := range []string{"source", "target"} {
			at := t0
			if id == "source" {
				at = old
			}
			if err := tx.PutJob(&store.Job{ID: id, Spec: s, State: contract.StateSucceeded, Queued: at, FinishedAt: &at, Revision: 1}); err != nil {
				return err
			}
		}
		_, err := tx.Append(store.Observations, contract.Observation{Job: "source", At: t0, Peaks: map[string]contract.PoolPeak{"ram": {Clean: true, Bytes: 1234}}}, t0.UnixNano())
		return err
	})
	must(t, err)
	e, _, _ := migrateCommands(t, env)
	checkinCommand(t, e, workerRound(1), 2)
	peak := func(e *executor) int64 {
		job, err := readMember(t, env, e).Job(t.Context(), "target")
		must(t, err)
		if job.Portability == nil {
			t.Fatal("missing portability")
		}
		return int64(job.Portability.HostPeak)
	}
	if peak(e) != 1234 {
		t.Fatal("missing original peak")
	}
	applyEvent(t, e, command.Event{Op: command.Prune, Phase: pruneDetached, Cutoff: t0.Add(-RecordRetention).UnixNano()}, workerChoices(e, 2))
	warm, cold := peak(e), peak(planCopy(t, e))
	if warm != cold || cold != 0 {
		t.Fatalf("peak after deleting source: warm=%d cold=%d", warm, cold)
	}
}

func TestPruneSubmissionOwnership(t *testing.T) {
	t.Parallel()
	env := newEnv(t)
	hook := contract.Receiver{URL: "https://example.invalid/submitted", Event: contract.EventSubmitted}
	must(t, env.q.SetReceiver(env.ctx, "p", "hook", hook))
	fresh := submissionDelivery(&store.Job{ID: "fresh", Spec: spec("run"), Queued: t0}, "hook")
	_, err := env.q.db.Write(func(tx *store.Tx) error {
		old := t0.Add(-2 * RecordRetention)
		if err := tx.PutJob(&store.Job{ID: "expired", Spec: spec("old"), State: contract.StateCancelled, Queued: old, FinishedAt: &old, Revision: 2}); err != nil {
			return err
		}
		return tx.Put(store.SubmissionDeliveries, fresh.Payload.ID, fresh)
	})
	must(t, err)
	e, _, _ := migrateCommands(t, env)
	m := readMember(t, env, e)
	must(t, m.PruneRecords(t.Context()))
	heads, _, _, err := m.SubmissionHeads(t.Context(), t0)
	must(t, err)
	if len(heads) != 1 || heads[0].Outcome.Fence.Row != 1 {
		t.Fatal("missing delivery on row one")
	}
	must(t, e.data.Read(t.Context(), func(v *paged.View) error {
		if _, err := loadControl(v, "expired"); !errors.Is(err, paged.ErrMissing) {
			t.Fatalf("expired job: %v", err)
		}
		return nil
	}))
	out := contract.WebhookOutcome{Fence: heads[0].Outcome.Fence, Error: "receiver_http_503"}
	must(t, m.RecordSubmissionDelivery(t.Context(), fresh.Payload.ID, out))
	causes, err := m.FailedSubmissions(t.Context())
	must(t, err)
	if causes.Total() != 1 || causes["receiver_http_503"] != 1 {
		t.Fatalf("submission failure causes: %v", causes)
	}
	heads, _, _, err = m.SubmissionHeads(t.Context(), t0.Add(time.Hour))
	must(t, err)
	if len(heads) != 1 || heads[0].Outcome.Failures != 1 {
		t.Fatal("delivery did not record the failure")
	}
	must(t, m.RecordSubmissionDelivery(t.Context(), fresh.Payload.ID, contract.WebhookOutcome{Fence: heads[0].Outcome.Fence, Delivered: true}))
	causes, err = m.FailedSubmissions(t.Context())
	must(t, err)
	if len(causes) != 0 {
		t.Fatalf("settled delivery still counted: %v", causes)
	}
	heads, oldest, _, err := m.SubmissionHeads(t.Context(), t0.Add(time.Hour))
	must(t, err)
	if len(heads) != 0 || oldest != nil {
		t.Fatal("settled delivery remains")
	}
}

// Replicated history holds cleanup events without a cutoff. They must keep
// removing what they removed when they were committed.
func TestCapacityCleanupReplaysItsCommittedCutoff(t *testing.T) {
	t.Parallel()
	for _, c := range []struct {
		window time.Duration // zero: an event committed without a cutoff
		left   int
	}{{0, 0}, {contract.CapacityWindow, 1}} {
		env := newEnv(t)
		must(t, env.q.RecordStoreRefusal("m", "upload", "free space", 1))
		env.clock.Advance(25 * time.Hour)
		e, _, _ := migrateCommands(t, env)
		f := testChoices(e)
		f.Clock = env.clock.Now().UnixNano()
		event := command.Event{Op: command.Prune, Phase: pruneMisses}
		if c.window != 0 {
			event.Cutoff = f.Clock - int64(c.window)
		}
		applyEvent(t, e, event, f)
		n := 0
		must(t, e.data.Read(t.Context(), func(v *paged.View) error {
			return planRows(v, store.CapacityMisses, func(*paged.View, int64) error { n++; return nil })
		}))
		if n != c.left {
			t.Errorf("window %s left %d of 1 record, want %d", c.window, n, c.left)
		}
	}
}

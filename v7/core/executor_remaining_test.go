package core

import (
	"bytes"
	"crypto/ed25519"
	"crypto/rand"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"testing"
	"time"

	"mycelium/v7/api"
	"mycelium/v7/contract"
	"mycelium/v7/install"
	"mycelium/v7/internal/command"
	"mycelium/v7/internal/paged"
	"mycelium/v7/store"
)

func applyEvent(t *testing.T, r *executor, event command.Event, f command.Facts) decisionReceipt {
	t.Helper()
	in, err := event.Input()
	must(t, err)
	x, prior, err := r.begin(t.Context(), in, bytes.NewReader(nil), f, false)
	must(t, err)
	if prior != nil {
		t.Fatal("unexpected retry")
	}
	committed := finishCommand(t, x)
	checkDecision(t, in, nil, committed)
	must(t, x.publish(t.Context(), in, committed))
	return x.receipt
}

func applyExpiry(t *testing.T, r *executor, cutoff time.Time, f command.Facts) {
	t.Helper()
	if r.data.Current().Term < f.Term {
		jobCommandAt(t, r, command.Request{Op: command.SetSetting, First: "sweep-test"}, true, f)
		base := r.data.Current()
		f.Index, f.BaseIndex, f.BaseTerm, f.BaseRoot, f.Sequence = base.Index+1, base.Index, base.Term, base.Digest, base.Sequence
	}
	var custody [32]byte
	var held map[string]bool
	must(t, r.data.Read(t.Context(), func(v *paged.View) error {
		var err error
		custody, err = fileCustodyDigest(v)
		if err != nil {
			return err
		}
		held, err = readFileCustody(v)
		return err
	}))
	var after paged.Key
	for {
		var items []sweepItem
		must(t, r.data.Read(t.Context(), func(v *paged.View) error {
			var err error
			items, after, err = scanFileExpiry(v, after, cutoff, held)
			return err
		}))
		for batch := range slices.Chunk(items, pruneDecision) {
			jobCommandAt(t, r, command.Request{Op: command.CondemnFiles}, fileExpiry{Custody: custody, Cutoff: cutoff.UnixNano(), Items: batch}, f)
			next := testChoices(r)
			f.Index, f.BaseIndex, f.BaseTerm, f.BaseRoot, f.Sequence = next.Index, next.BaseIndex, next.BaseTerm, next.BaseRoot, next.Sequence
		}
		if after == (paged.Key{}) {
			return
		}
	}
}

func TestCommandMachineControls(t *testing.T) {
	for _, count := range []int{1, 5} {
		t.Run(fmt.Sprint(count), func(t *testing.T) {
			seed := newEnv(t)
			for i := range count {
				seed.checkin(fmt.Sprint("m", i), "session")
			}
			seed.reopen()
			seed.q.StartServing()
			projected, _, _ := migrateCommands(t, seed)
			installed := planCopy(t, projected)
			for _, op := range []command.Op{command.Leave, command.Sleep, command.SetHostOff} {
				for _, delta := range []time.Duration{-time.Nanosecond, 0, time.Nanosecond} {
					t.Run(fmt.Sprint(op, "/", delta), func(t *testing.T) {
						path := filepath.Join(t.TempDir(), "queue.db")
						copyFixtureDB(t, seed.cfg.DB, path)
						e := envFromDB(t, path)
						e.q.StartServing()
						r := forkProjection(t, projected)
						follower := forkProjection(t, installed)
						dir := follower.scratch
						must(t, follower.data.Close())
						e.clock.Advance(machineLossGrace + delta)
						f := testChoices(r)
						f.Clock = e.clock.Now().UnixNano()
						f.OpenedAt = e.q.openedAt.UnixNano()
						req := command.Request{Op: op, First: "m0"}
						var body, want any
						var err error
						switch op {
						case command.Leave:
							body = map[string]bool{"now": true}
							want, err = e.q.Leave(e.ctx, "m0", true)
						case command.Sleep:
							req.First = ""
							n := contract.SleepNotice{Machine: "m0", Session: "session"}
							body = n
							err = e.q.Sleep(e.ctx, n)
						case command.SetHostOff:
							h := contract.HostOff{Machine: "m0", Off: true}
							body = h
							want, err = e.q.SetHostOff(e.ctx, h)
						}
						must(t, err)
						receipt, committed := jobCommandAt(t, r, req, body, f)
						raw, err := json.Marshal(want)
						must(t, err)
						if !bytes.Equal(receipt.Result, raw) {
							t.Fatalf("reply %s want %s", receipt.Result, raw)
						}
						e.clock.Advance(365 * 24 * time.Hour)
						follower = testExecutor(t, dir)
						in, wire := captureAdmin(t, req, body)
						x, _, err := follower.begin(e.ctx, in, bytes.NewReader(wire), committed, true)
						must(t, err)
						finishCommand(t, x)
						must(t, x.publish(e.ctx, in, committed))
						if r.data.Current() != follower.data.Current() {
							t.Fatal("different effects after restart")
						}
						must(t, follower.data.Read(e.ctx, func(v *paged.View) error {
							for i := range count {
								id := fmt.Sprint("m", i)
								var got store.Machine
								found, err := pagedRow(v, store.Machines, id, &got)
								if err != nil {
									return err
								}
								m := e.q.machines[id]
								if found != (m != nil) || found && !reflect.DeepEqual(got, m.rec) {
									t.Fatalf("inventory differs for %s: %+v vs %+v", id, got, m)
								}
							}
							return nil
						}))
					})
				}
			}
		})
	}
}

func firstSweepItem(t *testing.T, e *executor) (target SweepTarget) {
	t.Helper()
	must(t, e.data.Read(t.Context(), func(v *paged.View) error {
		record, err := v.Seek(maintenanceKey(sweepItems, 0))
		if err != nil {
			return err
		}
		var item sweepItem
		if err := readJSON(v, record.Key, &item); err != nil {
			return err
		}
		target = item.target(record.Seq, record.Ordinal)
		return nil
	}))
	return target
}

func TestCommandSweepCrash(t *testing.T) {
	e := newEnv(t)
	file := ref(1)
	must(t, e.q.FileStored(e.ctx, file))
	r, _, _ := migrateCommands(t, e)
	e.clock.Advance(100 * time.Hour)
	choices := func() command.Facts { f := testChoices(r); f.Clock = e.clock.Now().UnixNano(); return f }
	before := e.clock.Now().Add(-DefaultFileRetention)
	applyExpiry(t, r, before, choices())
	first := firstSweepItem(t, r)

	// A restart between logical expiry and physical acknowledgement
	// preserves the cleanup obligation without restoring the file index.
	dir := r.scratch
	must(t, r.data.Close())
	r = testExecutor(t, dir)
	retry := firstSweepItem(t, r)
	if retry != first || retry.Ref != file {
		t.Fatalf("restart changed the cleanup obligation: %+v", retry)
	}
	must(t, r.data.Read(e.ctx, func(v *paged.View) error {
		found, err := pagedRow(v, store.Files, file.SHA256, new(store.File))
		if found {
			return errors.New("restart restored expired index row")
		}
		return err
	}))
	req := command.Request{Op: command.FinishFileSweep}
	jobCommandAt(t, r, req, reclaimedFiles{retry}, choices())
	jobCommandAt(t, r, req, reclaimedFiles{first}, choices())
	must(t, r.data.Read(e.ctx, func(v *paged.View) error {
		found, err := removalCurrent(v, retry)
		if found {
			return errors.New("repeated cleanup retained its obligation")
		}
		return err
	}))
}

func TestCommandEpochRetirement(t *testing.T) {
	r := testExecutor(t, t.TempDir())
	choices := func(at int64) command.Facts { f := testChoices(r); f.Clock = at; return f }
	applyEvent(t, r, command.Event{Op: command.IssueEpoch, Cutoff: 100}, choices(10))
	req := command.Request{Op: command.SetSetting, First: "sample", Epoch: 1, RetryID: "retry"}
	receipt, _ := jobCommandAt(t, r, req, true, choices(99))
	in, wire := captureAdmin(t, req, true)
	retry := func(at int64, expired bool) {
		t.Helper()
		_, prior, err := r.begin(t.Context(), in, bytes.NewReader(wire), choices(at), false)
		if expired {
			if !errors.Is(err, command.ErrEpoch) {
				t.Fatalf("accepted expired retry at %d: %v", at, err)
			}
		} else if err != nil || prior == nil || prior.Sequence != receipt.Sequence {
			t.Fatalf("lost live retry: %v", err)
		}
	}
	applyEvent(t, r, command.Event{Op: command.RetireEpoch}, choices(100))
	retry(100, false)
	retry(101, true)
	applyEvent(t, r, command.Event{Op: command.RetireEpoch}, choices(101))
	r = planCopy(t, r)
	retry(99, true)
	unscoped := func() int {
		n := 0
		must(t, r.data.Read(t.Context(), func(v *paged.View) error {
			key := paged.Key{Space: paged.Receipt}
			for {
				row, err := v.Next(key)
				if err == io.EOF || err == nil && (row.Space != paged.Receipt || row.Owner != 0) {
					return nil
				}
				if err != nil {
					return err
				}
				n++
				key = row.Key
			}
		}))
		return n
	}
	before := unscoped()
	for range 4 {
		applyEvent(t, r, command.Event{Op: command.PruneReceipts}, choices(101))
	}
	if after := unscoped(); after > before {
		t.Fatalf("pruning grew unscoped receipts from %d to %d", before, after)
	}
	dir := r.scratch
	must(t, r.data.Close())
	r = testExecutor(t, dir)
	retry(99, true)
	next := applyEvent(t, r, command.Event{Op: command.IssueEpoch, Cutoff: 200}, choices(102))
	var epoch command.Epoch
	must(t, json.Unmarshal(next.Result, &epoch))
	if epoch.Number != 2 {
		t.Fatal("reissued an epoch")
	}
}

func TestCommandPrune(t *testing.T) { comparePrunePass(t, 3, 4) }

func comparePrunePass(t *testing.T, first, want int64) {
	e := newEnv(t)
	e.clock.Advance(time.Hour)
	before := e.clock.Now()
	_, err := e.q.db.Prune(before, 1000)
	must(t, err)
	for _, size := range []int64{first, 1} {
		_, err = e.q.db.Write(func(tx *store.Tx) error {
			for i := range size {
				if err := tx.Put(store.Settings, fmt.Sprint(i), i); err != nil {
					return err
				}
			}
			return nil
		})
		must(t, err)
	}
	r, _, _ := migrateCommands(t, e)
	cutoff := before.Add(time.Second)
	// Both stores drain the backlog in bounded passes and remove the same rows.
	var n int64
	for {
		removed, err := e.q.db.Prune(cutoff, pruneBatch)
		must(t, err)
		if n += removed; removed < pruneBatch {
			break
		}
	}
	var drained uint64
	for {
		got := applyEvent(t, r, command.Event{Op: command.Prune, Cutoff: cutoff.UnixNano()}, testChoices(r))
		var pruned pruneResult
		must(t, json.Unmarshal(got.Result, &pruned))
		if pruned.Removed > pruneDecision {
			t.Fatalf("one decision pruned %d rows, bound %d", pruned.Removed, pruneDecision)
		}
		if pruned.Removed == 0 {
			break
		}
		drained += pruned.Removed
	}
	if drained != uint64(n) || n != want {
		t.Fatalf("paged pruned %d, standalone %d, want %d", drained, n, want)
	}
}

func TestCommandHealthDifferential(t *testing.T) {
	hook := filepath.Join(t.TempDir(), "fail")
	must(t, os.WriteFile(hook, []byte("#!/bin/sh\nexit 1\n"), 0700))
	var decisionSize int
	for _, count := range []int{1, 8} {
		t.Run(fmt.Sprint(count), func(t *testing.T) {
			e := newEnv(t)
			for i := range count {
				e.checkin(fmt.Sprintf("m%03d", i), "session")
			}
			e.reopen()
			e.clock.Advance(machineLossGrace + time.Second)
			pending := map[string]contract.HealthDelivery{"machine_silent/m000": {ID: "legacy", Alert: contract.Alert{Code: "machine_silent", Machine: "m000"}}}
			raw, err := json.Marshal(pending)
			must(t, err)
			must(t, e.q.SetSetting(e.ctx, contract.HealthDeliveries, raw))
			r, _, _ := migrateCommands(t, e)
			choices := func() command.Facts {
				f := testChoices(r)
				f.OpenedAt = e.q.openedAt.UnixNano()
				f.Clock = e.clock.Now().UnixNano()
				return f
			}
			pass := func() {
				applyEvent(t, r, command.Event{Op: command.HealthPass}, choices())
				view, err := e.q.View(e.ctx)
				must(t, err)
				contract.ReconcileHealth(pending, api.Alerts(view))
			}
			pass()
			record, result, err := r.nextHealth(e.ctx, e.clock.Now())
			must(t, err)
			if record.ID != "legacy" || result.Attempt != 1 {
				t.Fatalf("lost pending record: %+v", record)
			}
			if err := api.RunHealthHook(e.ctx, hook, record); err == nil {
				t.Fatal("hook should fail")
			}
			in, err := result.Input()
			must(t, err)
			var wire bytes.Buffer
			must(t, in.Encode(&wire, bytes.NewReader(nil), choices()))
			if decisionSize != 0 && wire.Len() != decisionSize {
				t.Fatal("decision grew with health map")
			}
			decisionSize = wire.Len()
			applyEvent(t, r, result, choices())
			r = planCopy(t, r)
			applyEvent(t, r, result, choices())
			record.RecordResult(e.clock.Now(), false)
			pending["machine_silent/m000"] = record
			check := func() {
				got := map[string]contract.HealthDelivery{}
				must(t, r.data.Read(e.ctx, func(v *paged.View) error {
					return r.eachHealth(v, func(h healthRow) error {
						got[h.Key] = h.HealthDelivery
						if h.ID == "legacy" && !h.Due.Equal(e.clock.Now().Add(5*time.Second)) {
							t.Fatalf("wrong deadline %v", h.Due)
						}
						return nil
					})
				}))
				if len(got) != count || !reflect.DeepEqual(got, pending) {
					t.Fatalf("got %+v want %+v", got, pending)
				}
			}
			check()
			pass()
			check()
		})
	}
}

func TestCommandRemainingRoutes(t *testing.T) {
	for _, growth := range []int{0, 6} {
		t.Run(fmt.Sprint(growth), func(t *testing.T) {
			e := newEnv(t)
			e.checkin("m0", "session")
			for i := range growth {
				must(t, e.q.FileStored(e.ctx, ref(100+i)))
				must(t, e.q.SetSetting(e.ctx, fmt.Sprint("prior", i), []byte("true")))
			}
			r, _, _ := migrateCommands(t, e)
			choices := func() command.Facts {
				f := testChoices(r)
				f.Clock = t0.Add(time.Hour).UnixNano()
				f.OpenedAt = t0.UnixNano()
				return f
			}
			applyEvent(t, r, command.Event{Op: command.MigrateCustody}, choices())
			applyEvent(t, r, command.Event{Op: command.ResolveOpened}, choices())
			applyEvent(t, r, command.Event{Op: command.Tick}, choices())
			receipt, _ := jobCommandAt(t, r, command.Request{Op: command.Invite}, map[string]int{"expires_seconds": 30}, choices())
			var ticket string
			must(t, json.Unmarshal(receipt.Result, &ticket))
			jobCommandAt(t, r, command.Request{Op: command.Redeem}, map[string]string{"ticket": ticket}, choices())
			manifest := install.Manifest{Version: "v7.0.0", WorkerProtocol: contract.WorkerProtocol}
			for _, target := range install.Targets {
				manifest.Artifacts = append(manifest.Artifacts, install.Artifact{OS: target.OS, Arch: target.Arch, File: "myce-" + target.OS + "-" + target.Arch, SHA256: ref(2).SHA256, Size: 2})
			}
			pub, private, err := ed25519.GenerateKey(rand.Reader)
			must(t, err)
			data, err := json.Marshal(manifest)
			must(t, err)
			signed, err := json.Marshal(install.Signed{Manifest: data, Signature: ed25519.Sign(private, data)})
			must(t, err)
			approval := install.Approval{Signed: signed, Key: pub, Origin: "https://releases.example/v7.0.0"}
			f := choices()
			f.Generation = 1
			jobCommandAt(t, r, command.Request{Op: command.SetRelease}, approval, f)
			applyEvent(t, r, command.Event{Op: command.ReconcileRelease}, choices())
			want, err := install.Approve(approval, install.Release{}, false)
			must(t, err)
			must(t, r.data.Read(e.ctx, func(v *paged.View) error {
				var got install.Release
				ok, err := pagedRow(v, store.Settings, contract.SettingRelease, &got)
				if !ok || !reflect.DeepEqual(got, want) {
					t.Fatal("release differs")
				}
				return err
			}))
			stored, _ := jobCommandAt(t, r, command.Request{Op: command.FileStored}, ref(1), choices())
			f = choices()
			f.Generation = stored.Sequence
			jobCommandAt(t, r, command.Request{Op: command.FileReused}, ref(1), f)
			jobCommandAt(t, r, command.Request{Op: command.RecordStoreRefusal, First: "m0", Second: "upload", Third: "free", RefusedBytes: 1}, nil, choices())
			var machine uint64
			must(t, r.data.Read(e.ctx, func(v *paged.View) error {
				k, err := store.PagedData(v, store.Machines, "m0")
				machine = k.Seq
				return err
			}))
			f = choices()
			must(t, f.SetRefusal(command.Preflight, machine, "preflight", "free", 1))
			jobCommandAt(t, r, command.Request{Op: command.Preflight}, []contract.FileRef{ref(3)}, f)
			file := ref(12)
			metadata := "sha256 " + base64.StdEncoding.EncodeToString([]byte(file.SHA256))
			pos, _ := jobCommandAt(t, r, command.Request{Op: command.UploadMetadata, First: metadata, Second: "12"}, nil, choices())
			var position uploadPosition
			must(t, json.Unmarshal(pos.Result, &position))
			var digest [32]byte
			_, err = hex.Decode(digest[:], []byte(file.SHA256))
			must(t, err)
			f = choices()
			f.UploadedBytes = 6
			applyEvent(t, r, command.Event{Op: command.UploadProgress, Revision: position.Generation, Digest: digest}, f)
			f = choices()
			f.UploadedBytes, f.Generation, f.Callback = 6, position.Generation, command.FileStored
			jobCommandAt(t, r, command.Request{Op: command.AppendUpload, First: file.SHA256, Second: "6"}, nil, f)
			for _, op := range []command.Op{command.RenewBlob, command.RenewResume} {
				f = choices()
				f.Generation, f.UploadedBytes, f.Callback = position.Generation, 12, command.FileReused
				jobCommandAt(t, r, command.Request{Op: op, First: file.SHA256}, nil, f)
			}
			applyEvent(t, r, command.Event{Op: command.MoveFile, Revision: position.Generation, Digest: digest, Success: 1, Ordinal: 2}, choices())
			f = choices()
			f.UploadedBytes = 12
			jobCommandAt(t, r, command.Request{Op: command.ProjectWheel, First: ref(22).SHA256, Second: file.SHA256, Third: "12"}, nil, f)
			_, err = hex.Decode(digest[:], []byte(ref(15).SHA256))
			must(t, err)
			applyEvent(t, r, command.Event{Op: command.RestoreUpload, Digest: digest, Attempt: 15, Ordinal: 2}, choices())
			for _, phase := range pruneOrder {
				applyEvent(t, r, command.Event{Op: command.Prune, Phase: phase, Cutoff: t0.Add(time.Hour).UnixNano()}, choices())
			}
		})
	}
}

// Classify every wire number independently of the decoder. Protocol-only
// records are owned by Raft, and cannot be executed as queue mutations.
func TestCommandWriterInventory(t *testing.T) {
	for op := command.Op(1); op <= command.SettleLegacyReplacement; op++ {
		if op > command.Reprioritize && op < command.Tick {
			continue
		}
		switch op {
		case command.TermBarrier, command.Activate, command.ChangeVersion, command.ChangeMembership, command.Seal:
			continue
		case command.Submit, command.SubmitNotify, command.Replicas, command.QueueReplicas, command.Cancel, command.CancelKey, command.Pause, command.Resume, command.Reprioritize, command.AddExtension, command.SetReceiver, command.SetPolicy, command.SetParity, command.RemoveParity, command.SetSetting, command.Checkin, command.Complete, command.PublishCheckpoint, command.AppendLogs, command.WorkerInventory, command.Plan, command.LoseMachine, command.RecordCompletionDelivery, command.RecordSubmissionDelivery, command.ResolveOpened:
			if remainingWriter(op) {
				t.Fatalf("historical route %d cannot require a new executor", op)
			}
		default:
			if !remainingWriter(op) {
				t.Fatalf("missing writer %d", op)
			}
		}
		var raw bytes.Buffer
		in, err := command.Capture(&raw, command.Request{Op: op})
		if err != nil {
			in, err = (command.Event{Op: op}).Input()
		}
		must(t, err)
		checkDecision(t, in, raw.Bytes(), command.Facts{Canonicalizer: 1, Verdict: 1})
	}
	if _, err := (command.Event{Op: 65535}).Input(); err == nil {
		t.Fatal("missing route accepted")
	}
}

func TestCommandDelayedUnlink(t *testing.T) {
	e := newEnv(t)
	file := ref(3)
	must(t, e.q.FileStored(e.ctx, file))
	r, _, _ := migrateCommands(t, e)
	e.clock.Advance(100 * time.Hour)
	choices := func() command.Facts {
		f := testChoices(r)
		f.Clock = e.clock.Now().UnixNano()
		return f
	}
	cutoff := e.clock.Now().Add(-DefaultFileRetention)
	_, err := e.q.CondemnFiles(e.ctx, cutoff)
	must(t, err)
	applyExpiry(t, r, cutoff, choices())
	target := firstSweepItem(t, r)
	if target.Generation != 0 || target.Ref != file {
		t.Fatal("wrong incarnation")
	}
	must(t, e.q.FileStored(e.ctx, file))
	jobCommandAt(t, r, command.Request{Op: command.FileStored}, file, choices())
	must(t, r.data.Read(e.ctx, func(v *paged.View) error {
		current, err := removalCurrent(v, target)
		if current {
			t.Fatal("stale cleanup still authorizes deletion")
		}
		return err
	}))
	jobCommandAt(t, r, command.Request{Op: command.FinishFileSweep}, reclaimedFiles{target}, choices())
	must(t, e.q.FinishFileSweep(e.ctx, []contract.FileRef{file}))
	must(t, r.data.Read(e.ctx, func(v *paged.View) error {
		if err := requireUnexpiredFile(v, file.SHA256); err != nil {
			return err
		}
		var got store.File
		found, err := pagedRow(v, store.Files, file.SHA256, &got)
		want, ok, err2 := e.q.IndexedFile(file.SHA256)
		if !found || !ok || got.FileRef != want || !got.Seen.Equal(e.clock.Now()) {
			t.Fatal("lost replacement")
		}
		return errors.Join(err, err2)
	}))
	in, raw := captureAdmin(t, command.Request{Op: command.FileReused}, file)
	x, _, err := r.begin(e.ctx, in, bytes.NewReader(raw), choices(), false)
	must(t, err)
	for {
		_, done, err := x.step(e.ctx)
		if errors.Is(err, command.ErrConflict) {
			break
		}
		if err != nil || done {
			t.Fatalf("stale reuse: done=%t err=%v", done, err)
		}
	}
}

func TestCommandTickKeepsSavingStopsCooperative(t *testing.T) {
	for _, tc := range []struct {
		name  string
		cause contract.StopCause
	}{
		{name: "pause", cause: contract.StopPause},
		{name: "leave", cause: contract.StopLeave},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := newEnv(t)
			s := spec("train")
			s.Resumable, s.CheckpointPolicy = true, "local_files"
			j := e.submit(s)
			c := workerRound(1)
			ref := e.start(c.Machine, c.Session)
			report := running(ref)
			c.Attempts = []contract.AttemptReport{report}
			r, _, _ := migrateCommands(t, e)
			now := t0.Add(time.Second)
			facts := func() command.Facts {
				f := workerChoices(r, 2)
				f.Clock, f.Arrival = now.UnixNano(), now.UnixNano()
				return f
			}
			checkin := func() contract.CheckinReply {
				t.Helper()
				c.Round++
				c.Sample.At = now
				c.Attempts[0] = report
				receipt, root, err := workerCommandAt(t, r, command.Checkin, c, facts())
				must(t, err)
				var reply contract.CheckinReply
				must(t, r.data.Read(t.Context(), func(v *paged.View) error {
					var err error
					reply, err = receipt.checkinReply(v, contract.CheckinBinding{Cluster: "test", Term: 2}, root)
					return err
				}))
				return reply
			}
			checkin()
			switch tc.cause {
			case contract.StopPause:
				jobCommandAt(t, r, command.Request{Op: command.Pause, First: j.ID}, contract.PauseJobRequest{
					Reason: "hold", Yield: true, Project: "p", IfAttempt: &ref.Attempt,
				}, facts())
			case contract.StopLeave:
				jobCommandAt(t, r, command.Request{Op: command.Leave, First: c.Machine}, map[string]bool{"now": true}, facts())
			}
			assertSaveStop := func(reply contract.CheckinReply) {
				t.Helper()
				if kill := find(reply, contract.ActKill); kill != nil {
					t.Fatalf("queue escalated a save to a kill: %+v", kill)
				}
				if d := find(reply, contract.ActStop); d == nil || !d.Save || d.Grace != contract.FirstSaveGrace || d.Cause != tc.cause {
					t.Fatalf("expected cooperative save directive, got %+v", d)
				}
			}
			assertSaveStop(checkin())
			report.Phase, report.Stopping = contract.PhaseSaving, true
			for minute := uint64(1); minute <= 19; minute++ {
				now = now.Add(time.Minute)
				report.SaveProgress.Written = minute << 30
				assertSaveStop(checkin())
			}
			applyEvent(t, r, command.Event{Op: command.Tick}, facts())
			assertSaveStop(checkin())

			// An explicit cancellation still supersedes a save and can
			// escalate through the ordinary non-saving stop path.
			jobCommandAt(t, r, command.Request{Op: command.Cancel, First: j.ID}, nil, facts())
			if d := find(checkin(), contract.ActStop); d == nil || d.Save || d.Cause != contract.StopCancel {
				t.Fatalf("expected cancellation, got %+v", d)
			}
			now = now.Add(5 * time.Minute)
			applyEvent(t, r, command.Event{Op: command.Tick}, facts())
			if d := find(checkin(), contract.ActKill); d == nil || d.Cause != contract.StopCancel {
				t.Fatalf("expected cancelled attempt to escalate, got %+v", d)
			}
		})
	}
}

func TestCommandClockedJobs(t *testing.T) {
	e := newEnv(t)
	deadline := t0.Add(time.Minute)
	s := spec("expire")
	s.Advanced = &contract.Advanced{GiveUpAt: &deadline}
	expired := e.submit(s)
	paused := e.submit(spec("resume"))
	_, err := e.q.Pause(e.ctx, paused.ID, contract.PauseJobRequest{Reason: "hold", Until: &deadline})
	must(t, err)
	r, _, _ := migrateCommands(t, e)
	e.clock.Advance(2 * time.Minute)
	f := testChoices(r)
	f.Clock = e.clock.Now().UnixNano()
	f.OpenedAt = e.q.openedAt.UnixNano()
	e.q.mu.Lock()
	_, err = e.q.local().stageTick()
	e.q.mu.Unlock()
	must(t, err)
	applyEvent(t, r, command.Event{Op: command.Tick}, f)
	must(t, r.data.Read(e.ctx, func(v *paged.View) error {
		for _, id := range []string{paused.ID, expired.ID} {
			got, err := loadControl(v, id)
			if err != nil {
				return err
			}
			want := e.job(id)
			if got.State != want.State || got.Diagnostic != want.DiagnosticCode || got.Pause != nil {
				t.Fatalf("job %s got %s %s want %s %s", id, got.State, got.Diagnostic, want.State, want.DiagnosticCode)
			}
		}
		return nil
	}))
}

func compareCustodyStartup(t *testing.T, e *env, r *executor, original contract.AttemptRef) {
	t.Helper()
	for range 2 {
		applyEvent(t, r, command.Event{Op: command.MigrateCustody}, testChoices(r))
	}
	id := store.AttemptID(original)
	var want store.Attempt
	must(t, e.q.db.Read(func(tx *store.Tx) error {
		ok, err := tx.Get(store.Attempts, id, &want)
		if !ok {
			t.Fatal("missing source attempt")
		}
		return err
	}))
	must(t, r.data.Read(e.ctx, func(v *paged.View) error {
		var got store.Attempt
		ok, err := pagedRow(v, store.Attempts, id, &got)
		if err != nil {
			return err
		}
		if !ok || !reflect.DeepEqual(got, want) {
			t.Fatalf("startup got %+v want %+v", got, want)
		}
		job, err := loadControl(v, original.Job)
		if err != nil {
			return err
		}
		standalone := e.job(original.Job)
		if job.State != standalone.State || job.Losses != standalone.Losses {
			t.Fatal("startup job differs")
		}
		return nil
	}))
}

func TestCommandHealthReopen(t *testing.T) {
	e := newEnv(t)
	e.checkin("m", "session")
	e.reopen()
	e.clock.Advance(machineLossGrace + time.Second)
	r, _, _ := migrateCommands(t, e)
	choices := func() command.Facts {
		f := testChoices(r)
		f.Clock = e.clock.Now().UnixNano()
		f.OpenedAt = e.q.openedAt.UnixNano()
		return f
	}
	pass := func() { applyEvent(t, r, command.Event{Op: command.HealthPass}, choices()) }
	control := func(off bool) {
		jobCommandAt(t, r, command.Request{Op: command.SetHostOff, First: "m"}, contract.HostOff{Machine: "m", Off: off}, choices())
		pass()
	}
	pass()
	record, open, err := r.nextHealth(e.ctx, e.clock.Now())
	must(t, err)
	open.Success = 1
	applyEvent(t, r, open, choices())
	control(true)
	_, old, err := r.nextHealth(e.ctx, e.clock.Now())
	must(t, err)
	control(false)
	control(true)
	old.Success = 1
	applyEvent(t, r, old, choices())
	current, next, err := r.nextHealth(e.ctx, e.clock.Now())
	must(t, err)
	if current.ID != record.ID || next.Phase != 1 || old.Revision == next.Revision {
		t.Fatalf("stale close crossed reopen: %+v %+v", current, next)
	}
}

package core

import (
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/pour"
	"mycelium/v7/store"
)

func TestAMachineThatStopsAskingIsAway(t *testing.T) {
	at := time.Unix(1e9, 0)
	h := checkinHints{now: func() time.Time { return at }}
	id := contract.WorkerSession{Machine: "m", Session: "s"}
	away := func(want bool, why string) {
		t.Helper()
		if h.away("m", "s", at) != want {
			t.Fatalf("%s: away should be %v", why, want)
		}
	}
	away(false, "it never asked")
	for range 5 { // each request is answered, and the next one comes at once
		_, stop := h.WatchCheckin(id)
		at = at.Add(contract.CheckinHintWait)
		away(false, "it waits")
		stop()
		at = at.Add(100 * time.Millisecond)
		away(false, "it was just answered")
	}
	h.heard("m", "s", at.Add(time.Second))
	at = at.Add(awayAfter)
	away(false, "it was heard from another way")
	at = at.Add(time.Second + time.Millisecond)
	away(true, "it did not ask again")
	at = at.Add(time.Second)
	_, stop := h.WatchCheckin(id)
	away(false, "it is back")
	stop()
	at = at.Add(awayAfter + time.Second)
	away(false, "it was that late before")
	at = at.Add(awayAfter + 2*time.Second)
	away(true, "it is later than ever")
}

func TestQueueDelayChangesOnlyTheDisplayedReason(t *testing.T) {
	for _, offline := range []bool{false, true} {
		name, period := "missed sample", busyPeriod
		if offline {
			name, period = "offline idle worker", idlePeriod
		}
		t.Run(name, func(t *testing.T) {
			e := newEnv(t)
			e.cfg.Planner = pour.New()
			e.reopen()
			var job contract.Job
			var scheduled time.Time
			func() {
				e.q.planMu.Lock()
				defer e.q.planMu.Unlock()
				_, err := e.q.SetPolicy(e.ctx, []byte("version: 1\nprojects: {p: {allowed_machines: [worker]}}\n"), 0)
				must(t, err)
				e.checkin("worker", "s1")
				e.checkin("peer", "s1")
				e.checkin("other", "s1")
				if offline {
					_, disconnect := e.q.WatchCheckin(contract.WorkerSession{Machine: "worker", Session: "s1"})
					disconnect()
				}
				job = e.submit(spec("true"))
				e.q.mu.Lock()
				e.q.machines["worker"].period = period
				e.q.mu.Unlock()
				e.clock.Advance(time.Second)
				scheduled = e.clock.Now()
				e.clock.Advance(awayAfter + time.Second)
			}()

			must(t, e.q.TickAt(e.ctx, scheduled))
			e.q.mu.RLock()
			m := e.q.machines["worker"]
			away, allowance := m.away, m.allowance()
			fresh := e.q.machineView(m, e.clock.Now(), nil).Fresh
			planned := e.q.plan.Reasons[job.ID].Code
			e.q.mu.RUnlock()
			if offline && (allowance <= 7*time.Second || !away) || fresh || planned != contract.ReasonMachineSilent {
				t.Fatalf("placement changed: away=%t allowance=%s fresh=%t reason=%s", away, allowance, fresh, planned)
			}
			want := contract.ReasonQueueDelayed
			if offline {
				want = contract.ReasonMachineSilent
			}
			reply, err := e.q.Wait(e.ctx, contract.WaitRequest{IDs: []string{job.ID}})
			must(t, err)
			if len(reply.Jobs) != 1 || reply.Jobs[0].State != contract.StateQueued || reply.Jobs[0].Reason != want {
				t.Fatalf("waiting for %s: %+v", want, reply.Jobs)
			}
			view, err := e.q.View(e.ctx)
			must(t, err)
			if got := view.Plan.Reasons[job.ID].Code; got != want {
				t.Fatalf("displayed reason = %s, want %s", got, want)
			}
		})
	}
}

// A job with a fresh copy goes on elsewhere seconds after its machine falls
// silent. What the old machine still sends, once it is back, is refused.
func TestACopiedJobGoesOnElsewhereAtOnce(t *testing.T) {
	e := newEnv(t)
	e.q.checkinHints.now = e.clock.Now
	id := e.submit(spec("sh", "-c", "work")).ID
	old := e.start("a", "s1")
	r := running(old)
	r.CanMove = contract.MoveProgram
	e.checkin("a", "s1", r)
	e.checkin("b", "s1")
	e.checkin("c", "s1")
	_, gone := e.q.WatchCheckin(contract.WorkerSession{Machine: "a", Session: "s1"})
	gone()
	line := contract.LogBatch{Machine: "a", Session: "s1", Chunks: []contract.LogChunk{{Ref: old, Text: "late"}}}
	if err := e.q.AppendLogs(e.ctx, line); err != nil {
		t.Fatal(err)
	}
	next := func() *contract.Directive {
		for _, m := range []string{"b", "c"} {
			if d := find(e.checkin(m, "s1"), contract.ActStart); d != nil {
				return d
			}
		}
		return nil
	}
	e.clock.Advance(time.Second)
	e.tick()
	if d := next(); d != nil {
		t.Fatalf("given away after a second: %+v", d)
	}
	e.clock.Advance(awayAfter)
	e.tick()
	if !e.q.jobs[id].CutOff {
		t.Fatal("not marked as cut off")
	}
	e.tick()
	d := next()
	if d == nil || d.Ref.Attempt != 2 {
		t.Fatalf("not begun elsewhere: %+v", d)
	}
	on := e.q.attempts[store.AttemptID(d.Ref)].Machine
	e.checkin(on, "s1", running(d.Ref))
	if e.q.jobs[id].CutOff {
		t.Fatal("still marked once it runs again")
	}
	if !e.q.attempts[store.AttemptID(d.Ref)].CutOff {
		t.Fatal("the machine no longer knows why it has the job")
	}
	if err := e.q.AppendLogs(e.ctx, line); code(err) != code(contract.ErrStale) {
		t.Fatalf("late output: %v", err)
	}
	e.blobs.add(ref(7), ref(8))
	if _, err := e.q.PublishCheckpoint(e.ctx, contract.CheckpointPublication{Ref: old, Machine: "a", Session: "s1", Marker: ref(8),
		Checkpoint: contract.FileCheckpoint{Generation: 1, Files: contract.FileManifest{contract.ProgramPart(1, 0): ref(7)}}}); err == nil {
		t.Fatal("the old machine's copy was accepted")
	}
	if err := e.complete("a", "s1", old, true, contract.OutcomeAccepted, nil); err == nil {
		t.Fatal("the old machine's result was accepted")
	}
	if j := e.job(id); j.State == contract.StateSucceeded {
		t.Fatal("finished by the machine that lost it")
	}
}

// Each copy of a running job is fetched ahead by one machine it could go on at,
// and that is where it goes on.
func TestOneMachineStandsByWithTheCopy(t *testing.T) {
	standbyWithCopy(t, false)
}

func TestExitedAttemptStandbyDoesNotCarryAcrossCheckpoints(t *testing.T) {
	standbyWithCopy(t, true)
}

func standbyWithCopy(t *testing.T, newGeneration bool) {
	t.Helper()
	e := newEnv(t)
	e.cfg.Planner = pour.New()
	e.reopen()
	inv := inventory
	inv.Sandbox = append([]string{contract.SandboxMoves}, inv.Sandbox...)
	in := func(m string, cached []string, reports ...contract.AttemptReport) contract.CheckinReply {
		t.Helper()
		var disk []contract.DiskVolume
		if m == "aa" { // plenty of RAM, but no room for a launch
			disk = []contract.DiskVolume{{ID: "full", StateRoot: true, CacheRoot: true, WritesUnpaired: true}}
		}
		r, err := e.q.Checkin(e.ctx, contract.Checkin{Machine: m, Session: "s1", Ledger: "l", LedgerComplete: true, Inventory: &inv, Attempts: reports, Cached: cached,
			Sample: contract.Sample{Disk: disk, At: e.clock.Now(), Pools: []contract.Pool{{Name: "ram", CapacityBytes: inv.RAMBytes, FreeBytes: 30 << 30}}, FreeCPUs: 8}})
		if err != nil {
			t.Fatal(err)
		}
		return r
	}
	id := e.submit(spec("sh", "-c", "work")).ID
	in("a", nil)
	e.tick()
	at := find(in("a", nil), contract.ActStart).Ref
	r := running(at)
	r.CanMove = contract.MoveProgram
	in("a", nil, r)
	save := func(n int) {
		t.Helper()
		p := contract.CheckpointPublication{Ref: at, Machine: "a", Session: "s1", Marker: ref(100 + n),
			Checkpoint: contract.FileCheckpoint{Generation: int64(n), Files: contract.FileManifest{contract.ProgramPart(int64(n), 0): ref(n)}}}
		e.blobs.add(ref(n), ref(100+n))
		if _, err := e.q.PublishCheckpoint(e.ctx, p); err != nil {
			t.Fatal(err)
		}
		in("aa", nil)
		in("b", nil)
		in("c", nil)
		e.tick()
	}
	save(1)
	if b, c := in("b", nil).Prefetch, in("c", nil).Prefetch; b != id+"@1" || c != "" {
		t.Fatalf("b fetches %q, c %q", b, c)
	}
	got, err := e.q.FetchPrefetch(e.ctx, contract.PrefetchRequest{Machine: "b", Session: "s1", Ledger: "l", Job: id + "@1"})
	if err != nil || got.Inputs[standbyMark+contract.ProgramPart(1, 0)] != ref(1) {
		t.Fatalf("%+v, %v", got, err)
	}
	have := []string{contract.FileKey(ref(1))}
	in("c", have)
	e.tick()
	// A better cache elsewhere doesn't interrupt a fetch that can still finish here.
	if b, c := in("b", nil).Prefetch, in("c", have).Prefetch; b != id+"@1" || c != "" {
		t.Fatalf("changed a usable destination: b fetches %q, c %q", b, c)
	}
	if _, err := e.q.SetHostOff(e.ctx, contract.HostOff{Machine: "b", Off: true, Reason: "test"}); err != nil {
		t.Fatal(err)
	}
	e.tick()
	if _, err := e.q.FetchPrefetch(e.ctx, contract.PrefetchRequest{Machine: "b", Session: "s1", Ledger: "l", Job: id + "@1"}); !errors.Is(err, contract.ErrStale) {
		t.Fatalf("old hint after standby reassignment: %v", err)
	}
	if b, c := in("b", nil).Prefetch, in("c", have).Prefetch; b != "" || c != "" {
		t.Fatalf("one has it all, yet b fetches %q, c %q", b, c)
	}

	if got := e.viewOf(id).Copy; got == nil || got.Standby != "c" {
		t.Fatalf("c did not take over the copy: %+v", got)
	}
	if _, err := e.q.SetHostOff(e.ctx, contract.HostOff{Machine: "b", Off: false}); err != nil {
		t.Fatal(err)
	}
	e.tick()

	// Whoever goes on learns how much of the output is shown.
	e.q.checkinHints.now = e.clock.Now
	if err := e.q.AppendLogs(e.ctx, contract.LogBatch{Machine: "a", Session: "s1", Chunks: []contract.LogChunk{
		{Ref: at, Span: &contract.LogSpan{Stream: "combined", Count: 4, Data: []byte("some")}},
		{Ref: at, Span: &contract.LogSpan{Stream: "combined", Offset: 4, Count: 4, Data: []byte("more"), Tail: true}}}}); err != nil {
		t.Fatal(err)
	}
	shows := func(want string) {
		t.Helper()
		var got string
		ls, err := e.q.Logs(e.ctx, id, 0)
		for _, l := range ls {
			got += l.Text
		}
		if err != nil || got != want {
			t.Fatalf("its log is %q, %v, want %q", got, err, want)
		}
	}
	shows("some")                                 // it ended after its last copy, and its result isn't in
	r.CanMove, r.Phase = "", contract.PhaseExited // its guest ends just before its worker does
	in("a", nil, r)
	e.tick() // Let the queue plan after exit, while the result is still unaccepted.
	var newer []string
	if newGeneration {
		save(2)
		newer = []string{contract.FileKey(ref(2))}
		in("b", newer)
		e.tick()
	}
	_, gone := e.q.WatchCheckin(contract.WorkerSession{Machine: "a", Session: "s1"})
	gone()
	e.clock.Advance(awayAfter + time.Second)
	for range 2 {
		if d := find(in("b", newer), contract.ActStart); d != nil {
			if !newGeneration || d.Launch.Resume == nil || d.Launch.Resume.Generation != 2 {
				t.Fatalf("unexpected start on b: %v", d.Ref)
			}
			return
		}
		if d := find(in("c", have), contract.ActStart); newGeneration && d != nil {
			t.Fatalf("c is offered the job with an older copy: %v", d.Ref)
		}
		e.tick()
	}
	if newGeneration {
		if d := find(in("b", newer), contract.ActStart); d == nil || d.Launch.Resume == nil || d.Launch.Resume.Generation != 2 {
			t.Fatalf("b does not resume from the newer copy: %+v", d)
		}
		return
	}
	next := find(in("c", have), contract.ActStart)
	if next == nil || next.Launch.Resume == nil || next.Launch.Resume.Shown != 4 {
		t.Fatalf("c goes on with %+v", next)
	}
	// What c says itself, having refused the job, is nothing the job printed.
	if err := e.q.AppendLogs(e.ctx, contract.LogBatch{Machine: "c", Session: "s1", Chunks: []contract.LogChunk{
		{Ref: next.Ref, Span: &contract.LogSpan{Stream: "combined", Count: 7, Data: []byte("refused"), Apart: 7}}}}); err != nil {
		t.Fatal(err)
	}
	if n := e.q.shownSince(at, 3); n != 4 {
		t.Fatalf("%d bytes shown", n)
	}
	if err := e.q.AppendLogs(e.ctx, contract.LogBatch{Machine: "c", Session: "s1", Chunks: []contract.LogChunk{
		{Ref: next.Ref, Span: &contract.LogSpan{Stream: "combined", Offset: 7, Count: 4, Data: []byte("more"), Tail: true}}}}); err != nil {
		t.Fatal(err)
	}
	shows("somerefused")
	if err := e.complete("c", "s1", next.Ref, true, contract.OutcomeAccepted, nil); err != nil {
		t.Fatal(err)
	}
	shows("somerefusedmore")
	// The job is over, so its copies, which hold its memory, go at once.
	select {
	case <-e.q.FilesDropped():
	default:
		t.Fatal("nobody hears that its copies can go")
	}
	dropped, err := e.q.CondemnFiles(e.ctx, time.Unix(0, 2))
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Contains(dropped, ref(1)) || !slices.Contains(dropped, ref(101)) {
		t.Fatalf("only %v can go", dropped)
	}
}

// A copy goes only where the processor has all that its program may have found.
// With no such machine here the job starts over, and its log says why.
func TestACopyNeedsItsProcessor(t *testing.T) {
	e := newEnv(t)
	e.cfg.Planner = pour.New()
	e.reopen()
	in := func(m string, features []string, reports ...contract.AttemptReport) contract.CheckinReply {
		t.Helper()
		inv := inventory
		inv.Sandbox, inv.Features = append([]string{contract.SandboxMoves}, inv.Sandbox...), features
		r, err := e.q.Checkin(e.ctx, contract.Checkin{Machine: m, Session: "s1", Ledger: "l", LedgerComplete: true, Inventory: &inv, Attempts: reports,
			Sample: contract.Sample{At: e.clock.Now(), Pools: []contract.Pool{{Name: "ram", CapacityBytes: inv.RAMBytes, FreeBytes: 30 << 30}}, FreeCPUs: 8}})
		if err != nil {
			t.Fatal(err)
		}
		return r
	}
	more := []string{"fp", "ebf16"}
	id := e.submit(spec("sh", "-c", "work")).ID
	in("z", more)
	e.tick()
	at := find(in("z", more), contract.ActStart).Ref
	r := running(at)
	r.CanMove = contract.MoveProgram
	in("z", more, r)
	e.blobs.add(ref(1), ref(2))
	if _, err := e.q.PublishCheckpoint(e.ctx, contract.CheckpointPublication{Ref: at, Machine: "z", Session: "s1", Marker: ref(2),
		Checkpoint: contract.FileCheckpoint{Generation: 1, Needs: more, Files: contract.FileManifest{contract.ProgramPart(1, 0): ref(1)}}}); err != nil {
		t.Fatal(err)
	}
	e.q.checkinHints.now = e.clock.Now
	if err := e.q.AppendLogs(e.ctx, contract.LogBatch{Machine: "z", Session: "s1", Chunks: []contract.LogChunk{
		{Ref: at, Span: &contract.LogSpan{Stream: "combined", Count: 4, Data: []byte("more"), Tail: true}}}}); err != nil {
		t.Fatal(err)
	}
	in("b", []string{"fp"})
	in("c", more)
	e.tick()
	if b, c := in("b", []string{"fp"}).Prefetch, in("c", more).Prefetch; b != "" || c != id+"@1" {
		t.Fatalf("b fetches %q, c %q", b, c)
	}
	// Off for a moment, c is still one that can go on from it.
	off := func(off bool) {
		t.Helper()
		if _, err := e.q.SetHostOff(e.ctx, contract.HostOff{Machine: "c", Off: off, Reason: "test"}); err != nil {
			t.Fatal(err)
		}
	}
	off(true)
	for range 80 {
		e.clock.Advance(2 * time.Second)
		in("c", more)
		if d := find(in("b", []string{"fp"}), contract.ActStart); d != nil {
			t.Fatalf("b was given %+v while c was off", d)
		}
		e.tick()
	}
	if e.q.jobs[id].Checkpoint == nil {
		t.Fatal("the copy was dropped while c was off")
	}
	off(false)
	var d *contract.Directive
	for range 80 { // z is lost, and c before the job is its
		e.clock.Advance(2 * time.Second)
		if d = find(in("b", []string{"fp"}), contract.ActStart); d != nil {
			break
		}
		e.tick()
	}
	if d == nil || d.Launch.Resume != nil {
		t.Fatalf("b was given %+v", d)
	}
	var said bool
	if err := e.q.db.Read(func(tx *store.Tx) error {
		last, err := lastLog(tx, at)
		said = last != nil && !last.Tail && strings.Contains(last.Text, "starts over") && strings.Contains(last.Text, "ebf16")
		return err
	}); err != nil || !said {
		t.Fatalf("its log doesn't say that it starts over: %v", err)
	}
}

// With moving turned off where it was, and nowhere else on, a job that was put away
// starts over. While a machine set to move jobs only isn't ready, it waits.
func TestAPutAwayJobOutlivesTheSwitch(t *testing.T) {
	e := newEnv(t)
	in := func(set, ready bool, reports ...contract.AttemptReport) *contract.Directive {
		t.Helper()
		inv := inventory
		if inv.MovesJobs = set; ready {
			inv.Sandbox = append([]string{contract.SandboxMoves}, inv.Sandbox...)
		}
		r, err := e.q.Checkin(e.ctx, contract.Checkin{Machine: "a", Session: "s1", Ledger: "l", LedgerComplete: true, Inventory: &inv, Attempts: reports,
			Sample: contract.Sample{At: e.clock.Now(), Pools: []contract.Pool{{Name: "ram", CapacityBytes: inv.RAMBytes, FreeBytes: 30 << 30}}, FreeCPUs: 8}})
		if err != nil {
			t.Fatal(err)
		}
		return find(r, contract.ActStart)
	}
	id := e.submit(spec("sh", "-c", "work")).ID
	in(true, true)
	e.tick()
	at := in(true, true).Ref
	r := running(at)
	r.CanMove = contract.MoveProgram
	in(true, true, r)
	e.blobs.add(ref(1), ref(2))
	if _, err := e.q.PublishCheckpoint(e.ctx, contract.CheckpointPublication{Ref: at, Machine: "a", Session: "s1", Marker: ref(2),
		Checkpoint: contract.FileCheckpoint{Generation: 1, Files: contract.FileManifest{contract.ProgramPart(1, 0): ref(1)}}}); err != nil {
		t.Fatal(err)
	}
	if err := e.complete("a", "s1", at, false, contract.OutcomePlanned, nil); err != nil {
		t.Fatal(err)
	}
	next := func(set bool) (d *contract.Directive) {
		for i := 0; i < 90 && d == nil; i++ {
			e.clock.Advance(2 * time.Second)
			e.tick()
			d = in(set, false)
		}
		return d
	}
	if d := next(true); d != nil || !e.stored(id).Checkpoint.Whole() {
		t.Fatalf("its machine will be ready soon, yet it was given %+v", d)
	}
	if d := next(false); d == nil || d.Launch.Resume != nil {
		t.Fatalf("with moving off it was given %+v", d)
	}
}

// The machine that takes a copied job over is lost too, before the job woke there.
func TestATakeoverIsTakenOver(t *testing.T) {
	e := newEnv(t)
	e.q.checkinHints.now = e.clock.Now
	inv := inventory
	inv.Sandbox = append([]string{contract.SandboxMoves}, inv.Sandbox...)
	lost := map[string]bool{}
	in := func(m string, reports ...contract.AttemptReport) *contract.Directive {
		t.Helper()
		r, err := e.q.Checkin(e.ctx, contract.Checkin{Machine: m, Session: "s1", Inventory: &inv, Attempts: reports,
			Sample: contract.Sample{At: e.clock.Now(), Pools: []contract.Pool{{Name: "ram", CapacityBytes: inv.RAMBytes, FreeBytes: 30 << 30}}, FreeCPUs: 8}})
		if err != nil {
			t.Fatal(err)
		}
		return find(r, contract.ActStart)
	}
	lose := func(m string) (at string, d *contract.Directive) {
		t.Helper()
		_, gone := e.q.WatchCheckin(contract.WorkerSession{Machine: m, Session: "s1"})
		gone()
		lost[m] = true
		e.clock.Advance(awayAfter + time.Second)
		for range 2 {
			for _, m := range []string{"b", "c", "d", "e"} {
				if !lost[m] {
					if d := in(m); d != nil {
						return m, d
					}
				}
			}
			e.tick()
		}
		t.Fatalf("%s was lost, and nobody goes on", m)
		return
	}
	e.submit(spec("sh", "-c", "work"))
	in("a")
	e.tick()
	at := in("a").Ref
	r := running(at)
	r.CanMove = contract.MoveProgram
	in("a", r)
	e.blobs.add(ref(1), ref(2))
	if _, err := e.q.PublishCheckpoint(e.ctx, contract.CheckpointPublication{Ref: at, Machine: "a", Session: "s1", Marker: ref(2),
		Checkpoint: contract.FileCheckpoint{Generation: 1, Files: contract.FileManifest{contract.ProgramPart(1, 0): ref(1)}}}); err != nil {
		t.Fatal(err)
	}
	for _, m := range []string{"b", "c", "d", "e"} {
		in(m)
	}
	next, _ := lose("a")
	if _, d := lose(next); d.Ref.Attempt != 3 || d.Launch.Resume == nil {
		t.Fatalf("it goes on with %+v", d)
	}
}

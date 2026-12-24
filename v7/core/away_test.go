package core

import (
	"testing"
	"time"

	"mycelium/v7/contract"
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
	e.tick()
	d := next()
	if d == nil || d.Ref.Attempt != 2 {
		t.Fatalf("not begun elsewhere: %+v", d)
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

// Each copy of a running job is fetched ahead by one machine it could go on at.
func TestOneMachineStandsByWithTheCopy(t *testing.T) {
	e := newEnv(t)
	inv := inventory
	inv.Sandbox = append([]string{contract.SandboxMoves}, inv.Sandbox...)
	in := func(m string, cached []string, reports ...contract.AttemptReport) contract.CheckinReply {
		t.Helper()
		r, err := e.q.Checkin(e.ctx, contract.Checkin{Machine: m, Session: "s1", Ledger: "l", LedgerComplete: true, Inventory: &inv, Attempts: reports, Cached: cached,
			Sample: contract.Sample{At: e.clock.Now(), Pools: []contract.Pool{{Name: "ram", CapacityBytes: inv.RAMBytes, FreeBytes: 30 << 30}}, FreeCPUs: 8}})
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
	in("c", []string{contract.FileKey(ref(1))})
	e.tick()
	if b, c := in("b", nil).Prefetch, in("c", []string{contract.FileKey(ref(1))}).Prefetch; b != "" || c != "" {
		t.Fatalf("one has it all, yet b fetches %q, c %q", b, c)
	}

	// Whoever goes on learns how much of the output is shown.
	e.q.checkinHints.now = e.clock.Now
	if err := e.q.AppendLogs(e.ctx, contract.LogBatch{Machine: "a", Session: "s1", Chunks: []contract.LogChunk{
		{Ref: at, Span: &contract.LogSpan{Stream: "combined", Count: 4, Data: []byte("some")}}}}); err != nil {
		t.Fatal(err)
	}
	_, gone := e.q.WatchCheckin(contract.WorkerSession{Machine: "a", Session: "s1"})
	gone()
	e.clock.Advance(awayAfter + time.Second)
	for range 2 {
		in("b", nil)
		in("c", nil)
		e.tick()
	}
	next := find(in("b", nil), contract.ActStart)
	if next == nil || next.Launch.Resume == nil || next.Launch.Resume.Shown != 4 {
		t.Fatalf("b goes on with %+v", next)
	}
}

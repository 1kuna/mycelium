package core

import (
	"bytes"
	"cmp"
	"context"
	"errors"
	"fmt"
	"log"
	"path/filepath"
	"slices"
	"strings"
	"syscall"
	"testing"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/files"
	"mycelium/v7/learn"
	"mycelium/v7/localfs"
	"mycelium/v7/pour"
	"mycelium/v7/room"
)

// During a rolling upgrade an older stager reports only the storage class.
// New workers also have the allocation error at the point of refusal.
func TestStorageRefusalAlwaysCarriesHeadroom(t *testing.T) {
	t.Parallel()
	for _, errno := range []error{nil, syscall.ENOSPC, syscall.EDQUOT} {
		t.Run(fmt.Sprint(errno), func(t *testing.T) {
			e := newEnv(t)
			e.cfg.Planner = pour.New()
			e.reopen()
			j := e.submit(spec("x"))
			const room = 12 << 30
			checkin := func(at time.Time, room uint64, reports ...contract.AttemptReport) contract.CheckinReply {
				inv := inventory
				sample := contract.Sample{At: e.clock.Now(), DiskAt: at, FreeCPUs: 8,
					Pools: []contract.Pool{{Name: "ram", CapacityBytes: inv.RAMBytes, FreeBytes: 30 << 30}},
					Disk: []contract.DiskVolume{{ID: "worker", StateRoot: true, CacheRoot: true,
						TotalBytes: 128 << 30, FreeBytes: 72 << 30, LentBytes: 50 << 30, RoomBytes: room}}}
				reply, err := e.q.Checkin(e.ctx, contract.Checkin{Machine: "m1", Session: "s1", Inventory: &inv,
					SupportsSharedHost: true, Sample: sample, Attempts: reports})
				if err != nil {
					t.Fatal(err)
				}
				return reply
			}
			checkin(t0, room)
			e.tick()
			first := find(checkin(t0, room), contract.ActStart)
			if first == nil {
				t.Fatal("missing offer")
			}
			cause := &contract.Cause{Operation: "input_staging", Class: "storage_full"}
			if errno != nil {
				cause = (&contract.Cause{Operation: "launch", Class: "host", Code: "launch_failed"}).Headroom(fmt.Errorf("setup: %w", errno))
				if cause == nil || cause.Code != contract.CauseDiskHeadroom {
					t.Fatalf("untyped launch refusal: %+v", cause)
				}
			}
			checkin(t0, room, contract.AttemptReport{Ref: first.Ref, Phase: contract.PhaseRefused, Cause: cause})
			e.reopen()
			e.clock.Advance(time.Second)
			checkin(e.clock.Now(), room)
			e.tick()
			got := e.job(j.ID)
			if got.State != contract.StateQueued || got.Losses != 0 || got.ExecutionCause == nil ||
				got.ExecutionCause.Code != contract.CauseDiskHeadroom || got.Hold == nil || got.Hold.Scope != "m1" ||
				got.Hold.By != nil || !strings.Contains(got.Hold.Clears, "more disk room") {
				t.Fatalf("disk refusal after restart: state %s, losses %d, cause %+v, hold %+v", got.State, got.Losses, got.ExecutionCause, got.Hold)
			}
			if retry := find(checkin(t0, room+1<<30), contract.ActStart); retry != nil {
				t.Fatalf("older disk sample cleared the wait: %+v", retry.Ref)
			}
			e.clock.Advance(time.Second)
			checkin(e.clock.Now(), room+1<<30)
			e.tick()
			retry := find(checkin(e.clock.Now(), room+1<<30), contract.ActStart)
			if retry == nil || retry.Ref.Job != j.ID {
				t.Fatalf("fresh disk room did not retry the original job: %+v", retry)
			}
		})
	}
}

func TestDiskRecoveryBeforeRefusalDelivery(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	e.cfg.Planner = pour.New()
	e.reopen()
	s := spec("true")
	s.Disk = &contract.DiskNeeds{MinScratchBytes: 4 << 30}
	j := e.submit(s)
	const room = 12 << 30
	checkin := func(at time.Time, capacity uint64, reports ...contract.AttemptReport) contract.CheckinReply {
		t.Helper()
		inv := inventory
		sample := contract.Sample{At: e.clock.Now(), DiskAt: at, FreeCPUs: 8,
			Pools: []contract.Pool{{Name: "ram", CapacityBytes: inv.RAMBytes, FreeBytes: 30 << 30}},
			Disk: []contract.DiskVolume{{ID: "worker", StateRoot: true, CacheRoot: true,
				TotalBytes: 128 << 30, FreeBytes: 72 << 30, LentBytes: 50 << 30, RoomBytes: capacity}}}
		reply, err := e.q.Checkin(e.ctx, contract.Checkin{Machine: "m1", Session: "s1", Inventory: &inv,
			SupportsSharedHost: true, Sample: sample, Attempts: reports})
		if err != nil {
			t.Fatal(err)
		}
		return reply
	}
	checkin(t0, room)
	e.tick()
	first := find(checkin(t0, room), contract.ActStart)
	if first == nil {
		t.Fatal("missing initial grant")
	}
	e.clock.Advance(time.Second)
	refusedAt := e.clock.Now()
	e.clock.Advance(time.Second)
	// The refusal was held for its logs. Its check-in already sees the
	// recovered volume, while the refusal still describes the full one.
	checkin(e.clock.Now(), room, contract.AttemptReport{
		Ref: first.Ref, Phase: contract.PhaseRefused,
		Cause:   &contract.Cause{Operation: "start", Class: "host", Code: contract.CauseDiskHeadroom},
		Refused: &contract.Refusal{Kind: contract.RefusedDisk, At: refusedAt, Room: map[string]uint64{"worker": 0}},
	})
	e.reopen()
	e.clock.Advance(time.Second)
	checkin(e.clock.Now(), 1<<30)
	e.tick()
	if got := find(checkin(e.clock.Now(), 1<<30), contract.ActStart); got != nil {
		t.Fatalf("a newer reading that cannot fit the grant authorized it: %+v", got.Ref)
	}
	e.clock.Advance(time.Second)
	checkin(e.clock.Now(), room)
	e.tick()
	retry := find(checkin(e.clock.Now(), room), contract.ActStart)
	if retry == nil || retry.Ref.Job != j.ID {
		t.Fatalf("the already recovered volume did not retry the original job: %+v", retry)
	}
	if got := e.job(j.ID); got.Losses != 0 || got.InfrastructureRetries != 0 {
		t.Fatalf("disk recovery was charged as a retry: %+v", got)
	}
}

// A launch can fail before the worker takes custody (refusal) or after
// (exit). The same host condition must lead to the same retry decision.
func TestLaunchFailureDecision(t *testing.T) {
	t.Parallel()
	for _, via := range []string{"refusal", "exit"} {
		for _, code := range []string{"launch_unavailable", "launch_failed", "launcher_failed", "supervisor_failed", contract.CauseDiskHeadroom, contract.CauseMemoryHeadroom} {
			t.Run(via+"/"+code, func(t *testing.T) {
				e := newEnv(t)
				e.cfg.Planner = pour.New()
				e.reopen()
				s := spec("x")
				s.Class = "production"
				j := e.submit(s)
				e.checkin("m1", "s1")
				e.tick()
				first := find(e.checkin("m1", "s1"), contract.ActStart)
				if first == nil {
					t.Fatal("missing first offer")
				}
				cause := &contract.Cause{Operation: "launch", Class: "host", Code: code, Reason: "launch could not proceed"}
				if via == "refusal" {
					e.checkin("m1", "s1", contract.AttemptReport{Ref: first.Ref, Phase: contract.PhaseRefused, Cause: cause})
				} else {
					err := e.q.Complete(e.ctx, contract.AttemptResult{Ref: first.Ref, Machine: "m1", Session: "s1",
						Released: true, Outcome: contract.OutcomeHostFault, Cause: cause})
					if err != nil {
						t.Fatal(err)
					}
				}
				e.reopen()
				e.checkin("m1", "s1")
				e.tick()
				if retry := find(e.checkin("m1", "s1"), contract.ActStart); retry != nil {
					t.Fatalf("immediate reoffer after restart: %+v", retry.Ref)
				}
				losses, outcome := 0, contract.OutcomeHostFault
				switch code {
				case contract.CauseDiskHeadroom, contract.CauseMemoryHeadroom:
					outcome = contract.OutcomePlanned
				case "launcher_failed", "supervisor_failed":
					losses = 1
				}
				got := e.job(j.ID)
				if got.State != contract.StateQueued || got.InfrastructureRetries != losses || got.Losses != losses ||
					got.ExecutionCause == nil || *got.ExecutionCause != *cause || e.lastObs().Outcome != outcome {
					t.Fatalf("state %s, losses %d, retries %d, cause %+v, outcome %s", got.State, got.Losses, got.InfrastructureRetries, got.ExecutionCause, e.lastObs().Outcome)
				}
				e.checkin("m2", "s2")
				e.tick()
				retry := find(e.checkin("m2", "s2"), contract.ActStart)
				if retry == nil || retry.Ref.Job != j.ID {
					t.Fatal("a launch refusal blocked a healthy peer")
				}
				e.clock.Advance(time.Second)
				second := &contract.Cause{Operation: "launch", Class: "host", Code: contract.CauseDiskHeadroom, Reason: "worker disk is full"}
				e.checkin("m2", "s2", contract.AttemptReport{Ref: retry.Ref, Phase: contract.PhaseRefused, Cause: second})
				e.reopen()
				e.checkin("m1", "s1")
				e.checkin("m2", "s2")
				e.tick()
				got = e.job(j.ID)
				if got.Hold == nil || got.Hold.Scope != "m1" || !strings.Contains(got.Hold.Detail, cause.Reason) ||
					got.ExecutionCause == nil || *got.ExecutionCause != *second {
					t.Fatalf("mixed up the next worker and the last failure: hold %+v, cause %+v", got.Hold, got.ExecutionCause)
				}
			})
		}
	}
}

func TestStandaloneSupersededReservationWaitsForNewSample(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	e.cfg.Planner = pour.New()
	e.reopen()
	j := e.submit(spec("x"))
	checkin := func(sequence uint64, reports ...contract.AttemptReport) contract.CheckinReply {
		inv := inventory
		sample := contract.Sample{At: e.clock.Now(), Sequence: sequence, FreeCPUs: 8,
			Pools: []contract.Pool{{Name: "ram", CapacityBytes: inv.RAMBytes, FreeBytes: 30 << 30}}}
		reply, err := e.q.Checkin(e.ctx, contract.Checkin{Machine: "m1", Session: "s1", Inventory: &inv, Sample: sample, Attempts: reports})
		if err != nil {
			t.Fatal(err)
		}
		return reply
	}
	checkin(5)
	e.tick()
	first := find(checkin(5), contract.ActStart)
	if first == nil {
		t.Fatal("missing first offer")
	}
	checkin(5, contract.AttemptReport{Ref: first.Ref, Phase: contract.PhaseRefused,
		Cause: &contract.ErrLaunchRAM.Cause, RefusedSequence: 5})
	e.tick()
	if retry := find(checkin(5), contract.ActStart); retry != nil {
		t.Fatalf("reoffered a reservation on the refused sample: %+v", retry.Ref)
	}
	if got := e.job(j.ID); got.Losses != 0 || got.Hold == nil || got.Hold.Kind != contract.ReasonWaitingForRoom ||
		got.Hold.Detail != "awaiting a RAM reading to confirm available memory" {
		t.Fatalf("superseded sample did not report a memory wait: %+v", got)
	}
	e.clock.Advance(time.Second)
	checkin(6)
	e.tick()
	if retry := find(checkin(6), contract.ActStart); retry == nil || retry.Ref.Job != j.ID {
		t.Fatalf("fresh sample did not retry the original reservation: %+v", retry)
	}
}

func TestSupersededHostRAMWaitsForRoom(t *testing.T) {
	t.Parallel()
	const gib = 1 << 30
	const mib = 1 << 20
	for _, tc := range []struct {
		name     string
		stated   bool
		capacity uint64
	}{
		{"resize a capacity guess", false, 8 * gib},
		{"retry a stated size when more room appears", true, 9 * gib},
		{"retry a stated size at exact fit", true, 8 * gib},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := newEnv(t)
			e.cfg.Planner = pour.New()
			if tc.stated {
				e.cfg.Variants = func(s contract.Spec, ext *contract.Extension) ([]contract.Variant, error) {
					variants, err := cpuVariants(s, ext)
					variants[0].FirstRunHost = 8 << 30
					return variants, err
				}
			}
			e.reopen()
			j := e.submit(spec("x"))
			inv := inventory
			inv.RAMBytes, inv.LogicalCPUs = tc.capacity, 1
			sample := func(sequence, free uint64) contract.Sample {
				return contract.Sample{At: e.clock.Now(), Sequence: sequence, FreeCPUs: 1,
					Pools: []contract.Pool{{Name: "ram", CapacityBytes: inv.RAMBytes, FreeBytes: free}}}
			}
			checkin := func(s contract.Sample, reports ...contract.AttemptReport) contract.CheckinReply {
				reply, err := e.q.Checkin(e.ctx, contract.Checkin{Machine: "m1", Session: "s1", Inventory: &inv, Sample: s, Attempts: reports})
				if err != nil {
					t.Fatal(err)
				}
				return reply
			}
			offer := func(s contract.Sample) *contract.Directive {
				checkin(s)
				e.tick()
				return find(checkin(s), contract.ActStart)
			}
			start := offer(sample(1, 8*gib))
			if start == nil {
				t.Fatal("no first grant")
			}
			if got := start.Launch.Expected["ram"]; got != 8*gib {
				t.Fatalf("expected a full-pool grant, got %d bytes", got)
			}
			admit := func(d *contract.Directive, s contract.Sample) (string, uint64) {
				mv := contract.MachineView{Inventory: inv, Sample: s, Running: []contract.RunningAttempt{
					{Ref: d.Ref, Expected: d.Launch.Expected},
				}}
				return room.Refuses(&mv, "", nil, s.At)
			}
			refuse := func(d *contract.Directive, s contract.Sample) contract.AttemptReport {
				cause := contract.ErrLaunchRAM.Cause
				var short uint64
				cause.Reason, short = admit(d, s)
				if cause.Reason != "host RAM reservations no longer fit above the launch reserve" {
					t.Fatalf("worker admission said %q for %v, free %d", cause.Reason, d.Launch.Expected, s.Pools[0].FreeBytes)
				}
				evidence := s.RefusedGrant(cause.Reason, d.Launch.Expected["ram"], short)
				return contract.AttemptReport{Ref: d.Ref, Phase: contract.PhaseRefused, Cause: &cause, RefusedSequence: s.Sequence, Refused: &evidence}
			}
			if tc.stated {
				e.clock.Advance(100 * time.Millisecond)
				r := refuse(start, sample(2, 8*gib-7*mib))
				e.clock.Advance(100 * time.Millisecond)
				checkin(sample(3, 8*gib), r)
				for i, free := range []uint64{8 * gib, 8*gib - 2*mib, min(tc.capacity, 8*gib+2*mib)} {
					e.clock.Advance(100 * time.Millisecond)
					if retry := offer(sample(uint64(4+i), free)); retry != nil {
						t.Fatalf("regranted at the same opening: %+v", retry)
					}
				}
				if got := e.job(j.ID); got.Hold == nil || got.Hold.Code != contract.ReasonMemoryHeadroom || got.Losses != 0 {
					t.Fatalf("didn't explain the RAM wait: %+v", got)
				}
				free := uint64(8*gib + 7*mib)
				if tc.capacity == 8*gib {
					free = 8 * gib
					e.clock.Advance(time.Second)
				}
				start = offer(sample(7, free))
				if start == nil || start.Launch.Expected["ram"] != 8*gib {
					t.Fatalf("didn't retry the original size once it could fit: %+v", start)
				}
				if why, _ := admit(start, sample(8, 8*gib)); why != "" {
					t.Fatalf("the retry didn't fit exactly: %s", why)
				}
				return
			}
			regrants := 0
			for i, dip := range []uint64{7 * mib, 5 * mib, 6 * mib} {
				sequence := uint64(2 + 2*i)
				e.clock.Advance(100 * time.Millisecond)
				if start != nil {
					r := refuse(start, sample(sequence, 8*gib-dip))
					e.clock.Advance(100 * time.Millisecond)
					checkin(sample(sequence+1, 8*gib), r)
				}
				start = offer(sample(sequence+1, 8*gib))
				if start != nil && start.Launch.Expected["ram"] == 8*gib {
					regrants++
				} else {
					break
				}
			}
			if regrants != 0 {
				t.Fatalf("granted %s the same full pool %d times after the worker refused it", j.ID, regrants)
			}
			if start == nil || start.Launch.Expected["ram"] != 8*gib-7*mib {
				t.Fatalf("didn't resize the full-pool guess to the worker's opening: %+v", start)
			}
			for _, dip := range []uint64{7 * mib, 5 * mib, 6 * mib, 7 * mib} {
				if why, _ := admit(start, sample(4, 8*gib-dip)); why != "" {
					t.Fatalf("the new grant still refuses when room wobbles: %s", why)
				}
			}
		})
	}
}

// A worker that freed its file cache and still lacked room gets the job back
// after a while, or once a reading shows room that needs no cache freed. The
// job loses nothing.
func TestCacheNotFreedWaits(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	e.cfg.Planner = pour.New()
	e.reopen()
	j := e.submit(spec("x"))
	cache := uint64(30 << 30)
	checkin := func(reports ...contract.AttemptReport) contract.CheckinReply {
		r, err := e.q.Checkin(e.ctx, contract.Checkin{Machine: "m1", Session: "s1", Inventory: &inventory, Attempts: reports, SupportsSharedHost: true,
			Sample: contract.Sample{At: e.clock.Now(), FreeCPUs: 8, Pools: []contract.Pool{{Name: "ram", CapacityBytes: inventory.RAMBytes, FreeBytes: 30 << 30, ReclaimableBytes: cache}}}})
		if err != nil {
			t.Fatal(err)
		}
		return r
	}
	offer := func() *contract.Directive {
		checkin()
		e.tick()
		return find(checkin(), contract.ActStart)
	}
	cause := contract.ErrLaunchRAM.Cause
	cause.DetailCode, cause.Reason = contract.DetailCacheNotFreed, "not enough RAM after the worker dropped file cache"
	for _, wait := range []time.Duration{time.Minute, 2 * time.Minute} {
		first := offer()
		if first == nil {
			t.Fatal("the route was not tried")
		}
		checkin(contract.AttemptReport{Ref: first.Ref, Phase: contract.PhaseRefused, Cause: &cause})
		e.clock.Advance(wait - time.Second)
		if early := offer(); early != nil {
			t.Fatalf("tried again before %s", wait)
		}
		if got := e.job(j.ID); got.State != contract.StateQueued || got.Losses != 0 || got.Starts != 0 || got.InfrastructureRetries != 0 || got.Hold == nil ||
			got.Hold.Code != contract.ReasonRetrying || !strings.Contains(got.Hold.Detail, cause.Reason) {
			t.Fatalf("job %+v, hold %+v", got, got.Hold)
		}
		e.clock.Advance(time.Second)
	}
	last := offer()
	if last == nil {
		t.Fatal("the route stayed closed")
	}
	checkin(contract.AttemptReport{Ref: last.Ref, Phase: contract.PhaseRefused, Cause: &cause})
	e.clock.Advance(time.Second)
	if offer() != nil {
		t.Fatal("tried again while cache still holds the room")
	}
	cache = 0
	e.clock.Advance(time.Second)
	if offer() == nil {
		t.Fatal("room that needs no cache freed did not end the wait")
	}
}

// The next person to look has the queue's record, not the worker's log.
func TestALostStartSaysWhy(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	j := e.submit(spec("x"))
	ref := e.start("m1", "s1")
	cause := &contract.Cause{Operation: "launch", Class: "host", Code: "launcher_failed", DetailCode: "signal_refused", Reason: "operation not permitted"}
	if err := e.q.Complete(e.ctx, contract.AttemptResult{Ref: ref, Machine: "m1", Session: "s1", Released: true, Outcome: contract.OutcomeHostFault, Cause: cause}); err != nil {
		t.Fatal(err)
	}
	history, err := e.q.Ledger(e.ctx, j.ID, 0, -1, 100)
	if err != nil || !slices.ContainsFunc(history.Entries, func(h contract.LedgerEntry) bool {
		return h.Reason == "lost: launch host launcher_failed: signal_refused: operation not permitted"
	}) {
		t.Fatalf("history %+v, %v", history, err)
	}
}

// A refused launch closes its route for a while, longer each time in a row.
// A restarted worker is tried at once, and a launch that works starts afresh.
func TestLaunchFaultRetriesLaterEachTime(t *testing.T) {
	t.Parallel()
	for _, code := range []string{"launch_failed", "launch_unavailable", contract.CauseDarwinPlainJobIsolation, "launcher_failed", "supervisor_failed",
		"staging_failed", contract.CauseEnvironmentBuildFailed} {
		t.Run(code, func(t *testing.T) {
			e := newEnv(t)
			e.cfg.Planner = pour.New()
			e.reopen()
			j := e.submit(spec("x"))
			session := "s1"
			cause := &contract.Cause{Operation: "launch", Class: "host", Code: code}
			if code == contract.CauseEnvironmentBuildFailed {
				cause.Operation, cause.DetailCode = "environment", contract.BuildDiagnosticMissingTool
			}
			offer := func() *contract.Directive {
				e.checkin("m1", session)
				e.tick()
				return find(e.checkin("m1", session), contract.ActStart)
			}
			refuse := func(wait time.Duration) {
				t.Helper()
				start := offer()
				if start == nil {
					t.Fatal("the route was not tried")
				}
				e.checkin("m1", session, contract.AttemptReport{Ref: start.Ref, Phase: contract.PhaseRefused,
					Cause: cause})
				e.reopen()
				e.clock.Advance(wait - time.Second)
				if early := offer(); early != nil {
					t.Fatalf("tried again before %s", wait)
				}
				if got := e.job(j.ID); got.State != contract.StateQueued || got.Hold == nil || got.Hold.Code != contract.ReasonRetrying ||
					got.Hold.Owner != contract.OwnerMycelium || !strings.Contains(got.Hold.Detail, "Last completed step") &&
					!strings.Contains(got.Hold.Detail, "environment build failed: "+contract.BuildDiagnosticMissingTool) {
					t.Fatalf("hold %+v", got.Hold)
				}
				e.clock.Advance(time.Second)
			}
			for _, minutes := range []time.Duration{1, 2, 4, 8, 16, 32, 32} {
				refuse(minutes * time.Minute)
			}
			ref := e.start("m1", session)
			if err := e.complete("m1", session, ref, false, contract.OutcomeHostFault, nil); err != nil {
				t.Fatal(err)
			}
			refuse(time.Minute)

			start := offer()
			e.checkin("m1", session, contract.AttemptReport{Ref: start.Ref, Phase: contract.PhaseRefused,
				Cause: cause})
			inv := inventory
			if _, err := e.q.Checkin(e.ctx, contract.Checkin{
				Machine: "m1", Session: "s2", PreviousSession: "s1", Inventory: &inv,
				Sample: contract.Sample{At: e.clock.Now(), Pools: []contract.Pool{
					{Name: "ram", CapacityBytes: inv.RAMBytes, FreeBytes: 30 << 30},
				}, FreeCPUs: 8},
			}); err != nil {
				t.Fatal(err)
			}
			session = "s2"
			if offer() == nil {
				t.Fatal("a restarted worker was not tried")
			}
		})
	}
}

func TestLaunchBusyRetriesThroughPlacement(t *testing.T) {
	t.Parallel()
	for _, peer := range []bool{false, true} {
		t.Run(fmt.Sprintf("peer=%t", peer), func(t *testing.T) {
			e := newEnv(t)
			e.cfg.Planner = pour.New()
			e.reopen()
			j := e.submit(spec("x"))
			e.checkin("m1", "s1")
			e.tick()
			first := find(e.checkin("m1", "s1"), contract.ActStart)
			if first == nil {
				t.Fatal("missing first launch")
			}
			cause := &contract.Cause{Operation: "launch", Class: "host", Code: contract.CauseLaunchBusy,
				Reason: "the worker could not acquire a file or process resource during launch: too many open files"}
			if peer {
				e.checkin("m2", "s2")
			}
			if peer {
				e.checkin("m1", "s1", contract.AttemptReport{Ref: first.Ref, Phase: contract.PhaseRefused, Cause: cause})
			} else {
				must(t, e.q.Complete(e.ctx, contract.AttemptResult{Ref: first.Ref, Machine: "m1", Session: "s1",
					Released: true, Outcome: contract.OutcomeHostFault, Cause: cause}))
			}
			machine, session := "m1", "s1"
			if peer {
				machine, session = "m2", "s2"
				e.checkin(machine, session)
			}
			next := e.start(machine, session)
			if next.Job != j.ID || next.Attempt != 2 {
				t.Fatalf("unexpected next launch on %s: %+v", machine, next)
			}
			must(t, e.complete(machine, session, next, true, contract.OutcomeAccepted, nil))
			if got := e.job(j.ID); got.State != contract.StateSucceeded || got.Losses != 0 || got.InfrastructureRetries != 0 {
				t.Fatalf("unexpected result after retry: %+v", got)
			}
			misses, err := e.q.CapacityHistory(e.clock.Now().Add(-time.Hour), e.clock.Now())
			must(t, err)
			if !slices.ContainsFunc(misses, func(m contract.CapacityMiss) bool {
				return m.Cause == contract.CauseLaunchBusy && m.Machine == "m1" && m.Refusal == cause.Reason
			}) {
				t.Fatalf("missing launch refusal diagnosis: %+v", misses)
			}
		})
	}
}

func TestRoomHoldLogsItsReadingOnce(t *testing.T) {
	e := newEnv(t)
	e.cfg.Planner = pour.New()
	e.reopen()
	var logged bytes.Buffer
	previous := log.Writer()
	log.SetOutput(&logged)
	defer log.SetOutput(previous)
	j := e.submit(spec("x"))
	inv := inventory
	for range 3 {
		e.clock.Advance(time.Second)
		if _, err := e.q.Checkin(e.ctx, contract.Checkin{Machine: "m1", Session: "s1", Inventory: &inv, Sample: contract.Sample{At: e.clock.Now(), FreeCPUs: 8,
			Pools: []contract.Pool{{Name: "ram", CapacityBytes: inv.RAMBytes, FreeBytes: 30 << 30, ReserveBytes: 4 << 30, Pressure: true}}}}); err != nil {
			t.Fatal(err)
		}
		e.tick()
	}
	want := fmt.Sprintf("code=waiting_for_room machine=%q kind=ram_pressure free_bytes=%d reclaimable_bytes=0 releasable_bytes=0 reserve_bytes=%d room_bytes=%d pressure=true", "m1", 30<<30, 4<<30, 26<<30)
	if got := logged.String(); strings.Count(got, "kind=ram_pressure") != 1 || !strings.Contains(got, "wait job="+j.ID) || !strings.Contains(got, want) {
		t.Fatalf("want one line %q, got:\n%s", want, got)
	}
}

func TestRAMAllocationWaitsForRecovery(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	e.cfg.Planner = pour.New()
	e.reopen()
	j := e.submit(spec("x"))
	const free = 30 << 30
	checkin := func(at time.Time, room uint64, stale, pressured bool, reports ...contract.AttemptReport) contract.CheckinReply {
		inv := inventory
		sample := contract.Sample{At: at, MemoryStale: stale, FreeCPUs: 8,
			Pools: []contract.Pool{{Name: "ram", CapacityBytes: inv.RAMBytes, FreeBytes: room, Pressure: pressured}}}
		reply, err := e.q.Checkin(e.ctx, contract.Checkin{Machine: "m1", Session: "s1", Inventory: &inv, Sample: sample, Attempts: reports})
		if err != nil {
			t.Fatal(err)
		}
		return reply
	}

	refusedAt := e.clock.Now()
	checkin(refusedAt, free, false, false)
	e.tick()
	first := find(checkin(refusedAt, free, false, false), contract.ActStart)
	if first == nil {
		t.Fatal("missing first offer")
	}
	cause := &contract.Cause{Operation: "launch", Class: "host", Code: contract.CauseMemoryHeadroom, Reason: "the worker needs more RAM"}
	checkin(refusedAt, free, false, false, contract.AttemptReport{Ref: first.Ref, Phase: contract.PhaseRefused, Cause: cause})
	e.reopen()
	e.clock.Advance(2 * time.Minute)

	for _, sample := range []struct {
		name             string
		at               time.Time
		room             uint64
		stale, pressured bool
	}{
		{name: "unchanged beyond the old delay", at: e.clock.Now(), room: free},
		{name: "old observation with room", at: refusedAt, room: free + 1<<29},
		{name: "stale observation with room", at: e.clock.Now(), room: free + 1<<29, stale: true},
		{name: "healthy bytes but OS pressure", at: e.clock.Now(), room: free + 1<<29, pressured: true},
	} {
		t.Run(sample.name, func(t *testing.T) {
			checkin(sample.at, sample.room, sample.stale, sample.pressured)
			e.tick()
			if retry := find(checkin(sample.at, sample.room, sample.stale, sample.pressured), contract.ActStart); retry != nil {
				t.Fatalf("retried without fresh recovery evidence: %+v", retry.Ref)
			}
		})
	}
	checkin(e.clock.Now(), free, false, false)
	e.tick()
	got := e.job(j.ID)
	if got.State != contract.StateQueued || got.InfrastructureRetries != 0 || got.Losses != 0 ||
		got.Hold == nil || got.Hold.Code != contract.ReasonMemoryHeadroom || got.Hold.Scope != "m1" || got.Hold.Detail != cause.Reason {
		t.Fatalf("expected a resource wait without a loss: state %s, retries %d, losses %d, hold %+v",
			got.State, got.InfrastructureRetries, got.Losses, got.Hold)
	}
	e.clock.Advance(time.Second)
	now := e.clock.Now()
	checkin(now, free+1<<29, false, false)
	e.tick()
	retry := find(checkin(now, free+1<<29, false, false), contract.ActStart)
	if retry == nil || retry.Ref.Job != j.ID {
		t.Fatalf("new headroom did not retry the original job: %+v", retry)
	}
}

func TestRAMRecoveryBeforeRefusalDelivery(t *testing.T) {
	t.Parallel()
	for _, via := range []string{"refusal", "exit"} {
		t.Run(via, func(t *testing.T) {
			e := newEnv(t)
			e.cfg.Planner = pour.New()
			e.reopen()
			j := e.submit(spec("x"))
			inv := inventory
			c := contract.Checkin{Machine: "m1", Session: "s1", Inventory: &inv,
				Sample: contract.Sample{At: e.clock.Now(), FreeCPUs: 8,
					Pools: []contract.Pool{{Name: "ram", CapacityBytes: inv.RAMBytes, FreeBytes: 30 << 30}}}}
			check := func() contract.CheckinReply {
				t.Helper()
				reply, err := e.q.Checkin(e.ctx, c)
				if err != nil {
					t.Fatal(err)
				}
				return reply
			}
			check()
			e.tick()
			first := find(check(), contract.ActStart)
			if first == nil {
				t.Fatal("missing initial grant")
			}
			e.clock.Advance(time.Second)
			refused := &contract.Refusal{Kind: contract.RefusedRAM, At: e.clock.Now(), Room: map[string]uint64{"ram": 0}}
			e.clock.Advance(time.Second)
			c.Sample.At = e.clock.Now()
			cause := &contract.Cause{Operation: "launch", Class: "host", Code: contract.CauseMemoryHeadroom}
			if via == "refusal" {
				c.Attempts = []contract.AttemptReport{{Ref: first.Ref, Phase: contract.PhaseRefused, Cause: cause, Refused: refused}}
				check()
				c.Attempts = nil
			} else {
				check()
				if err := e.q.Complete(e.ctx, contract.AttemptResult{Ref: first.Ref, Machine: c.Machine, Session: c.Session,
					Released: true, Outcome: contract.OutcomeHostFault, Cause: cause, Refused: refused}); err != nil {
					t.Fatal(err)
				}
			}
			e.reopen()
			check()
			e.tick()
			retry := find(check(), contract.ActStart)
			if retry == nil || retry.Ref.Job != j.ID {
				t.Fatalf("the already recovered RAM reading did not retry the original job: %+v", retry)
			}
			if got := e.job(j.ID); got.Losses != 0 || got.InfrastructureRetries != 0 {
				t.Fatalf("RAM recovery was charged as a retry: %+v", got)
			}
		})
	}
}

func TestEnvironmentViewRetriesWhenCapabilityReturns(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	e.cfg.Planner = pour.New()
	recipe := contract.EnvironmentRecipe{Key: "image", Backend: "uv", LockFile: "pylock.toml"}
	e.cfg.Variants = func(contract.Spec, *contract.Extension) ([]contract.Variant, error) {
		return []contract.Variant{{Target: contract.ExecutionTarget{OS: "linux", Arch: "amd64", Platform: "cpu"}, CPUCores: 1, Environment: &recipe}}, nil
	}
	e.reopen()
	inv := inventory
	inv.WheelImages = true
	c := contract.Checkin{Machine: "m1", Session: "s1", Inventory: &inv, Ready: []string{"image"},
		Sample: contract.Sample{At: e.clock.Now(), FreeCPUs: 8,
			Pools: []contract.Pool{{Name: "ram", CapacityBytes: inv.RAMBytes, FreeBytes: 30 << 30}}}}
	check := func() contract.CheckinReply {
		t.Helper()
		reply, err := e.q.Checkin(e.ctx, c)
		if err != nil {
			t.Fatal(err)
		}
		return reply
	}
	check()
	j := e.submit(spec("x"))
	e.tick()
	first := find(check(), contract.ActStart)
	if first == nil {
		t.Fatal("verified image route did not start")
	}
	const reason = "the worker could not verify access to the protected environment copy"
	inv.WheelImages, inv.WheelImageViewFailure = false, reason
	cause := &contract.Cause{Operation: "environment", Class: "host", Code: contract.CauseEnvironmentNotReady,
		DetailCode: contract.EnvironmentViewWithdrawn, Reason: reason}
	c.Attempts = []contract.AttemptReport{{Ref: first.Ref, Phase: contract.PhaseRefused, Cause: cause}}
	check()
	e.tick()
	if retry := find(check(), contract.ActStart); retry != nil {
		t.Fatalf("granted a protected environment after capability withdrawal: %+v", retry)
	}
	got := e.job(j.ID)
	if got.State != contract.StateQueued || got.ExecutionCause == nil || *got.ExecutionCause != *cause || got.Losses != 0 {
		t.Fatalf("capability withdrawal lost the job or its reason: %+v", got)
	}
	inv.WheelImages, inv.WheelImageViewFailure = true, ""
	c.Attempts = nil
	check()
	e.tick()
	retry := find(check(), contract.ActStart)
	if retry == nil || retry.Ref.Job != j.ID {
		t.Fatalf("fresh proof should make the route eligible without waiting: %+v", retry)
	}
	// The first word of a start is that it has ended. The planner still learns
	// that this machine can set such jobs up, if this one had to be.
	ran := func(start *contract.Directive) map[string]time.Time {
		at := e.clock.Now()
		must(t, e.q.Complete(e.ctx, contract.AttemptResult{Ref: start.Ref, Machine: "m1", Session: "s1", Success: true, ExitCode: new(int),
			Outcome: contract.OutcomeAccepted, StartedAt: &at, Released: true, Run: time.Second}))
		return e.snapshot().Machines[0].SetUp
	}
	if up := ran(retry); len(up) != 0 {
		t.Fatalf("its environment was ready, yet it counts as set up: %v", up)
	}
	recipe = contract.EnvironmentRecipe{Key: "packages", Backend: "npm", LockFile: "package-lock.json"}
	e.submit(spec("y"))
	e.tick()
	fresh := find(check(), contract.ActStart)
	if fresh == nil {
		t.Fatal("a job that needs a new environment did not start")
	}
	if up := ran(fresh); !up["packages"].Equal(e.clock.Now()) {
		t.Fatalf("a job that ran there left no trace of its setup: %v", up)
	}
}

// Another machine's environment is built after the grant. When that fails, the
// retry is paced instead of being offered again at every check-in.
func TestFailedBorrowedEnvironmentWaits(t *testing.T) {
	e := newEnv(t)
	e.cfg.Planner = pour.New()
	e.reopen()
	borrowed := inventory
	borrowed.Lanes = []contract.ExecutionLane{{Kind: inventory.Kind, Sandbox: inventory.Sandbox, Tools: inventory.Tools, From: "donor"}}
	in := func(r ...contract.AttemptReport) contract.CheckinReply {
		return e.checkinInventory(e.clock.Now(), "m1", "s1", borrowed, r...)
	}
	e.submit(spec("x"))
	in()
	e.tick()
	first := find(in(), contract.ActStart)
	if first == nil {
		t.Fatal("missing first offer")
	}
	in(contract.AttemptReport{Ref: first.Ref, Phase: contract.PhaseRefused, Cause: &contract.Cause{Operation: "environment", Class: "host",
		Code: contract.CauseEnvironmentBuildFailed, DetailCode: contract.BuildDiagnosticSetup}})
	e.tick()
	if again := find(in(), contract.ActStart); again != nil {
		t.Fatalf("offered again at once: %+v", again.Ref)
	}
	e.clock.Advance(contract.EnvironmentRetryDelay)
	in()
	e.tick()
	if find(in(), contract.ActStart) == nil {
		t.Fatal("not tried again after the delay")
	}
}

// A machine whose NAS mount is gone refuses the same job on every offer.
// It waits out the retry delay while another machine takes the job.
func TestRefusedStagingHoldsTheMachine(t *testing.T) {
	refuse := func(t *testing.T) (*env, contract.Job) {
		e := newEnv(t)
		e.cfg.Planner = pour.New()
		e.reopen()
		j := e.submit(spec("x"))
		e.checkin("m1", "s1")
		e.tick()
		first := find(e.checkin("m1", "s1"), contract.ActStart)
		if first == nil {
			t.Fatal("missing first offer")
		}
		cause := &contract.Cause{Operation: "input_staging", Class: "storage_unavailable", Reason: `shared input "data"`}
		e.checkin("m1", "s1", contract.AttemptReport{Ref: first.Ref, Phase: contract.PhaseRefused, Cause: cause})
		e.reopen()
		e.checkin("m1", "s1")
		e.tick()
		if again := find(e.checkin("m1", "s1"), contract.ActStart); again != nil {
			t.Fatalf("regranted at once to the refusing machine: %+v", again.Ref)
		}
		got := e.job(j.ID)
		if got.State != contract.StateQueued || got.Losses != 0 || got.InfrastructureRetries != 0 ||
			got.Hold == nil || got.Hold.Scope != "m1" || !strings.Contains(got.Hold.Detail, cause.Reason) {
			t.Fatalf("state %s, losses %d, retries %d, hold %+v", got.State, got.Losses, got.InfrastructureRetries, got.Hold)
		}
		return e, j
	}
	t.Run("another machine", func(t *testing.T) {
		e, j := refuse(t)
		e.checkin("m2", "s2")
		e.tick()
		if next := find(e.checkin("m2", "s2"), contract.ActStart); next == nil || next.Ref.Job != j.ID {
			t.Fatal("a healthy machine did not take the job")
		}
	})
	t.Run("same machine", func(t *testing.T) {
		e, j := refuse(t)
		e.clock.Advance(contract.EnvironmentRetryDelay)
		e.checkin("m1", "s1")
		e.tick()
		if next := find(e.checkin("m1", "s1"), contract.ActStart); next == nil || next.Ref.Job != j.ID {
			t.Fatal("the machine was not tried again after the retry delay")
		}
	})
}

// A run stopped at the memory reserve while it kept to its size says nothing
// about that size, but the opening it had was too small.
func TestMemoryStopNeedsALargerOpening(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	j := e.submit(spec("x"))
	ref := e.start("m1", "s1")
	foot := uint64(8 << 30)
	if err := e.q.Complete(e.ctx, contract.AttemptResult{Ref: ref, Machine: "m1", Session: "s1", Released: true, Outcome: contract.OutcomePlanned,
		Cause: &contract.Cause{Operation: "stop", Class: "planned", Code: string(contract.StopMemory)}, StopKind: contract.StopMemory,
		MemoryAtStop: &contract.MemoryStopReading{At: e.clock.Now(), Pools: map[string]contract.StopPool{"ram": {FootprintBytes: &foot, FreeBytes: 2 << 30, ReserveBytes: 3 << 30}}}}); err != nil {
		t.Fatal(err)
	}
	e.q.mu.Lock()
	defer e.q.mu.Unlock()
	if got := e.q.jobs[j.ID].Refusals.RAM("m1"); got.Need["ram"] != 11<<30 || got.Stands(&contract.MachineView{}, e.clock.Now()) {
		t.Fatalf("retry %+v, want it to need 11 GiB there", got)
	}
}

// Stops of a job within its size are counted per machine, across starts, until a
// run there ends in another way. From the third the wait grows, and its owner is
// told why. Production is never held back, and a job that outgrew its size gets
// a larger one next.
func TestMemoryStopsInARowAreCounted(t *testing.T) {
	t.Parallel()
	size, free := uint64(8<<30), uint64(30<<30)
	short := func(peak uint64) contract.AttemptResult {
		return contract.AttemptResult{Outcome: contract.OutcomePlanned, StopKind: contract.StopMemory,
			Cause:        &contract.Cause{Operation: "stop", Class: "planned", Code: string(contract.StopMemory)},
			MemoryAtStop: &contract.MemoryStopReading{Pools: map[string]contract.StopPool{"ram": {FootprintBytes: &size, FreeBytes: 2 << 30, ReserveBytes: 3 << 30}}},
			Peaks:        map[string]contract.PoolPeak{"ram": {Bytes: peak, Expected: size, OverE: peak > size}}}
	}
	stop, outgrew := short(size/2), short(2*size)
	noRoom := contract.AttemptResult{Outcome: contract.OutcomeHostFault, Cause: &contract.Cause{Operation: "launch", Class: "host", Code: contract.CauseMemoryHeadroom}}
	lost := contract.AttemptResult{Outcome: contract.OutcomeHostFault, Cause: &contract.Cause{Operation: "run", Class: "host", Code: "worker_lost"}}
	type run struct {
		free uint64
		res  contract.AttemptResult
	}
	three := []run{{free, stop}, {free, stop}, {free, stop}}
	for name, c := range map[string]struct {
		class  string
		runs   []run
		times  int
		stands time.Duration // the wait, once the owner is told
	}{
		"twice":                                  {runs: three[:2], times: 2},
		"three times":                            {runs: three, times: 3, stands: time.Minute},
		"nine times":                             {runs: slices.Concat(three, three, three), times: 9, stands: 64 * time.Minute},
		"production":                             {class: "production", runs: three},
		"interactive":                            {class: "interactive", runs: three},
		"outgrew its size":                       {runs: append(slices.Clone(three), run{free, outgrew})},
		"then ended in another way":              {runs: append(slices.Clone(three), run{free, lost})},
		"then a launch was refused":              {runs: append(slices.Clone(three), run{free, noRoom}), times: 3, stands: time.Minute},
		"with far more room":                     {runs: append(slices.Clone(three), run{2 * free, stop}), times: 1},
		"with less room, then as much as before": {runs: append(slices.Clone(three), run{free / 2, stop}, run{free, stop}), times: 5, stands: 4 * time.Minute},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			e := newEnv(t)
			s := spec("x")
			s.Class = cmp.Or(c.class, s.Class)
			j := e.submit(s)
			for _, r := range c.runs {
				check := func(reports ...contract.AttemptReport) contract.CheckinReply {
					inv := inventory
					inv.RAMBytes = 128 << 30
					got, err := e.q.Checkin(e.ctx, contract.Checkin{Machine: "m1", Session: "s1", Inventory: &inv, Attempts: reports, SupportsSharedHost: true,
						Sample: contract.Sample{At: e.clock.Now(), Pools: []contract.Pool{{Name: "ram", CapacityBytes: inv.RAMBytes, FreeBytes: r.free}}, FreeCPUs: 8}})
					must(t, err)
					return got
				}
				check()
				e.tick()
				d := find(check(), contract.ActStart)
				if d == nil {
					t.Fatal("no start")
				}
				if r.res.Cause.Operation != "launch" {
					check(running(d.Ref))
				}
				if at := r.res.MemoryAtStop; at != nil {
					r.res.MemoryAtStop = &contract.MemoryStopReading{At: e.clock.Now(), Pools: at.Pools}
				}
				r.res.Ref, r.res.Machine, r.res.Session, r.res.Released = d.Ref, "m1", "s1", true
				must(t, e.q.Complete(e.ctx, r.res))
				e.clock.Advance(65 * time.Minute)
			}
			e.reopen()
			got := e.stored(j.ID).Refusals.RAM("m1")
			if !got.Stopped {
				got.Times = 0
			}
			told := strings.Contains(got.Next(), "other programs") && strings.Contains(got.Reason, "in a row")
			if got.Times != c.times || told != (c.stands > 0) || told && got.After != c.stands {
				t.Fatalf("counted %d stops, want %d: it waits %v, want %v, because %q. Next: %q", got.Times, c.times, got.After, c.stands, got.Reason, got.Next())
			}
		})
	}
}

// A sidecar that isn't ready in time is a launch that failed: the command
// never started, so the job tries again, elsewhere first.
// A lost GPU server is the machine's fault, until a job loses one every time.
// A lost GPU server is the machine's fault however often it happens. A job that
// lost two starts without one.
func TestLostGPUServerTriesAgain(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	e.cfg.Planner = pour.New()
	e.reopen()
	j := e.submit(spec("x"))
	for i, code := range []string{contract.CauseGPUServerLost, contract.CauseExitUnknown, contract.CauseGPUServerLost, contract.CauseExitUnknown} {
		if got := e.job(j.ID); got.State.Terminal() {
			t.Fatalf("before try %d: %s %s", i, got.State, got.Reason)
		}
		e.clock.Advance(time.Hour)
		e.checkin("m1", "s1")
		e.tick()
		d := find(e.checkin("m1", "s1"), contract.ActStart)
		if d == nil || d.Launch.NoGPUServer != (i == 3) {
			t.Fatalf("try %d: %+v", i, d)
		}
		ref := d.Ref
		if i == 0 { // lost by the extension check before the job
			e.checkin("m1", "s1", contract.AttemptReport{Ref: ref, Phase: contract.PhaseRefused,
				Cause: &contract.Cause{Operation: "qualification", Class: "host", Code: code}})
			continue
		}
		e.checkin("m1", "s1", running(ref))
		must(t, e.q.Complete(e.ctx, contract.AttemptResult{Ref: ref, Machine: "m1", Session: "s1", Released: true, Run: time.Minute,
			Outcome: contract.OutcomeHostFault, Cause: &contract.Cause{Operation: "run", Class: "host", Code: code}}))
	}
	if got := e.job(j.ID); got.State.Terminal() {
		t.Fatalf("after its last try: %s %s", got.State, got.Reason)
	}
}

func TestSidecarNotReadyTriesAgain(t *testing.T) {
	t.Parallel()
	for _, detail := range []string{"sidecar_readiness_timeout", "sidecar_exited_before_ready"} {
		t.Run(detail, func(t *testing.T) {
			e := newEnv(t)
			e.cfg.Planner = pour.New()
			e.reopen()
			s := spec("x")
			s.Class = "production"
			j := e.submit(s)
			offer := func(machine string) *contract.Directive {
				e.checkin(machine, "s-"+machine)
				e.tick()
				return find(e.checkin(machine, "s-"+machine), contract.ActStart)
			}
			fail := func(machine, detail string) {
				t.Helper()
				start := offer(machine)
				if start == nil {
					t.Fatalf("not tried on %s", machine)
				}
				code := 125
				must(t, e.q.Complete(e.ctx, contract.AttemptResult{Ref: start.Ref, Machine: machine, Session: "s-" + machine, ExitCode: &code,
					Released: true, Outcome: contract.OutcomeJobFault, Cause: &contract.Cause{Operation: "sidecar", Class: "job", Code: "sidecar_failed", DetailCode: detail}}))
			}
			fail("m1", detail)
			if got := e.job(j.ID); got.State != contract.StateQueued || got.Losses != 1 {
				t.Fatalf("after one slow sidecar: %s, %d losses", got.State, got.Losses)
			}
			if offer("m1") != nil {
				t.Fatal("tried again at once where it just failed")
			}
			// The other machine takes it now. A command that starts ends the row.
			ref := e.start("m2", "s-m2")
			if ref.Job != j.ID {
				t.Fatalf("m2 started %+v", ref)
			}
			must(t, e.complete("m2", "s-m2", ref, false, contract.OutcomeHostFault, nil))
			// It may go straight back to m2, so the new row starts there.
			fail("m2", detail)
			for try := 2; try <= maxSidecarTries; try++ {
				if got := e.job(j.ID); got.State != contract.StateQueued {
					t.Fatalf("before try %d: %s %s", try, got.State, got.Reason)
				}
				e.clock.Advance(time.Hour)
				e.reopen()
				fail("m1", detail)
			}
			got := e.job(j.ID)
			if got.State != contract.StateFailed || e.stored(j.ID).Diagnostic != "sidecar_failed" || !strings.Contains(got.Reason, "3 times in a row") {
				t.Fatalf("after its last try: %s %s %q", got.State, e.stored(j.ID).Diagnostic, got.Reason)
			}
		})
	}
	// A sidecar that can't be executed won't be on the next try either.
	e := newEnv(t)
	j := e.submit(spec("x"))
	e.checkin("m1", "s1")
	e.tick()
	start := find(e.checkin("m1", "s1"), contract.ActStart)
	must(t, e.q.Complete(e.ctx, contract.AttemptResult{Ref: start.Ref, Machine: "m1", Session: "s1", Released: true,
		Outcome: contract.OutcomeJobFault, Cause: &contract.Cause{Operation: "sidecar", Class: "job", Code: "sidecar_failed", DetailCode: "sidecar_start_failed"}}))
	if got := e.job(j.ID); got.State != contract.StateFailed {
		t.Fatalf("a sidecar that can't be executed: %s", got.State)
	}
}

type storeEntries struct{ entries []contract.CacheEntry }

func (s *storeEntries) Entries() []contract.CacheEntry { return slices.Clone(s.entries) }

func (s *storeEntries) Remove(_ context.Context, key string) error {
	s.entries = slices.DeleteFunc(s.entries, func(e contract.CacheEntry) bool { return e.Key == key })
	return nil
}

// A launch refused for disk asks its worker for the room the write needed, not
// only what its plan expected (#3972). It starts once other files can go, and
// is not tried again while they can't.
func TestRefusedLaunchAsksForRoom(t *testing.T) {
	t.Parallel()
	const gib = 1 << 30
	e, sweep, root, start := ledgerQueue(t)
	store := &storeEntries{}
	sweep.Register(store)
	reserve := func() error { return files.CheckHeadroom(e.ctx, sweep, root, 3*gib) }
	start()
	s := spec("x")
	s.Disk = &contract.DiskNeeds{MinScratchBytes: 2 * gib}
	e.submit(s)
	e.tick()
	first := start()
	if first == nil {
		t.Fatal("no first launch")
	}
	for i := range 6 { // leaves the 2 GiB the plan expects
		store.entries = append(store.entries, contract.CacheEntry{Key: fmt.Sprint("input/", i), Volume: root, Bytes: gib, InUse: true})
	}
	must(t, sweep.Trim(e.ctx, root, false))
	refusal := reserve()
	if !errors.Is(refusal, files.ErrNoRoom) {
		t.Fatal(refusal)
	}
	retry := contract.Refusal{Kind: contract.RefusedDisk, At: e.clock.Now(), Need: files.RefusedNeed(refusal)}
	reports := []contract.AttemptReport{{Ref: first.Ref, Phase: contract.PhaseRefused, Refused: &retry,
		Cause: &contract.Cause{Operation: "start", Class: "host", Code: contract.CauseDiskHeadroom}}}
	for minute := range 60 {
		if start(reports...) != nil {
			t.Fatalf("tried again after %d minutes with the files still in use", minute)
		}
		reports = nil
	}
	if h := e.job(first.Ref.Job).Hold; h == nil || h.Code != contract.ReasonDiskHeadroom {
		t.Fatalf("the refused launch is not waiting for disk room: %+v", h)
	}
	s.Disk = &contract.DiskNeeds{MinScratchBytes: gib}
	smaller := e.submit(s)
	e.tick()
	var other *contract.Directive
	for range 5 {
		if other = start(); other != nil {
			break
		}
	}
	if other == nil || other.Ref.Job != smaller.ID {
		t.Fatalf("a launch that fits could not pass the disk refusal: %+v", other)
	}
	start(running(other.Ref))
	must(t, e.complete("m1", "s1", other.Ref, true, contract.OutcomeAccepted, nil))
	for i := range store.entries {
		store.entries[i].InUse = false
	}
	for range 5 {
		if next := start(); next != nil && next.Ref.Job == first.Ref.Job {
			must(t, reserve())
			return
		}
	}
	t.Fatal("still waiting for room its worker could free")
}

// ledgerQueue is a queue whose one worker, m1, lends 8 GiB from a real
// ledger of a disk with ample room, however full the machine's own is. checkin
// reports a minute later and does what the reply asks of it.
func ledgerQueue(t *testing.T) (e *env, sweep contract.Sweeper, root string, checkin func(...contract.AttemptReport) *contract.Directive) {
	const gib = 1 << 30
	e = newEnv(t)
	e.cfg.Planner = pour.New()
	e.reopen()
	root = t.TempDir()
	id, err := localfs.Volume(root)
	must(t, err)
	sweep = files.NewSweeper(8 * gib)
	files.SetDisk(sweep, func(string) (uint64, uint64, error) { return 900 * gib, 1000 * gib, nil })
	must(t, sweep.Trim(e.ctx, root, false))
	return e, sweep, root, func(reports ...contract.AttemptReport) *contract.Directive {
		t.Helper()
		e.clock.Advance(time.Minute)
		now, inv := e.clock.Now(), inventory
		r, err := e.q.Checkin(e.ctx, contract.Checkin{Machine: "m1", Session: "s1", Inventory: &inv, SupportsSharedHost: true, Attempts: reports, Cached: e.cached, Sample: contract.Sample{
			At: now, DiskAt: now, FreeCPUs: 8, Pools: []contract.Pool{{Name: "ram", CapacityBytes: inventory.RAMBytes, FreeBytes: 30 * gib}},
			Disk: files.SampleWrites(sweep, []contract.DiskVolume{{ID: id, Roots: []string{root}, StateRoot: true, CacheRoot: true}})}})
		must(t, err)
		// The worker's maintenance pass.
		_ = files.CheckHeadroom(e.ctx, sweep, root, r.ProductionDisk[id])
		_ = files.CheckHeadroom(files.WithSpare(e.ctx), sweep, root, r.DiskNeed[id])
		files.Keep(sweep, map[string]uint64{root: r.ProductionDisk[id]})
		e.tick()
		return find(r, contract.ActStart)
	}
}

// A job too large for what the machine can free says so and costs no idle
// file, while a smaller one behind it still gets its room.
func TestDiskThatCantBeFreed(t *testing.T) {
	t.Parallel()
	const gib = 1 << 30
	e, sweep, root, checkin := ledgerQueue(t)
	store := &storeEntries{entries: []contract.CacheEntry{
		{Key: "running", Volume: root, Bytes: 4 * gib, InUse: true},
		{Key: "model", Volume: root, Bytes: 3 * gib},
	}}
	sweep.Register(store)
	submit := func(size uint64) contract.Job {
		s := spec("x")
		s.Class, s.Disk = "production", &contract.DiskNeeds{MinScratchBytes: size}
		defer e.tick()
		return e.submit(s)
	}
	checkin()
	large := submit(6 * gib)
	for range 30 {
		if checkin() != nil {
			t.Fatal("started without its disk")
		}
	}
	if len(store.entries) != 2 {
		t.Error("evicted an idle file for a request it could not meet")
	}
	if h := e.job(large.ID).Hold; h == nil || !strings.Contains(h.Detail, "can free only 4.0 GiB") {
		t.Errorf("the job waits without saying why: %+v", h)
	}
	submit(3 * gib)
	for range 5 {
		if checkin() != nil {
			return
		}
	}
	t.Error("the larger job hides the smaller one's need")
}

// A running job's hold and its declaration are the same disk.
func TestHeldDiskCountsOnce(t *testing.T) {
	t.Parallel()
	const gib = 1 << 30
	e, sweep, root, checkin := ledgerQueue(t)
	checkin()
	submit := func(size uint64) {
		s := spec("x")
		s.Disk = &contract.DiskNeeds{MinScratchBytes: size}
		e.submit(s)
		e.tick()
	}
	submit(5 * gib)
	first := checkin()
	if first == nil {
		t.Fatal("no first launch")
	}
	hold, err := sweep.Need(files.WithWriteOwner(e.ctx, first.Ref), root, first.Launch.DiskBytes)
	must(t, err)
	defer hold.Release()
	at := e.clock.Now()
	running := contract.AttemptReport{Ref: first.Ref, Phase: contract.PhaseRunning, Started: true, StartedAt: &at}
	checkin(running)
	submit(3 * gib)
	for range 3 {
		if checkin(running) != nil {
			return
		}
	}
	t.Fatal("the first job's disk counts twice against the second")
}

// A job's disk goes to the production job that waits for it, not to a build
// that is growing there (#3966).
func TestFreedDiskGoesToWaitingProduction(t *testing.T) {
	t.Parallel()
	const gib = 1 << 30
	e, sweep, root, checkin := ledgerQueue(t)
	running, err := sweep.Need(e.ctx, root, 5*gib)
	must(t, err)
	path := filepath.Join(root, "build")
	build, err := sweep.Reserve(files.WithSpare(e.ctx), contract.DiskWrite{Path: path, Bytes: gib})
	must(t, err)
	grow := func(bytes uint64) error {
		return files.Grow(files.WithSpare(e.ctx), build, map[string]uint64{path: bytes})
	}
	checkin()
	s := spec("x")
	s.Class, s.Disk = "production", &contract.DiskNeeds{MinScratchBytes: 6 * gib}
	e.submit(s)
	e.tick()
	for range 2 {
		if checkin() != nil {
			t.Fatal("started without its disk")
		}
	}
	running.Release()
	for range 5 {
		if err := grow(2 * gib); !errors.Is(err, files.ErrNoRoom) {
			t.Fatalf("the build took production's disk: %v", err)
		}
		if start := checkin(); start != nil {
			if start.Launch.DiskBytes != 6*gib {
				t.Fatalf("launch holds %d bytes", start.Launch.DiskBytes)
			}
			hold, err := sweep.Need(e.ctx, root, start.Launch.DiskBytes)
			must(t, err)
			hold.Release()
			must(t, grow(2*gib)) // nobody waits any more
			return
		}
	}
	t.Fatal("production never started")
}

// A launch whose setup is refused beside its own hold needs room for both. One
// that is refused again and again, whatever the reading says, is tried less often.
func TestRepeatedRefusalsSlowDown(t *testing.T) {
	t.Parallel()
	const gib = 1 << 30
	{
		for need, most := range map[string]int{"both": 1, "unknown": 8} {
			t.Run(need, func(t *testing.T) {
				e, sweep, root, checkin := ledgerQueue(t)
				checkin()
				s := spec("x")
				s.Disk = &contract.DiskNeeds{MinScratchBytes: 5 * gib}
				e.submit(s)
				e.tick()
				launches, reports := 0, []contract.AttemptReport(nil)
				for range 60 {
					got := checkin(reports...)
					reports = nil
					if got == nil {
						continue
					}
					launches++
					ctx := files.WithWriteOwner(e.ctx, got.Ref)
					hold, err := sweep.Need(ctx, root, got.Launch.DiskBytes)
					must(t, err)
					refusal := files.CheckHeadroom(ctx, sweep, root, 4*gib)
					hold.Release()
					if !errors.Is(refusal, files.ErrNoRoom) {
						t.Fatal(refusal)
					}
					retry := contract.Refusal{Kind: contract.RefusedDisk, At: e.clock.Now(), Need: files.RefusedNeed(refusal)}
					if need == "unknown" {
						for id := range retry.Need {
							retry.Need[id] = 1
						}
					}
					reports = []contract.AttemptReport{{Ref: got.Ref, Phase: contract.PhaseRefused, Refused: &retry,
						Cause: &contract.Cause{Operation: "start", Class: "host", Code: contract.CauseDiskHeadroom}}}
				}
				if launches == 0 || launches > most {
					t.Errorf("launched %d times in an hour into the same refusal, want at most %d", launches, most)
				}
			})
		}
	}
}

func refusedDisk(ref contract.AttemptRef, retry contract.Refusal) contract.AttemptReport {
	return contract.AttemptReport{Ref: ref, Phase: contract.PhaseRefused, Refused: &retry,
		Cause: &contract.Cause{Operation: "start", Class: "host", Code: contract.CauseDiskHeadroom}}
}

// While repeated refusals delay production, its room is kept from other work,
// and clearly more room ends the delay.
func TestDelayedProductionKeepsItsRoom(t *testing.T) {
	t.Parallel()
	const gib = 1 << 30
	e, sweep, root, checkin := ledgerQueue(t)
	checkin()
	path := filepath.Join(root, "build")
	build, err := sweep.Reserve(files.WithSpare(e.ctx), contract.DiskWrite{Path: path, Bytes: 2 * gib})
	must(t, err)
	s := spec("x")
	s.Class, s.Disk = "production", &contract.DiskNeeds{MinScratchBytes: 5 * gib}
	e.submit(s)
	e.tick()
	var reports []contract.AttemptReport
	for refusals := 0; refusals < 3; {
		got := checkin(reports...)
		reports = nil
		if got == nil {
			continue
		}
		refusals++
		need := map[string]uint64{}
		for _, v := range files.SampleWrites(sweep, nil) {
			need[v.ID] = 5 * gib
		}
		reports = append(reports, refusedDisk(got.Ref, contract.Refusal{Kind: contract.RefusedDisk, At: e.clock.Now(), Need: need}))
	}
	checkin(reports...)
	checkin() // the reply that follows the plan
	if err := files.Grow(files.WithSpare(e.ctx), build, map[string]uint64{path: 3 * gib}); !errors.Is(err, files.ErrNoRoom) {
		t.Fatalf("a build took delayed production's room: %v", err)
	}
	if checkin() != nil {
		t.Fatal("started during its delay with no more room than before")
	}
	for range 2 {
		if checkin() != nil {
			return
		}
	}
	t.Error("not started once its short delay was over")
}

// While repeated refusals delay production, other work starts only beside the
// room kept for it, never into a refusal, and production isn't kept waiting.
func TestOtherWorkStartsBesideKeptRoom(t *testing.T) {
	t.Parallel()
	const gib = 1 << 30
	e, sweep, root, checkin := ledgerQueue(t)
	checkin()
	submit := func(class string, size uint64) string {
		s := spec(class)
		s.Class, s.Disk = class, &contract.DiskNeeds{MinScratchBytes: size}
		defer e.tick()
		return e.submit(s).ID
	}
	production := submit("production", 5*gib)
	var reports []contract.AttemptReport
	for refusals := 0; refusals < 3; {
		got := checkin(reports...)
		reports = nil
		if got == nil {
			continue
		}
		refusals++
		need := map[string]uint64{}
		for _, v := range files.SampleWrites(sweep, nil) {
			need[v.ID] = 5 * gib
		}
		reports = append(reports, refusedDisk(got.Ref, contract.Refusal{Kind: contract.RefusedDisk, At: e.clock.Now(), Need: need}))
	}
	large, small := submit("experiment", 4*gib), submit("experiment", 3*gib)
	sizes := map[string]uint64{production: 5 * gib, large: 4 * gib, small: 3 * gib}
	started, running := map[string]int{}, []contract.AttemptRef{}
	for minute := 1; minute <= 6; minute++ {
		for _, ref := range running {
			at := e.clock.Now()
			reports = append(reports, contract.AttemptReport{Ref: ref, Phase: contract.PhaseRunning, Started: true, StartedAt: &at})
		}
		got := checkin(reports...)
		reports = nil
		if got == nil {
			continue
		}
		ctx := files.WithWriteOwner(e.ctx, got.Ref)
		if got.Ref.Job != production {
			ctx = files.WithSpare(ctx)
		}
		if _, err := sweep.Need(ctx, root, sizes[got.Ref.Job]); err != nil {
			t.Fatalf("minute %d: launched into room it can't have: %v", minute, err)
		}
		started[got.Ref.Job], running = minute, append(running, got.Ref)
	}
	if at := started[small]; at == 0 || at > 2 {
		t.Errorf("work that fits beside the kept room started in minute %d", at)
	}
	if started[production] == 0 || started[large] != 0 {
		t.Errorf("started in minute: production %d, the large experiment %d", started[production], started[large])
	}
}

// Production that a machine refuses every time costs other work there little:
// after a few tries nothing is stopped for it and no disk is kept for it.
func TestRefusalsCostOtherWorkLittle(t *testing.T) {
	t.Parallel()
	const gib = 1 << 30
	{
		for _, c := range []struct {
			name             string
			cores            int
			production, disk uint64
			lasts            time.Duration
			finish, stops    int
		}{
			{"cores full", 2, gib, gib / 4, time.Hour, 20, 12},
			{"disk short", 1, 5 * gib, 4 * gib, 5 * time.Minute, 90, 0},
		} {
			t.Run(c.name, func(t *testing.T) {
				e, sweep, root, _ := ledgerQueue(t)
				id, err := localfs.Volume(root)
				must(t, err)
				submit := func(class string, disk uint64) string {
					s := spec(class)
					s.Class, s.Needs.CPUCores, s.Disk = class, c.cores, &contract.DiskNeeds{MinScratchBytes: disk}
					return e.submit(s).ID
				}
				production := submit("production", c.production)
				for range 100 {
					submit("experiment", c.disk)
				}
				type run struct {
					ref   contract.AttemptRef
					began time.Time
					hold  contract.DiskReservation
				}
				var live []run
				var reports []contract.AttemptReport
				finished, stops := 0, 0
				end := func(r run, outcome contract.Outcome) {
					r.hold.Release()
					must(t, e.complete("m1", "s1", r.ref, outcome == "", outcome, nil))
				}
				for range 600 {
					e.clock.Advance(time.Minute)
					now, inv := e.clock.Now(), inventory
					inv.LogicalCPUs = 8
					live = slices.DeleteFunc(live, func(r run) bool {
						if now.Sub(r.began) < c.lasts {
							reports = append(reports, contract.AttemptReport{Ref: r.ref, Phase: contract.PhaseRunning, Started: true, StartedAt: &r.began})
							return false
						}
						end(r, "")
						finished++
						return true
					})
					sample := contract.Sample{At: now, DiskAt: now, FreeCPUs: float64(8 - c.cores*len(live)), Pools: []contract.Pool{{Name: "ram", CapacityBytes: inv.RAMBytes, FreeBytes: 30 * gib}},
						Disk: files.SampleWrites(sweep, []contract.DiskVolume{{ID: id, Roots: []string{root}, StateRoot: true, CacheRoot: true}})}
					r, err := e.q.Checkin(e.ctx, contract.Checkin{Machine: "m1", Session: "s1", Inventory: &inv, SupportsSharedHost: true, Attempts: reports, Sample: sample})
					must(t, err)
					reports = nil
					files.Keep(sweep, map[string]uint64{root: r.ProductionDisk[id]})
					for _, d := range r.Directives {
						if d.Action == contract.ActStop {
							live = slices.DeleteFunc(live, func(r run) bool {
								if r.ref != d.Ref {
									return false
								}
								end(r, contract.OutcomePlanned)
								stops++
								return true
							})
						}
						if d.Action != contract.ActStart {
							continue
						}
						retry := sample.OutOfDisk("")
						if d.Ref.Job == production {
							retry.Need = map[string]uint64{id: c.production}
							reports = append(reports, refusedDisk(d.Ref, retry))
							continue
						}
						hold, err := sweep.Need(files.WithSpare(files.WithWriteOwner(e.ctx, d.Ref)), root, c.disk)
						if err != nil {
							retry.Need = files.RefusedNeed(err)
							reports = append(reports, refusedDisk(d.Ref, retry))
							continue
						}
						live = append(live, run{d.Ref, now, hold})
					}
					e.tick()
				}
				if finished < c.finish || stops > c.stops {
					t.Errorf("in ten hours %d finished and %d were stopped, want at least %d and at most %d", finished, stops, c.finish, c.stops)
				}
			})
		}
	}
}

// A shared input that another job brought in is no longer part of the room a
// refused job needs, and is not evicted to make that room.
func TestRefusedInputArrives(t *testing.T) {
	t.Parallel()
	const gib = 1 << 30
	{
		for _, inUse := range []bool{true, false} {
			t.Run(fmt.Sprint("in use ", inUse), func(t *testing.T) {
				e, sweep, root, checkin := ledgerQueue(t)
				store := &storeEntries{}
				sweep.Register(store)
				checkin()
				s := spec("x")
				s.Class, s.Disk = "production", &contract.DiskNeeds{MinScratchBytes: gib}
				e.submit(s)
				e.tick()
				got := checkin()
				if got == nil {
					t.Fatal("no launch")
				}
				hold, err := sweep.Need(e.ctx, root, 5*gib)
				must(t, err)
				refusal := files.CheckHeadroom(files.WithWriteContent(e.ctx, "files/shared"), sweep, root, 6*gib)
				hold.Release()
				retry := contract.Refusal{Kind: contract.RefusedDisk, At: e.clock.Now(), Need: files.RefusedNeed(refusal)}
				retry.Content, retry.ContentBytes = files.RefusedContent(refusal)
				store.entries = []contract.CacheEntry{{Key: "files/shared", Volume: root, Bytes: 6 * gib, InUse: inUse}}
				e.cached = []string{"files/shared"}
				must(t, sweep.Trim(e.ctx, root, false))
				reports := []contract.AttemptReport{refusedDisk(got.Ref, retry)}
				for range 3 {
					if checkin(reports...) != nil {
						if len(store.entries) != 1 {
							t.Error("evicted the input the job reads")
						}
						return
					}
					reports = nil
				}
				t.Errorf("still waits for room it no longer needs: %+v", e.job(got.Ref.Job).Hold)
			})
		}
	}
}

// What a guest can't run goes to a real machine, from the start and as no
// failure of the job's, and never to a guest again.
func TestWhatAGuestCantRunGoesElsewhere(t *testing.T) {
	for _, started := range []bool{true, false} {
		e := newEnv(t)
		e.q.cfg.Learn = learn.Build
		id := e.submit(spec("sh", "-c", "work")).ID
		why := &contract.Cause{Operation: "follow", Class: "host", Code: contract.CauseGuestUnsuited, Reason: "it looks for /mnt/data", GuestVersion: contract.GuestVersion}
		if started {
			ref := e.start("a", "s1")
			if err := e.q.Complete(e.ctx, contract.AttemptResult{Ref: ref, Machine: "a", Session: "s1", Released: true, Run: time.Minute,
				Outcome: contract.OutcomeHostFault, Cause: why}); err != nil {
				t.Fatal(err)
			}
		} else {
			e.checkin("a", "s1")
			e.tick()
			d := find(e.checkin("a", "s1"), contract.ActStart)
			if d == nil {
				t.Fatal("not granted")
			}
			r := running(d.Ref)
			r.Phase, r.Cause = contract.PhaseRefused, why
			e.checkin("a", "s1", r)
		}
		j := e.stored(id)
		if j.State.Terminal() || j.Losses != 0 || j.NoGuest != why.Reason || len(j.Refusals) != 0 {
			t.Errorf("started %t: %s, %d losses, %q, %v", started, j.State, j.Losses, j.NoGuest, j.Refusals)
		}
		// Nor does the next one with the same program try a guest.
		if _, err := e.q.Cancel(e.ctx, id); err != nil {
			t.Fatal(err)
		}
		next := e.submit(spec("sh", "-c", "work")).ID
		if ref := e.start("a", "s1"); ref.Job != next || e.stored(next).NoGuest != why.Reason {
			t.Errorf("started %t: %s starts, and %s knows %q", started, ref.Job, next, e.stored(next).NoGuest)
		}
	}
}

// A worker or a guest from before an upgrade may refuse what guests can do by
// now. That holds for its job, but the program gets another try.
func TestAnOldGuestsVerdictDoesNotOutliveIt(t *testing.T) {
	e := newEnv(t)
	e.q.cfg.Learn = learn.Build
	id := e.submit(spec("sh", "-c", "work")).ID
	ref := e.start("a", "s1")
	if err := e.q.Complete(e.ctx, contract.AttemptResult{Ref: ref, Machine: "a", Session: "s1", Released: true, Run: time.Minute, Outcome: contract.OutcomeHostFault,
		Cause: &contract.Cause{Operation: "follow", Class: "host", Code: contract.CauseGuestUnsuited, Reason: "its own folder changed"}}); err != nil {
		t.Fatal(err)
	}
	if e.stored(id).NoGuest == "" {
		t.Error("the job itself may try a guest again")
	}
	if _, err := e.q.Cancel(e.ctx, id); err != nil {
		t.Fatal(err)
	}
	next := e.submit(spec("sh", "-c", "work")).ID
	if ref := e.start("a", "s1"); ref.Job != next || e.stored(next).NoGuest != "" {
		t.Errorf("%s starts, and %s is kept out of guests: %q", ref.Job, next, e.stored(next).NoGuest)
	}
}

// What a job leaves may be unreadable on every machine. It is not run for ever.
func TestOutputsThatStayUnreadableEndTheJob(t *testing.T) {
	e := newEnv(t)
	id := e.submit(spec("sh", "-c", "work")).ID
	for n := range 10 {
		ref := e.start("a", "s1")
		if err := e.q.Complete(e.ctx, contract.AttemptResult{Ref: ref, Machine: "a", Session: "s1", Released: true, Run: time.Minute,
			Outcome: contract.OutcomeHostFault, Cause: &contract.Cause{Operation: "outputs", Class: "host", Code: contract.CauseOutputUnreadable}}); err != nil {
			t.Fatal(err)
		}
		if j := e.stored(id); j.State.Terminal() { // else it is queued, or already granted again
			if j.State != contract.StateFailed || n != maxOutputLosses {
				t.Errorf("%s after %d", j.State, n+1)
			}
			return
		}
	}
	t.Errorf("run 10 times, and queued again: %d losses", e.stored(id).Losses)
}

// After a kernel kill a job runs again, on a machine somebody works on too, or
// ends saying why. It used to wait for good for twice what it had been given.
func TestAKilledJobRunsAgainOrEnds(t *testing.T) {
	const gib = uint64(1) << 30
	for _, tc := range []struct {
		name              string
		asks              uint64
		free, count, seen uint64 // what the machine has, and the job when it was killed
		again             uint64 // what it gets next, or 0 when it ends
	}{
		{"inside its grant", 20, 24, 18, 18, 20},
		{"past its grant", 20, 24, 21, 20, 24},
		{"past its grant, by the count with file cache in it", 20, 24, 31, 20, 24},
		{"past all the largest machine has", 28, 28, 29, 28, 0},
		{"given all of it, using little, with big files read", 28, 28, 31, 5, 28},
		{"the same with no size stated", 0, 28, 31, 5, 28},
		{"no size stated, using little", 0, 28, 6, 5, 28},
		{"no size stated, past all there is", 0, 28, 31, 29, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := newEnv(t)
			e.cfg.Planner, e.cfg.Learn = pour.New(), learn.Build
			e.cfg.Variants = func(s contract.Spec, x *contract.Extension) ([]contract.Variant, error) {
				v, err := cpuVariants(s, x)
				v[0].MinHostBytes = tc.asks * gib
				if tc.asks == 0 {
					v[0].CPUCores = 8 // all of it, so it may have all the memory too
				}
				return v, err
			}
			e.reopen()
			id := e.submit(spec("x")).ID
			say := func(reports ...contract.AttemptReport) contract.CheckinReply {
				inv := inventory
				inv.Role = "interactive"
				r, err := e.q.Checkin(e.ctx, contract.Checkin{Machine: "m1", Session: "s1", Inventory: &inv, Attempts: reports, SupportsSharedHost: true,
					Sample: contract.Sample{At: e.clock.Now(), FreeCPUs: 8,
						Pools: []contract.Pool{{Name: "ram", CapacityBytes: inv.RAMBytes, FreeBytes: (tc.free + 4) * gib, ReserveBytes: 4 * gib}}}})
				must(t, err)
				return r
			}
			next := func(within time.Duration) *contract.Directive {
				for end := e.clock.Now().Add(within); e.clock.Now().Before(end); e.clock.Advance(time.Second) {
					say()
					e.tick()
					if d := find(say(), contract.ActStart); d != nil {
						return d
					}
				}
				return nil
			}
			d := next(time.Minute)
			if d == nil || tc.asks > 0 && d.Launch.Expected["ram"] != tc.asks*gib {
				t.Fatalf("first start: %+v", d)
			}
			say(running(d.Ref))
			grant := d.Launch.Expected["ram"]
			must(t, e.q.Complete(e.ctx, contract.AttemptResult{Ref: d.Ref, Machine: "m1", Session: "s1", Released: true, Run: time.Minute,
				Outcome: contract.OutcomeHostFault, Cause: &contract.Cause{Operation: "launch", Class: "host", Code: contract.CauseMemoryHeadroom, Reason: "the machine ran out of memory"},
				Peaks:       map[string]contract.PoolPeak{"ram": {Bytes: tc.count * gib, Expected: grant, Killed: true, OverE: tc.count*gib > grant}},
				PeakSamples: map[string]uint64{"ram": tc.seen * gib}}))
			d = next(time.Hour)
			j := e.job(id)
			switch {
			case tc.again == 0:
				if j.State != contract.StateFailed || j.DiagnosticCode != "memory_exceeds_fleet" {
					t.Fatalf("it is %s (%s), want it ended with the reason", j.State, j.Reason)
				}
			case d == nil:
				t.Fatalf("an hour later it still waits: %s", j.Reason)
			case d.Launch.Expected["ram"] != tc.again*gib:
				t.Fatalf("next it gets %.1f GiB, want %d", float64(d.Launch.Expected["ram"])/float64(gib), tc.again)
			}
		})
	}
}

// A job that fills its machine between two readings needs it emptied for each
// try. It once started 263 times in three hours, and let 3 of 140 small jobs
// finish.
func TestAJobTheKernelKeepsKillingWaitsLongerEachTime(t *testing.T) {
	const gib = uint64(1) << 30
	e := newEnv(t)
	e.cfg.Planner, e.cfg.Learn = pour.New(), learn.Build
	e.cfg.Variants = func(s contract.Spec, x *contract.Extension) ([]contract.Variant, error) {
		v, err := cpuVariants(s, x)
		v[0].MinHostBytes = 20 * gib
		return v, err
	}
	e.reopen()
	id := e.submit(spec("x")).ID
	free := 28 * gib
	say := func(reports ...contract.AttemptReport) contract.CheckinReply {
		inv := inventory
		r, err := e.q.Checkin(e.ctx, contract.Checkin{Machine: "m1", Session: "s1", Inventory: &inv, Attempts: reports, SupportsSharedHost: true,
			Sample: contract.Sample{At: e.clock.Now(), FreeCPUs: 8,
				Pools: []contract.Pool{{Name: "ram", CapacityBytes: inv.RAMBytes, FreeBytes: free, ReserveBytes: 4 * gib}}}})
		must(t, err)
		return r
	}
	started := func() (contract.AttemptRef, time.Duration) {
		t.Helper()
		for from := e.clock.Now(); e.clock.Now().Sub(from) < 2*time.Hour; e.clock.Advance(time.Second) {
			say()
			e.tick()
			if d := find(say(), contract.ActStart); d != nil {
				say(running(d.Ref))
				return d.Ref, e.clock.Now().Sub(from)
			}
		}
		t.Fatalf("it never started again: %s", e.job(id).Reason)
		return contract.AttemptRef{}, 0
	}
	ends := func(ref contract.AttemptRef, how contract.AttemptResult) {
		t.Helper()
		how.Ref, how.Machine, how.Session, how.Released, how.Run = ref, "m1", "s1", true, 5*time.Second
		must(t, e.q.Complete(e.ctx, how))
	}
	ref, _ := started()
	kill := func(want time.Duration, count uint64) {
		t.Helper()
		free = 0 // something else fills the machine with it, and lets go too
		say(running(ref))
		ends(ref, contract.AttemptResult{Outcome: contract.OutcomeHostFault,
			Cause: &contract.Cause{Operation: "launch", Class: "host", Code: contract.CauseMemoryHeadroom, Reason: "the machine ran out of memory"},
			Peaks: map[string]contract.PoolPeak{"ram": {Bytes: count * gib, Expected: 20 * gib, Killed: true, OverE: count > 20}}})
		free = 28 * gib
		e.clock.Advance(time.Second)
		say()
		e.tick()
		hold := e.job(id).Hold
		if told := hold != nil && hold.By != nil && strings.Contains(hold.Detail, "times in a row") && strings.Contains(hold.Next, "memory_gb"); told != (want > 15*time.Second) {
			t.Fatalf("waiting %s, its owner reads %+v", want, hold)
		}
		var took time.Duration
		if ref, took = started(); took < want-2*time.Second || took > want+5*time.Second {
			t.Fatalf("it waited %s, want %s", took, want)
		}
	}
	for want := 15 * time.Second; want < time.Hour; want *= 2 {
		kill(want, 18)
	}
	kill(64*time.Minute, 18)
	kill(64*time.Minute, 18) // as long as it gets

	// Stopped for more important work, it hasn't shown that it can run.
	s := spec("y")
	s.Class = "production"
	e.submit(s)
	for n := 0; find(say(running(ref)), contract.ActStop) == nil; n++ {
		if n > 60 {
			t.Fatal("it wasn't stopped for production")
		}
		e.clock.Advance(time.Second)
		e.tick()
	}
	ends(ref, contract.AttemptResult{Outcome: contract.OutcomePlanned, Cause: &contract.Cause{Operation: "stop", Class: "planned", Code: string(contract.StopPreempt)}})
	y, _ := started()
	ends(y, contract.AttemptResult{Outcome: contract.OutcomeAccepted, Success: true, ExitCode: new(int)})
	if ref, _ = started(); ref.Job != id {
		t.Fatal("it didn't start again")
	}
	kill(64*time.Minute, 18)

	// It ran, and was lost for another reason.
	ends(ref, contract.AttemptResult{Outcome: contract.OutcomeHostFault, Cause: &contract.Cause{Operation: "run", Class: "host", Code: "worker_lost"}})
	ref, _ = started()
	kill(15*time.Second, 0) // it died before its memory was read
}

// A job that starts, then fails for memory without being killed for it, has
// nothing to learn a size from. It must not start again every second, nor wait
// long once the machine has room.
func TestStartedJobWithoutMemoryWaits(t *testing.T) {
	e := newEnv(t)
	e.cfg.Planner, e.cfg.Learn = pour.New(), learn.Build
	e.reopen()
	s := spec("x")
	s.Class = "production"
	e.submit(s)
	say := func(free uint64, reports ...contract.AttemptReport) contract.CheckinReply {
		inv := inventory
		r, err := e.q.Checkin(e.ctx, contract.Checkin{Machine: "m1", Session: "s1", Inventory: &inv, Attempts: reports, SupportsSharedHost: true,
			Sample: contract.Sample{At: e.clock.Now(), Pools: []contract.Pool{{Name: "ram", CapacityBytes: inv.RAMBytes, FreeBytes: free}}, FreeCPUs: 8}})
		must(t, err)
		return r
	}
	fails := func(d *contract.Directive, read *contract.Refusal) {
		say(20<<30-300<<20, running(d.Ref)) // what it holds comes back, and is no more room than it had
		must(t, e.q.Complete(e.ctx, contract.AttemptResult{Ref: d.Ref, Machine: "m1", Session: "s1", Released: true, Run: time.Second,
			Outcome: contract.OutcomeHostFault, Cause: &contract.Cause{Operation: "launch", Class: "host", Code: contract.CauseMemoryHeadroom, Reason: "the worker needs more RAM"},
			Peaks: map[string]contract.PoolPeak{"ram": {Bytes: 300 << 20, Expected: d.Launch.Expected["ram"], Clean: true}}, Refused: read}))
	}
	next := func(free uint64) *contract.Directive {
		e.clock.Advance(time.Second)
		say(free)
		e.tick()
		return find(say(free), contract.ActStart)
	}
	tries := 0
	for range 200 {
		if d := next(20 << 30); d != nil {
			tries++
			fails(d, nil)
		}
	}
	if tries < 10 || tries > 15 {
		t.Fatalf("started %d times in 200 s", tries)
	}
	for next(20<<30) == nil { // the last try, which fails too
	}
	fails(find(say(20<<30), contract.ActStart), nil)
	d := next(21 << 30)
	if d == nil {
		t.Fatal("it waits although the machine has more room than when it failed")
	}
	fails(d, &contract.Refusal{Kind: contract.RefusedRAM, At: e.clock.Now(), Room: map[string]uint64{"ram": 22 << 30}})
	for range 60 {
		if next(21<<30) != nil {
			t.Fatal("it started again with less room than when it failed")
		}
	}
	if next(23<<30) == nil {
		t.Fatal("it waits although others gave back room")
	}
}

func TestWaitLogTracksReasonKindAndEnd(t *testing.T) {
	t.Parallel()
	snap := contract.Snapshot{
		Now: t0,
		Machines: []contract.MachineView{{
			ID: "host", Inventory: inventory,
			Sample:  contract.Sample{FreeCPUs: 4, CPU: &contract.CPUReading{Idle: 3, ExitCredit: 1}},
			Running: []contract.RunningAttempt{{Cores: 3}, {Cores: 2, Launching: true}},
		}},
	}
	var lines []string
	record := func(values ...any) { lines = append(lines, fmt.Sprint(values...)) }
	cpu := contract.Reason{Code: contract.ReasonWaitingForRoom, Machine: "host",
		Wait: contract.WaitEvidence{Kind: "cpu", CPU: &contract.CPUWait{Want: 2, Spare: 1, Planned: 1}}}
	ram := contract.Reason{Code: cpu.Code, Machine: cpu.Machine, Wait: contract.WaitEvidence{Kind: "unknown_size_growth",
		Growth: &contract.GrowthWait{Want: 1, Spare: 5, Incoming: 1, Running: 2, Shared: 3}}}
	forecast := contract.Reason{Code: contract.ReasonFasterElsewhere, Machine: "other",
		Wait: contract.WaitEvidence{DeferredMachine: "host", DeferredVariant: 1}}
	upstream := contract.Reason{Code: contract.ReasonUpstream}
	disk := contract.Reason{Code: cpu.Code, Machine: cpu.Machine, Wait: contract.WaitEvidence{Kind: "disk_reading"}}
	var before map[string]contract.Reason
	for _, r := range []contract.Reason{upstream, cpu, cpu, disk, ram, forecast, forecast, {}} {
		if r.Wait.CPU != nil && len(lines) == 2 {
			r.Wait.CPU = &contract.CPUWait{Want: 2, Spare: .5}
			r.Detail = "the measurements changed"
		}
		after := map[string]contract.Reason{"job": r}
		logWaitChanges(snap, before, after, record)
		before = after
	}
	want := []string{
		"code=waiting_on_upstream",
		"kind=cpu want_cores=2.00 spare_cores=1.00 planned_cores=1.00 worker_idle_cores=3.00 worker_free_cores=4.00 booked_cores=5.00 launching_cores=2.00",
		"kind=disk_reading",
		"free_bytes=0 reclaimable_bytes=0 releasable_bytes=0 reserve_bytes=0 room_bytes=0 pressure=false os_warning=false stale=true attempts=2 want_bytes=1 spare_bytes=5 incoming_growth_bytes=1 running_growth_bytes=2 shared_growth_bytes=3",
		"code=faster_elsewhere machine=\"other\" route=forecast_deferred deferred_machine=\"host\" deferred_variant=1",
		"end=true",
	}
	if len(lines) != len(want) {
		t.Fatalf("want %d transitions, got %v", len(want), lines)
	}
	for i, part := range want {
		if !strings.Contains(lines[i], "job=job ") || !strings.Contains(lines[i], part) {
			t.Errorf("transition %d should include %q, got %q", i, part, lines[i])
		}
	}
	if strings.Contains(lines[2], "free_bytes=") {
		t.Errorf("disk reading included RAM evidence: %q", lines[2])
	}
}

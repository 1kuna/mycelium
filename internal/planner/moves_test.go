package planner

import "testing"

func TestPlaceMovesOnlyForReachableCapacity(t *testing.T) {
	for _, sameTier := range []bool{false, true} {
		source, dest := testHost("source"), testHost("destination")
		source.RAM.Free = 20
		demand, victim, later := testJob("demand", 60), testJob("victim", 50), testJob("later", 30)
		demand.Tier = Production
		demand.Variants[0].Machine = source.ID
		later.Variants[0].Machine = source.ID
		if sameTier {
			victim.Tier = Production
		}
		running := Attempt{Job: victim, Machine: source.ID, Cores: 1,
			RAM: Footprint{Expected: 50, Resident: 50}, Releasable: true, Resumable: true}
		p := Place(Snapshot{Machines: []Machine{source, dest}, Jobs: []Job{demand, later}, Running: []Attempt{running}}, &testClock{})
		if len(p.Starts) != 0 || len(p.Waiting) != 2 {
			t.Fatalf("release was counted as live free space: %+v", p)
		}
		if sameTier {
			if len(p.Moves) != 0 || p.Waiting[demand.ID].Kind != WaitingForMemory {
				t.Fatalf("same-tier production was interrupted: %+v", p)
			}
		} else if len(p.Moves) != 1 || (p.Moves[0].Destination == nil || p.Moves[0].Destination.Machine != dest.ID) || p.Waiting[demand.ID].Kind != StartingSoon {
			t.Fatalf("expected reachable checkpoint move: %+v", p)
		}
	}
}

func TestCardReleaseUsesFewestExactStops(t *testing.T) {
	early := ReleaseCandidate{Move: Move{Job: "stopping", Attempt: AttemptKey{Number: 2, Session: "current"}}, MemoryGB: 3, Stopping: true}
	large := ReleaseCandidate{Move: Move{Job: "large", Attempt: AttemptKey{Number: 1, Session: "current"}}, MemoryGB: 6}
	request := CardRelease{FreeGB: 1, RequiredGB: 7, Candidates: []ReleaseCandidate{early, large}}
	p := Place(Snapshot{CardRelease: &request}, &testClock{})
	if len(p.Starts) != 0 || len(p.Moves) != 1 || p.Moves[0].Job != large.Job || p.Moves[0].Attempt != large.Attempt {
		t.Fatalf("minimum exact release: %+v", p)
	}
	request.RequiredGB = 4
	p = Place(Snapshot{CardRelease: &request}, &testClock{})
	if len(p.Moves) != 1 || p.Moves[0].Job != early.Job || p.Moves[0].Attempt != early.Attempt {
		t.Fatalf("pending stop should supply identical room: %+v", p)
	}
}

func TestCardReleaseKeepsActiveCallsWhenAnotherSlotFits(t *testing.T) {
	active := ReleaseCandidate{Move: Move{Slot: "active"}, MemoryGB: 6, ActiveCalls: true}
	idle := ReleaseCandidate{Move: Move{Slot: "idle"}, MemoryGB: 4}
	request := CardRelease{RequiredGB: 4, Candidates: []ReleaseCandidate{active, idle}}
	p := Place(Snapshot{CardRelease: &request}, &testClock{})
	if len(p.Moves) != 1 || p.Moves[0].Slot != idle.Slot {
		t.Fatalf("idle slot covers the release: %+v", p)
	}
	request.RequiredGB = 6
	p = Place(Snapshot{CardRelease: &request}, &testClock{})
	if len(p.Moves) != 1 || p.Moves[0].Slot != active.Slot {
		t.Fatalf("one active slot covers the release: %+v", p)
	}
}

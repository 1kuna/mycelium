package planner

import "testing"

func TestPlaceEnginePrefersFreeLoadThenReadyEngine(t *testing.T) {
	ready := EngineRoute{ID: "ready", Machine: "a", Stops: 1, Disruptions: 1}
	cold := EngineRoute{ID: "cold", Machine: "b", Readiness: 2}
	p := Place(Snapshot{Engines: []EngineRoute{ready, cold}}, &testClock{})
	if p.Engine != cold.ID {
		t.Fatalf("free load displaced by an interrupting call: %+v", p)
	}
	ready.Stops, ready.Disruptions = 0, 0
	p = Place(Snapshot{Engines: []EngineRoute{cold, ready}}, &testClock{})
	if p.Engine != ready.ID {
		t.Fatalf("ready engine did not win among free routes: %+v", p)
	}
}

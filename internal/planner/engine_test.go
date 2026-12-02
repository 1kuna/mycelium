package planner

import "testing"

func TestReleaseRoutePrioritizesCustodyOverCompletion(t *testing.T) {
	fast := ReleaseRoute{ID: "fast", Stops: 1, Completion: &Completion{Known: true, Seconds: 1}}
	slow := ReleaseRoute{ID: "slow", Completion: &Completion{Known: true, Seconds: 20}}
	for _, test := range []struct {
		name string
		a, b ReleaseRoute
		want string
	}{
		{"one extra release", fast, slow, "slow"},
		{"more lost work", ReleaseRoute{ID: fast.ID, Disruptions: 1, Completion: fast.Completion}, slow, "slow"},
		{"otherwise equivalent", ReleaseRoute{ID: fast.ID, Completion: fast.Completion}, slow, "fast"},
	} {
		t.Run(test.name, func(t *testing.T) {
			if got := Place(Snapshot{ReleaseRoutes: []ReleaseRoute{test.a, test.b}}, &testClock{}).ReleaseRoute; got != test.want {
				t.Fatalf("selected %q, want %q", got, test.want)
			}
		})
	}
}

func TestPreferPreparation(t *testing.T) {
	a := PreparationRoute{Completion: Completion{Known: true, Target: "a", Seconds: 10}}
	b := PreparationRoute{Completion: Completion{Known: true, Target: "b", Seconds: 10}}
	if PreferPreparation(a, b, false) || !PreferPreparation(a, b, true) {
		t.Fatal("an active preparation must survive a stable-key tie")
	}
	a.Completion.Seconds = 20
	a.Host.Known = true
	if !PreferPreparation(a, b, false) {
		t.Fatal("known, cheaper hardware should precede measured completion")
	}
	b.Host.Known = true
	if PreferPreparation(a, b, true) {
		t.Fatal("measured completion should break an otherwise equal route")
	}
}

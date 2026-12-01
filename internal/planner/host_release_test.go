package planner

import (
	"slices"
	"testing"
)

func TestPlacePlansHostReleases(t *testing.T) {
	engine := HostReleaseCandidate{ID: "engine", Machine: "worker", Tier: Test, RAM: 2, Cores: 1, Engine: true}
	job := HostReleaseCandidate{ID: "job", Machine: "worker", Tier: Normal, RAM: 2, Cores: 1}
	for _, tc := range []struct {
		name    string
		input   HostRelease
		want    []string
		recheck bool
	}{
		{"combined capacity", HostRelease{Candidates: []HostReleaseCandidate{job, engine}, NeedGB: 4, CoreDeficit: 2}, []string{"engine", "job"}, false},
		{"build keeps last core", HostRelease{Candidates: []HostReleaseCandidate{job, engine}, BuildHandBack: map[string]int{"worker": 2}, NeedGB: 4, CoreDeficit: 2}, nil, false},
		{"recheck live pool", HostRelease{Candidates: []HostReleaseCandidate{job, engine}, NeedGB: 4, PoolReclaim: true, PoolAllowsRelease: true}, []string{"engine"}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			plan := Place(Snapshot{HostRelease: &tc.input}, &testClock{}).HostRelease
			if tc.want == nil {
				if plan != nil {
					t.Fatalf("infeasible release: %+v", plan)
				}
			} else if plan == nil || !slices.Equal(plan.Stops, tc.want) || plan.Recheck != tc.recheck {
				t.Fatalf("release = %+v, want stops %v and recheck %v", plan, tc.want, tc.recheck)
			}
		})
	}
}

package scenario

import (
	"encoding/json"
	"net/http"
	"testing"
	"time"
)

// rankBypass holds the rank cases from #2677. Main fails the first: a
// lower-ranked preparation takes the build turn from a higher-ranked build
// ahead. The second passes on main with one card; main's bypass needs its
// multi-card group fence, which these HTTP fixtures can't express, so the
// planner's two-card case is TestReclaimedGroupDoesNotOutrankHigherRank.
// Run adds them when #2677 is fixed.
func (suite suite) rankBypass(t *testing.T) {
	t.Run("a capped higher-ranked job's build ahead takes the build turn", func(t *testing.T) {
		// The higher-ranked project already runs its limit elsewhere. Its
		// next job's environment still builds ahead, and that build takes
		// the worker's one build turn before a lower-ranked one.
		h := rankHostNamed("discrete CUDA")
		f := suite.newScenarioFleet(t)
		const peer fleetRole = "rank-peer"
		peerMachine := rankBase(peer, "cpu", 64, CapabilityProfile{OS: "linux", Arch: "amd64", MemoryLayout: "separate", LogicalCPUs: 8})
		peerMachine.FreeMemoryGB, peerMachine.TotalMemoryGB = 64, 64
		f.workers[peer] = peerMachine
		f.check(peer)
		f.setProjects(map[string]map[string]float64{rankHigh: {"weight": 4, "max_concurrent": 1}, rankLow: {"weight": 1}})
		first := f.rankJob(rankCPU(4)(rankHigh), "high-running")
		running := f.fill(peer)
		f.expectRunning(peer, running, first)

		builder := h.machine()
		builder.EnvironmentBuilder = true
		f.workers[h.role] = builder
		cold := func(spec Spec, label, pin string) *Job {
			spec.Environment = &Environment{Backend: "uv", LockFile: "requirements.txt", Python: "3.12",
				Files: map[string][]byte{"requirements.txt": []byte(pin + "\n")}}
			return f.rankJob(spec, label)
		}
		high := cold(rankCPU(4)(rankHigh), "high-ahead", "fixture-high==1.0.0")
		low := cold(rankCPU(4)(rankLow), "low", "fixture-low==1.0.0")
		reply := f.check(h.role)
		if len(reply.EnvironmentPlan) != 1 || reply.EnvironmentPlan[0].Launch.Demand != high.ID {
			t.Fatalf("expected only the higher-ranked build ahead, got %+v (high %s, low %s)", reply.EnvironmentPlan, high.ID, low.ID)
		}
	})
	t.Run("a released reclaim doesn't outrank a higher-ranked job", func(t *testing.T) {
		// A weight-2 job reclaims a card from weight-1 work. A weight-4 job
		// arrives before the card releases; once it does, the weight-4 job
		// starts there first.
		h := rankHostNamed("discrete CUDA")
		f := suite.newScenarioFleet(t)
		f.workers[h.role] = h.machine()
		f.check(h.role)
		f.setWeights(map[string]float64{"rank-holder": 1, "rank-group": 2, rankHigh: 4})
		resumable := func(project string) Spec {
			s := h.unit(project)
			s.Advanced = &Advanced{Resumable: true}
			return s
		}
		holders := f.rankJobs(resumable, "rank-holder", "holder", 2)
		running := f.fill(h.role)
		f.expectRunning(h.role, running, holders...)
		group := f.rankJob(h.unit("rank-group"), "group")
		f.advance(150*time.Second + time.Second)
		reply := f.check(h.role, running...)
		var stopped []*Job
		for _, j := range running {
			if d := f.directive(reply, j); d != nil && d.Stop {
				stopped = append(stopped, j)
			}
		}
		if len(stopped) != 1 {
			t.Fatalf("want one rank-reclaim stop for the group, got %d: %+v", len(stopped), reply.Attempts)
		}
		high := f.rankJob(h.unit(rankHigh), "high")
		f.call("/api/workers/complete", scenarioResult(stopped[0]), nil)
		var kept []*Job
		for _, j := range running {
			if j.ID != stopped[0].ID {
				kept = append(kept, j)
			}
		}
		var offered []*Job
		for _, d := range f.check(h.role, kept...).Attempts {
			if d.Job != nil {
				offered = append(offered, d.Job)
			}
		}
		if len(offered) != 1 || offered[0].ID != high.ID {
			t.Fatalf("expected only the weight-4 job %s after the exact release, got %v (group %s)", high.ID, f.rankLabels(offered), group.ID)
		}
	})
}

// setProjects replaces the policy's project settings, keeping its tiers.
func (f *scenarioFleet) setProjects(projects map[string]map[string]float64) {
	f.t.Helper()
	var current struct {
		Revision uint64 `json:"revision"`
		Policy   struct {
			Version int             `json:"version"`
			Tiers   json.RawMessage `json:"tiers"`
		} `json:"policy"`
	}
	if err := f.client.Call(f.ctx, http.MethodGet, "/api/policy", nil, &current); err != nil {
		f.t.Fatal(err)
	}
	body := map[string]any{"expected_revision": current.Revision, "policy": map[string]any{
		"version": current.Policy.Version, "tiers": current.Policy.Tiers, "projects": projects,
	}}
	if err := f.client.Call(f.ctx, http.MethodPut, "/api/policy", body, nil); err != nil {
		f.t.Fatal(err)
	}
}

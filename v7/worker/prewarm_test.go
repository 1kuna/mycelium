package worker

import (
	"testing"
	"time"

	"mycelium/v7/contract"
)

func TestPreparationTimeoutAndYield(t *testing.T) {
	for _, name := range []string{"timeout", "yield"} {
		t.Run(name, func(t *testing.T) {
			h := newHarness(t)
			entered := make(chan struct{}, 1)
			h.w.cfg.Envs = stalledEnvs{entered: entered}
			h.w.sample.FreeCPUs = 2
			h.w.sample.Pools = []contract.Pool{{Name: "ram", FreeBytes: 4 << 30, CapacityBytes: 4 << 30}}
			h.w.memoryAt = h.clock.Now()
			recipe := &contract.EnvironmentRecipe{Key: "experiment"}
			needed := map[string]string{recipe.Key: "experiment", "production": "production"}
			h.w.applyPreparation(contract.CheckinReply{Recipe: recipe, PrepareKey: recipe.Key, PrepareID: "request", Needed: needed})
			select {
			case <-entered:
			case <-time.After(time.Second):
				t.Fatal("build never entered")
			}
			h.w.mu.Lock()
			done := h.w.preparation.done
			h.w.mu.Unlock()
			if name == "timeout" {
				h.clock.Advance(2 * time.Hour)
			} else {
				h.w.applyPreparation(contract.CheckinReply{PrepareKey: "production", Needed: needed})
			}
			select {
			case <-done:
			case <-time.After(time.Second):
				h.w.stopPreparation()
				t.Fatal("build kept the slot")
			}
			report := h.w.prepFailures[recipe.Key]
			if name == "timeout" {
				if report.State != contract.EnvironmentFailed || report.PrepareID != "request" ||
					report.Cause == nil || report.Cause.Code != contract.CauseEnvironmentBuildFailed {
					t.Fatalf("timeout must debit the matching build receipt: %+v", report)
				}
			} else if report.Cause != nil {
				t.Fatalf("yield must not spend a retry: %+v", report)
			}
		})
	}
}

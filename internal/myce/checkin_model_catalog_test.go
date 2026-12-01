package myce

import (
	"context"
	"fmt"
	"testing"
	"time"
)

func TestCheckinLargeModelCatalogWriterHold(t *testing.T) {
	q, clock := fixture(t)
	const registered = 20000
	models := make([]Model, registered)
	hints := make([]string, registered+1)
	for i := range models {
		models[i] = Model{Name: fmt.Sprintf("fixture-model-%05d", i), Engine: "fake", Path: "fixture", MemoryGB: 1, Platforms: []string{"cpu"}}
		hints[i] = fmt.Sprintf("fixture-model-%05d", i+registered)
	}
	hints[registered] = models[registered-1].Name // Managed engines require a custody report.
	catalog := ModelConfig{Models: models}
	if err := q.ConfigureModels(catalog); err != nil {
		t.Fatal(err)
	}
	offLock := map[string]int{}
	q.observeBodyPhase = func(name string, _ time.Duration) {
		switch name {
		case "maintain_models", "environment_plan", "efficiency", "health":
			offLock[name]++
		default:
			return
		}
		if !q.mu.mu.TryRLock() {
			t.Errorf("%s ran with the physical queue mutex held", name)
			return
		}
		q.mu.mu.RUnlock()
	}
	m := machine("model-catalog-worker", "cpu", "model-catalog-session")
	m.ModelURL, m.ModelConfigHash, m.Models = "http://model.invalid", modelConfigHash(catalog), hints
	for range 4 {
		clock.Advance(time.Second)
		var span requestSpan
		ctx := context.WithValue(t.Context(), requestSpanKey{}, &span)
		if _, err := q.CheckinKeyedContext(ctx, Checkin{Machine: m, AttemptProtocol: keyedAttemptProtocol}); err != nil {
			t.Fatal(err)
		}
		q.mu.RLock()
		retained := len(q.s.Machines[m.ID].Models)
		q.mu.RUnlock()
		if retained != registered {
			t.Fatalf("retained %d unmanaged hints, want %d", retained, registered)
		}
		t.Logf("check-in held queue mutex for %s", span.hold)
		if span.hold <= 0 || span.hold >= 250*time.Millisecond {
			t.Fatalf("check-in held queue mutex for %s with %d registered models", span.hold, registered)
		}
	}
	for _, phase := range []string{"maintain_models", "efficiency", "health"} {
		if offLock[phase] != 4 {
			t.Errorf("%s ran %d times, want four", phase, offLock[phase])
		}
	}
	// A cold worker can establish its cadence before receiving preparations.
	if offLock["environment_plan"] == 0 {
		t.Error("check-ins did not exercise environment planning")
	}
}

package myce

import (
	"context"
	"strings"
	"testing"
	"time"
)

func TestEfficiencyRetiresPredictionAlerts(t *testing.T) {
	q, _ := fixture(t)
	for _, metric := range []string{"memory_prediction_relative_error", "duration_prediction_relative_error"} {
		key := "work:old:learned/" + metric
		q.observeCurrentHealth("efficiency/"+key, true, HealthAlert{Kind: "efficiency_regression", Reason: metric})
	}
	q.observeCurrentHealth("test/retained", true, HealthAlert{Kind: "host_degraded", Host: "h"})
	if err := q.update(func() error { return nil }); err != nil {
		t.Fatal(err)
	}
	for key := range q.s.Health.Conditions {
		if strings.HasPrefix(key, "efficiency/work:old:") {
			t.Fatal("retained prediction condition", key)
		}
	}
	for _, event := range q.s.Health.Events {
		if retiredPredictionAlert(event.Reason) {
			t.Fatal("retained prediction alert", event)
		}
	}
	if len(alertsOf(q, "host_degraded")) != 1 {
		t.Fatal("removed unrelated host evidence")
	}
}

func TestEfficiencyDiagnosticsReadCommittedStateDuringWriter(t *testing.T) {
	q, clock := fixture(t)
	if err := q.update(func() error {
		s := spec("experiment")
		s.AllowedMachines = []string{"one"}
		q.putJob("wait", &Job{ID: "wait", Spec: s, State: "queued", Queued: clock.Now()})
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := q.update(func() error {
		q.touchJob("wait").Spec.AllowedMachines = nil
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		d, err := q.prepareEfficiencyDiagnostics(ctx)
		if err != nil {
			return err
		}
		if len(d.report.Restrictions) != 1 || d.report.Restrictions[0].UnjustifiedHostPins != 1 {
			t.Fatal("diagnostics did not see the committed machine pin")
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

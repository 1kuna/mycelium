package worker

import (
	"bytes"
	"context"
	"errors"
	"log"
	"strings"
	"testing"
	"time"

	"mycelium/v7/contract"
)

type blockedBuildProbe struct {
	fakeEnvs
	entered, release chan struct{}
}

func (p blockedBuildProbe) IsolatedBuildStatus(ctx context.Context) string {
	close(p.entered)
	select {
	case <-p.release:
		return ""
	case <-ctx.Done():
		return ctx.Err().Error()
	}
}

func TestIsolatedBuildProbeDoesNotBlockWorkerStartup(t *testing.T) {
	h := newHarness(t)
	probe := blockedBuildProbe{entered: make(chan struct{}), release: make(chan struct{})}
	h.envs = probe
	w, err := newWorker(h.config())
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	started := make(chan error, 1)
	go func() { started <- w.start(ctx) }()
	<-probe.entered
	select {
	case err := <-started:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		t.Fatal("probe blocked custody recovery and the first check-in")
	}
	defer func() { cancel(); w.wg.Wait() }()
	if inv := w.checkin().Inventory; inv == nil || !strings.Contains(inv.IsolatedEnvironmentBuilds, "pending") {
		t.Fatalf("expected pending isolation in the first inventory: %v", inv)
	}
	close(probe.release)
	select {
	case <-w.wake:
	case <-time.After(time.Second):
		t.Fatal("probe result did not wake check-in")
	}
	w.setWheelViewsProven(true)
	if inv := w.checkin().Inventory; inv == nil || inv.IsolatedEnvironmentBuilds != "ready" {
		t.Fatalf("expected ready after the probe and wheel views passed: %v", inv)
	}
}

type failedPreparation struct {
	fakeEnvs
	cause contract.Cause
}

func (e failedPreparation) Prepare(context.Context, contract.EnvRequest) (contract.Activation, error) {
	return contract.Activation{}, &contract.CauseError{Cause: e.cause, Err: errors.New("private installer output")}
}

func TestIsolatedPreparationFailureCheckin(t *testing.T) {
	for _, tc := range []struct {
		code, detail, reason string
		disable              bool
	}{
		{contract.CauseEnvironmentBuildFailed, contract.BuildDiagnosticBackend, contract.BuildDiagnosticReason(contract.BuildDiagnosticBackend), false},
		{contract.CauseIsolatedBuildUnavailable, contract.BuildDiagnosticStaging, "bounded staging requires fuse2fs on PATH", true},
	} {
		t.Run(tc.code, func(t *testing.T) {
			var logged bytes.Buffer
			previous := log.Writer()
			log.SetOutput(&logged)
			t.Cleanup(func() { log.SetOutput(previous) })
			h := newHarness(t)
			w := h.w
			w.inventory.IsolatedEnvironmentBuilds = "ready"
			w.isolatesBuilds, w.wheelViewsProven, w.sentInv = true, true, true
			reason := tc.reason
			if !tc.disable {
				reason = "private installer output"
			}
			w.cfg.Envs = failedPreparation{cause: contract.Cause{Operation: "environment", Class: "host", Code: tc.code,
				DetailCode: tc.detail, Reason: reason}}
			ctx, cancel := context.WithCancelCause(t.Context())
			p := &preparation{key: "image", id: "request", ctx: ctx, cancel: cancel, done: make(chan struct{})}
			w.buildEnvironment(ctx, p, contract.EnvironmentRecipe{Key: p.key, ImageKey: p.key}, 1)
			c := w.checkin()
			report := c.Environments[p.key]
			if report.Detail != tc.reason || report.PrepareID != p.id {
				t.Fatalf("expected the failure detail on the matching receipt: %+v", report)
			}
			if tc.disable {
				if report.Cause != nil || c.Inventory == nil || c.Inventory.IsolatedEnvironmentBuilds != tc.reason || !c.Inventory.WheelImages {
					t.Fatalf("expected only isolated builds to be disabled, with no retry charge: report %+v, inventory %+v", report, c.Inventory)
				}
			} else if report.Cause == nil || report.Cause.Code != tc.code || report.Cause.DetailCode != tc.detail ||
				report.Cause.Reason != tc.reason || !w.isolatesBuilds {
				t.Fatalf("expected a retryable build failure with the installer detail: %+v", report)
			}
			if got := logged.String(); !strings.Contains(got, tc.detail+": "+tc.reason) || strings.Contains(got, "private installer output") {
				t.Fatalf("expected only the public failure detail in the worker log: %q", got)
			}
		})
	}
}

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

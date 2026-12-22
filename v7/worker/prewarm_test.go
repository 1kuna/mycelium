package worker

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log"
	"maps"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"testing/synctest"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/env"
)

type blockedBuildProbe struct {
	fakeEnvs
	entered, release chan struct{}
	cleanup          func()
}

func (p blockedBuildProbe) IsolatedBuildStatus(ctx context.Context) *contract.Cause {
	close(p.entered)
	select {
	case <-p.release:
		return nil
	case <-ctx.Done():
		if p.cleanup != nil {
			p.cleanup()
		}
		return &contract.Cause{Reason: ctx.Err().Error()}
	}
}

func TestIsolatedBuildProbeDoesNotBlockWorkerStartup(t *testing.T) {
	h := newHarness(t)
	h.stop()
	h.w.wg.Wait()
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
	h.w, h.ctx = w, ctx
	h.api.push(contract.CheckinReply{Directives: []contract.Directive{start(ref1)}})
	h.cycle()
	h.until(h.phase(ref1, contract.PhaseRunning), false)
	close(probe.release)
	h.until(func() bool {
		w.mu.Lock()
		defer w.mu.Unlock()
		return w.isolatesBuilds
	}, false)
	w.setWheelViewsProven(true)
	w.refreshInventory(ctx)
	h.runner.proc(0).exit(contract.Exit{Code: 0})
	h.until(h.phase(ref1, contract.PhaseExited), false)
	h.cycle()
	h.api.mu.Lock()
	defer h.api.mu.Unlock()
	if !slices.ContainsFunc(h.api.checkins, func(c contract.Checkin) bool {
		return c.Session == w.session && c.Inventory != nil && c.Inventory.SupportsTargetedStaging()
	}) {
		t.Fatal("worker never advertised support for target staging after refreshing its ready inventory")
	}
}

type busyBuildProbe struct {
	fakeEnvs
	calls int
}

func (p *busyBuildProbe) IsolatedBuildStatus(context.Context) *contract.Cause {
	p.calls++
	if p.calls == 1 {
		return (contract.Cause{Operation: "environment"}).Headroom(syscall.ENOSPC)
	}
	return nil
}

func TestIsolatedBuildProbeRecoversAfterReservation(t *testing.T) {
	h := newHarness(t)
	h.envs = &busyBuildProbe{}
	h.restart()
	w := h.w
	for _, want := range []string{"disk space", "ready"} {
		select {
		case <-w.wake:
		case <-time.After(time.Second):
			t.Fatalf("probe did not publish %q", want)
		}
		w.mu.Lock()
		w.wheelViewsProven = true
		w.mu.Unlock()
		if inv := w.checkin().Inventory; inv == nil || !strings.Contains(inv.IsolatedEnvironmentBuilds, want) {
			t.Fatalf("wanted %q, got %+v", want, inv)
		}
		h.clock.Advance(w.currentPeriod())
	}
}

type failedPreparation struct {
	fakeEnvs
	cause  contract.Cause
	err    error
	cancel func()
}

func (e failedPreparation) Prepare(context.Context, contract.EnvRequest) (contract.Activation, error) {
	if e.cancel != nil {
		e.cancel()
	}
	if e.cause.Code == "" {
		return contract.Activation{}, e.err
	}
	return contract.Activation{}, errors.Join(&contract.CauseError{Cause: e.cause}, e.err)
}

func TestPreparationFailureCheckin(t *testing.T) {
	lockReason := "uv.lock uses rolling per-package cutoffs that require uv 0.9.17 or newer and cannot be read by the worker's uv 0.9.14"
	for _, tc := range []struct {
		name, code, detail, reason  string
		isolated, disable, pressure bool
	}{
		{name: "ordinary installer failure", code: contract.CauseEnvironmentBuildFailed, detail: contract.BuildDiagnosticBackend, reason: contract.BuildDiagnosticReason(contract.BuildDiagnosticBackend)},
		{name: "isolated installer failure", code: contract.CauseEnvironmentBuildFailed, detail: contract.BuildDiagnosticBackend, reason: contract.BuildDiagnosticReason(contract.BuildDiagnosticBackend), isolated: true},
		{name: "newer lock", code: contract.CauseEnvironmentBuildFailed, detail: contract.BuildDiagnosticLockVersion, reason: lockReason},
		{name: "missing staging tool", code: contract.CauseIsolatedBuildUnavailable, detail: contract.BuildDiagnosticStaging, reason: "bounded staging requires fuse2fs on PATH", isolated: true, disable: true},
		{name: "pressure during detach", code: contract.CauseIsolatedBuildUnavailable, detail: contract.BuildDiagnosticStaging, reason: contract.BuildDiagnosticReason(contract.BuildDiagnosticStaging), isolated: true, pressure: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var logged bytes.Buffer
			previous := log.Writer()
			log.SetOutput(&logged)
			t.Cleanup(func() { log.SetOutput(previous) })
			h := newHarness(t)
			w := h.w
			w.inventory.IsolatedEnvironmentBuilds = "ready"
			w.isolatesBuilds, w.wheelViewsProven, w.sentInv = true, true, true
			reason := tc.reason
			subprocessErr := errors.New("private installer output")
			if tc.pressure {
				subprocessErr = errors.New("signal: killed")
			} else if tc.detail == contract.BuildDiagnosticBackend {
				reason = "private installer output"
			}
			fixture := failedPreparation{err: subprocessErr, cause: contract.Cause{Operation: "environment", Class: "host", Code: tc.code,
				DetailCode: tc.detail, Reason: reason}}
			ctx, cancel := context.WithCancelCause(t.Context())
			if tc.pressure {
				fixture.cancel = func() { cancel(errPreparationPressure) }
			}
			w.cfg.Envs = fixture
			p := &preparation{key: "image", id: "request", ctx: ctx, cancel: cancel, done: make(chan struct{}), started: h.clock.Now().Add(-2500 * time.Millisecond)}
			recipe := contract.EnvironmentRecipe{Key: p.key}
			if tc.isolated {
				recipe.ImageKey = p.key
			}
			w.preparation = p
			w.buildEnvironment(ctx, p, recipe, 1)
			if h.freeSetups() != 2 {
				t.Fatal("failed installer retained a permit")
			}
			c := w.checkin()
			report := c.Environments[p.key]
			if tc.pressure {
				if report.Detail != "waiting for host or disk headroom to retry the build" || report.Cause != nil ||
					report.RetryAt != nil || report.PrepareID != p.id || !w.isolatesBuilds || w.inventory.IsolatedEnvironmentBuilds != "ready" {
					t.Fatalf("canceled detach should wait without withdrawing isolation: report %+v, inventory %+v", report, c.Inventory)
				}
				return
			}
			if report.BuildElapsed == nil || *report.BuildElapsed != 2500*time.Millisecond || report.Detail != tc.reason || report.PrepareID != p.id ||
				report.Cause == nil || report.Cause.Code != tc.code || report.Cause.DetailCode != tc.detail || report.Cause.Reason != tc.reason {
				t.Fatalf("expected the failure detail on the matching receipt: %+v", report)
			}
			if tc.detail == contract.BuildDiagnosticLockVersion {
				if report.RetryAt != nil || !report.WaitingToRetry(h.clock.Now().Add(time.Hour), w.sample) {
					t.Fatalf("unchanged package manager retried an incompatible lock: %+v", report)
				}
				legacy := *report.Cause
				legacy.BuildRepair = false
				if legacy.BuildRepairDetail() != "" {
					t.Fatal("reclassified an older worker's timed retry on replay")
				}
			}
			if tc.disable {
				if report.RetryAt != nil {
					t.Fatalf("withdrawn isolation used a retry timer: %+v", report)
				}
				if c.Inventory == nil || c.Inventory.IsolatedEnvironmentBuilds != tc.reason || !c.Inventory.WheelImages {
					t.Fatalf("expected only isolated builds to be disabled, with no retry charge: report %+v, inventory %+v", report, c.Inventory)
				}
			} else if !w.isolatesBuilds {
				t.Fatalf("expected a retryable build failure with the installer detail: %+v", report)
			}
			if got := logged.String(); !strings.Contains(got, tc.detail+": "+tc.reason) || !strings.Contains(got, "private installer output") {
				t.Fatalf("expected public detail and local installer evidence in the worker log: %q", got)
			}
		})
	}
}

func TestPreparationHeadroomRequiresResourceRefusal(t *testing.T) {
	for _, tc := range []struct {
		name, diagnostic string
		cancel, err      error
	}{
		{name: "hash failure with concurrent pressure", diagnostic: contract.BuildDiagnosticHashMismatch, cancel: errPreparationPressure},
		{name: "hash failure with concurrent deadline", diagnostic: contract.BuildDiagnosticHashMismatch, cancel: context.DeadlineExceeded},
		{name: "hash failure joined with cleanup ENOSPC", diagnostic: contract.BuildDiagnosticHashMismatch, err: syscall.ENOSPC},
		{name: "disk error reported by installer", diagnostic: contract.BuildDiagnosticDiskLimit},
		{name: "unclassified subprocess error with concurrent pressure", cancel: errPreparationPressure, err: errors.New("installer failed")},
		{name: "worker canceled for measured pressure", cancel: errPreparationPressure, err: context.Canceled},
		{name: "preparation returned the pressure cause", cancel: errPreparationPressure, err: errPreparationPressure},
		{name: "filesystem refused allocation", err: syscall.ENOSPC},
	} {
		t.Run(tc.name, func(t *testing.T) {
			w := newHarness(t).w
			fixture := failedPreparation{err: tc.err}
			if tc.diagnostic != "" {
				fixture.cause = contract.Cause{Operation: "environment", Class: "host", Code: contract.CauseEnvironmentBuildFailed, DetailCode: tc.diagnostic}
			}
			w.cfg.Envs = fixture
			ctx, cancel := context.WithCancelCause(t.Context())
			if tc.cancel != nil {
				cancel(tc.cancel)
			}
			p := &preparation{key: "image", id: "request", cancel: cancel, done: make(chan struct{})}
			w.buildEnvironment(ctx, p, contract.EnvironmentRecipe{Key: p.key, ImageKey: p.key}, 1)
			report := w.checkin().Environments[p.key]
			if report.State != contract.EnvironmentFailed || report.PrepareID != p.id {
				t.Fatalf("preparation did not settle its receipt: %+v", report)
			}
			if tc.diagnostic == "" {
				if errors.Is(tc.err, syscall.ENOSPC) {
					if report.Cause != nil || report.RetryDisk == nil || report.RetryAt != nil {
						t.Fatalf("disk allocation refusal did not wait for evidence: %+v", report)
					}
				} else if report.Cause != nil || report.Detail != "waiting for host or disk headroom to retry the build" {
					t.Fatalf("resource refusal spent a retry: %+v", report)
				}
			} else if report.RetryAt == nil || report.Cause == nil || report.Cause.Code != contract.CauseEnvironmentBuildFailed ||
				report.Cause.DetailCode != tc.diagnostic || report.Cause.Reason != contract.BuildDiagnosticReason(tc.diagnostic) {
				t.Fatalf("expected a retryable installer failure, got %+v", report)
			}
		})
	}
}

func TestPreparationCallerDeadlineDoesNotReportBuildFailure(t *testing.T) {
	h := newHarness(t)
	w := h.w
	parent, end := context.WithDeadline(t.Context(), time.Time{})
	defer end()
	ctx, cancel := context.WithCancelCause(parent)
	w.cfg.Envs = failedPreparation{err: ctx.Err()}
	p := &preparation{key: "image", id: "request", ctx: ctx, cancel: cancel, done: make(chan struct{})}
	w.preparation = p
	w.buildEnvironment(ctx, p, contract.EnvironmentRecipe{Key: p.key}, 1)
	if c := w.checkin(); len(c.Environments) != 0 || c.PreparationLog != nil {
		t.Fatalf("caller deadline reported a build verdict: %+v, log %+v", c.Environments, c.PreparationLog)
	}
	if h.freeSetups() != 2 {
		t.Fatal("interrupted preparation retained its permit")
	}
}

func TestPreparationWithMeasuredDiskGrowthHasNoRetryDelay(t *testing.T) {
	h := newHarness(t)
	cause := contract.Cause{Operation: "environment", Class: contract.BuildReservationGrew,
		Code: contract.CauseEnvironmentBuildFailed, DetailCode: contract.BuildDiagnosticDiskLimit}
	h.w.cfg.Envs = failedPreparation{cause: cause, err: syscall.ENOSPC}
	ctx, cancel := context.WithCancelCause(t.Context())
	p := &preparation{key: "image", id: "request", cancel: cancel, done: make(chan struct{})}
	h.w.buildEnvironment(ctx, p, contract.EnvironmentRecipe{Key: p.key, ImageKey: p.key}, 1)
	report := h.w.checkin().Environments[p.key]
	if report.PrepareID != p.id || report.Cause == nil || report.Cause.Class != contract.BuildReservationGrew ||
		report.Cause.DetailCode != contract.BuildDiagnosticDiskLimit || report.RetryAt != nil {
		t.Fatalf("the next build must wait for its larger disk reservation, without a retry delay: %+v", report)
	}
	if !strings.Contains(report.Detail, "larger staging reservation") || !strings.Contains(report.Detail, "retry") || report.Cause.Reason != report.Detail {
		t.Fatalf("a staging correction should explain the retry without diagnosing a full disk: %q", report.Detail)
	}
}

func TestPreparationInstallerEvidence(t *testing.T) {
	const lock = "× Failed to download and build fixture-client\n╰─▶ Timeout (300s) when waiting for lock on a private repository"
	for _, tc := range []struct {
		output, code string
		logs         bool
	}{
		{lock, contract.BuildDiagnosticLockTimeout, true},
		{"Hash mismatch: private installer output", contract.BuildDiagnosticHashMismatch, true},
		{"error: unsupported wheel ABI", contract.BuildDiagnosticInstaller, true},
		{"", contract.BuildDiagnosticInstaller, true},
		{lock, contract.BuildDiagnosticLockTimeout, false},
	} {
		t.Run(fmt.Sprintf("%s/logs=%t", tc.code, tc.logs), func(t *testing.T) {
			h := newHarness(t)
			proc := newProc(ref1, contract.AttemptDirs{}, h.ev)
			proc.exit(contract.Exit{Code: 1})
			h.w.cfg.Envs = env.New(t.TempDir(), nil, failedInstaller{proc: proc, output: tc.output})
			ctx, cancel := context.WithCancelCause(t.Context())
			p := &preparation{key: "fixture", id: "request", logs: tc.logs, cancel: cancel, done: make(chan struct{})}
			h.w.buildEnvironment(ctx, p, contract.EnvironmentRecipe{Key: p.key, Build: []string{"/fixture-installer"}}, 1)
			checkin := h.w.checkin()
			report := checkin.Environments[p.key]
			want := contract.BuildDiagnosticReason(tc.code) + " (exit 1)"
			wantDetail := want
			if tc.code == contract.BuildDiagnosticInstaller {
				wantDetail += ". Last completed step: started the installer"
				if report.RetryAt != nil {
					t.Fatalf("opaque failure still carries a timed retry: %+v", report)
				}
			}
			if report.Cause == nil || report.Cause.DetailCode != tc.code || report.Cause.Reason != want || report.Detail != wantDetail {
				t.Fatalf("expected only the fixed finding and numeric exit: %+v", report.Cause)
			}
			if !tc.logs || tc.output == "" {
				if checkin.PreparationLog != nil {
					t.Fatal("sent installer output with disabled logs or empty tail")
				}
				return
			}
			h.api.drop = 1
			h.cycle()
			h.cycle()
			if got := h.api.last().PreparationLog; got == nil || got.PrepareID != p.id || got.Tail != tc.output {
				t.Fatalf("lost installer log after retry: %+v", got)
			}
			if h.w.checkin().PreparationLog != nil {
				t.Fatal("worker kept sending installer output after acknowledgement")
			}
		})
	}
}

func TestBuildSetupErrorOmitsWorkerPath(t *testing.T) {
	err := &os.PathError{Op: "mkdir", Path: "private", Err: syscall.EACCES}
	cause := environmentFailure(causeOf(err, contract.CauseEnvironmentBuildFailed), err)
	if cause.DetailCode != contract.BuildDiagnosticSetup || cause.Reason != contract.BuildDiagnosticReason(contract.BuildDiagnosticSetup) {
		t.Fatalf("expected a fixed setup diagnostic: %+v", cause)
	}
}

func TestPreparationInstallerStartupENOSPCWaitsForHeadroom(t *testing.T) {
	for _, startup := range []string{"runner", "supervisor"} {
		t.Run(startup, func(t *testing.T) {
			h := newHarness(t)
			runner := failedInstaller{err: fmt.Errorf("reserve supervisor record: %w", syscall.ENOSPC)}
			if startup == "supervisor" {
				p := newProc(ref1, contract.AttemptDirs{}, h.ev)
				p.exit(contract.Exit{Code: 125, DiskFull: true, Cause: &contract.Cause{Operation: "launch", Class: "host", Code: "supervisor_failed"}})
				runner = failedInstaller{proc: p, output: "mycelium runtime: reserve the exit record: no space left on device\n"}
			}
			h.w.cfg.Envs = env.New(t.TempDir(), nil, runner)
			w := h.w
			w.sample = contract.Sample{DiskAt: h.clock.Now(), FreeCPUs: 8,
				Pools: []contract.Pool{{Name: "ram", CapacityBytes: 32 << 30, FreeBytes: 30 << 30}},
				Disk:  []contract.DiskVolume{{ID: "cache", CacheRoot: true, RoomBytes: 0}}}
			ctx, cancel := context.WithCancelCause(t.Context())
			recipe := contract.EnvironmentRecipe{Key: "ordinary", Build: []string{"/fixture-installer"}}
			p := &preparation{key: recipe.Key, id: "request", disk: w.sample.BuildDiskReading(),
				cancel: cancel, done: make(chan struct{})}
			w.buildEnvironment(ctx, p, recipe, 1)
			report := w.checkin().Environments[p.key]
			if report.PrepareID != p.id || report.State != contract.EnvironmentFailed || report.Cause != nil ||
				report.RetryAt != nil || report.RetryDisk == nil || !strings.Contains(report.Detail, "cache volume") {
				t.Fatalf("did not preserve the disk wait and receipt: %+v", report)
			}
			builder := measuredBuilder{request: make(chan contract.EnvRequest, 1)}
			w.cfg.Envs = builder
			reply := contract.CheckinReply{Recipe: &recipe, PrepareKey: recipe.Key, PrepareID: "next"}
			w.sample.Disk[0].RoomBytes = 10 << 30
			w.applyPreparation(reply)
			if w.preparation != nil {
				w.stopPreparation()
				t.Fatal("retry accepted superseded disk evidence")
			}
			h.clock.Advance(time.Second)
			w.sample.DiskAt = h.clock.Now()
			w.applyPreparation(reply)
			defer w.stopPreparation()
			select {
			case <-builder.request:
			case <-time.After(time.Second):
				t.Fatal("builder did not start on fresh headroom")
			}
		})
	}
}

func TestPreparationDiskRecoveryBeforeRefusalDelivery(t *testing.T) {
	h := newHarness(t)
	w := h.w
	initial := h.clock.Now()
	w.sample = contract.Sample{DiskAt: initial, FreeCPUs: 8,
		Pools: []contract.Pool{{Name: "ram", CapacityBytes: 32 << 30, FreeBytes: 30 << 30}},
		Disk:  []contract.DiskVolume{{ID: "cache", CacheRoot: true, RoomBytes: 1}}}
	p := newProc(ref1, contract.AttemptDirs{}, h.ev)
	p.exit(contract.Exit{Code: 125, DiskFull: true})
	w.cfg.Envs = env.New(t.TempDir(), nil, failedInstaller{proc: installerWithReadingHook{
		Process: p, afterExit: func() {
			w.mu.Lock()
			defer w.mu.Unlock()
			h.clock.Advance(time.Second)
			w.sample.DiskAt = h.clock.Now()
			w.sample.Disk[0].RoomBytes = 10 << 30
		},
	}})
	recipe := contract.EnvironmentRecipe{Key: "ordinary", Build: []string{"/fixture-installer"}}
	reply := contract.CheckinReply{Recipe: &recipe, PrepareKey: recipe.Key, PrepareID: "request"}
	w.applyPreparation(reply)
	w.mu.Lock()
	active := w.preparation
	w.mu.Unlock()
	if active != nil {
		<-active.done
	}
	w.mu.Lock()
	reading := w.prepReports[recipe.Key].RetryDisk
	w.mu.Unlock()
	if reading == nil || reading.At != initial || reading.Room != 1 {
		t.Fatalf("disk refusal was paired with a later reading: %+v", reading)
	}
	builder := measuredBuilder{request: make(chan contract.EnvRequest, 1)}
	w.cfg.Envs = builder
	w.applyPreparation(reply)
	defer w.stopPreparation()
	select {
	case <-builder.request:
	case <-time.After(time.Second):
		t.Fatal("already recovered disk reading did not authorize the next build")
	}
}

func TestPreparationInstallerOOMWaitsForHeadroom(t *testing.T) {
	h := newHarness(t)
	w := h.w
	initial := h.clock.Now()
	w.sample = contract.Sample{At: initial, FreeCPUs: 8,
		Pools: []contract.Pool{{Name: "ram", CapacityBytes: 32 << 30, FreeBytes: 8 << 30}}}
	p := newProc(ref1, contract.AttemptDirs{}, h.ev)
	p.exit(contract.Exit{Code: 137, Signaled: true, OOM: true})
	w.cfg.Envs = env.New(t.TempDir(), nil, failedInstaller{proc: installerWithReadingHook{
		Process: p, afterExit: func() {
			w.mu.Lock()
			defer w.mu.Unlock()
			// The sampler already observed the additional room before the
			// installer reported the OOM at its original cap.
			h.clock.Advance(time.Second)
			w.sample.At = h.clock.Now()
			w.sample.Pools[0].FreeBytes = 10 << 30
		},
	}})
	recipe := contract.EnvironmentRecipe{Key: "ordinary", Build: []string{"/fixture-installer"}}
	reply := contract.CheckinReply{Recipe: &recipe, PrepareKey: recipe.Key, PrepareID: "request"}
	w.applyPreparation(reply)
	w.mu.Lock()
	prep := w.preparation
	w.mu.Unlock()
	if prep == nil {
		w.mu.Lock()
		report := w.prepReports[recipe.Key]
		w.mu.Unlock()
		if report.PrepareID != reply.PrepareID {
			t.Fatalf("first preparation did not start: %+v", report)
		}
	} else {
		<-prep.done
	}
	report := w.checkin().Environments[recipe.Key]
	if report.RetryRAM == nil || report.RetryAt != nil ||
		report.Cause != nil || report.PrepareID != reply.PrepareID || !strings.Contains(report.Detail, "more RAM") {
		t.Fatalf("OOM did not record a RAM wait: %+v", report)
	}
	if report.RetryRAM.At != initial || report.RetryRAM.Room != 8<<30 {
		t.Fatalf("OOM did not retain the sample and cap used at launch: %+v", report.RetryRAM)
	}

	builder := measuredBuilder{request: make(chan contract.EnvRequest, 1)}
	w.cfg.Envs = builder
	reply.PrepareID = "next"
	w.attempts[ref1] = &attempt{phase: contract.PhaseRunning,
		launch: contract.Launch{Expected: map[string]uint64{"ram": 2 << 30}}}
	w.applyPreparation(reply)
	if w.preparation != nil {
		w.stopPreparation()
		t.Fatal("already reserved RAM cleared the wait")
	}
	delete(w.attempts, ref1)
	w.applyPreparation(reply)
	defer w.stopPreparation()
	select {
	case req := <-builder.request:
		if req.BackgroundRAM != 10<<30 {
			t.Fatalf("builder received %d bytes of RAM", req.BackgroundRAM)
		}
	case <-time.After(time.Second):
		t.Fatal("builder did not start on the already available newer sample")
	}
}

type installerWithReadingHook struct {
	contract.Process
	afterExit func()
}

func (p installerWithReadingHook) Reading() (contract.AttemptReading, error) {
	p.afterExit()
	return p.Process.Reading()
}

func TestPreparationWheelVerificationCanceledForPressureWaitsForHeadroom(t *testing.T) {
	h := newHarness(t)
	bin := t.TempDir()
	uv, python, site := "uv", "venv/bin/python", "venv/lib/python3.12/site-packages"
	if runtime.GOOS == "windows" {
		uv, python, site = "uv.exe", "venv/Scripts/python.exe", "venv/Lib/site-packages"
	}
	if err := os.WriteFile(filepath.Join(bin, uv), nil, 0700); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", bin+string(os.PathListSeparator)+os.Getenv("PATH"))
	ctx, cancel := context.WithCancelCause(t.Context())
	p := newProc(ref1, contract.AttemptDirs{}, h.ev)
	p.exit(contract.Exit{Code: 0})
	h.w.cfg.Envs = env.New(t.TempDir(), nil, failedInstaller{proc: installerWithReadingHook{
		Process: p, afterExit: func() { cancel(errPreparationPressure) },
	}})
	checkPreparationWaitsForHeadroom(t, h.w, ctx, cancel, contract.EnvironmentRecipe{
		Key: "ordinary", Backend: "uv", LockFile: "uv.lock", Python: "3.12",
		Files: map[string][]byte{
			"uv.lock":                          []byte("version = 1\n"),
			"pyproject.toml":                   []byte("[project]\nname = 'fixture'\nversion = '0.0.0'\n"),
			python:                             nil,
			site + "/fixture.dist-info/RECORD": []byte("fixture.dist-info/RECORD,,\n"),
		},
	})
}

func checkPreparationWaitsForHeadroom(t *testing.T, w *worker, ctx context.Context, cancel context.CancelCauseFunc, recipe contract.EnvironmentRecipe) {
	t.Helper()
	p := &preparation{key: recipe.Key, id: "request", cancel: cancel, done: make(chan struct{})}
	w.buildEnvironment(ctx, p, recipe, 1)
	report := w.checkin().Environments[p.key]
	if report.PrepareID != p.id || report.State != contract.EnvironmentFailed ||
		report.Cause != nil || report.Detail != "waiting for host or disk headroom to retry the build" {
		t.Fatalf("local headroom wait spent a build retry: %+v", report)
	}
}

func TestPreparationSurvivesMissingRAMReading(t *testing.T) {
	w := newHarness(t).w
	ctx, cancel := context.WithCancelCause(t.Context())
	defer cancel(nil)
	w.preparation = &preparation{ctx: ctx, cancel: cancel}
	w.mu.Lock()
	defer w.mu.Unlock()
	w.applyLocked(contract.Sample{}, true)
	if err := context.Cause(ctx); err != nil {
		t.Fatalf("missing RAM reading canceled preparation: %v", err)
	}
	w.applyLocked(contract.Sample{Pools: []contract.Pool{{Name: "ram", CapacityBytes: 4 << 30}}}, true)
	if err := context.Cause(ctx); err != errPreparationPressure {
		t.Fatalf("measured RAM exhaustion did not cancel preparation: %v", err)
	}
}

func TestIsolatedPreparationPressure(t *testing.T) {
	const gib = 1 << 30
	for _, tc := range []struct {
		name                                 string
		stale, ordinary, interactive, other  bool
		charge, peak                         uint64
		diskLow, incomplete, loseRoom, drift bool
		free                                 uint64
		confirm                              bool
		timeout, clear                       bool
	}{
		{name: "room restored", free: 54 * gib, confirm: true},
		{name: "confirmation timeout", free: 54 * gib, confirm: true, timeout: true},
		{name: "fresh confirmation", free: 54 * gib, confirm: true, clear: true},
		{name: "installer footprint and drift", free: 52 * gib, ordinary: true, drift: true, confirm: true, clear: true},
		{name: "at reserve", free: gib},
		{name: "unpaired", stale: true, free: 54 * gib},
		{name: "ordinary", ordinary: true, free: 54 * gib, confirm: true, clear: true},
		{name: "interactive", interactive: true, free: 54 * gib},
		{name: "disk floor", ordinary: true, diskLow: true, free: 54 * gib},
		{name: "other attempt", other: true, free: 54 * gib},
		{name: "charged neighbor", ordinary: true, charge: 4 * gib, free: 57 * gib, confirm: true, clear: true},
		{name: "renewed with neighbor", charge: 4 * gib, free: 57 * gib, confirm: true},
		{name: "missing counters", charge: 4 * gib, free: 57 * gib, incomplete: true},
		{name: "prior peak", charge: 4 * gib, peak: 6 * gib, free: 6 * gib},
		{name: "neighbor growth", charge: 4 * gib, free: 7 * gib, confirm: true, loseRoom: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newHarness(t)
			w := h.w
			w.inventory.Kind.OS = "linux"
			if tc.interactive {
				w.cfg.Node.Role = "interactive"
			}
			if tc.other {
				w.attempts[ref1] = &attempt{phase: contract.PhaseRunning}
			}
			ctx, cancel := context.WithCancelCause(t.Context())
			defer cancel(nil)
			w.preparation = &preparation{ctx: ctx, cancel: cancel, boundedDisk: !tc.ordinary, admittedRAM: 52 * gib}
			defer func() { w.preparation = nil }()
			ram := contract.Pool{Name: "ram", CapacityBytes: 64 * gib, ReserveBytes: gib, FreeBytes: tc.free, Pressure: true}
			sample := contract.Sample{MemoryStale: tc.stale, Pools: []contract.Pool{ram}}
			if tc.diskLow {
				sample.Disk = []contract.DiskVolume{{CacheRoot: true, TotalBytes: 256 * gib, FreeBytes: 1}}
			}
			if tc.charge > 0 {
				a := &attempt{phase: contract.PhaseRunning}
				a.launch.Expected = map[string]uint64{"ram": tc.charge}
				a.reading.HighWater = map[string]uint64{"ram": tc.peak}
				w.attempts[ref1] = a
				sample.Attempts = []contract.AttemptReading{{Ref: ref1, Incomplete: tc.incomplete, Footprint: map[string]uint64{"ram": gib}}}
			}
			w.mu.Lock()
			defer w.mu.Unlock()
			w.applyLocked(sample, false)
			w.applyHostLocked(sample, true)
			if (ctx.Err() == nil) != tc.confirm {
				t.Fatalf("confirm=%v, cause=%v", tc.confirm, context.Cause(ctx))
			}
			if !tc.confirm {
				return
			}
			if w.preparationRAM(sample) != 0 || !w.sample.Pools[0].Pressure {
				t.Fatal("pressure must still block admission")
			}
			// An empty poll within the kernel window cannot clear the alert.
			sample.Pools[0].Pressure = false
			if tc.drift {
				// 52 GiB admitted above reserve, 1 GiB now resident,
				// followed by 200 MiB of drift and another charged job.
				sample.Pools[0].FreeBytes -= 200 << 20
				a := &attempt{phase: contract.PhaseStaging}
				a.launch.Expected = map[string]uint64{"ram": 4 * gib}
				w.attempts[ref1] = a
			}
			w.applyLocked(sample, false)
			if w.preparationRAM(w.sample) != 0 || !w.sample.Pools[0].Pressure {
				t.Fatal("early empty poll advertised room before confirmation")
			}
			if tc.loseRoom {
				sample.Attempts[0].HighWater = map[string]uint64{"ram": 7 * gib}
				w.applyLocked(sample, false)
				if context.Cause(ctx) != errPreparationPressure {
					t.Fatal("lost growth headroom did not stop build")
				}
				return
			}
			if tc.timeout {
				h.clock.Advance(contract.LinuxPressureWindow + w.period)
				w.mu.Unlock()
				select {
				case <-ctx.Done():
				case <-time.After(time.Second):
					t.Error("stalled probe left the builder running")
				}
				w.mu.Lock()
				return
			}
			if tc.clear {
				h.clock.Advance(contract.LinuxPressureWindow)
				w.setupPSIUntil = time.Time{} // paired probe started after the window
				w.applyLocked(sample, false)
				if w.preparation.confirmPSI != nil || ctx.Err() != nil || w.sample.Pools[0].Pressure {
					t.Fatal("fresh confirmation did not preserve the builder")
				}
				return
			}
			sample.Pools[0].Pressure = true
			w.applyLocked(sample, false)
			if !strings.Contains(w.preparation.stopEvidence, "reason=renewed_pressure") {
				t.Fatalf("lost pressure evidence: %s", w.preparation.stopEvidence)
			}
			if context.Cause(ctx) != errPreparationPressure {
				t.Fatal("renewed pressure did not stop preparation")
			}
		})
	}
}

// installingEnvs holds one observed installer step until it is canceled.
type installingEnvs struct{ fakeEnvs }

func (installingEnvs) Prepare(ctx context.Context, req contract.EnvRequest) (contract.Activation, error) {
	var spec contract.ProcessSpec
	defer req.PrepareStep(&spec)()
	spec.Observe(newProc(contract.AttemptRef{Job: "env-step"}, contract.AttemptDirs{}, &events{}))
	req.BuildRunning(true)
	defer req.BuildRunning(false)
	<-ctx.Done()
	return contract.Activation{}, context.Cause(ctx)
}

type stallRunner struct {
	*fakeRunner
	stalls map[string]time.Duration // nil: unreadable
}

func (r *stallRunner) OtherMemoryStalls(group string) (map[string]time.Duration, error) {
	if group != "4242" || r.stalls == nil {
		return nil, errors.New("cgroup totals unavailable")
	}
	return maps.Clone(r.stalls), nil
}

// Replays an installer that restarted 36 times with 54 GiB available while
// every host window reported a full stall (#3792). Host pressure alone must
// not stop it. Any sign that running work is short of memory must.
func TestInstallerPressureAttribution(t *testing.T) {
	const gib = 1 << 30
	stall := contract.LinuxPressureStall
	for _, tc := range []struct {
		name     string
		change   func(*harness, *stallRunner, *contract.Sample)
		launch   uint64 // expected RAM of a launch that waits behind the pulses
		evidence string
		reason   string // empty: the installer keeps running
	}{
		{name: "kernel and installer stalls only"},
		{name: "stalled neighbor", reason: "renewed_pressure", change: func(_ *harness, r *stallRunner, _ *contract.Sample) {
			r.stalls["attempt"] += stall
		}},
		{name: "stall shared by neighbors", evidence: "stall_interval=2s other_stalls=50ms largest_stall=25ms", reason: "renewed_pressure", change: func(_ *harness, r *stallRunner, _ *contract.Sample) {
			r.stalls["attempt"] += stall / 2
			r.stalls["queue"] += stall / 2
		}},
		{name: "new neighbor stalled", reason: "renewed_pressure", change: func(_ *harness, r *stallRunner, _ *contract.Sample) {
			r.stalls["started"] = stall
		}},
		{name: "neighbor exited", change: func(_ *harness, r *stallRunner, _ *contract.Sample) { delete(r.stalls, "attempt") }},
		{name: "unreadable stalls", evidence: "stall_interval=unreadable", reason: "renewed_pressure", change: func(_ *harness, r *stallRunner, _ *contract.Sample) { r.stalls = nil }},
		{name: "at reserve", reason: "renewed_pressure", change: func(_ *harness, _ *stallRunner, s *contract.Sample) { s.Pools[0].FreeBytes = 4 * gib }},
		{name: "neighbors may still grow", reason: "renewed_pressure", change: func(_ *harness, _ *stallRunner, s *contract.Sample) {
			s.Pools[0].FreeBytes = 6 * gib
		}},
		{name: "room lost between pulses", reason: "reduced_headroom", change: func(_ *harness, _ *stallRunner, s *contract.Sample) {
			s.Pools[0].Pressure, s.Pools[0].FreeBytes = false, 4*gib
		}},
		{name: "missing counters", reason: "renewed_pressure", change: func(_ *harness, _ *stallRunner, s *contract.Sample) { s.Attempts[0].Incomplete = true }},
		{name: "unpaired", reason: "confirmation_timeout", change: func(_ *harness, _ *stallRunner, s *contract.Sample) { s.MemoryStale = true }},
		{name: "interactive job", reason: "renewed_pressure", change: func(h *harness, _ *stallRunner, _ *contract.Sample) {
			h.w.attempts[ref1].launch.InteractiveReserveGB = 1
		}},
		{name: "interactive host", reason: "renewed_pressure", change: func(h *harness, _ *stallRunner, _ *contract.Sample) { h.w.cfg.Node.Role = "interactive" }},
		{name: "disk floor", reason: "disk", change: func(_ *harness, _ *stallRunner, s *contract.Sample) {
			s.Disk = []contract.DiskVolume{{CacheRoot: true, TotalBytes: 256 * gib, FreeBytes: 1}}
		}},
		{name: "launch that fits", launch: 8 * gib},
		{name: "launch that needs the room", launch: 52 * gib, reason: "renewed_pressure"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				h := newHarness(t)
				w := h.w
				runner := &stallRunner{fakeRunner: h.runner, stalls: map[string]time.Duration{"attempt": time.Hour, "queue": time.Hour}}
				w.cfg.Runner, w.cfg.Envs, w.cfg.Cluster = runner, installingEnvs{}, "fixture"
				sample := contract.Sample{FreeCPUs: 8, Pools: []contract.Pool{{Name: "ram", CapacityBytes: 64 * gib, ReserveBytes: 4 * gib, FreeBytes: 57583075328}}}
				for _, ref := range []contract.AttemptRef{ref1, {Job: "job-b", Attempt: 1}, {Job: "job-c", Attempt: 1}} {
					a := &attempt{ref: ref, phase: contract.PhaseRunning}
					a.launch.Expected = map[string]uint64{"ram": 2 * gib}
					w.attempts[ref] = a
					sample.Attempts = append(sample.Attempts, contract.AttemptReading{Ref: ref, Footprint: map[string]uint64{"ram": gib}})
				}
				defer func() { w.stopPreparation(); clear(w.attempts) }()
				probe := func() {
					h.prober.set(func(s *contract.Sample) { *s = sample })
					w.observe(h.ctx, len(sample.Disk) > 0)
					synctest.Wait()
				}
				w.sample = sample
				w.applyPreparation(contract.CheckinReply{Recipe: &contract.EnvironmentRecipe{Key: "locked"}, PrepareKey: "locked", PrepareID: "request"})
				synctest.Wait()
				p := w.preparation
				if p == nil || p.installer == "" {
					t.Fatal("fixture did not start an installer")
				}
				sample.Pools[0].Pressure = true
				pulse := func() {
					probe()
					h.clock.Advance(contract.LinuxPressureWindow)
					synctest.Wait()
				}
				for i := range 36 {
					runner.stalls["attempt"] += time.Millisecond
					pulse()
					if p.ctx.Err() != nil {
						t.Fatalf("pulse %d restarted the installer: %s", i+1, p.stopEvidence)
					}
					if w.preparationRAM(w.sample) != 0 {
						t.Fatal("pressure admitted new work")
					}
				}
				if tc.launch > 0 {
					a := &attempt{ref: contract.AttemptRef{Job: "waiting", Attempt: 1}, phase: contract.PhasePreparing, launchCtx: h.ctx}
					a.launch.Expected = map[string]uint64{"ram": tc.launch}
					w.attempts[a.ref] = a
					probe() // the launch meets a pulse, then waits for its confirmation
					refused := make(chan error, 1)
					go func() { refused <- w.admitSetup(h.ctx, a) }()
					synctest.Wait()
					h.clock.Advance(contract.LinuxPressureWindow)
					synctest.Wait()
					probe()
					if err := <-refused; !errors.Is(err, contract.ErrLaunchRAM) {
						t.Fatalf("launch under pressure: %v", err)
					}
				} else {
					if tc.change != nil {
						tc.change(h, runner, &sample)
					}
					pulse()
				}
				if tc.reason != "" {
					if !strings.Contains(p.stopEvidence, tc.evidence) {
						t.Fatalf("missing %q in %s", tc.evidence, p.stopEvidence)
					}
					if context.Cause(p.ctx) != errPreparationPressure || !strings.HasPrefix(p.stopEvidence, "reason="+tc.reason+" ") {
						t.Fatalf("kept or misreported the installer: %v, %s", context.Cause(p.ctx), p.stopEvidence)
					}
					return
				}
				if p.ctx.Err() != nil {
					t.Fatalf("stopped the installer: %s", p.stopEvidence)
				}
				h.clock.Advance(contract.LinuxPressureWindow)
				sample.Pools[0].Pressure = false
				probe()
				h.clock.Advance(contract.LinuxPressureWindow + w.period)
				synctest.Wait()
				if p.ctx.Err() != nil || p.confirmPSI != nil || w.preparationRAM(w.sample) == 0 {
					t.Fatalf("quiet reading did not clear the alert: %s", p.stopEvidence)
				}
				// A renewed pulse sets a new deadline for the next reading.
				sample.Pools[0].Pressure = true
				pulse()
				pulse()
				h.clock.Advance(w.period)
				synctest.Wait()
				if !strings.HasPrefix(p.stopEvidence, "reason=confirmation_timeout ") {
					t.Fatalf("stalled probe left the installer running: %s", p.stopEvidence)
				}
			})
		})
	}
}

// Runs the real sampler beside an installer whose heavy writes block the
// disk half of a full sample. Memory evidence must keep arriving in time to
// settle a pressure event, and still stop the installer for a real shortage.
func TestInstallerPressureDuringBlockedSample(t *testing.T) {
	const gib = 1 << 30
	type fixture struct {
		*harness
		runner *stallRunner
		p      *preparation
		start  time.Time
		// step advances one memory period; pulse raises a pressure event
		// and steps until a reading takes it.
		step  func()
		pulse func()
		// launch enters a supervisor's start and returns the call that
		// makes it measurable.
		launch func() func()
		ready  func() // pairs a launch that preceded the first event
	}
	alive := func(t *testing.T, f *fixture) {
		t.Helper()
		if f.p.ctx.Err() != nil {
			t.Fatalf("stopped the installer after %s: %s", f.clock.Now().Sub(f.start), f.p.stopEvidence)
		}
	}
	settles := func(t *testing.T, f *fixture) {
		t.Helper()
		for range 25 {
			f.step()
			alive(t, f)
		}
		f.w.mu.Lock()
		defer f.w.mu.Unlock()
		if f.p.confirmPSI != nil || !f.w.setupPSIUntil.IsZero() || f.w.memoryStaleLocked() {
			t.Fatal("the pressure event was never confirmed")
		}
	}
	stopped := func(t *testing.T, f *fixture, evidence ...string) {
		t.Helper()
		if context.Cause(f.p.ctx) != errPreparationPressure {
			t.Fatal("left the installer running")
		}
		for _, want := range evidence {
			if !strings.Contains(f.p.stopEvidence, want) {
				t.Fatalf("missing %q in %s", want, f.p.stopEvidence)
			}
		}
	}
	waits := func(t *testing.T, f *fixture) {
		t.Helper()
		alive(t, f)
		f.w.mu.Lock()
		defer f.w.mu.Unlock()
		if f.p.confirmPSI == nil {
			t.Fatal("kept the installer without a deadline")
		}
		if !f.w.memoryStaleLocked() || f.w.admitStartLocked(f.w.attempts[ref1]) == nil {
			t.Fatal("the wait admitted new work")
		}
	}
	type scenario struct {
		// before runs inside a launch that precedes the first event.
		before func(*fixture)
		check  func(*testing.T, *fixture)
	}
	scenarios := map[string]scenario{}
	for name, check := range map[string]func(*testing.T, *fixture){
		"event settles": func(t *testing.T, f *fixture) {
			f.pulse()
			settles(t, f)
		},
		"installer keeps stalling": func(t *testing.T, f *fixture) {
			for range 10 {
				f.pulse()
				for range 9 {
					f.step()
				}
				alive(t, f)
			}
			settles(t, f)
		},
		"neighbor stalls": func(t *testing.T, f *fixture) {
			f.pulse()
			f.runner.stalls["attempt"] += contract.LinuxPressureStall
			f.pulse()
			stopped(t, f, "reason=renewed_pressure")
		},
		"RAM runs out": func(t *testing.T, f *fixture) {
			f.pulse()
			f.prober.set(func(s *contract.Sample) { s.Pools[0].FreeBytes = 4 * gib })
			f.step()
			stopped(t, f, "reason=reduced_headroom")
		},
		"launch in progress": func(t *testing.T, f *fixture) {
			f.pulse()
			ready := f.launch()
			for range 3 {
				f.step()
				alive(t, f)
			}
			ready()
			settles(t, f)
		},
		"event during a launch": func(t *testing.T, f *fixture) {
			f.pulse()
			for range 9 {
				f.step()
			}
			ready := f.launch()
			f.pulse() // the event's own window outlasts the first deadline
			alive(t, f)
			ready()
			settles(t, f)
		},
		"launch never pairs": func(t *testing.T, f *fixture) {
			f.pulse()
			f.launch()
			// Never published, because no reading pairs with the launch.
			f.prober.set(func(s *contract.Sample) { s.Pools[0].FreeBytes = 40 * gib })
			deadline := f.clock.Now().Add(contract.LinuxPressureWindow + f.w.period)
			for f.clock.Now().Add(contract.MemoryPeriod).Before(deadline) {
				f.pulse() // unpaired events must not extend the wait
				alive(t, f)
			}
			f.step()
			stopped(t, f, "reason=confirmation_timeout", "stale=true", fmt.Sprintf("free_bytes=%d reserve_bytes=%d ", 40*gib, 4*gib))
		},
		"neighbor stalls during a launch": func(t *testing.T, f *fixture) {
			f.pulse()
			f.launch()
			f.runner.stalls["attempt"] += contract.LinuxPressureStall
			f.pulse()
			stopped(t, f, "reason=renewed_pressure", "stale=true")
		},
		"RAM runs out during a launch": func(t *testing.T, f *fixture) {
			f.pulse()
			f.launch()
			f.prober.set(func(s *contract.Sample) { s.Pools[0].FreeBytes = 4 * gib })
			f.step()
			stopped(t, f, "reason=reduced_headroom", "stale=true")
		},
		"no RAM reading": func(t *testing.T, f *fixture) {
			f.pulse()
			f.prober.set(func(s *contract.Sample) { s.Pools = nil })
			f.step()
			stopped(t, f, "reason=missing_confirmation")
		},
		"memory reading blocked": func(t *testing.T, f *fixture) {
			f.pulse()
			gate := make(chan struct{})
			f.prober.mu.Lock()
			f.prober.gate = gate
			f.prober.mu.Unlock()
			for range 16 {
				f.step()
			}
			stopped(t, f, "reason=confirmation_timeout", "stale=true")
			close(gate)
		},
		"later event during a launch": func(t *testing.T, f *fixture) {
			settles(t, f)
			ready := f.launch()
			f.pulse()
			alive(t, f)
			ready()
			settles(t, f)
		},
		"neighbor stalls before a later event during a launch": func(t *testing.T, f *fixture) {
			f.pulse()
			for range 12 { // long enough to confirm, with its totals still recent
				f.step()
			}
			f.w.mu.Lock()
			confirming := f.p.confirmPSI != nil
			f.w.mu.Unlock()
			if confirming {
				t.Fatal("the earlier event is still being confirmed")
			}
			f.launch()
			f.runner.stalls["attempt"] += contract.LinuxPressureStall
			f.pulse()
			stopped(t, f, "reason=ram", "stale=true", "other_stalls=50ms")
		},
		"old baseline before an event during a launch": func(t *testing.T, f *fixture) {
			settles(t, f)
			for range 50 {
				f.step()
			}
			// Spread over the whole interval, this is no recent stall.
			f.runner.stalls["attempt"] += contract.LinuxPressureStall
			f.launch()
			f.pulse()
			waits(t, f)
			// The event replaced the baseline, so a new stall is recent.
			f.runner.stalls["attempt"] += contract.LinuxPressureStall
			f.pulse()
			stopped(t, f, "reason=renewed_pressure", "stale=true", "other_stalls=50ms")
		},
		"old baseline and unreadable stalls during a launch": func(t *testing.T, f *fixture) {
			settles(t, f)
			for range 50 {
				f.step()
			}
			f.launch()
			f.runner.stalls = nil
			f.pulse()
			stopped(t, f, "reason=ram", "stale=true", "stall_interval=unreadable")
		},
		"stalls readable again before an event during a launch": func(t *testing.T, f *fixture) {
			readable := f.runner.stalls
			f.runner.stalls = nil
			f.pulse()
			settles(t, f)
			f.runner.stalls = readable
			ready := f.launch()
			f.pulse()
			waits(t, f)
			ready()
			settles(t, f)
		},
		"stalls unreadable before a later event during a launch": func(t *testing.T, f *fixture) {
			settles(t, f)
			f.launch()
			f.runner.stalls = nil
			f.pulse()
			stopped(t, f, "reason=ram", "stale=true", "stall_interval=unreadable")
		},
	} {
		scenarios[name] = scenario{check: check}
	}
	stops := func(evidence ...string) func(*testing.T, *fixture) {
		return func(t *testing.T, f *fixture) {
			t.Helper()
			stopped(t, f, append(evidence, "reason=ram", "pressure=true stale=true")...)
		}
	}
	during := func(*fixture) {}
	for name, tc := range map[string]scenario{
		"settles": {during, func(t *testing.T, f *fixture) {
			waits(t, f)
			for range 3 {
				f.step()
				waits(t, f)
			}
			f.ready()
			settles(t, f)
		}},
		"renewed by the installer": {during, func(t *testing.T, f *fixture) {
			f.pulse()
			waits(t, f)
			f.ready()
			settles(t, f)
		}},
		"renewed by a neighbor": {during, func(t *testing.T, f *fixture) {
			f.runner.stalls["attempt"] += contract.LinuxPressureStall
			f.pulse()
			stopped(t, f, "reason=renewed_pressure", "stale=true")
		}},
		"launch stays blocked": {during, func(t *testing.T, f *fixture) {
			deadline := f.start.Add(contract.LinuxPressureWindow + f.w.period)
			for f.clock.Now().Add(contract.MemoryPeriod).Before(deadline) {
				f.pulse()
				waits(t, f)
			}
			f.step()
			stopped(t, f, "reason=confirmation_timeout", "stale=true")
		}},
		"RAM runs out while waiting": {during, func(t *testing.T, f *fixture) {
			f.prober.set(func(s *contract.Sample) { s.Pools[0].FreeBytes = 4 * gib })
			// The sampler was already waiting one idle period.
			for waited := time.Duration(0); waited < f.w.period; waited += contract.MemoryPeriod {
				f.step()
			}
			stopped(t, f, "reason=reduced_headroom", "stale=true")
		}},
		"paired reading lacks proof": {during, func(t *testing.T, f *fixture) {
			f.prober.set(func(s *contract.Sample) {
				s.Attempts = []contract.AttemptReading{{Ref: ref1, Incomplete: true}}
			})
			f.ready()
			f.step()
			stopped(t, f, "reason=reduced_headroom", "stale=false")
		}},
		"paired reading lacks room": {during, func(t *testing.T, f *fixture) {
			f.prober.set(func(s *contract.Sample) { s.Pools[0].FreeBytes = 6 * gib })
			f.step()
			waits(t, f) // above the reserve, and only a paired reading settles commitments
			f.ready()
			f.step()
			stopped(t, f, "reason=reduced_headroom", "stale=false")
		}},
		"RAM at the reserve": {func(f *fixture) {
			f.prober.set(func(s *contract.Sample) { s.Pools[0].FreeBytes = 4 * gib })
		}, stops()},
		"launch needs the room": {func(f *fixture) {
			f.w.attempts[ref1].launch.Expected["ram"] = 44 * gib
		}, stops()},
		"launch of unknown size": {func(f *fixture) {
			f.w.attempts[ref1].launch.Expected = nil
		}, stops()},
		"interactive launch": {func(f *fixture) {
			f.w.attempts[ref1].launch.InteractiveReserveGB = 1
		}, stops()},
		"interactive host": {func(f *fixture) { f.w.cfg.Node.Role = "interactive" }, stops()},
		"not Linux":        {func(f *fixture) { f.w.inventory.Kind.OS = "windows" }, stops()},
		"no memory limit":  {func(f *fixture) { f.p.admittedRAM = 0 }, stops()},
		"no installer yet": {func(f *fixture) { f.p.installer = "" }, stops()},
		"stalls unreadable": {func(f *fixture) { f.runner.stalls = nil },
			stops("stall_interval=unreadable")},
	} {
		scenarios["first event during a launch/"+name] = tc
	}
	for name, tc := range scenarios {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				h := newHarness(t)
				w := h.w
				f := &fixture{harness: h, runner: &stallRunner{fakeRunner: h.runner, stalls: map[string]time.Duration{"attempt": time.Hour}}}
				w.cfg.Runner, w.cfg.Envs, w.cfg.Cluster = f.runner, installingEnvs{}, "fixture"
				h.prober.set(func(s *contract.Sample) {
					s.FreeCPUs = 8
					s.Pools = []contract.Pool{{Name: "ram", CapacityBytes: 64 * gib, ReserveBytes: 4 * gib, FreeBytes: 48 * gib}}
				})
				w.observe(h.ctx, true)
				w.applyPreparation(contract.CheckinReply{Recipe: &contract.EnvironmentRecipe{Key: "locked"}, PrepareKey: "locked", PrepareID: "request"})
				synctest.Wait()
				f.p, f.start = w.preparation, h.clock.Now()
				if f.p == nil || f.p.installer == "" {
					t.Fatal("fixture did not start an installer")
				}
				h.prober.hostGate = make(chan struct{})
				f.step = func() {
					h.clock.Advance(contract.MemoryPeriod)
					synctest.Wait()
				}
				f.pulse = func() {
					h.prober.mu.Lock()
					h.prober.pulse = true
					h.prober.mu.Unlock()
					for range 5 { // an idle host reads memory once per period
						f.step()
						h.prober.mu.Lock()
						waiting := h.prober.pulse
						h.prober.mu.Unlock()
						if !waiting {
							return
						}
					}
					t.Fatal("no reading took the pressure event")
				}
				f.launch = func() func() {
					a := &attempt{ref: ref1, phase: contract.PhasePreparing, launchCtx: h.ctx}
					a.launch.Expected = map[string]uint64{"ram": 2 * gib}
					w.mu.Lock()
					w.attempts[ref1] = a
					w.mu.Unlock()
					var spec contract.ProcessSpec
					w.trackSupervisor(a, &spec)
					return func() { spec.Observe(newProc(ref1, contract.AttemptDirs{}, h.ev)) }
				}
				defer func() {
					h.stop() // the sampler too
					synctest.Wait()
					clear(w.attempts)
				}()
				// The full sample itself reads the first event, then blocks.
				if tc.before != nil {
					f.ready = f.launch()
					tc.before(f)
				}
				h.prober.pulse = true
				go w.sampleLoop(h.ctx)
				synctest.Wait()
				if tc.before == nil {
					if w.hostProbes != 1 || f.p.confirmPSI == nil {
						t.Fatal("the blocked sample withheld the pressure event it consumed")
					}
					settles(t, f)
				}
				tc.check(t, f)
				if w.hostProbes != 1 {
					t.Fatal("the full sample did not stay blocked")
				}
			})
		})
	}
}

// straddledProbe runs a hook after a memory reading, before it applies.
type straddledProbe struct {
	*fakeProber
	hook func()
}

func (p *straddledProbe) Memory(ctx context.Context, procs []contract.Process) (contract.Sample, error) {
	s, err := p.fakeProber.Memory(ctx, procs)
	if hook := p.hook; hook != nil {
		p.hook = nil
		hook()
	}
	return s, err
}

// Footprints are read before free memory. A tree that exits between them is
// counted as resident in one and as free in the other, so only an attempt that
// still holds the measured tree may offset its commitment with the footprint.
func TestInstallerPressureStraddlesTreeExit(t *testing.T) {
	const gib = 1 << 30
	for _, tc := range []struct {
		name     string
		expected uint64
		// change runs between the reading and its use.
		change func(h *harness, a *attempt, step *fakeProc, release func())
		stop   bool
		paired bool
	}{
		{name: "step released", expected: 24 * gib, stop: true, change: func(_ *harness, _ *attempt, _ *fakeProc, release func()) { release() }},
		{name: "step exited before its release", expected: 24 * gib, stop: true, change: func(_ *harness, _ *attempt, step *fakeProc, _ func()) {
			step.mu.Lock()
			step.treeExit = time.Now()
			step.mu.Unlock()
		}},
		{name: "step exited before its release without another launch", paired: true, expected: 24 * gib, stop: true, change: func(_ *harness, _ *attempt, step *fakeProc, _ func()) {
			step.mu.Lock()
			step.treeExit = time.Now()
			step.mu.Unlock()
		}},
		{name: "step replaced", expected: 24 * gib, stop: true, change: func(h *harness, a *attempt, _ *fakeProc, release func()) {
			release()
			var next contract.ProcessSpec
			h.w.trackSupervisor(a, &next)
			next.Observe(newProc(contract.AttemptRef{Job: "env-next"}, contract.AttemptDirs{}, h.ev))
		}},
		{name: "step released with room for the whole commitment", expected: 8 * gib, change: func(_ *harness, _ *attempt, _ *fakeProc, release func()) { release() }},
		{name: "step unchanged", expected: 24 * gib, change: func(*harness, *attempt, *fakeProc, func()) {}},
		{name: "supervisor became the command", expected: 24 * gib, change: func(h *harness, a *attempt, step *fakeProc, release func()) {
			h.w.mu.Lock()
			a.proc, a.phase = step, contract.PhaseRunning
			h.w.mu.Unlock()
			release()
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				h := newHarness(t)
				w := h.w
				probe := &straddledProbe{fakeProber: h.prober}
				w.cfg.Runner = &stallRunner{fakeRunner: h.runner, stalls: map[string]time.Duration{"attempt": time.Hour}}
				w.cfg.Envs, w.cfg.Cluster, w.cfg.Prober = installingEnvs{}, "fixture", probe
				h.prober.set(func(s *contract.Sample) {
					s.FreeCPUs = 8
					s.Pools = []contract.Pool{{Name: "ram", CapacityBytes: 64 * gib, ReserveBytes: 4 * gib, FreeBytes: 48 * gib}}
				})
				w.observe(h.ctx, true)
				w.applyPreparation(contract.CheckinReply{Recipe: &contract.EnvironmentRecipe{Key: "locked"}, PrepareKey: "locked", PrepareID: "request"})
				synctest.Wait()
				p := w.preparation
				if p == nil || p.installer == "" {
					t.Fatal("fixture did not start an installer")
				}
				defer func() { w.stopPreparation(); clear(w.attempts) }()
				a := &attempt{ref: ref1, phase: contract.PhasePreparing, launchCtx: h.ctx}
				a.launch.Expected = map[string]uint64{"ram": tc.expected}
				w.attempts[ref1] = a
				var spec contract.ProcessSpec
				release := w.trackSupervisor(a, &spec)
				step := newProc(contract.AttemptRef{Job: "env-setup"}, contract.AttemptDirs{}, h.ev)
				spec.Observe(step)
				h.prober.set(func(s *contract.Sample) {
					s.Pools[0].FreeBytes = 20 * gib
					s.Attempts = []contract.AttemptReading{{Ref: step.ref, Footprint: map[string]uint64{"ram": 20 * gib}}}
				})
				h.prober.pulse = true
				probe.hook = func() {
					tc.change(h, a, step, release)
					if tc.paired {
						return
					}
					// A concurrent launch prevents pairing.
					other := &attempt{ref: contract.AttemptRef{Job: "other", Attempt: 1}, phase: contract.PhasePreparing, launchCtx: h.ctx}
					other.launch.Expected = map[string]uint64{"ram": gib}
					w.mu.Lock()
					w.attempts[other.ref] = other
					w.mu.Unlock()
					w.trackSupervisor(other, new(contract.ProcessSpec))
				}
				w.observe(h.ctx, false)
				synctest.Wait()
				if tc.stop {
					if context.Cause(p.ctx) != errPreparationPressure || !strings.HasPrefix(p.stopEvidence, "reason=ram ") {
						t.Fatalf("credited memory that was already free: %v, %s", context.Cause(p.ctx), p.stopEvidence)
					}
					return
				}
				if p.ctx.Err() != nil || p.confirmPSI == nil {
					t.Fatalf("did not wait for a paired reading: %s", p.stopEvidence)
				}
				// The timeout reports the last raw reading. The published one
				// still shows 48 GiB from before the launch.
				h.prober.set(func(s *contract.Sample) { s.Pools[0].FreeBytes = 18 * gib })
				w.observe(h.ctx, false)
				h.clock.Advance(contract.LinuxPressureWindow + w.period - time.Millisecond)
				synctest.Wait()
				if p.ctx.Err() != nil {
					t.Fatalf("stopped before the deadline: %s", p.stopEvidence)
				}
				h.clock.Advance(time.Millisecond)
				synctest.Wait()
				if w.sample.Pools[0].FreeBytes != 48*gib {
					t.Fatal("published an unpaired reading")
				}
				want := fmt.Sprintf("free_bytes=%d reserve_bytes=%d pressure=false stale=true attempts=2 others_quiet=false stall_interval=no_baseline", 18*gib, 4*gib)
				if !strings.HasPrefix(p.stopEvidence, "reason=confirmation_timeout ") || !strings.HasSuffix(p.stopEvidence, want) {
					t.Fatalf("timeout evidence %q, want suffix %q", p.stopEvidence, want)
				}
			})
		})
	}
}

// A full sample that finishes late carries memory older than what followed.
// Only its host half may land, and only if no launch changed custody since.
func TestLateFullSampleKeepsNewerMemory(t *testing.T) {
	for _, moved := range []bool{false, true} {
		t.Run(fmt.Sprintf("custody moved=%t", moved), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				h := newHarness(t)
				w := h.w
				w.cfg.Cluster = "fixture"
				set := func(room uint64) {
					h.prober.set(func(s *contract.Sample) {
						s.Pools = []contract.Pool{{Name: "ram", CapacityBytes: 64 << 30, FreeBytes: room << 30}}
						s.Disk = []contract.DiskVolume{{ID: "root", StateRoot: true, CacheRoot: true, FreeBytes: room << 30}}
					})
				}
				set(10)
				w.observe(h.ctx, true)
				set(50)
				gate := make(chan struct{})
				h.prober.hostGate = gate
				h.prober.pulse = true
				go w.observe(h.ctx, true)
				synctest.Wait()
				h.clock.Advance(contract.LinuxPressureWindow)
				if moved {
					w.mu.Lock()
					w.probeGeneration++
					w.mu.Unlock()
				}
				set(20)
				w.observe(h.ctx, false)
				before := w.checkin()
				if before.Sample.MemoryStale || before.Sample.Pools[0].FreeBytes != 20<<30 || before.Sample.Pools[0].Pressure {
					t.Fatalf("a blocked disk reading held back memory: %+v", before.Sample)
				}
				close(gate)
				synctest.Wait()
				after := w.checkin().Sample
				if after.Sequence != before.Sample.Sequence || !after.At.Equal(before.Sample.At) || after.Pools[0] != before.Sample.Pools[0] || after.MemoryStale {
					t.Fatalf("late sample replaced newer memory: %+v", after)
				}
				want := uint64(50 << 30)
				if moved {
					want = 10 << 30
				}
				if after.Disk[0].FreeBytes != want {
					t.Fatalf("disk room %d, want %d", after.Disk[0].FreeBytes, want)
				}
			})
		})
	}
}

// overlapProbe fails if two readings could compete for one pressure event.
type overlapProbe struct {
	*fakeProber
	reading, overlaps, reads atomic.Int64
}

func (p *overlapProbe) Memory(context.Context, []contract.Process) (contract.Sample, error) {
	if p.reading.Add(1) != 1 {
		p.overlaps.Add(1)
	}
	defer p.reading.Add(-1)
	runtime.Gosched()
	// Free bytes number the readings in the order they were taken.
	return contract.Sample{Pools: []contract.Pool{{Name: "ram", CapacityBytes: 1 << 40, FreeBytes: uint64(p.reads.Add(1))}}}, nil
}

func (p *overlapProbe) Sample(ctx context.Context, procs []contract.Process, memory func(contract.Sample)) (contract.Sample, error) {
	s, err := p.Memory(ctx, procs)
	memory(s)
	runtime.Gosched()
	return s, err
}

func TestMemoryReadingsApplyInOrder(t *testing.T) {
	h := newHarness(t)
	w := h.w
	w.cfg.Cluster = "fixture"
	probe := &overlapProbe{fakeProber: h.prober}
	w.cfg.Prober = probe
	var wg sync.WaitGroup
	for i := range 8 {
		wg.Go(func() {
			for range 100 {
				w.observe(h.ctx, i%2 == 0)
				s := w.checkin().Sample
				if s.Sequence != s.Pools[0].FreeBytes {
					t.Errorf("reading %d published as sequence %d", s.Pools[0].FreeBytes, s.Sequence)
				}
			}
		})
	}
	wg.Wait()
	if probe.overlaps.Load() != 0 || w.sample.Sequence != 800 || w.memoryProbes != 0 || w.hostProbes != 0 {
		t.Fatalf("overlaps=%d sequence=%d memory=%d host=%d", probe.overlaps.Load(), w.sample.Sequence, w.memoryProbes, w.hostProbes)
	}
}

func TestPreparationDoesNotYieldToUnpairedCommitments(t *testing.T) {
	const gib = 1 << 30
	for _, tc := range []struct {
		name     string
		free     uint64
		stale    bool
		pressure bool
		foot     uint64
		yield    bool
	}{
		{name: "probe crossed a supervisor change", free: 5 * gib, stale: true},
		{name: "paired probe credits the resident attempt", free: 5 * gib, foot: 7 * gib},
		{name: "paired probe confirms commitments exceed room", free: 5 * gib, yield: true},
		{name: "physical pressure still yields", free: 5 * gib, stale: true, pressure: true, yield: true},
		{name: "physical reserve still yields", free: gib, stale: true, yield: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newHarness(t)
			w := h.w
			w.cfg.Cluster = "fixture"
			w.cfg.Envs = stalledEnvs{entered: make(chan struct{}, 1)}
			w.sample = contract.Sample{At: h.clock.Now(), FreeCPUs: 8, Pools: []contract.Pool{
				{Name: "ram", CapacityBytes: 32 * gib, FreeBytes: 16 * gib, ReserveBytes: gib},
			}}
			w.attempts[ref1] = &attempt{ref: ref1, phase: contract.PhaseRunning,
				launch: contract.Launch{Expected: map[string]uint64{"ram": 8 * gib}}}
			recipe := &contract.EnvironmentRecipe{Key: "fixture"}
			w.applyPreparation(contract.CheckinReply{Recipe: recipe, PrepareKey: recipe.Key, PrepareID: "request"})
			t.Cleanup(w.stopPreparation)
			w.mu.Lock()
			prep := w.preparation
			if prep == nil {
				w.mu.Unlock()
				t.Fatal("fixture did not start preparation")
			}
			sample := w.sample
			sample.Pools = slices.Clone(sample.Pools)
			sample.Pools[0].FreeBytes, sample.Pools[0].Pressure = tc.free, tc.pressure
			sample.MemoryStale = tc.stale
			if tc.foot != 0 {
				sample.Attempts = []contract.AttemptReading{{Ref: ref1, Footprint: map[string]uint64{"ram": tc.foot}}}
			}
			w.applyLocked(sample, false)
			cause := context.Cause(prep.ctx)
			w.mu.Unlock()
			if tc.yield && cause != errPreparationPressure || !tc.yield && cause != nil {
				t.Fatalf("preparation cancellation = %v, want yield %t", cause, tc.yield)
			}
		})
	}
}

type completedBuild struct {
	fakeEnvs
	mode, published string
}

func (b *completedBuild) Prepare(_ context.Context, req contract.EnvRequest) (contract.Activation, error) {
	if b.mode != "cached" {
		req.BuildRunning(true)
		if b.mode == "registry recovery" {
			req.BuildRegistryWait(true)
			req.BuildRegistryWait(false)
		}
		req.BuildRunning(false)
		b.published = req.BuildReceipt()
	}
	return contract.Activation{Key: req.Recipe.Key, Build: 17 * time.Second}, nil
}

func (b *completedBuild) ReadyWithBuilds(inv contract.Inventory, builds map[string]contract.EnvironmentPreparation) []string {
	if b.published != "" {
		elapsed := 17 * time.Second
		builds["env"] = contract.EnvironmentPreparation{State: contract.EnvironmentReady, PrepareID: b.published, BuildElapsed: &elapsed}
	}
	return b.Ready(inv)
}

func TestSuccessfulPreparationReceipt(t *testing.T) {
	for _, mode := range []string{"build", "cached", "registry recovery"} {
		t.Run(mode, func(t *testing.T) {
			h := makeHarness(t)
			h.envs = &completedBuild{mode: mode}
			h.boot()
			h.cycle()
			w := h.w
			ctx, cancel := context.WithCancelCause(t.Context())
			p := &preparation{key: "env", id: "receipt", ctx: ctx, cancel: cancel, done: make(chan struct{})}
			w.preparation = p
			// The cache marker can appear just before Prepare returns.
			// Don't settle the receipt as an untimed cache hit in that gap.
			if c := w.checkin(); slices.Contains(c.Ready, p.key) || c.Environments[p.key].State != contract.EnvironmentBuilding {
				t.Fatal("published the cache key ahead of the installer's final report")
			}
			w.buildEnvironment(ctx, p, contract.EnvironmentRecipe{Key: p.key}, 1<<30)
			check := w.checkin()
			bulk := check.DetachEvidence()
			if len(check.BuildTimes) != 0 {
				t.Fatal("completed build consumed live heartbeat budget")
			}
			if err := check.AttachEvidence(bulk); err != nil {
				t.Fatal(err)
			}
			h.restart()
			resumed := h.w.checkin().Environments[p.key]
			r, ok := check.Environments[p.key]
			if mode != "build" {
				if ok || resumed.BuildElapsed != nil {
					t.Fatalf("unexpected timing for %s: %+v", mode, r)
				}
				return
			}
			if !ok || r.State != contract.EnvironmentReady || r.PrepareID != p.id || r.BuildElapsed == nil || *r.BuildElapsed != 17*time.Second {
				t.Fatalf("missing completed build: %+v", r)
			}
			if resumed.PrepareID != r.PrepareID || resumed.State != r.State || resumed.BuildElapsed == nil || *resumed.BuildElapsed != *r.BuildElapsed {
				t.Fatalf("successor did not recover the install: %+v", resumed)
			}
			h.cycle()
			if len(h.w.checkin().Environments) != 0 {
				t.Fatal("retained acknowledged receipt")
			}
		})
	}
}

type measuredBuilder struct {
	fakeEnvs
	request chan contract.EnvRequest
}

func (b measuredBuilder) Prepare(ctx context.Context, req contract.EnvRequest) (contract.Activation, error) {
	b.request <- req
	<-ctx.Done()
	return contract.Activation{}, ctx.Err()
}

func TestSharedProfileRetiresOutstandingPreparation(t *testing.T) {
	h := newHarness(t)
	w := h.w
	builder := measuredBuilder{request: make(chan contract.EnvRequest, 1)}
	w.cfg.Envs = builder
	w.sample = contract.Sample{FreeCPUs: 8, Pools: []contract.Pool{{Name: "ram", CapacityBytes: 32 << 30, FreeBytes: 30 << 30}}}
	reply := contract.CheckinReply{Recipe: &contract.EnvironmentRecipe{Key: "env"}, PrepareKey: "env", Needed: map[string]string{"env": "production"}}
	w.applyPreparation(reply)
	defer w.stopPreparation()
	select {
	case <-builder.request:
	case <-time.After(time.Second):
		t.Fatal("builder did not start")
	}
	w.mu.Lock()
	p := w.preparation
	w.mu.Unlock()
	reply.NoRetainedData = true
	h.api.push(reply)
	h.cycle()
	select {
	case <-p.done:
	case <-time.After(time.Second):
		t.Fatal("shared profile kept an outstanding prewarm")
	}
	if c := w.checkin(); c.Prewarm || c.BuildRAM != 0 || len(c.Environments) != 0 {
		t.Fatalf("unexpected shared builder: %+v", c)
	}
}

type cleanupBuilder struct {
	fakeEnvs
	pending *env.BuildCleanupPending
	started chan struct{}
}

func (b cleanupBuilder) Prepare(ctx context.Context, req contract.EnvRequest) (contract.Activation, error) {
	if req.BuildPhase != nil {
		req.BuildPhase("publish")
	}
	close(b.started)
	<-ctx.Done()
	return contract.Activation{}, errors.Join(ctx.Err(), b.pending)
}

func TestPreparationCleanupHold(t *testing.T) {
	for _, mode := range []string{"prewarm", "pressure", "attempt-only", "retained"} {
		t.Run(mode, func(t *testing.T) {
			h := newHarness(t)
			w := h.w
			killed, exit := make(chan struct{}), make(chan contract.Exit, 1)
			started := make(chan struct{})
			w.cfg.Envs = cleanupBuilder{started: started, pending: &env.BuildCleanupPending{KillReturned: killed, Exited: exit}}
			w.sample = contract.Sample{FreeCPUs: 2, Pools: []contract.Pool{{Name: "ram", CapacityBytes: 16 << 30, FreeBytes: 12 << 30}}}
			recipe := &contract.EnvironmentRecipe{Key: "env"}
			reportKey := "preparation/build"
			reserved := w.preparationRAM(w.sample)
			var grant uint64
			if mode == "attempt-only" || mode == "retained" {
				reportKey, reserved, grant = "attempt/job-1/1", 0, 1<<30
				h.api.push(contract.CheckinReply{NoRetainedData: mode == "attempt-only", Directives: []contract.Directive{start(ref1, func(l *contract.Launch) {
					l.Variant.Environment = recipe
					l.InteractiveReserveGB = 8
				})}})
				h.cycle()
				h.until(h.phase(ref1, contract.PhasePreparing), false)
				h.api.push(contract.CheckinReply{NoRetainedData: mode == "attempt-only", Directives: []contract.Directive{{Ref: ref1, Action: contract.ActStop}}})
				h.cycle()
				h.until(func() bool { return w.checkin().BuildCleanup }, false)
			} else if mode == "prewarm" {
				w.applyPreparation(contract.CheckinReply{Recipe: recipe, PrepareKey: "env", PrepareID: "build"})
				w.stopPreparation()
			} else {
				var logged bytes.Buffer
				previous := log.Writer()
				log.SetOutput(&logged)
				defer log.SetOutput(previous)
				w.applyPreparation(contract.CheckinReply{Recipe: recipe, PrepareKey: "env", PrepareID: "build"})
				select {
				case <-started:
				case <-time.After(time.Second):
					t.Fatal("preparation did not reach the builder")
				}
				w.mu.Lock()
				p := w.preparation
				sample := w.sample
				sample.Pools = slices.Clone(sample.Pools)
				sample.Pools[0].Pressure = true
				sample.Pools[0].FreeBytes = 0 // exhausted RAM must still stop immediately
				w.checkPreparation(sample, true)
				w.mu.Unlock()
				w.applyPreparation(contract.CheckinReply{ReleasePreparations: map[string]string{"env": "build"}})
				<-p.done
				log.SetOutput(previous)
				want := fmt.Sprintf("reason=ram phase=publish admitted_bytes=%d free_bytes=%d reserve_bytes=0 pressure=true", reserved, 0)
				if !strings.Contains(logged.String(), want) || !strings.Contains(logged.String(), "cleanup_pending=true") {
					t.Fatalf("initial stop lost during cleanup: %s", logged.String())
				}
			}
			h.clock.Advance(6 * time.Minute)
			c := w.checkin()
			report, occupied := c.Environments[reportKey]
			if h.freeSetups() != 1 || !c.BuildCleanup || !occupied || c.BuildRAM != reserved {
				t.Fatalf("cleanup or duplicate reservation: %+v, mode=%s", c, mode)
			}
			if report.CleanupRAM != grant || report.CleanupElapsed != 6*time.Minute || report.Cause == nil || report.Cause.Code != contract.CauseBuildCleanup {
				t.Fatalf("missing cleanup hold: %+v", c)
			}
			exit <- contract.Exit{Signaled: true}
			if !w.checkin().BuildCleanup {
				t.Fatal("released before kill returned")
			}
			close(killed)
			if mode == "attempt-only" || mode == "retained" {
				h.until(h.phase(ref1, contract.PhaseReleased), false)
			}
			if c := w.checkin(); h.freeSetups() != 2 || c.BuildCleanup || c.BuildRAM != 0 || len(c.Environments) != 0 {
				t.Fatalf("stale cleanup hold: %+v", c)
			}
		})
	}
}

func TestCleanupReportsEachAttemptSharingRecipe(t *testing.T) {
	h := newHarness(t)
	w := h.w
	recipe := &contract.EnvironmentRecipe{Key: "same"}
	for _, number := range []int{1, 2} {
		ref := contract.AttemptRef{Job: "job-1", Attempt: number}
		a := w.newAttempt(contract.Launch{Ref: ref, Variant: contract.Variant{Environment: recipe}}, record{})
		defer a.cancel()
		a.cleanupSince = h.clock.Now()
		w.attempts[ref] = a
	}
	resp := w.checkin()
	for _, key := range []string{"attempt/job-1/1", "attempt/job-1/2"} {
		if report := resp.Environments[key]; report.Cause == nil || report.Cause.Code != contract.CauseBuildCleanup {
			t.Fatalf("missing %s in cleanup reports: %+v", key, resp.Environments)
		}
	}
}

func TestSetupBurstSharesPrewarmPermit(t *testing.T) {
	for _, phase := range []string{"staging", "install"} {
		t.Run(phase, func(t *testing.T) {
			h := newHarness(t)
			w := h.w
			h.prober.set(func(s *contract.Sample) {
				s.FreeCPUs = 8
				s.Pools = []contract.Pool{{Name: "ram", CapacityBytes: 16 << 30, FreeBytes: 12 << 30}}
			})
			h.cycle()
			entered := make(chan struct{}, 8)
			w.cfg.Envs = stalledEnvs{entered: entered}
			if phase == "staging" {
				w.cfg.Stager = stalledStager{entered: entered}
			}
			recipe := &contract.EnvironmentRecipe{Key: "cold"}
			w.applyPreparation(contract.CheckinReply{Recipe: recipe, PrepareKey: recipe.Key})
			select {
			case <-entered:
			case <-time.After(time.Second):
				t.Fatal("prewarm did not start")
			}
			defer w.stopPreparation()
			var reply contract.CheckinReply
			for i := range 6 {
				ref := contract.AttemptRef{Job: fmt.Sprintf("burst-%d", i), Attempt: 1}
				reply.Directives = append(reply.Directives, start(ref, func(l *contract.Launch) { l.Variant.Environment = &contract.EnvironmentRecipe{Key: "foreground"} }))
			}
			w.apply(reply)
			var live contract.AttemptRef
			h.until(func() bool {
				w.mu.Lock()
				defer w.mu.Unlock()
				refused := 0
				for ref, a := range w.attempts {
					if a.phase == contract.PhaseRefused && a.cause.Code == contract.CauseSetupBusy {
						refused++
					} else {
						live = ref
					}
				}
				return refused == 5 && w.preparation != nil && w.setupFreeLocked() == 0
			}, false)
			select {
			case <-entered:
			case <-time.After(time.Second):
				t.Fatal("no foreground setup")
			}
			if len(entered) != 0 {
				t.Fatal("more than one foreground setup entered")
			}
			h.clock.Advance(6 * time.Minute)
			w.stopPreparation()
			if !h.phase(live, contract.PhasePreparing)() && !h.phase(live, contract.PhaseStaging)() || h.freeSetups() != 1 {
				t.Fatal("ending optional preparation affected the foreground setup")
			}
			w.apply(contract.CheckinReply{Directives: []contract.Directive{{Ref: live, Action: contract.ActStop, Cause: contract.StopCancel}}})
			h.until(func() bool { return h.freeSetups() == 2 }, false)
		})
	}
}

func TestSlowPreparationContinuesUntilItYields(t *testing.T) {
	h := newHarness(t)
	entered := make(chan struct{}, 1)
	h.w.cfg.Envs = stalledEnvs{entered: entered}
	h.w.sample.FreeCPUs = 2
	h.w.sample.Pools = []contract.Pool{{Name: "ram", FreeBytes: 4 << 30, CapacityBytes: 4 << 30}}
	h.w.sample.Disk = []contract.DiskVolume{
		{StateRoot: true, TotalBytes: 200 << 30, FreeBytes: 39 << 30},
		{CacheRoot: true, TotalBytes: 200 << 30, FreeBytes: 50 << 30, RoomBytes: 10 << 30},
	}
	recipe := &contract.EnvironmentRecipe{Key: "experiment"}
	h.w.applyPreparation(contract.CheckinReply{Recipe: recipe, PrepareKey: recipe.Key, PrepareID: "request"})
	t.Cleanup(h.w.stopPreparation)
	select {
	case <-entered:
	case <-time.After(time.Second):
		t.Fatal("build never entered")
	}
	h.w.mu.Lock()
	done := h.w.preparation.done
	h.w.checkPreparation(h.w.sample, true)
	h.w.mu.Unlock()
	h.clock.Advance(2*time.Hour + time.Second)
	// The state volume is full, but the build on the separate cache
	// volume can continue and owns the only available setup permit.
	checkin := h.w.checkin()
	report := checkin.Environments[recipe.Key]
	if report.State != contract.EnvironmentBuilding || report.PrepareID != "request" ||
		report.BuildElapsed == nil || *report.BuildElapsed <= 2*time.Hour || checkin.SetupPermits != 1 || h.freeSetups() != 0 {
		t.Fatalf("slow build: %+v, permits=%d free=%d", report, checkin.SetupPermits, h.freeSetups())
	}
	h.w.mu.Lock()
	canceled := h.w.preparation == nil || h.w.preparation.ctx.Err() != nil
	h.w.mu.Unlock()
	if canceled {
		t.Fatal("slow build was canceled")
	}
	h.w.applyPreparation(contract.CheckinReply{ReleasePreparations: map[string]string{recipe.Key: "prior"}})
	if report := h.w.checkin().Environments[recipe.Key]; report.BuildElapsed == nil {
		t.Fatalf("a withdrawal for a different receipt interrupted live preparation: %+v", report)
	}
	h.api.push(contract.CheckinReply{ReleasePreparations: map[string]string{recipe.Key: "request"}})
	h.cycle()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("build kept the slot after a yield")
	}
	if h.freeSetups() != 2 {
		t.Fatal("preparation kept its permit")
	}
	if report := h.w.checkin().Environments[recipe.Key]; report.Cause != nil {
		t.Fatalf("yield must not spend a retry: %+v", report)
	}
}

func TestPreparationResumesWhenPressureClears(t *testing.T) {
	h := newHarness(t)
	w := h.w
	recipe := &contract.EnvironmentRecipe{Key: "experiment"}
	reply := contract.CheckinReply{Recipe: recipe, PrepareKey: recipe.Key, PrepareID: "request"}
	entered := make(chan struct{}, 1)
	w.cfg.Envs = stalledEnvs{entered: entered}
	w.sample = contract.Sample{At: h.clock.Now(), FreeCPUs: 2,
		Pools: []contract.Pool{{Name: "ram", FreeBytes: 4 << 30, CapacityBytes: 4 << 30}}}
	w.applyPreparation(reply)
	defer w.stopPreparation()
	select {
	case <-entered:
	case <-time.After(time.Second):
		t.Fatal("build never entered")
	}
	w.mu.Lock()
	prep := w.preparation
	w.sample.Pools[0].FreeBytes = 0
	w.checkPreparation(w.sample, true)
	w.mu.Unlock()
	select {
	case <-prep.done:
	case <-time.After(time.Second):
		t.Fatal("build did not yield under measured RAM pressure")
	}
	report := w.checkin().Environments[recipe.Key]
	if report.PrepareID != prep.id || report.RetryAt != nil || report.Cause != nil {
		t.Fatalf("pressure did not settle the preparation without a timer: %+v", report)
	}

	reply.PrepareID = "next"
	w.applyPreparation(reply)
	if w.preparation != nil {
		t.Fatal("started a build while RAM was still exhausted")
	}
	h.clock.Advance(time.Second)
	w.sample.At = h.clock.Now()
	w.sample.Pools[0].FreeBytes = 4 << 30
	w.applyPreparation(reply)
	select {
	case <-entered:
	case <-time.After(time.Second):
		t.Fatal("build did not resume when RAM pressure cleared")
	}
}

func TestDelayedPreparationRefreshesMemoryAndKeepsReceipt(t *testing.T) {
	h := newHarness(t)
	w := h.w
	entered := make(chan struct{}, 1)
	w.cfg.Envs = stalledEnvs{entered: entered}
	w.sample = contract.Sample{At: h.clock.Now(), FreeCPUs: 2,
		Pools: []contract.Pool{{Name: "ram", FreeBytes: 4 << 30, CapacityBytes: 4 << 30}}}
	recipe := &contract.EnvironmentRecipe{Key: "experiment"}
	reply := contract.CheckinReply{Recipe: recipe, PrepareKey: recipe.Key, PrepareID: "request"}
	t.Cleanup(w.stopPreparation)

	h.clock.Advance(w.period + time.Second)
	if w.checkin().Sample.MemoryStale {
		t.Fatal("elapsed check-in periods invalidated otherwise paired evidence")
	}
	gate, probing, done := make(chan struct{}), make(chan struct{}, 1), make(chan struct{})
	fresh := w.sample
	h.prober.set(func(s *contract.Sample) { *s = fresh })
	h.prober.mu.Lock()
	h.prober.gate, h.prober.entered = gate, probing
	h.prober.mu.Unlock()
	go func() {
		w.observe(h.ctx, false)
		close(done)
	}()
	<-probing
	t.Cleanup(func() {
		h.stop()
		<-done
	})
	w.applyPreparation(reply)
	if w.preparation != nil || !w.refreshRAM {
		t.Fatal("the delayed reply used an old memory reading")
	}
	checkin := w.checkin()
	if !checkin.Sample.MemoryStale {
		t.Fatal("the check-in offered RAM while the probe was replacing it")
	}
	if report := checkin.Environments[recipe.Key]; report.Cause != nil || report.RetryAt != nil {
		t.Fatalf("the delayed reply recorded a preparation failure: %+v", report)
	}

	close(gate)
	<-done
	if w.checkin().Sample.MemoryStale {
		t.Fatal("the new reading did not become available for check-in")
	}
	w.applyPreparation(reply)
	select {
	case <-entered:
	case <-time.After(time.Second):
		t.Fatal("the original preparation did not start with fresh evidence")
	}
	if prep := w.checkin().Environments[recipe.Key]; prep.PrepareID != reply.PrepareID || prep.State != contract.EnvironmentBuilding {
		t.Fatalf("the preparation changed receipt after refreshing memory: %+v", prep)
	}
}

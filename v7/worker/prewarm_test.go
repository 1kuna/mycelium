package worker

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log"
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
	"mycelium/v7/files"
	"mycelium/v7/room"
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
		return c.Session == w.session && c.Inventory != nil && c.Inventory.SupportsTargetedStaging() && c.Inventory.SourceParts
	}) {
		t.Fatal("worker never advertised support for target staging and source parts after refreshing its ready inventory")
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
			p := &preparation{key: "image", id: "request", logs: true, ctx: ctx, cancel: cancel, done: make(chan struct{}), started: h.clock.Now().Add(-2500 * time.Millisecond)}
			recipe := contract.EnvironmentRecipe{Key: p.key}
			if tc.isolated {
				recipe.ImageKey = p.key
			}
			w.preparations = map[string]*preparation{p.key: p}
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
	sweep, root := files.NewSweeper(4<<20), t.TempDir()
	files.Keep(sweep, map[string]uint64{root: 4 << 20})
	_, kept := sweep.Need(files.WithSpare(t.Context()), root, 1<<20)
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
		{name: "room kept for production", err: kept},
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
				if errors.Is(tc.err, files.ErrNoRoom) {
					// The next sample shows the kept room as free.
					if report.Cause != nil || report.RetryDisk != nil || report.RetryAt == nil {
						t.Fatalf("a build offered again at once would be refused again: %+v", report)
					}
				} else if errors.Is(tc.err, syscall.ENOSPC) {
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
	w.preparations = map[string]*preparation{p.key: p}
	w.buildEnvironment(ctx, p, contract.EnvironmentRecipe{Key: p.key}, 1)
	// The build is retried and says why it stopped. It is no verdict on the recipe.
	c := w.checkin()
	if r := c.Environments[p.key]; r.State != contract.EnvironmentFailed || r.Cause != nil || r.RetryAt == nil || r.Detail == "" || c.PreparationLog != nil {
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
	cause := environmentFailure(causeOf(err, contract.CauseEnvironmentBuildFailed), err, true)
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
			if len(w.preparations) != 0 {
				w.stopPreparations()
				t.Fatal("retry accepted superseded disk evidence")
			}
			h.clock.Advance(time.Second)
			w.sample.DiskAt = h.clock.Now()
			w.applyPreparation(reply)
			defer w.stopPreparations()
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
	active := onlyBuild(w)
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
	defer w.stopPreparations()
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
	prep := onlyBuild(w)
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
	if len(w.preparations) != 0 {
		w.stopPreparations()
		t.Fatal("already reserved RAM cleared the wait")
	}
	delete(w.attempts, ref1)
	w.applyPreparation(reply)
	defer w.stopPreparations()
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
	w.preparations = map[string]*preparation{"env": &preparation{ctx: ctx, cancel: cancel}}
	w.mu.Lock()
	defer w.mu.Unlock()
	w.applyLocked(contract.Sample{}, 0)
	if err := context.Cause(ctx); err != nil {
		t.Fatalf("missing RAM reading canceled preparation: %v", err)
	}
	w.applyLocked(contract.Sample{Pools: []contract.Pool{{Name: "ram", CapacityBytes: 4 << 30}}}, 0)
	if err := context.Cause(ctx); !errors.Is(err, errPreparationPressure) {
		t.Fatalf("measured RAM exhaustion did not cancel preparation: %v", err)
	}
}

// An OS warning holds new starts. It doesn't take back the room a running
// build was admitted with. #3792 and its successor restarted one build
// dozens of times, mostly before its installer began, with 50 GiB free.
func TestPreparationPressure(t *testing.T) {
	const gib = 1 << 30
	for _, tc := range []struct {
		name               string
		stale              bool
		charge, peak, free uint64
		phase              string
		yield              bool
	}{
		{name: "setup", phase: "setup", free: 50 * gib},
		{name: "install", phase: "install", free: 50 * gib},
		{name: "charged neighbor", charge: 4 * gib, free: 50 * gib},
		{name: "launch in progress", stale: true, charge: 4 * gib, free: 50 * gib},
		{name: "at reserve", free: gib, yield: true},
		{name: "at reserve during a launch", stale: true, free: gib, yield: true},
		{name: "neighbor may still grow", charge: 4 * gib, free: 4 * gib, yield: true},
		{name: "neighbor peaked higher", charge: 4 * gib, peak: 6 * gib, free: 6 * gib, yield: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			w := newHarness(t).w
			w.cfg.Cluster = "fixture"
			ctx, cancel := context.WithCancelCause(t.Context())
			defer cancel(nil)
			p := &preparation{ctx: ctx, cancel: cancel, phase: tc.phase, admittedRAM: 52 * gib}
			w.preparations = map[string]*preparation{p.key: p}
			defer func() { w.preparations = nil }()
			sample := contract.Sample{MemoryStale: tc.stale, Pools: []contract.Pool{
				{Name: "ram", CapacityBytes: 64 * gib, ReserveBytes: gib, FreeBytes: tc.free, Pressure: true}}}
			if tc.charge > 0 {
				a := &attempt{phase: contract.PhaseRunning}
				a.launch.Expected = map[string]uint64{"ram": tc.charge}
				a.reading.HighWater = map[string]uint64{"ram": tc.peak}
				w.attempts[ref1] = a
				sample.Attempts = []contract.AttemptReading{{Ref: ref1, Footprint: map[string]uint64{"ram": gib}}}
			}
			w.mu.Lock()
			defer w.mu.Unlock()
			for range 36 {
				w.applyLocked(sample, 0)
				if w.preparationRAM(sample, false) != 0 {
					t.Fatal("pressure admitted new work")
				}
			}
			if tc.yield {
				if !errors.Is(context.Cause(ctx), errPreparationPressure) || !strings.HasPrefix(p.stopEvidence, "reason=ram ") {
					t.Fatalf("kept the build: %v, %s", context.Cause(ctx), p.stopEvidence)
				}
				return
			}
			if ctx.Err() != nil {
				t.Fatalf("restarted the build: %s", p.stopEvidence)
			}
			sample.Pools[0].FreeBytes = gib
			w.applyLocked(sample, 0)
			if !errors.Is(context.Cause(ctx), errPreparationPressure) {
				t.Fatal("kept the build after its room was gone")
			}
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
				go w.observe(h.ctx, true)
				synctest.Wait()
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

func TestPreparationProtectsCommitmentsWithLessRoomForGrowth(t *testing.T) {
	const gib = 1 << 30
	for _, tc := range []struct {
		name        string
		free        uint64
		stale       bool
		pressure    bool
		foot        uint64
		yield       bool
		class       string
		layout      string
		freeAtStart uint64
	}{
		{name: "probe crossed a supervisor change", free: 5 * gib, stale: true, class: "production"},
		{name: "paired probe credits the resident attempt", free: 5 * gib, foot: 7 * gib, class: "production"},
		{name: "paired probe confirms production commitments exceed room", free: 5 * gib, yield: true, class: "production"},
		{name: "paired probe confirms unified memory commitments exceed room", free: 5 * gib, yield: true, layout: "unified"},
		{name: "the installer cap could exhaust headroom", free: 5 * gib, yield: true, freeAtStart: 16 * gib},
		{name: "pressure with physical room", free: 5 * gib, stale: true, pressure: true, class: "production"},
		{name: "physical reserve still yields", free: gib, stale: true, yield: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newHarness(t)
			w := h.w
			w.cfg.Cluster = "fixture"
			w.cfg.Envs = stalledEnvs{entered: make(chan struct{}, 1)}
			w.inventory.Kind.MemoryLayout = tc.layout
			free := max(tc.freeAtStart, 12*gib)
			w.sample = contract.Sample{At: h.clock.Now(), FreeCPUs: 8, Pools: []contract.Pool{
				{Name: "ram", CapacityBytes: 32 * gib, FreeBytes: free, ReserveBytes: gib},
			}}
			w.attempts[ref1] = &attempt{ref: ref1, phase: contract.PhaseRunning,
				launch: contract.Launch{Class: tc.class, Expected: map[string]uint64{"ram": 8 * gib}}}
			recipe := &contract.EnvironmentRecipe{Key: "fixture"}
			w.applyPreparation(contract.CheckinReply{Recipe: recipe, PrepareKey: recipe.Key, PrepareID: "request"})
			t.Cleanup(w.stopPreparations)
			w.mu.Lock()
			prep := onlyBuild(w)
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
			w.applyLocked(sample, 0)
			cause := context.Cause(prep.ctx)
			w.mu.Unlock()
			if tc.yield && !errors.Is(cause, errPreparationPressure) || !tc.yield && cause != nil {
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
			w.preparations = map[string]*preparation{p.key: p}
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
	request  chan contract.EnvRequest
	complete <-chan struct{}
}

func (b measuredBuilder) Prepare(ctx context.Context, req contract.EnvRequest) (contract.Activation, error) {
	b.request <- req
	select {
	case <-b.complete:
		req.BuildRunning(true)
		req.BuildRunning(false)
		return contract.Activation{Key: req.Recipe.Key, Build: time.Second}, nil
	case <-ctx.Done():
		return contract.Activation{}, ctx.Err()
	}
}

func TestSharedProfileRetiresOutstandingPreparation(t *testing.T) {
	h := newHarness(t)
	w := h.w
	builder := measuredBuilder{request: make(chan contract.EnvRequest, 1)}
	w.cfg.Envs = builder
	w.sample = contract.Sample{FreeCPUs: 8, Pools: []contract.Pool{{Name: "ram", CapacityBytes: 32 << 30, FreeBytes: 30 << 30}}}
	reply := contract.CheckinReply{Recipe: &contract.EnvironmentRecipe{Key: "env"}, PrepareKey: "env", Needed: map[string]string{"env": "production"}}
	w.applyPreparation(reply)
	defer w.stopPreparations()
	select {
	case <-builder.request:
	case <-time.After(time.Second):
		t.Fatal("builder did not start")
	}
	w.mu.Lock()
	p := onlyBuild(w)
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
			reserved := w.preparationRAM(w.sample, false)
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
				w.stopPreparations()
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
				p := onlyBuild(w)
				sample := w.sample
				sample.Pools = slices.Clone(sample.Pools)
				sample.Pools[0].Pressure = true
				sample.Pools[0].FreeBytes = 0 // exhausted RAM must still stop immediately
				w.checkPreparations(sample)
				w.mu.Unlock()
				w.applyPreparation(contract.CheckinReply{ReleasePreparations: map[string]string{"env": "build"}})
				<-p.done
				w.applyPreparation(contract.CheckinReply{ReleasePreparations: map[string]string{"env": "build"}}) // the queue names it until it is gone
				log.SetOutput(previous)
				want := fmt.Sprintf("reason=ram phase=publish admitted_bytes=%d free_bytes=0 reclaimable_bytes=0 releasable_bytes=0 reserve_bytes=0 room_bytes=0 pressure=true", reserved)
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

func TestSetupBurstRunsBesidePrewarm(t *testing.T) {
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
			defer w.stopPreparations()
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
				return refused == 4 && len(w.preparations) != 0 && w.setupFreeLocked() == 0
			}, false)
			for range 2 {
				select {
				case <-entered:
				case <-time.After(time.Second):
					t.Fatal("the build took a permit from a foreground setup")
				}
			}
			if len(entered) != 0 {
				t.Fatal("more foreground setups entered than there are permits")
			}
			h.clock.Advance(6 * time.Minute)
			w.stopPreparations()
			if !h.phase(live, contract.PhasePreparing)() && !h.phase(live, contract.PhaseStaging)() || h.freeSetups() != 0 {
				t.Fatal("ending optional preparation affected the foreground setup")
			}
			w.apply(contract.CheckinReply{Directives: []contract.Directive{{Ref: live, Action: contract.ActStop, Cause: contract.StopCancel}}})
			h.until(func() bool { return h.freeSetups() == 1 }, false)
		})
	}
}

// A slow build once kept every other environment on the machine waiting.
// Builds now run beside each other. When memory gets tight the least urgent
// stops, the newest among equals, says why and waits. The others keep going.
func TestPreparationsRunBesideEachOther(t *testing.T) {
	const gib = 1 << 30
	for _, tc := range []struct {
		older, newer string // class
		stops        string
	}{{"experiment", "experiment", "newer"}, {"experiment", "production", "older"}} {
		h := newHarness(t)
		w := h.w
		entered := make(chan struct{}, 4)
		w.cfg.Envs = stalledEnvs{entered: entered}
		h.prober.set(func(s *contract.Sample) {
			s.FreeCPUs = 8
			s.Pools = []contract.Pool{{Name: "ram", CapacityBytes: 16 * gib, FreeBytes: 12 * gib, ReserveBytes: gib}}
		})
		h.cycle()
		offer := func(key, class string) {
			w.applyPreparation(contract.CheckinReply{Recipe: &contract.EnvironmentRecipe{Key: key}, PrepareKey: key, PrepareID: "for " + key, PrepareDiskWeight: contract.Share(class, "normal")})
			h.clock.Advance(time.Millisecond)
		}
		offer("older", tc.older)
		offer("older", tc.older) // a repeated reply
		offer("newer", tc.newer)
		for range 2 {
			select {
			case <-entered:
			case <-time.After(time.Second):
				t.Fatal("a build waited for another")
			}
		}
		c := w.checkin()
		if len(entered) != 0 || len(contract.ActiveBuilds(c.Environments)) != 2 {
			t.Fatalf("builds %+v", c.Environments)
		}
		w.mu.Lock()
		stopped := w.preparations[tc.stops].done
		tight := w.sample
		tight.Pools = []contract.Pool{{Name: "ram", CapacityBytes: 16 * gib, FreeBytes: gib, ReserveBytes: gib}}
		w.checkPreparations(tight)
		w.checkPreparations(tight) // the first has yet to give its room back
		w.mu.Unlock()
		select {
		case <-stopped:
		case <-time.After(time.Second):
			t.Fatalf("%s then %s: the %s build kept its room", tc.older, tc.newer, tc.stops)
		}
		c = w.checkin()
		if r := c.Environments[tc.stops]; r.State != contract.EnvironmentFailed || r.Cause != nil || !strings.Contains(r.Detail, "RAM") || !r.WaitingForBuildRAM(w.sample, 11*gib) {
			t.Fatalf("the stopped build gave no reason or would repeat in the same room: %+v", r)
		}
		if active := contract.ActiveBuilds(c.Environments); len(active) != 1 {
			t.Fatalf("the other build stopped too: %+v", c.Environments)
		}
		w.stopPreparations()
	}
}

// Builds together took the last RAM. A job a byte over its estimate was
// killed for it by the same reading that asked the first build to stop.
func TestBuildsGiveRAMBackBeforeAJobIsKilled(t *testing.T) {
	const gib = 1 << 30
	for _, mode := range []string{"one is enough", "all are needed", "stuck"} {
		stuck := mode == "stuck"
		h := newHarness(t)
		w := h.w
		w.cfg.Node.SetupPermits = 4
		entered, release := make(chan struct{}, 3), make(chan struct{})
		w.cfg.Envs = stalledEnvs{entered: entered}
		if stuck {
			w.cfg.Envs = stuckEnvs{entered: entered, release: release}
		}
		read := func(builds int) {
			h.prober.set(func(s *contract.Sample) {
				s.FreeCPUs = 8
				s.Pools = []contract.Pool{{Name: "ram", CapacityBytes: 32 * gib, FreeBytes: uint64(12-4*builds) * gib, ReserveBytes: 4 * gib}}
				s.Attempts = []contract.AttemptReading{{Ref: ref1, Footprint: map[string]uint64{"ram": 8*gib + 1}}}
			})
			h.clock.Advance(contract.MemoryPeriod)
			w.observe(h.ctx, true)
		}
		killed := func() bool {
			w.mu.Lock()
			defer w.mu.Unlock()
			return w.attempts[ref1].stop != nil
		}
		read(0)
		d := start(ref1)
		d.Launch.Class, d.Launch.Expected = "production", map[string]uint64{"ram": 8 * gib}
		h.api.push(contract.CheckinReply{Directives: []contract.Directive{d}})
		h.cycle()
		h.until(h.phase(ref1, contract.PhaseRunning), false)
		read(0)
		for _, key := range []string{"oldest", "older", "newer"} {
			w.applyPreparation(contract.CheckinReply{Recipe: &contract.EnvironmentRecipe{Key: key}, PrepareKey: key, PrepareID: key})
			select {
			case <-entered:
			case <-time.After(time.Second):
				t.Fatalf("the %s build never started", key)
			}
			h.clock.Advance(time.Millisecond)
		}
		w.mu.Lock()
		oldest, older, newer := w.preparations["oldest"], w.preparations["older"], w.preparations["newer"]
		w.mu.Unlock()
		read(2)
		if newer.ctx.Err() == nil || older.ctx.Err() != nil || killed() {
			t.Fatalf("%s: newer build stopped %t, older %t, job killed %t", mode, newer.ctx.Err() != nil, older.ctx.Err() != nil, killed())
		}
		if stuck {
			read(2)
			if killed() {
				t.Fatal("the job was killed while a build had yet to exit")
			}
			h.clock.Advance(yieldTime)
			read(2)
			if older.ctx.Err() == nil || oldest.ctx.Err() != nil || killed() {
				t.Fatalf("beside a stuck build: older stopped %t, oldest %t, job killed %t", older.ctx.Err() != nil, oldest.ctx.Err() != nil, killed())
			}
			h.clock.Advance(yieldTime)
			read(2)
			if oldest.ctx.Err() == nil || killed() {
				t.Fatalf("beside a stuck build: older stopped %t, oldest %t, job killed %t", older.ctx.Err() != nil, oldest.ctx.Err() != nil, killed())
			}
			h.clock.Advance(buildWait)
			read(2)
			if !killed() {
				t.Fatal("a build that won't stop switched the memory rule off")
			}
		} else {
			<-newer.done
			if mode == "all are needed" { // the others grew meanwhile
				read(2)
				if older.ctx.Err() == nil || oldest.ctx.Err() != nil || killed() {
					t.Fatalf("still short: older build stopped %t, oldest %t, job killed %t", older.ctx.Err() != nil, oldest.ctx.Err() != nil, killed())
				}
				<-older.done
				read(2) // the job needs the last one's room too
				if oldest.ctx.Err() == nil || killed() {
					t.Fatalf("still short of one build's room: it stopped %t, job killed %t", oldest.ctx.Err() != nil, killed())
				}
				<-oldest.done
				read(0)
				if killed() {
					t.Fatal("the job was killed though the builds gave their RAM back")
				}
				w.stopPreparations()
				h.stop()
				continue
			}
			read(1)
			if killed() || older.ctx.Err() != nil || oldest.ctx.Err() != nil {
				t.Fatalf("job killed %t, or another build stopped though one was enough", killed())
			}
		}
		close(release)
		w.stopPreparations()
		h.stop()
	}
}

type weightedTree struct {
	contract.Process
	shares chan int
}

func (p weightedTree) SetShare(share int) error { p.shares <- share; return nil }
func (weightedTree) Reading() (contract.AttemptReading, error) {
	return contract.AttemptReading{}, nil
}

// steppedEnvs begins an installer step each time it is told to.
type steppedEnvs struct {
	fakeEnvs
	step  chan contract.Process
	specs chan contract.ProcessSpec
}

func (e steppedEnvs) Prepare(ctx context.Context, req contract.EnvRequest) (contract.Activation, error) {
	for {
		select {
		case tree := <-e.step:
			spec := contract.ProcessSpec{Background: true, Share: req.Share}
			defer req.PrepareStep(&spec)()
			spec.Observe(tree)
			e.specs <- spec
		case <-ctx.Done():
			return contract.Activation{}, ctx.Err()
		}
	}
}

// Production came to need an environment being built for low-priority work, and
// the build kept the lowest share to its end.
func TestBuildTakesTheShareOfItsMostUrgentJob(t *testing.T) {
	h := newHarness(t)
	w, envs := h.w, steppedEnvs{step: make(chan contract.Process), specs: make(chan contract.ProcessSpec, 1)}
	w.cfg.Envs = envs
	t.Cleanup(w.stopPreparations)
	h.cycle()
	low, high := contract.Share("experiment", "low"), contract.Share("production", "normal")
	w.applyPreparation(contract.CheckinReply{Recipe: &contract.EnvironmentRecipe{Key: "same"}, PrepareKey: "same", PrepareID: "low", PrepareDiskWeight: low})
	tree := weightedTree{shares: make(chan int, 1)}
	envs.step <- tree
	if spec := <-envs.specs; spec.Share != low || !spec.Background {
		t.Fatalf("a low build began with share %d, background %t", spec.Share, spec.Background)
	}
	if got := w.checkin().Environments["same"].Share; got != low {
		t.Fatalf("the worker reports share %d, want %d", got, low)
	}
	w.applyPreparation(contract.CheckinReply{BuildShares: map[string]int{"same": high}})
	select {
	case got := <-tree.shares:
		if got != high {
			t.Fatalf("the step under way got share %d, want %d", got, high)
		}
	case <-time.After(time.Second):
		t.Fatal("the step under way kept the low share")
	}
	envs.step <- tree
	if spec := <-envs.specs; spec.Share != high || spec.Background {
		t.Fatalf("the next step began with share %d, background %t", spec.Share, spec.Background)
	}
}

// During an update an older queue asks a build to give way by naming the one
// that takes over.
func TestBuildYieldsToAnOlderQueue(t *testing.T) {
	w := newHarness(t).w
	ctx, cancel := context.WithCancelCause(t.Context())
	defer cancel(nil)
	w.preparations = map[string]*preparation{"bulk": {key: "bulk", ctx: ctx, cancel: cancel}}
	defer func() { w.preparations = nil }()
	w.applyPreparation(contract.CheckinReply{PrepareKey: "urgent"})
	if ctx.Err() == nil {
		t.Fatal("the build kept its room")
	}
}

// A queue takes one log per check-in and settles a failure on its first
// report, so each failure goes out with its own log.
func TestFailedPreparationsEachReportTheirLog(t *testing.T) {
	h := newHarness(t)
	for _, key := range []string{"one", "two"} {
		proc := newProc(ref1, contract.AttemptDirs{}, h.ev)
		proc.exit(contract.Exit{Code: 1})
		h.w.cfg.Envs = env.New(t.TempDir(), nil, failedInstaller{proc: proc, output: "Hash mismatch: " + key})
		ctx, cancel := context.WithCancelCause(t.Context())
		h.w.buildEnvironment(ctx, &preparation{key: key, id: "for " + key, logs: true, cancel: cancel, done: make(chan struct{})}, contract.EnvironmentRecipe{Key: key, Build: []string{"/fixture-installer"}}, 1)
	}
	for i, key := range []string{"one", "two"} {
		h.cycle()
		c := h.api.last()
		if c.PreparationLog == nil || c.PreparationLog.PrepareID != "for "+key || c.Environments[key].State != contract.EnvironmentFailed {
			t.Fatalf("round %d: log %+v with %+v", i, c.PreparationLog, c.Environments)
		}
		if i == 0 && c.Environments["two"].State != contract.EnvironmentBuilding {
			t.Fatalf("a failure went out before its log: %+v", c.Environments["two"])
		}
	}
}

type meteredTree struct {
	contract.Process
	seconds float64
}

func (m *meteredTree) Reading() (contract.AttemptReading, error) {
	return contract.AttemptReading{CPUSeconds: m.seconds}, nil
}

// Builds give their cores up to any job, yet a busy one made the machine look
// full and jobs waited beside it.
func TestBuildCoresCountAsFree(t *testing.T) {
	h := newHarness(t)
	w, tree := h.w, &meteredTree{seconds: 100}
	h.prober.set(func(s *contract.Sample) { s.FreeCPUs = 0.5 })
	w.mu.Lock()
	w.inventory.LogicalCPUs = 8
	w.preparations = map[string]*preparation{"a": {key: "a", ctx: t.Context(), tree: tree}}
	w.mu.Unlock()
	defer func() { w.mu.Lock(); w.preparations = nil; w.mu.Unlock() }()
	for _, want := range []float64{0.5, 6.5, 8} { // no rate yet, 6 cores, never more than there are
		w.observe(t.Context(), true)
		if s := w.checkin().Sample; s.FreeCPUs != want {
			t.Fatalf("free cores %v, want %v", s.FreeCPUs, want)
		}
		h.clock.Advance(2 * time.Second)
		tree.seconds = tree.seconds*2 - 88 // 12 seconds more, then 24
	}
}

// A build shares the processors, so none waits for a whole idle core. Jobs once
// kept a machine too busy for any to begin (#4037).
func TestBuildsBeginBesideBusyJobs(t *testing.T) {
	h := newHarness(t)
	entered := make(chan struct{}, 2)
	h.w.cfg.Envs = stalledEnvs{entered: entered}
	h.w.inventory.LogicalCPUs = 20
	h.w.sample = contract.Sample{At: h.clock.Now(), DiskAt: h.clock.Now(), Pools: []contract.Pool{{Name: "ram", FreeBytes: 4 << 30, CapacityBytes: 4 << 30}},
		Disk: []contract.DiskVolume{{ID: "root", StateRoot: true, CacheRoot: true, TotalBytes: 200 << 30, FreeBytes: 90 << 30, RoomBytes: 50 << 30, LentBytes: 60 << 30}}}
	t.Cleanup(h.w.stopPreparations)
	for _, key := range []string{"one", "two"} {
		h.w.applyPreparation(contract.CheckinReply{Recipe: &contract.EnvironmentRecipe{Key: key}, PrepareKey: key, PrepareID: key})
		select {
		case <-entered:
		case <-time.After(time.Second):
			t.Fatalf("build %s never began", key)
		}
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
	t.Cleanup(h.w.stopPreparations)
	select {
	case <-entered:
	case <-time.After(time.Second):
		t.Fatal("build never entered")
	}
	h.w.mu.Lock()
	done := onlyBuild(h.w).done
	h.w.checkPreparations(h.w.sample)
	h.w.mu.Unlock()
	h.clock.Advance(2*time.Hour + time.Second)
	// The state volume is full, but the build on the separate cache
	// volume can continue, and leaves the only setup permit to starts.
	checkin := h.w.checkin()
	report := checkin.Environments[recipe.Key]
	if report.State != contract.EnvironmentBuilding || report.PrepareID != "request" ||
		report.BuildElapsed == nil || *report.BuildElapsed <= 2*time.Hour || checkin.SetupPermits != 1 || h.freeSetups() != 1 {
		t.Fatalf("slow build: %+v, permits=%d free=%d", report, checkin.SetupPermits, h.freeSetups())
	}
	h.w.mu.Lock()
	canceled := len(h.w.preparations) == 0 || onlyBuild(h.w).ctx.Err() != nil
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
	defer w.stopPreparations()
	select {
	case <-entered:
	case <-time.After(time.Second):
		t.Fatal("build never entered")
	}
	w.mu.Lock()
	prep := onlyBuild(w)
	w.sample.Pools[0].FreeBytes = 0
	w.checkPreparations(w.sample)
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

	w.mu.Lock()
	w.checkPreparations(w.sample) // the reading after it has gone: something else took the RAM
	w.mu.Unlock()
	reply.PrepareID = "next"
	w.applyPreparation(reply)
	if len(w.preparations) != 0 {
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
	t.Cleanup(w.stopPreparations)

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
	if len(w.preparations) != 0 || !w.refreshRAM {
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

func onlyBuild(w *worker) *preparation {
	for _, p := range w.preparations {
		return p
	}
	return nil
}

func TestPreparationSurvivesChangingCommitments(t *testing.T) {
	const gib = 1 << 30
	h := newHarness(t)
	w := h.w
	builder := measuredBuilder{request: make(chan contract.EnvRequest, 2)}
	w.cfg.Envs = builder
	w.sample = contract.Sample{At: h.clock.Now(), FreeCPUs: 4,
		Pools: []contract.Pool{{Name: "ram", CapacityBytes: 64 * gib, FreeBytes: 48 * gib, ReserveBytes: 4 * gib}}}
	w.attempts[ref1] = &attempt{ref: ref1, phase: contract.PhaseRunning,
		launch: contract.Launch{Expected: map[string]uint64{"ram": 32 * gib}}}
	t.Cleanup(w.stopPreparations)
	for _, key := range []string{"first", "second"} {
		w.mu.Lock()
		w.applyLocked(w.sample, 0)
		w.mu.Unlock()
		w.applyPreparation(contract.CheckinReply{Recipe: &contract.EnvironmentRecipe{Key: key}, PrepareKey: key, PrepareID: key, PrepareRAM: 4 * gib})
		select {
		case req := <-builder.request:
			if req.BackgroundRAM != 4*gib {
				t.Fatalf("installer cap = %d, want the uncommitted 4 GiB", req.BackgroundRAM)
			}
		case <-time.After(time.Second):
			t.Fatalf("build %s did not start", key)
		}
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	for _, tc := range []struct {
		ref  contract.AttemptRef
		ram  uint64
		free uint64
	}{
		{contract.AttemptRef{Job: "new", Attempt: 1}, 2 * gib, 48 * gib},
		{contract.AttemptRef{Job: "another", Attempt: 1}, 2 * gib, 48 * gib},
	} {
		a := w.newAttempt(contract.Launch{Ref: tc.ref, Expected: map[string]uint64{"ram": tc.ram}}, record{})
		defer a.cancel()
		w.attempts[a.ref] = a
		w.watchFreeRAM(w.sample)
		h.clock.Advance(contract.MemoryPeriod)
		sample := w.sample
		sample.At = h.clock.Now()
		sample.Pools = slices.Clone(sample.Pools)
		sample.Pools[0].FreeBytes = tc.free
		w.applyLocked(sample, 0)
		for _, p := range w.preparations {
			if p.ctx.Err() != nil {
				t.Fatalf("build stopped as commitments changed: %s", p.stopEvidence)
			}
		}
	}
	// The promised 32 GiB job grows into its grant. The measured free drop
	// and its footprint describe the same allocation, while both 4 GiB
	// build reservations remain charged.
	for growth := uint64(gib); growth <= 32*gib; growth += gib {
		h.clock.Advance(contract.MemoryPeriod)
		sample := w.sample
		sample.At = h.clock.Now()
		sample.Pools = slices.Clone(sample.Pools)
		sample.Pools[0].FreeBytes = 48*gib - growth
		sample.Attempts = []contract.AttemptReading{{Ref: ref1, Footprint: map[string]uint64{"ram": growth}}}
		w.applyLocked(sample, 0)
	}
	mv := w.memoryViewLocked(w.sample)
	if remaining := room.BuildRAM(&mv, h.clock.Now()); remaining != 0 {
		t.Fatalf("remaining RAM after promised growth = %d, want zero", remaining)
	}
	for _, p := range w.preparations {
		if p.ctx.Err() != nil {
			t.Fatalf("build stopped as the running job used its promise: %s", p.stopEvidence)
		}
	}
}

func TestPreparationRetriesAtOriginalIdleRoom(t *testing.T) {
	const gib = 1 << 30
	h := newHarness(t)
	w := h.w
	builder := measuredBuilder{request: make(chan contract.EnvRequest, 1)}
	w.cfg.Envs = builder
	w.sample = contract.Sample{At: h.clock.Now(), FreeCPUs: 4,
		Pools: []contract.Pool{{Name: "ram", CapacityBytes: 64 * gib, FreeBytes: 64 * gib, ReserveBytes: 4 * gib}}}
	t.Cleanup(w.stopPreparations)
	recipe := &contract.EnvironmentRecipe{Key: "env"}
	offer := contract.CheckinReply{Recipe: recipe, PrepareKey: recipe.Key, PrepareID: "first", PrepareRAM: 30 * gib}
	w.applyPreparation(offer)
	select {
	case <-builder.request:
	case <-time.After(time.Second):
		t.Fatal("installer did not start")
	}

	update := func(booked bool) {
		w.mu.Lock()
		defer w.mu.Unlock()
		if booked {
			w.attempts[ref1] = &attempt{ref: ref1, phase: contract.PhaseRunning,
				launch: contract.Launch{Class: "production", Expected: map[string]uint64{"ram": 60 * gib}}}
		} else {
			delete(w.attempts, ref1)
		}
		h.clock.Advance(contract.MemoryPeriod)
		sample := w.sample
		sample.At = h.clock.Now()
		w.applyLocked(sample, 0)
	}
	w.mu.Lock()
	p := w.preparations[recipe.Key]
	w.mu.Unlock()
	w.applyPreparation(contract.CheckinReply{ReleasePreparations: map[string]string{recipe.Key: offer.PrepareID}})
	select {
	case <-p.done:
	case <-time.After(time.Second):
		t.Fatal("setup did not yield to production's commitments")
	}

	update(true)
	offer.PrepareID = "retry"
	update(false)
	w.applyPreparation(offer)
	select {
	case req := <-builder.request:
		if req.BackgroundRAM != 30*gib {
			t.Fatalf("retry used %d bytes, want the original 30 GiB", req.BackgroundRAM)
		}
	case <-time.After(time.Second):
		t.Fatal("the original idle room did not reopen the build")
	}
}

func TestPreparationYieldsBeforeGrowingJobHitsReserve(t *testing.T) {
	const gib = 1 << 30
	h := newHarness(t)
	w := h.w
	builder := measuredBuilder{request: make(chan contract.EnvRequest, 1)}
	w.cfg.Envs = builder
	reading := func(free, footprint uint64) contract.Sample {
		return contract.Sample{At: h.clock.Now(), FreeCPUs: 4,
			Pools:    []contract.Pool{{Name: "ram", CapacityBytes: 16 * gib, FreeBytes: free, ReserveBytes: gib}},
			Attempts: []contract.AttemptReading{ramReading(ref1, footprint)}}
	}
	w.sample = reading(9*gib, 2*gib)
	a := w.newAttempt(contract.Launch{Ref: ref1, Expected: map[string]uint64{"ram": 8 * gib}}, record{})
	t.Cleanup(a.cancel)
	a.phase = contract.PhaseRunning
	a.proc = &fakeProc{started: h.clock.Now(), done: make(chan contract.Exit, 1)}
	w.attempts[a.ref] = a
	recipe := &contract.EnvironmentRecipe{Key: "env"}
	w.applyPreparation(contract.CheckinReply{Recipe: recipe, PrepareKey: recipe.Key, PrepareID: "prepare", PrepareRAM: 2 * gib})
	t.Cleanup(w.stopPreparations)
	select {
	case req := <-builder.request:
		if req.BackgroundRAM != 2*gib {
			t.Fatalf("installer cap = %d, want 2 GiB beside the outstanding grant", req.BackgroundRAM)
		}
	case <-time.After(time.Second):
		t.Fatal("the build did not start")
	}
	w.mu.Lock()
	p := w.preparations[recipe.Key]
	w.watchFreeRAM(w.sample)
	// The observed fall could use up RAM before the worker could stop
	// the installer on the next probe.
	h.clock.Advance(4 * contract.MemoryPeriod)
	// A positive 1 GiB of uncommitted RAM must not hide the physical fall.
	w.applyLocked(reading(5*gib, 5*gib), 0)
	stopped, jobStopped := context.Cause(p.ctx), a.stop != nil
	w.mu.Unlock()
	if !errors.Is(stopped, errBuildRAM) || jobStopped {
		t.Fatalf("installer stop = %v, job stopped = %t", stopped, jobStopped)
	}
	select {
	case <-p.done:
	case <-time.After(time.Second):
		t.Fatal("installer did not give its memory back")
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	h.clock.Advance(time.Second)
	w.applyLocked(reading(3*gib, 8*gib), 0)
	if a.stop != nil || !a.holdsResources() {
		t.Fatal("the job lost its grant even after the build returned its RAM")
	}
}

func TestPreparationsGiveWayWhileJobsGrowIntoGrants(t *testing.T) {
	const gib = 1 << 30
	h := newHarness(t)
	w := h.w
	entered, release := make(chan struct{}, 2), make(chan struct{})
	w.cfg.Envs = stuckEnvs{entered: entered, release: release}
	t.Cleanup(func() {
		close(release)
		w.stopPreparations()
	})
	ref2 := contract.AttemptRef{Job: "new", Attempt: 1}
	add := func(ref contract.AttemptRef, grant uint64) *attempt {
		a := w.newAttempt(contract.Launch{Ref: ref, Expected: map[string]uint64{"ram": grant}}, record{})
		t.Cleanup(a.cancel)
		a.phase = contract.PhaseRunning
		a.proc = &fakeProc{started: h.clock.Now(), done: make(chan contract.Exit, 1)}
		w.attempts[ref] = a
		return a
	}
	reading := func(free, first, second uint64) contract.Sample {
		return contract.Sample{At: h.clock.Now(), FreeCPUs: 4,
			Pools:    []contract.Pool{{Name: "ram", CapacityBytes: 64 * gib, FreeBytes: free, ReserveBytes: 4 * gib}},
			Attempts: []contract.AttemptReading{ramReading(ref1, first), ramReading(ref2, second)}}
	}
	w.sample = reading(48*gib, 0, 0)
	a := add(ref1, 40*gib)
	for _, key := range []string{"older", "newer"} {
		w.applyPreparation(contract.CheckinReply{Recipe: &contract.EnvironmentRecipe{Key: key}, PrepareKey: key, PrepareID: key})
		select {
		case <-entered:
		case <-time.After(time.Second):
			t.Fatalf("installer %s did not start", key)
		}
		h.clock.Advance(time.Millisecond)
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	b := add(ref2, 3*gib)
	older, newer := w.preparations["older"], w.preparations["newer"]
	w.applyLocked(reading(48*gib, 0, 0), 0)
	if older.admittedRAM != 4*gib || newer.admittedRAM != 4*gib ||
		older.ctx.Err() != nil || newer.ctx.Err() != nil {
		t.Fatal("installers did not survive a grant while physical RAM was ample")
	}

	// Jobs have grown by 35 GiB and the installers hold 1 GiB between
	// them. Eight GiB remain above the reserve, all committed to jobs.
	h.clock.Advance(10 * time.Second)
	w.applyLocked(reading(12*gib, 35*gib, 0), 0)
	if !errors.Is(context.Cause(newer.ctx), errBuildRAM) || older.ctx.Err() != nil {
		t.Fatal("the cap check did not ask the newest installer to give way first")
	}

	// Both jobs reach their full grants in the next sample. The first
	// installer is still winding down and has returned none of its RAM.
	h.clock.Advance(contract.MemoryPeriod)
	w.applyLocked(reading(4*gib, 40*gib, 3*gib), 0)
	select {
	case <-newer.done:
		t.Fatal("installer exited before the sample meant to overlap cleanup")
	default:
	}
	if a.stop != nil || b.stop != nil {
		t.Fatal("a job lost its memory while still within its grant")
	}
}

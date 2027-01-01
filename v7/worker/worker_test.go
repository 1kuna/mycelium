package worker

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"maps"
	"math"
	"math/rand/v2"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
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

	"mycelium/v7/anygpu"
	"mycelium/v7/api"
	"mycelium/v7/client"
	"mycelium/v7/contract"
	"mycelium/v7/core"
	"mycelium/v7/env"
	"mycelium/v7/files"
	"mycelium/v7/localfs"
	"mycelium/v7/pour"
	"mycelium/v7/probe"
)

var ref1 = contract.AttemptRef{Job: "job-1", Attempt: 1}

type stagedNPMProject struct{ fakeStager }

func (s stagedNPMProject) Stage(_ context.Context, _ contract.Launch, dir string) (contract.Staged, error) {
	return contract.Staged{}, os.MkdirAll(filepath.Join(dir, "project", "src"), 0o700)
}

type npmEnvs struct {
	fakeEnvs
	dir string
}

func (e npmEnvs) Prepare(context.Context, contract.EnvRequest) (contract.Activation, error) {
	return contract.Activation{Key: "env", Dir: e.dir, Env: map[string]string{"NODE_PATH": filepath.Join(e.dir, "node_modules")}}, nil
}

func TestNPMWorktreeResolvesESMAndCommonJS(t *testing.T) {
	node, err := exec.LookPath("node")
	if err != nil {
		t.Skip("Node is needed for the module-resolution fixture")
	}
	cache := t.TempDir()
	pkg := filepath.Join(cache, "node_modules", "fixture")
	if err := os.MkdirAll(pkg, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(pkg, "index.js"), []byte("module.exports = 42;"), 0o600); err != nil {
		t.Fatal(err)
	}
	for _, class := range []string{"test", "production", "deadline"} {
		t.Run(class, func(t *testing.T) {
			h := newHarness(t)
			h.w.cfg.Stager, h.w.cfg.Envs = stagedNPMProject{}, npmEnvs{dir: cache}
			entry := start(ref1, func(l *contract.Launch) {
				l.Class = class
				l.Variant.Environment = &contract.EnvironmentRecipe{Backend: "npm", LockFile: "project/package-lock.json"}
				l.Workdir = "project/src"
				l.Command = []string{node, "--import", "fixture", "-e", "if (require('fixture') !== 42) process.exit(1)"}
			})
			h.api.push(contract.CheckinReply{Directives: []contract.Directive{entry}})
			h.cycle()
			h.until(func() bool { return h.runner.count() == 1 || h.phase(ref1, contract.PhaseRefused)() }, false)
			if h.runner.count() == 0 {
				t.Fatal("worker refused a staged npm project")
			}
			spec := h.runner.spec(0)
			wantView := ""
			if runtime.GOOS == "linux" && class == "test" {
				wantView = filepath.Join(cache, "node_modules")
			}
			if spec.NPMModules != wantView {
				t.Fatalf("npm writable view path = %q, want %q", spec.NPMModules, wantView)
			}
			cmd := exec.CommandContext(t.Context(), spec.Command[0], spec.Command[1:]...)
			cmd.Dir, cmd.Env = spec.Workdir, []string{}
			if out, err := cmd.CombinedOutput(); err != nil {
				t.Fatalf("Node could not import and require the cached package: %v\n%s", err, out)
			}
			for _, dir := range []string{filepath.Join(spec.Dirs.Work, "project"), spec.Workdir} {
				if target, err := os.Readlink(filepath.Join(dir, "node_modules")); err != nil || target != filepath.Join(cache, "node_modules") {
					t.Fatalf("missing cache link in %s: %q %v", dir, target, err)
				}
			}
			if !slices.Contains(spec.ReadOnly, cache) {
				t.Fatalf("runtime did not receive a read-only cache root: %v", spec.ReadOnly)
			}
		})
	}
}

func TestNPMExternalLockUsesStagedWorkdir(t *testing.T) {
	work, external, cache := t.TempDir(), t.TempDir(), t.TempDir()
	modules := filepath.Join(cache, "node_modules")
	if err := os.Mkdir(modules, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := linkNPMModules(work, "project", filepath.Join(external, "package-lock.json"), cache, false); err != nil {
		t.Fatal(err)
	}
	if got, err := os.Readlink(filepath.Join(work, "project", "node_modules")); err != nil || got != modules {
		t.Fatalf("external lock did not get an in-tree link: %q %v", got, err)
	}
	if _, err := os.Lstat(filepath.Join(external, "node_modules")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("external lock folder was touched: %v", err)
	}
}

// slowQueue answers each check-in after its delay, as a queue does when
// its commits wait on a stalled disk.
type slowQueue struct {
	contract.WorkerAPI
	delay time.Duration
}

func (api *slowQueue) Checkin(ctx context.Context, c contract.Checkin) (contract.CheckinReply, error) {
	select {
	case <-time.After(api.delay):
		return api.WorkerAPI.Checkin(ctx, c)
	case <-ctx.Done():
		return contract.CheckinReply{}, ctx.Err()
	}
}

// On Dec 14 queue commits took 1.5 to 18 s. A check-in waits for its reply
// however slow the queue is, so every round lands and none is resent.
func TestCheckinsLandWhenTheQueueIsSlowerThanThePeriod(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t)
		h.api.push(contract.CheckinReply{Period: time.Second})
		h.w.cycle(h.ctx)
		before := len(h.api.checkins)
		h.w.cfg.API = &slowQueue{WorkerAPI: h.api, delay: 18 * time.Second}
		for range 3 {
			h.w.cycle(h.ctx)
		}
		if got := len(h.api.checkins) - before; got != 3 {
			t.Fatalf("%d of 3 check-ins landed against a queue slower than the period", got)
		}
	})
}

// A lost reply re-delivers start; duplicates are ignored; the attempt runs
// once, and its accepted result carries its outputs.
func TestLostReplyRedeliversStartAndRunsOnce(t *testing.T) {
	h := newHarness(t)
	shared := filepath.Join(t.TempDir(), "input")
	model := filepath.Join(t.TempDir(), "model")
	h.w.cfg.Stager = fakeStager{env: map[string]string{"MYCE_INPUT_FIXTURE": shared, "MYCE_MODEL_FIXTURE": model}}
	d := start(ref1, func(l *contract.Launch) { l.Outputs = map[string]string{"r.txt": "r.txt"} })
	// Check-ins while waiting for the supervisor must not record a main
	// command start before the simulated runtime supplies its timestamp.
	h.runner.waiting = true
	h.api.drop = 1
	h.api.push(contract.CheckinReply{Directives: []contract.Directive{d}}) // lost on the way back
	h.cycle()
	if h.runner.count() != 0 {
		t.Fatal("started from a reply the worker never received")
	}
	h.api.push(contract.CheckinReply{Directives: []contract.Directive{d}}, contract.CheckinReply{Directives: []contract.Directive{d}})
	h.cycle()
	h.until(h.phase(ref1, contract.PhaseRunning), false)
	h.cycle() // force a check-in after the supervisor starts
	p := h.runner.proc(0)
	p.mu.Lock()
	p.started = h.clock.Now()
	p.mu.Unlock()
	h.clock.Advance(4 * time.Second)
	h.cycle() // first report after the main command starts
	if n := h.runner.count(); n != 1 {
		t.Fatalf("started %d times", n)
	}
	if r, ok := h.report(ref1); !ok || !r.Started || r.RunBeforeReport != 4*time.Second {
		t.Fatalf("running attempt not reported: %+v", r)
	}
	spec := h.runner.spec(0)
	want := []string{shared, model}
	slices.Sort(want)
	if !slices.Equal(spec.InputPaths, want) {
		t.Fatalf("launch did not grant the verified staged inputs: %v", spec.InputPaths)
	}
	if err := os.WriteFile(filepath.Join(spec.Dirs.Work, "r.txt"), []byte("hi\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	h.runner.proc(0).exit(contract.Exit{Code: 0})
	h.until(func() bool { _, ok := h.api.result(); return ok }, false)
	res, _ := h.api.result()
	if !res.Success || res.Outcome != contract.OutcomeAccepted || res.Outputs["r.txt"].SizeBytes != 3 || !res.Released || res.Session != h.w.session {
		t.Fatalf("result: %+v", res)
	}
	h.api.push(contract.CheckinReply{Directives: []contract.Directive{{Ref: ref1, Action: contract.ActRelease}}})
	h.cycle()
	h.untilReleased(ref1, false)
	h.cycle() // reports released once
	if r, ok := h.report(ref1); !ok || r.Phase != contract.PhaseReleased {
		t.Fatalf("released attempt not reported: %+v", r)
	}
	if _, err := os.Stat(spec.Dirs.Root); !os.IsNotExist(err) {
		t.Fatal("attempt folder not cleaned")
	}
	h.cycle()
	if _, ok := h.report(ref1); ok {
		t.Fatal("acknowledged release still reported")
	}
}

// A queue that forgot this machine (it left while gone) gets its
// inventory again, and the worker carries on checking in.
func TestForgottenMachineSendsInventoryAgain(t *testing.T) {
	h := newHarness(t)
	h.cycle()
	h.cycle()
	h.api.mu.Lock()
	if last := h.api.checkins[len(h.api.checkins)-1]; last.Inventory != nil {
		t.Fatal("inventory sent on every check-in")
	}
	h.api.forgot = true
	h.api.mu.Unlock()
	h.cycle() // refused: machine_unknown
	h.cycle()
	h.api.mu.Lock()
	defer h.api.mu.Unlock()
	if last := h.api.checkins[len(h.api.checkins)-1]; last.Inventory == nil || h.api.forgot {
		t.Fatalf("after machine_unknown the worker did not introduce itself again: %+v", last)
	}
}

type inventoryChangeAPI struct {
	*fakeAPI
	change func()
}

func (f *inventoryChangeAPI) Checkin(ctx context.Context, c contract.Checkin) (contract.CheckinReply, error) {
	if f.change != nil {
		f.change()
		f.change = nil
	}
	return f.fakeAPI.Checkin(ctx, c)
}

func TestCheckinResendsInventoryChangedBeforeAcknowledgment(t *testing.T) {
	h := newHarness(t)
	h.w.cfg.API = &inventoryChangeAPI{fakeAPI: h.api, change: func() {
		h.w.mu.Lock()
		h.w.inventory.WorkerService, h.w.sentInv = "pending", false
		h.w.mu.Unlock()
	}}
	h.cycle()
	h.cycle()
	if got := h.api.last().Inventory; got == nil || got.WorkerService != "pending" {
		t.Fatalf("check-in omitted the newer worker service inventory: %+v", got)
	}
	h.cycle()
	if h.api.last().Inventory != nil {
		t.Fatal("resending inventory after the new report was acknowledged")
	}
}

type failedInstaller struct {
	contract.Runner
	output string
	err    error
	proc   contract.Process
}

func (f failedInstaller) Start(_ context.Context, spec contract.ProcessSpec) (contract.Process, error) {
	_, _ = io.WriteString(spec.Logs, f.output)
	return f.proc, f.err
}

func TestRefusedBuildSendsOnlyPublicFindingFirst(t *testing.T) {
	h := newHarness(t)
	h.w.cfg.Envs = env.New(t.TempDir(), nil, failedInstaller{
		output: "Hash mismatch: private installer output\n", err: errors.New("private installer error"),
	})
	h.api.push(contract.CheckinReply{Directives: []contract.Directive{start(ref1, func(l *contract.Launch) {
		l.Variant.Environment = &contract.EnvironmentRecipe{Build: []string{"/fixture-installer"}}
	})}})
	h.cycle()
	h.until(h.phase(ref1, contract.PhaseRefused), false)
	h.api.mu.Lock()
	logs := strings.Join(h.api.logs, "")
	h.api.mu.Unlock()
	if !strings.Contains(logs, "mycelium: launch refused (hash_mismatch): a dependency hash did not match the lock\n") ||
		strings.Contains(logs, "private installer") {
		t.Fatalf("logs at the refusal: %q", logs)
	}
	h.cycle()
	report, _ := h.report(ref1)
	if report.Cause == nil || report.Cause.Code != contract.CauseEnvironmentBuildFailed ||
		report.Cause.DetailCode != contract.BuildDiagnosticHashMismatch {
		t.Fatalf("refusal did not carry the finding: %+v", report)
	}
}

func TestRefusedBuildKeepsInstallerTailInJobLogs(t *testing.T) {
	const output = "Hash mismatch: private installer output\n"
	for _, mode := range []string{"", "none"} {
		t.Run("logs="+mode, func(t *testing.T) {
			h := newHarness(t)
			p := newProc(ref1, contract.AttemptDirs{}, h.ev)
			p.exit(contract.Exit{Code: 17})
			h.w.cfg.Envs = env.New(t.TempDir(), nil, failedInstaller{proc: p, output: output})
			h.api.push(contract.CheckinReply{Directives: []contract.Directive{start(ref1, func(l *contract.Launch) {
				l.Logs = mode
				l.Variant.Environment = &contract.EnvironmentRecipe{Build: []string{"/fixture-installer"}}
			})}})
			h.cycle()
			h.until(h.phase(ref1, contract.PhaseRefused), false)
			h.cycle()
			report, _ := h.report(ref1)
			want := contract.BuildDiagnosticReason(contract.BuildDiagnosticHashMismatch) + " (exit 17)"
			if report.Cause == nil || report.Cause.Reason != want {
				t.Fatalf("expected fixed finding and numeric exit, got %+v", report.Cause)
			}
			h.api.mu.Lock()
			logs := strings.Join(h.api.logs, "")
			h.api.mu.Unlock()
			if strings.Contains(logs, output) != (mode != "none") {
				t.Fatalf("wrong installer tail for logs=%q: %q", mode, logs)
			}
		})
	}
}

func TestPrivateBuildWithdrawsBrokenIsolation(t *testing.T) {
	h := newHarness(t)
	q, err := core.Open(core.Config{
		DB: filepath.Join(t.TempDir(), "queue.db"), Clock: h.clock, Planner: pour.New(),
		Register: env.Register,
		Variants: func(contract.Spec, *contract.Extension) ([]contract.Variant, error) {
			return []contract.Variant{{
				Target: contract.ExecutionTarget{OS: "linux", Arch: "amd64", Platform: "cpu"}, CPUCores: 1,
				Environment: &contract.EnvironmentRecipe{
					Key: "ordinary", ImageKey: "isolated", Binary: "check",
					Files: map[string][]byte{"extension/check": []byte("fixture")},
				},
			}}, nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		h.stop()
		h.w.wg.Wait()
		q.Close()
	})
	w := h.w
	w.cfg.API = q
	w.inventory.StorageRole, w.inventory.RAMBytes = contract.NoRetainedData, 16<<30
	w.isolatesBuilds, w.wheelViewsProven, w.shieldsWheelCache = true, true, true
	h.prober.set(func(s *contract.Sample) {
		s.FreeCPUs = 8
		s.Pools = []contract.Pool{{Name: "ram", CapacityBytes: 16 << 30, FreeBytes: 12 << 30}}
	})
	// The worker advertised isolation, but the runtime is now unavailable.
	w.cfg.Envs = env.New(t.TempDir(), nil, h.runner)
	h.cycle()
	j, err := q.Submit(h.ctx, contract.SubmitRequest{Spec: contract.Spec{
		Name: "source", Project: "fixture", Run: contract.RunSpec{Command: []string{"run"}},
	}})
	if err != nil {
		t.Fatal(err)
	}
	grant := func(number int) contract.Launch {
		t.Helper()
		ref := contract.AttemptRef{Job: j.ID, Attempt: number}
		h.until(func() bool {
			if err := q.Tick(h.ctx); err != nil {
				t.Fatal(err)
			}
			return !h.gone(ref)()
		}, false)
		w.mu.Lock()
		defer w.mu.Unlock()
		return w.attempts[ref].launch
	}
	if first := grant(1); !first.NoRetainedData || !first.Variant.UsesIsolatedImages() {
		t.Fatal("expected an isolated foreground build")
	}
	next := grant(2)
	if next.Variant.UsesIsolatedImages() {
		t.Fatalf("queue re-granted broken isolation: %+v", next.Variant.Environment)
	}
	h.until(h.phase(next.Ref, contract.PhaseRunning), false)
	if got, err := q.Job(h.ctx, j.ID); err != nil || got.Losses != 0 || got.InfrastructureRetries != 0 {
		t.Fatalf("lost capability charged the job: losses=%d retries=%d err=%v", got.Losses, got.InfrastructureRetries, err)
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.inventory.IsolatedEnvironmentBuilds != "worker has no isolated build runtime" || !w.inventory.WheelImages {
		t.Fatalf("expected only the failed capability to be withdrawn: %+v", w.inventory)
	}
}

func TestRefusedBuildWaitsForHostHeadroom(t *testing.T) {
	for _, resource := range []string{"disk", "memory"} {
		t.Run(resource, func(t *testing.T) {
			h := newHarness(t)
			runner := failedInstaller{err: fmt.Errorf("private installer path: %w", syscall.ENOSPC)}
			if resource == "memory" {
				p := newProc(ref1, contract.AttemptDirs{}, h.ev)
				p.exit(contract.Exit{Code: 137, Signaled: true, OOM: true})
				runner = failedInstaller{proc: p}
			}
			h.w.cfg.Envs = env.New(t.TempDir(), nil, runner)
			h.api.push(contract.CheckinReply{Directives: []contract.Directive{start(ref1, func(l *contract.Launch) {
				l.Variant.Environment = &contract.EnvironmentRecipe{Build: []string{"/fixture-installer"}}
			})}})
			h.cycle()
			h.until(h.phase(ref1, contract.PhaseRefused), false)
			h.cycle()
			report, _ := h.report(ref1)
			if report.Cause == nil || report.Cause.Code != resource+"_headroom" || report.Cause.Operation != "environment" {
				t.Fatalf("resource refusal does not report a headroom wait: %+v", report.Cause)
			}
			h.api.mu.Lock()
			logs := strings.Join(h.api.logs, "")
			h.api.mu.Unlock()
			if !strings.Contains(logs, report.Cause.Reason) || strings.Contains(logs, "private installer path") {
				t.Fatalf("headroom refusal log %q", logs)
			}
		})
	}
}

func TestCheckOnlyHostRefusalWaitsForHeadroom(t *testing.T) {
	h := newHarness(t)
	cause := contract.Cause{Operation: "launch", Class: "host", Code: contract.CauseMemoryHeadroom, Reason: "waiting for RAM"}
	h.w.cfg.Envs = env.New(t.TempDir(), nil, failedInstaller{err: &contract.CauseError{Cause: cause}})
	h.api.push(contract.CheckinReply{Directives: []contract.Directive{start(ref1, func(l *contract.Launch) {
		l.Check, l.CheckOnly = true, true
		l.Variant.Environment = &contract.EnvironmentRecipe{Binary: "check", Files: map[string][]byte{"extension/check": []byte("fixture")}}
		l.Extension = &contract.Extension{Name: "fixture", Digest: strings.Repeat("a", 64), Variants: []contract.ExtensionVariant{{
			Target: l.Variant.Target, Check: []string{"check"},
			Execution: contract.ExecutionSpec{Main: contract.ExecutionMember{Command: []string{"run"}}},
			Baselines: map[string]contract.ExtensionBaseline{"extension:fixture": {Input: "in", Output: "out", Measure: "exact"}},
		}}}
	})}})
	h.cycle()
	h.until(func() bool {
		_, delivered := h.api.result()
		return delivered || h.phase(ref1, contract.PhaseRefused)()
	}, false)
	h.cycle()
	report, _ := h.report(ref1)
	if got, delivered := h.api.result(); delivered || report.Cause == nil || report.Cause.Code != cause.Code {
		t.Fatalf("host refusal became a check verdict: result %+v, report %+v", got, report.Cause)
	}
}

type processCapacityRunner struct {
	*fakeRunner
	cause     string
	calls     atomic.Int64
	available atomic.Bool
}

func (r *processCapacityRunner) Start(ctx context.Context, spec contract.ProcessSpec) (contract.Process, error) {
	r.calls.Add(1)
	if !r.available.Load() {
		return nil, &contract.CauseError{Cause: contract.Cause{
			Operation: "launch", Class: "host", Code: r.cause,
			Reason: "waiting for supervisor capacity",
		}}
	}
	return r.fakeRunner.Start(ctx, spec)
}

func TestLaunchWaitsForSupervisor(t *testing.T) {
	for _, cause := range []string{contract.CauseProcessCapacity, contract.CauseDescriptorCapacity, contract.CauseSupervisorExecutableBusy} {
		t.Run(cause, func(t *testing.T) {
			h := newHarness(t)
			runner := &processCapacityRunner{fakeRunner: h.runner, cause: cause}
			h.w.cfg.Runner = runner
			h.api.push(contract.CheckinReply{Directives: []contract.Directive{start(ref1)}})
			h.cycle()
			h.until(func() bool { return runner.calls.Load() >= 2 }, true)
			h.clock.Advance(time.Hour)
			h.until(func() bool { return runner.calls.Load() >= 3 }, true)
			h.cycle()
			report, ok := h.report(ref1)
			if !ok || report.Phase != contract.PhaseStaging || report.Cause != nil {
				t.Fatalf("capacity wait settled the old grant: %+v", report)
			}
			runner.available.Store(true)
			h.until(h.phase(ref1, contract.PhaseRunning), true)
			if runner.count() != 1 || runner.proc(0).Custody().Ref != ref1 {
				t.Fatal("capacity recovery did not run exactly once on the original grant")
			}
		})
	}
}

func TestLaunchCapacityWaitHonorsStartDeadline(t *testing.T) {
	h := newHarness(t)
	runner := &processCapacityRunner{fakeRunner: h.runner, cause: contract.CauseProcessCapacity}
	h.w.cfg.Runner = runner
	startBy := h.clock.Now().Add(time.Second)
	h.api.push(contract.CheckinReply{Directives: []contract.Directive{start(ref1, func(l *contract.Launch) {
		l.StartBy = &startBy
	})}})
	h.cycle()
	h.until(h.phase(ref1, contract.PhaseRefused), false)
	h.cycle()
	report, ok := h.report(ref1)
	if !ok || report.Cause == nil || report.Cause.Code != startDeadlineExceeded.Cause.Code || runner.calls.Load() != 1 {
		t.Fatalf("capacity wait ignored the owner deadline: %+v, start calls %d", report, runner.calls.Load())
	}
}

func TestLaunchHeadroomBeforeAndAfterCustody(t *testing.T) {
	disk := &contract.Cause{Operation: "launch", Class: "host", Code: contract.CauseDiskHeadroom, Reason: "the worker ran out of disk space during launch"}
	for _, tc := range []struct {
		name    string
		err     error
		exit    contract.Exit
		started bool
		want    string
	}{
		{name: "overlay space", err: syscall.ENOSPC, want: contract.CauseDiskHeadroom},
		{name: "quota", err: syscall.EDQUOT, want: contract.CauseDiskHeadroom},
		{name: "allocation", err: syscall.ENOMEM, want: contract.CauseMemoryHeadroom},
		{name: "supervisor space", exit: contract.Exit{Code: 125, DiskFull: true}, want: contract.CauseDiskHeadroom},
		{name: "typed supervisor space", exit: contract.Exit{Code: 125, DiskFull: true, Cause: disk}, want: contract.CauseDiskHeadroom},
		{name: "startup oom", exit: contract.Exit{Code: 137, OOM: true}, want: contract.CauseMemoryHeadroom},
		{name: "host oom after main started", exit: contract.Exit{Code: 137, OOM: true, RAMPeak: 2 << 30}, started: true, want: contract.CauseMemoryHeadroom},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newHarness(t)
			h.runner.waiting = !tc.started
			if tc.err != nil {
				h.w.cfg.Runner = failedInstaller{err: fmt.Errorf("private setup: %w", tc.err)}
			}
			h.api.push(contract.CheckinReply{Directives: []contract.Directive{start(ref1)}})
			h.cycle()
			var cause *contract.Cause
			if tc.err != nil {
				h.until(h.phase(ref1, contract.PhaseRefused), false)
				h.cycle()
				report, _ := h.report(ref1)
				cause = report.Cause
				if tc.want == contract.CauseMemoryHeadroom && (report.Refused == nil || report.Refused.At.IsZero()) {
					t.Fatalf("worker omitted the allocation-time RAM reading: %+v", report)
				}
				h.api.mu.Lock()
				logs := strings.Join(h.api.logs, "")
				h.api.mu.Unlock()
				if strings.Contains(logs, "private setup") || !strings.Contains(logs, tc.want) {
					t.Fatalf("headroom refusal log %q", logs)
				}
			} else {
				h.until(h.phase(ref1, contract.PhaseRunning), false)
				select {
				case <-h.w.sampleWake: // consume the ordinary request at process start
				default:
					t.Fatal("process start did not request a sample")
				}
				if tc.exit.Cause == nil {
					tc.exit.Cause = &contract.Cause{Operation: "launch", Class: "host", Code: "supervisor_failed"}
				}
				h.runner.proc(0).exit(tc.exit)
				h.until(func() bool { _, ok := h.api.result(); return ok }, false)
				result, _ := h.api.result()
				if tc.want == contract.CauseMemoryHeadroom && (result.Refused == nil || result.Refused.At.IsZero()) {
					t.Fatalf("worker omitted the exit-time RAM reading: %+v", result)
				}
				if result.Outcome != contract.OutcomeHostFault || (result.StartedAt != nil) != tc.started {
					t.Fatalf("host pressure charged to the command or wrong start time: %+v", result)
				}
				if tc.exit.OOM {
					peak := result.Peaks["ram"]
					if !peak.Killed || peak.Bytes != tc.exit.RAMPeak || peak.Expected != 1<<30 || peak.OverE != (peak.Bytes > peak.Expected) {
						t.Fatalf("host OOM lost kernel evidence: %+v", peak)
					}
				}
				cause = result.Cause
			}
			if cause == nil || cause.Operation != "launch" || cause.Class != "host" || cause.Code != tc.want ||
				cause.Reason == "" || strings.Contains(cause.Reason, "private") {
				t.Fatalf("launch finding: %+v", cause)
			}
			if original := tc.exit.Cause; original != nil && original.Code == tc.want && *cause != *original {
				t.Fatalf("legacy flag replaced the typed supervisor cause: %+v", cause)
			}
			select {
			case <-h.w.sampleWake:
			default:
				t.Fatal("launch pressure did not request a fresh sample")
			}
		})
	}
}

func TestDiskRefusalKeepsReadingAcrossRecovery(t *testing.T) {
	h := newHarness(t)
	refusedAt := h.clock.Now()
	h.prober.set(func(s *contract.Sample) {
		s.Disk = []contract.DiskVolume{{ID: "worker", StateRoot: true}}
	})
	h.w.cfg.Runner = failedInstaller{err: syscall.ENOSPC}
	h.api.push(contract.CheckinReply{Directives: []contract.Directive{start(ref1)}})
	h.cycle()
	h.until(h.phase(ref1, contract.PhaseRefused), false)
	h.clock.Advance(time.Second)
	h.prober.set(func(s *contract.Sample) {
		s.Disk = []contract.DiskVolume{{ID: "worker", StateRoot: true, RoomBytes: 12 << 30}}
	})
	h.cycle()
	report, _ := h.report(ref1)
	if disk := report.Refused; disk == nil || !disk.At.Equal(refusedAt) || len(disk.Room) != 1 || disk.Room["worker"] != 0 {
		t.Fatalf("disk refusal used the recovered reading: %+v", disk)
	}
}

// A launch the worker can't make is reported refused with a cause and
// cleaned after the queue releases it.
func TestRefusedLaunchReportsCause(t *testing.T) {
	h := newHarness(t)
	h.w.cfg.Stager = fakeStager{err: errors.New("disk full")}
	h.api.push(contract.CheckinReply{Directives: []contract.Directive{start(ref1, func(l *contract.Launch) { l.SavesWhole = true })}})
	h.cycle()
	h.until(h.phase(ref1, contract.PhaseRefused), false)
	if h.freeSetups() != 2 {
		t.Fatal("attempt retained a setup permit")
	}
	h.cycle()
	r, _ := h.report(ref1)
	if r.Phase != contract.PhaseRefused || r.Cause == nil || r.Cause.Code != "staging_failed" || r.Started {
		t.Fatalf("report: %+v", r)
	}
	if strings.Contains(r.Cause.Code, "disk full") {
		t.Fatal("private error text in the public cause")
	}
	if logs := strings.Join(h.api.logs, ""); !strings.Contains(logs, "launch refused (staging_failed): disk full") {
		t.Fatalf("the owner's logs do not say why the launch was refused: %q", logs)
	} else if h.api.logsApart != int64(len(logs)) {
		t.Fatalf("%d of its %d bytes are told apart from what the job prints", h.api.logsApart, len(logs))
	}
	h.api.push(contract.CheckinReply{Directives: []contract.Directive{{Ref: ref1, Action: contract.ActRelease}}})
	h.cycle()
	h.untilReleased(ref1, false)
	if h.runner.count() != 0 {
		t.Fatal("a refused attempt ran")
	}

	// A refused ephemeral attempt deletes what it staged and says so.
	h = newHarness(t)
	h.w.cfg.Stager = fakeStager{err: errors.New("disk full")}
	h.api.push(contract.CheckinReply{Directives: []contract.Directive{start(ref1, func(l *contract.Launch) {
		l.WorkerData = contract.WorkerDataEphemeral
	})}})
	h.cycle()
	h.until(h.phase(ref1, contract.PhaseRefused), false)
	name, _ := attemptName(ref1)
	root := attemptDirs(h.root, name).Root
	if _, err := os.Stat(root); err != nil {
		t.Fatalf("staging made no tree: %v", err)
	}
	h.api.push(contract.CheckinReply{Directives: []contract.Directive{{Ref: ref1, Action: contract.ActRelease, ResultAccepted: true}}})
	h.cycle()
	h.until(h.phase(ref1, contract.PhaseReleased), false)
	h.cycle()
	if r, ok := h.report(ref1); !ok || r.Deletion == nil || !r.Deletion.Verified {
		t.Fatalf("refused ephemeral attempt sent no deletion receipt: %+v", r)
	}
	if _, err := os.Stat(root); !os.IsNotExist(err) {
		t.Fatalf("refused ephemeral tree remains: %v", err)
	}
}

// A device another live attempt holds is shared by the planner's rule
// (contract.SharesDevice): two grants that hold it in part both run, and a
// grant beside an attempt holding it whole, or one wanting it whole, is
// refused.
func TestDeviceSharingFollowsTheGrant(t *testing.T) {
	t.Run("physical device changed after delivery", func(t *testing.T) {
		w := &worker{inventory: contract.Inventory{Devices: []contract.Device{{ID: "fake:0", Identity: "replacement"}}}}
		a := &attempt{}
		a.launch.Devices = []string{"fake:0"}
		a.launch.DeviceIdentities = map[string]string{"fake:0": "original"}
		if _, cause := w.devicesFor(a); cause == nil || cause.Code != "device_unavailable" {
			t.Fatalf("remapped grant: %+v", cause)
		}
	})
	for _, c := range []struct {
		name              string
		first, again      bool // whole devices
		refused, draining bool
	}{
		{name: "both in part"},
		{name: "log drain after exit", draining: true},
		{name: "beside a whole holder", first: true, refused: true},
		{name: "wanting it whole", again: true, refused: true},
	} {
		t.Run(c.name, func(t *testing.T) {
			h := newHarness(t)
			ref2 := contract.AttemptRef{Job: "job-2", Attempt: 1}
			card := func(whole bool) func(*contract.Launch) {
				return func(l *contract.Launch) {
					l.Devices, l.WholeDevices = []string{"fake:0"}, whole
					l.Variant.Cards, l.Variant.Target.Platform = 1, "fake"
				}
			}
			h.api.push(contract.CheckinReply{Directives: []contract.Directive{start(ref1, card(c.first))}})
			h.cycle()
			h.until(h.phase(ref1, contract.PhaseRunning), false)
			var exitAt time.Time
			if c.draining {
				h.clock.Advance(time.Second)
				exitAt = h.clock.Now()
				proc := h.runner.proc(0)
				proc.mu.Lock()
				proc.treeExit = exitAt
				proc.mu.Unlock()
				h.clock.Advance(time.Second)
			}
			h.api.push(contract.CheckinReply{Directives: []contract.Directive{start(ref2, card(c.again))}})
			h.cycle()
			if !c.refused {
				h.until(h.phase(ref2, contract.PhaseRunning), false)
				h.clock.Advance(2 * time.Second)
				secondExit := h.clock.Now()
				proc := h.runner.proc(1)
				proc.mu.Lock()
				proc.treeExit = secondExit
				proc.mu.Unlock()
				h.clock.Advance(4 * time.Second)
				h.w.mu.Lock()
				h.w.applyLocked(contract.Sample{At: h.clock.Now(), Attempts: []contract.AttemptReading{{Ref: ref1}}}, 0)
				overlap := h.w.attempts[ref1].reading.DeviceOverlap
				h.w.mu.Unlock()
				if !c.draining && overlap != 2*time.Second {
					t.Errorf("live sample counted a draining peer: %v", overlap)
				}
				h.runner.proc(1).exit(contract.Exit{At: secondExit})
				h.until(func() bool { _, ok := h.api.result(); return ok }, false)
				h.clock.Advance(time.Second)
				h.runner.proc(0).exit(contract.Exit{At: exitAt})
				h.until(func() bool { result, ok := h.api.result(); return ok && result.Ref == ref1 }, false)
				h.api.mu.Lock()
				defer h.api.mu.Unlock()
				for _, result := range h.api.results {
					want := 2 * time.Second
					if c.draining {
						want = 0
						if result.Ref == ref1 && result.Run != time.Second {
							t.Errorf("log drain inflated run to %v", result.Run)
						}
					}
					if result.DeviceOverlap == nil || *result.DeviceOverlap != want {
						t.Fatalf("device overlap includes post-exit custody: %+v", result)
					}
				}
				return
			}
			h.until(h.phase(ref2, contract.PhaseRefused), false)
			h.cycle()
			if r, _ := h.report(ref2); r.Cause == nil || r.Cause.Code != "device_busy" {
				t.Fatalf("report: %+v", r)
			}
			if env := h.runner.spec(0).Env; env[contract.EnvGPUCount] != "1" || env[contract.EnvPlatform] != "fake" {
				t.Fatalf("device env: %v", env)
			}
		})
	}
}

// Round-7 blocking 2: the planner admits production onto a
// card a lower-tier attempt uses with room to spare, and the worker
// launches that exact grant. One 24 GiB card; the holder and production each
// have a measured 8 GiB card peak.
func TestPlannerSharedGrantLaunches(t *testing.T) {
	const gib = uint64(1) << 30
	target := contract.ExecutionTarget{OS: "linux", Arch: "amd64", Platform: "fake"}
	job := func(id, class string) contract.JobView {
		return contract.JobView{ID: id, Project: "p", Class: class, State: contract.StateQueued, Ready: true, Work: contract.WorkKey("w-" + id),
			Variants: []contract.Variant{{Target: target, Cards: 1, CPUCores: 2, FirstRunHost: 4 * gib, FirstRunDevice: 8 * gib}},
			Estimates: map[contract.RouteKey]contract.Estimate{{Variant: 0, Machine: "m"}: {Duration: time.Hour, Spread: time.Minute, Success: 1,
				Samples: 5, PeakHost: 4 * gib, PeakCard: 8 * gib, Cores: 2, SaveTime: contract.Unknown}}}
	}
	now := time.Unix(1_000_000, 0)
	low, prod := job("low", "experiment"), job("prod", "production")
	held := contract.RunningAttempt{Ref: contract.AttemptRef{Job: "low", Attempt: 1}, Machine: "m", Devices: []string{"fake:0"}, Cores: 2,
		Expected: map[string]uint64{"ram": 4 * gib, "fake:0": 8 * gib}, StartedAt: now.Add(-10 * time.Minute), Class: "experiment"}
	low.State, low.Running = contract.StateRunning, &held
	m := contract.MachineView{ID: "m", Session: "s", Role: "node", Fresh: true, Lending: true, Running: []contract.RunningAttempt{held},
		Inventory: contract.Inventory{Kind: contract.MachineKind{OS: "linux", Arch: "amd64", Platforms: []string{"cpu", "fake"}, MemoryLayout: "discrete"},
			LogicalCPUs: 8, RAMBytes: 64 * gib, Chassis: "server", Devices: []contract.Device{{ID: "fake:0", Platform: "fake", MemoryBytes: 24 * gib}}},
		Sample: contract.Sample{At: now, FreeCPUs: 6,
			Pools:    []contract.Pool{{Name: "ram", CapacityBytes: 64 * gib, FreeBytes: 60 * gib}, {Name: "fake:0", CapacityBytes: 24 * gib, FreeBytes: 16 * gib}},
			Disk:     []contract.DiskVolume{{ID: "root", TotalBytes: 1000 * gib, FreeBytes: 500 * gib, RoomBytes: 460 * gib, LentBytes: 960 * gib}},
			Attempts: []contract.AttemptReading{{Ref: held.Ref, Footprint: held.Expected, HighWater: held.Expected, Clean: true}}}}
	p := pour.New().Plan(contract.Snapshot{Now: now, Machines: []contract.MachineView{m}, Jobs: []contract.JobView{low, prod}})
	if len(p.Starts) != 1 || p.Starts[0].Job != "prod" || len(p.Stops) != 0 {
		t.Fatalf("starts %+v, stops %+v, reasons %+v", p.Starts, p.Stops, p.Reasons)
	}
	st := p.Starts[0]
	grant := func(devices []string, whole bool) func(*contract.Launch) {
		return func(l *contract.Launch) {
			l.Devices, l.WholeDevices, l.Class = devices, whole, "production"
			l.Variant.Cards, l.Variant.Target.Platform = 1, "fake"
		}
	}
	h := newHarness(t)
	ref2 := contract.AttemptRef{Job: "prod", Attempt: 1}
	h.api.push(contract.CheckinReply{Directives: []contract.Directive{start(ref1, grant(held.Devices, held.Whole))}})
	h.cycle()
	h.until(h.phase(ref1, contract.PhaseRunning), false)
	h.api.push(contract.CheckinReply{Directives: []contract.Directive{start(ref2, grant(st.Devices, st.Whole))}})
	h.cycle()
	h.until(func() bool { return h.phase(ref2, contract.PhaseRunning)() || h.phase(ref2, contract.PhaseRefused)() }, false)
	if h.phase(ref2, contract.PhaseRefused)() {
		t.Fatal("the worker refused the planner's grant")
	}
}

// A stop with save terminates, the job saves and exits, the final
// generation is published after exit and before the result, and the
// attempt ends planned with no retry charged.
func TestStopWithSavePublishesFinalAfterExit(t *testing.T) {
	h := newHarness(t)
	h.api.push(contract.CheckinReply{Directives: []contract.Directive{start(ref1, resumable)}})
	h.cycle()
	h.until(h.phase(ref1, contract.PhaseRunning), false)
	h.api.push(contract.CheckinReply{Directives: []contract.Directive{{Ref: ref1, Action: contract.ActStop, Save: true, Grace: time.Minute, Cause: contract.StopPreempt}}})
	h.cycle()
	p := h.runner.proc(0)
	if term, killed, _ := p.state(); term != 1 || killed != 0 {
		t.Fatalf("terminate %d kill %d", term, killed)
	}
	h.cycle()
	if r, _ := h.report(ref1); r.Phase != contract.PhaseSaving {
		t.Fatalf("phase %s", r.Phase)
	}
	p.exit(contract.Exit{Code: 0})
	h.until(func() bool { _, ok := h.api.result(); return ok }, false)
	res, _ := h.api.result()
	if res.Outcome != contract.OutcomePlanned || res.Success || res.Cause.Code != string(contract.StopPreempt) {
		t.Fatalf("result: %+v", res)
	}
	got := h.ev.all()
	if want := []string{"start", "exit", "final", "complete"}; !slices.Equal(got, want) {
		t.Fatalf("order %v, want %v", got, want)
	}
}

func TestFirstCheckpointStopKeepsProgressAndWaitsForExit(t *testing.T) {
	for _, test := range []struct {
		name     string
		progress bool
		wait     bool
		hashOnly bool
		cap      time.Duration
		xpu      bool
	}{
		{name: "41 GiB save keeps progressing", progress: true},
		{name: "wait for safe point before writing", wait: true},
		{name: "older helper hashes without a progress file", hashOnly: true},
		{name: "author cap expires during progress", progress: true, cap: 10 * time.Second},
		{name: "XPU stays cooperative", cap: 10 * time.Second, xpu: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				h := newHarness(t)
				h.api.push(contract.CheckinReply{Directives: []contract.Directive{start(ref1, resumable, func(l *contract.Launch) {
					l.CheckpointGrace = test.cap
					if test.xpu {
						l.Variant.Target.Platform, l.Variant.Cards = "xpu", 1
					}
				})}})
				h.cycle()
				h.until(h.phase(ref1, contract.PhaseRunning), false)
				p := h.runner.proc(0)
				hold := make(chan struct{})
				released := sync.OnceFunc(func() { close(hold) })
				defer func() {
					released()
					p.exit(contract.Exit{})
					synctest.Wait()
				}()
				p.mu.Lock()
				p.killHold = hold
				p.mu.Unlock()
				h.api.push(contract.CheckinReply{Directives: []contract.Directive{{
					Ref: ref1, Action: contract.ActStop, Save: true, Grace: contract.FirstSaveGrace, Cause: contract.StopPause,
				}}})
				h.cycle()
				synctest.Wait()

				if test.wait || test.hashOnly {
					dir := filepath.Join(h.runner.spec(0).Dirs.Checkpoint, "generation-1")
					if err := os.MkdirAll(dir, 0o700); err != nil {
						t.Fatal(err)
					}
					path := filepath.Join(dir, "model.pt")
					if test.hashOnly {
						if err := os.WriteFile(path, nil, 0o600); err != nil {
							t.Fatal(err)
						}
						if err := os.Truncate(path, 41<<30); err != nil {
							t.Fatal(err)
						}
					}
					period := h.w.currentPeriod()
					for i := 1; i <= 6; i++ {
						if test.hashOnly {
							h.prober.set(func(s *contract.Sample) {
								s.Attempts = []contract.AttemptReading{{Ref: ref1, CPUSeconds: float64(i), Clean: true}}
							})
						}
						h.clock.Advance(period)
						synctest.Wait()
						h.cycle()
						if report, _ := h.report(ref1); report.Phase != contract.PhaseSaving {
							t.Fatalf("custody lost before save finished: %s", report.Phase)
						}
						if _, killed, _ := p.state(); killed != 0 {
							t.Fatal("save killed without a checkpoint file update")
						}
					}
					if test.wait {
						if err := os.WriteFile(path, []byte("checkpoint"), 0o600); err != nil {
							t.Fatal(err)
						}
					}
				} else if test.progress {
					dir := filepath.Join(h.runner.spec(0).Dirs.Checkpoint, "generation-1")
					if err := os.MkdirAll(dir, 0o700); err != nil {
						t.Fatal(err)
					}
					path := filepath.Join(dir, "model.pt")
					if err := os.WriteFile(path, nil, 0o600); err != nil {
						t.Fatal(err)
					}
					// Model writes and hashing past the original first-save allowance.
					period := h.w.currentPeriod()
					steps := int((16 * time.Minute) / period)
					if test.cap > 0 {
						steps = int(test.cap / period)
					}
					for i := 1; i <= steps; i++ {
						if i <= steps/2 {
							if err := os.Truncate(path, int64(i)*(41<<30)/int64(steps/2)); err != nil {
								t.Fatal(err)
							}
						} else {
							// File size is constant once writes end. Hashing is
							// separately measurable during final publication.
							writeJSONFile(t, filepath.Join(filepath.Dir(dir), ".myce-checkpoint-progress.json"), map[string]int64{
								"generation": 1, "hashed": int64(i-steps/2) * (41 << 30) / int64(steps-steps/2),
							})
						}
						h.clock.Advance(period)
						synctest.Wait()
						if _, killed, _ := p.state(); killed != 0 && i < steps {
							t.Fatalf("killed with advancing bytes at step %d", i)
						}
					}
				} else {
					h.clock.Advance(test.cap)
					synctest.Wait()
				}

				if test.progress && test.cap == 0 {
					// A legacy queue's timer can escalate this pause after the
					// original grace even though the save is making progress.
					h.api.push(contract.CheckinReply{Directives: []contract.Directive{{
						Ref: ref1, Action: contract.ActKill, Cause: contract.StopPause,
					}}})
					h.cycle()
					synctest.Wait()
				}
				term, killed, _ := p.state()
				if test.xpu || test.cap == 0 {
					if term != 1 || killed != 0 {
						t.Fatalf("cooperative save: TERM=%d KILL=%d", term, killed)
					}
					p.exit(contract.Exit{Code: 0})
				} else {
					if term != 1 || killed != 1 {
						t.Fatalf("reclaim: TERM=%d KILL=%d", term, killed)
					}
					h.cycle()
					if r, _ := h.report(ref1); r.Phase != contract.PhaseSaving {
						t.Fatalf("capacity released before exact exit: %s", r.Phase)
					}
				}
				released()
				h.until(func() bool { _, ok := h.api.result(); return ok }, false)
				if result, _ := h.api.result(); result.Outcome != contract.OutcomePlanned {
					t.Fatalf("result: %+v", result)
				}
			})
		})
	}
}

func TestCheckpointStopReclaimsInactiveSave(t *testing.T) {
	for _, tc := range []struct {
		name            string
		allowance       time.Duration
		wireGrace       time.Duration
		measured        time.Duration
		partial         bool
		malformedMarker bool
	}{
		{name: "ignored TERM while still training", allowance: contract.FirstSaveGrace},
		{name: "malformed checkpoint marker", allowance: contract.FirstSaveGrace, malformedMarker: true},
		{name: "partial save stops advancing", allowance: 45 * time.Second, wireGrace: 45 * time.Second, measured: 40 * time.Second, partial: true},
		{name: "local stop uses measured save time", allowance: time.Minute, measured: 30 * time.Second, partial: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				h := newHarness(t)
				h.api.push(contract.CheckinReply{Directives: []contract.Directive{
					start(ref1, resumable, func(l *contract.Launch) { l.SaveTime = tc.measured }),
				}})
				h.cycle()
				h.until(h.phase(ref1, contract.PhaseRunning), false)
				p := h.runner.proc(0)
				hold := make(chan struct{})
				release := sync.OnceFunc(func() { close(hold) })
				defer func() {
					release()
					p.exit(contract.Exit{})
					synctest.Wait()
				}()
				p.mu.Lock()
				p.killHold = hold
				p.mu.Unlock()
				checkpoint := h.runner.spec(0).Dirs.Checkpoint
				var old marker
				old.Myce.Generation = 3
				markerPath := filepath.Join(checkpoint, contract.CheckpointMarker)
				writeJSONFile(t, markerPath, old)

				h.api.push(contract.CheckinReply{Directives: []contract.Directive{{
					Ref: ref1, Action: contract.ActStop, Save: true, Grace: tc.wireGrace, Cause: contract.StopPause,
				}}})
				h.cycle()
				synctest.Wait()
				h.cycle()
				if r, _ := h.report(ref1); r.SaveProgress != (contract.SaveProgress{}) {
					t.Fatalf("pre-existing marker counted as save activity: %+v", r.SaveProgress)
				}

				if tc.partial {
					dir := filepath.Join(checkpoint, "generation-4")
					if err := os.MkdirAll(dir, 0o700); err != nil {
						t.Fatal(err)
					}
					if err := os.WriteFile(filepath.Join(dir, "model.pt"), []byte("partial"), 0o600); err != nil {
						t.Fatal(err)
					}
				} else if tc.malformedMarker {
					// Leave a truncated marker for the scans at halfway and
					// just before the original deadline.
					if err := os.WriteFile(markerPath, []byte("{"), 0o600); err != nil {
						t.Fatal(err)
					}
				} else {
					h.prober.set(func(s *contract.Sample) {
						s.Attempts = []contract.AttemptReading{{Ref: ref1, CPUSeconds: 60, Clean: true}}
					})
				}
				h.clock.Advance(tc.allowance / 2)
				synctest.Wait()
				h.cycle()
				if r, _ := h.report(ref1); tc.partial && r.SaveProgress.Written == 0 {
					t.Fatal("missing evidence of the partial save")
				}
				beforeDeadline := tc.allowance/2 - time.Nanosecond
				if tc.partial {
					beforeDeadline += tc.allowance / 2
				}
				h.clock.Advance(beforeDeadline)
				synctest.Wait()
				if term, killed, _ := p.state(); term != 1 || killed != 0 {
					t.Fatalf("save killed before its allowance expired: TERM=%d KILL=%d", term, killed)
				}
				h.clock.Advance(time.Nanosecond)
				synctest.Wait()
				if _, killed, _ := p.state(); killed != 1 {
					t.Fatalf("inactive save kept capacity after its allowance: KILL=%d", killed)
				}
				h.cycle()
				if r, _ := h.report(ref1); r.Phase != contract.PhaseSaving {
					t.Fatalf("capacity released before exact exit: %s", r.Phase)
				}
				if _, ok := h.api.result(); ok {
					t.Fatal("completion reported before exact exit")
				}
				release()
				h.until(func() bool { _, ok := h.api.result(); return ok }, false)
				if result, _ := h.api.result(); !result.Released {
					t.Fatal("completion did not confirm release after exact exit")
				}
			})
		})
	}
}

func TestQueueSaveStopsOutliveReleaseForecast(t *testing.T) {
	for _, tc := range []struct {
		name string
		cap  string
	}{
		{name: "pause"},
		{name: "leave", cap: "20m"},
	} {
		run := func(t *testing.T) {
			h := newHarness(t)
			w := h.w
			q, err := core.Open(core.Config{
				DB: filepath.Join(t.TempDir(), "queue.db"), Clock: h.clock, Planner: pour.New(),
				Variants: env.Variants, Register: env.Register,
			})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() {
				h.stop()
				w.wg.Wait()
				q.Close()
			})
			w.cfg.API = q
			h.prober.set(func(s *contract.Sample) {
				s.FreeCPUs = 8
				s.Pools = []contract.Pool{{Name: "ram", CapacityBytes: 16 << 30, FreeBytes: 12 << 30}}
			})
			h.cycle()
			j, err := q.Submit(h.ctx, contract.SubmitRequest{Spec: contract.Spec{
				Name: "train", Project: "fixture", Run: contract.RunSpec{Command: []string{"train"}},
				Resumable: true, CheckpointPolicy: "local_files", CheckpointGrace: tc.cap,
			}})
			if err != nil {
				t.Fatal(err)
			}
			machine := w.cfg.Node.Host
			ref := contract.AttemptRef{Job: j.ID, Attempt: 1}
			if err := q.Tick(h.ctx); err != nil {
				t.Fatal(err)
			}
			h.until(h.phase(ref, contract.PhaseRunning), false)
			h.cycle()

			p := h.runner.proc(0)
			hold := make(chan struct{})
			release := sync.OnceFunc(func() { close(hold) })
			defer p.exit(contract.Exit{})
			defer release()
			p.mu.Lock()
			p.killHold = hold
			p.mu.Unlock()
			switch tc.name {
			case "pause":
				_, err = q.Pause(h.ctx, j.ID, contract.PauseJobRequest{
					Reason: "hold", Yield: true, Project: "fixture", IfAttempt: &ref.Attempt,
				})
			case "leave":
				_, err = q.Leave(h.ctx, machine, false)
			}
			if err != nil {
				t.Fatal(err)
			}
			h.until(h.phase(ref, contract.PhaseSaving), false)
			graceStarted := h.clock.Now()
			// Let the save watcher establish its baseline before the first write.
			synctest.Wait()
			dir := filepath.Join(h.runner.spec(0).Dirs.Checkpoint, "generation-1")
			if err := os.MkdirAll(dir, 0o700); err != nil {
				t.Fatal(err)
			}
			path := filepath.Join(dir, "model.pt")
			if err := os.WriteFile(path, nil, 0o600); err != nil {
				t.Fatal(err)
			}
			// Keep checking in and writing past the queue's 15-minute forecast.
			for minute := int64(1); minute <= 19; minute++ {
				if err := os.Truncate(path, minute<<20); err != nil {
					t.Fatal(err)
				}
				h.clock.Advance(time.Minute)
				// Advancing the clock wakes the watcher but does not wait for it.
				synctest.Wait()
				h.cycle()
				if err := q.Tick(h.ctx); err != nil {
					t.Fatal(err)
				}
				h.cycle()
				w.mu.Lock()
				a := w.attempts[ref]
				saving := a != nil && a.phase == contract.PhaseSaving && !a.killing
				var written uint64
				if a != nil {
					written = a.saveProgress.Written
				}
				w.mu.Unlock()
				if !saving {
					t.Fatalf("worker stopped saving at minute %d", minute)
				}
				if want := uint64(minute) << 20; written != want {
					t.Fatalf("minute %d: observed %d checkpoint bytes, want %d", minute, written, want)
				}
			}

			if tc.cap != "" {
				h.clock.Advance(graceStarted.Add(20*time.Minute - time.Nanosecond).Sub(h.clock.Now()))
				synctest.Wait()
				if _, killed, _ := p.state(); killed != 0 {
					t.Fatalf("worker killed the save before the owner cap: KILL=%d", killed)
				}
				h.clock.Advance(time.Nanosecond)
				synctest.Wait()
				if _, killed, _ := p.state(); killed != 1 {
					t.Fatalf("worker did not enforce the owner cap: KILL=%d", killed)
				}
			}
			h.cycle()
			held, err := q.HostState(h.ctx, machine)
			if err != nil || !slices.Contains(held.Running, ref) {
				t.Fatalf("queue lost custody before exact exit: %+v, %v", held, err)
			}
			if tc.cap == "" {
				p.exit(contract.Exit{})
			}
			release()
			h.until(h.gone(ref), false)
			held, err = q.HostState(h.ctx, machine)
			if err != nil || slices.Contains(held.Running, ref) {
				t.Fatalf("queue still holds released attempt: %+v, %v", held, err)
			}
		}
		t.Run(tc.name, func(t *testing.T) { synctest.Test(t, run) })
	}
}

func TestDisposableShutdownDuringStart(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t)
		h.w.cfg.Disposable = true
		h.runner.recorded, h.runner.proceed = make(chan struct{}), make(chan struct{})
		h.api.push(contract.CheckinReply{Directives: []contract.Directive{start(ref1)}})
		h.cycle()
		<-h.runner.recorded
		h.stop()
		close(h.runner.proceed)
		synctest.Wait()

		p := h.runner.proc(0)
		defer p.exit(contract.Exit{})
		if term, kill, _ := p.state(); term != 1 || kill != 0 {
			t.Fatalf("start raced shutdown: terminate=%d kill=%d", term, kill)
		}
		// The fake ignores TERM. Worker cancellation must leave the grace timer armed.
		h.clock.Advance(10 * time.Second)
		synctest.Wait()
		if _, kill, _ := p.state(); kill != 1 {
			t.Fatalf("after grace: kill=%d", kill)
		}
		h.w.wg.Wait()
	})
}

func TestNonSavingPreemptionHonorsGrace(t *testing.T) {
	h := newHarness(t)
	h.api.push(contract.CheckinReply{Directives: []contract.Directive{start(ref1, func(l *contract.Launch) {
		l.Class = "interactive"
	})}})
	h.cycle()
	h.until(h.phase(ref1, contract.PhaseRunning), false)
	const grace = 10 * time.Second
	h.api.push(contract.CheckinReply{Directives: []contract.Directive{{
		Ref: ref1, Action: contract.ActStop, Grace: grace, Cause: contract.StopPreempt,
	}}})
	h.cycle()
	p := h.runner.proc(0)
	if term, kill, _ := p.state(); term != 1 || kill != 0 {
		t.Fatalf("after the stop directive: terminate=%d kill=%d", term, kill)
	}
	h.clock.Advance(grace - time.Nanosecond)
	if _, kill, _ := p.state(); kill != 0 {
		t.Fatal("killed before grace elapsed")
	}
	h.clock.Advance(time.Nanosecond)
	h.until(func() bool { _, kill, _ := p.state(); return kill == 1 }, false)
}

func TestUnknownDirectiveAction(t *testing.T) {
	const grace = 10 * time.Second
	h := newHarness(t)
	h.api.push(contract.CheckinReply{Directives: []contract.Directive{start(ref1, resumable, func(l *contract.Launch) {
		l.CheckpointGrace, l.SaveTime = grace, time.Minute
	})}})
	h.cycle()
	h.until(h.phase(ref1, contract.PhaseRunning), false)
	p := h.runner.proc(0)

	d := contract.Directive{Ref: ref1, Action: "future_action", Save: true, Cause: contract.StopPreempt}
	h.api.push(contract.CheckinReply{Directives: []contract.Directive{d}})
	h.cycle()
	if term, kill, _ := p.state(); term != 0 || kill != 0 {
		t.Fatalf("an unsupported action stopped the attempt: terminate=%d kill=%d", term, kill)
	}
}

// Cancellation wins over an earlier planned stop.
func TestCancelWinsOverStop(t *testing.T) {
	h := newHarness(t)
	h.api.push(contract.CheckinReply{Directives: []contract.Directive{start(ref1)}})
	h.cycle()
	h.until(h.phase(ref1, contract.PhaseRunning), false)
	h.api.push(contract.CheckinReply{Directives: []contract.Directive{
		{Ref: ref1, Action: contract.ActStop, Save: true, Grace: time.Hour, Cause: contract.StopRank},
		{Ref: ref1, Action: contract.ActKill, Cause: contract.StopCancel},
	}})
	h.cycle()
	h.until(func() bool { _, ok := h.api.result(); return ok }, false)
	if res, _ := h.api.result(); res.Outcome != contract.OutcomeCancelled {
		t.Fatalf("result: %+v", res)
	}
}

// A lent personal machine keeps working while its owner uses it, at
// background priority, and at normal priority once they step away.
func TestOwnerAtTheMachineGoesFirst(t *testing.T) {
	h := newHarness(t)
	h.prober.set(func(s *contract.Sample) { s.Owner = contract.OwnerPresence{Personal: true, LendingOn: true} })
	h.api.push(contract.CheckinReply{Directives: []contract.Directive{start(ref1)}})
	h.cycle()
	h.until(h.phase(ref1, contract.PhaseRunning), false)
	p := h.runner.proc(0)
	for _, here := range []bool{true, false} {
		p.mu.Lock()
		p.failBackground = 2 // one failed change once left a job there for good
		p.mu.Unlock()
		h.prober.set(func(s *contract.Sample) { s.Owner.OwnerHere = here })
		h.cycle()
		h.until(func() bool { _, _, background := p.state(); return background == here }, false)
		if stopped, _, _ := p.state(); stopped != 0 {
			t.Fatalf("owner here %v: stopped %d", here, stopped)
		}
	}
	looks := func() int { p.mu.Lock(); defer p.mu.Unlock(); return p.changes }
	h.prober.set(func(s *contract.Sample) { s.Owner.OwnerHere = true })
	before := looks()
	h.cycle()
	h.until(func() bool { _, _, background := p.state(); return background }, false)
	h.cycle() // a process that was just starting may have been missed
	h.until(func() bool { return looks() >= before+2 }, false)
}

// A production render beside ten busy jobs took twice as long as alone. On a
// Mac those that its fast cores can't hold go to the background while it keeps
// cores busy, and none of them stays there.
func TestOutrankedJobsLeaveTheFastCores(t *testing.T) {
	h := newHarness(t)
	h.w.cfg.FastCores = 4
	cpu := map[string]float64{} // cores each uses
	h.prober.set(func(s *contract.Sample) { s.Attempts = nil })
	refs, procs := []contract.AttemptRef{}, map[string]*fakeProc{}
	run := func(id, class string, cores float64) {
		ref := contract.AttemptRef{Job: id, Attempt: 1}
		h.clock.Advance(time.Second)
		h.api.push(contract.CheckinReply{Directives: []contract.Directive{start(ref, func(l *contract.Launch) {
			l.Class, l.Cores = class, cores
		})}})
		h.cycle()
		h.until(h.phase(ref, contract.PhaseRunning), false)
		refs, procs[id], cpu[id] = append(refs, ref), h.runner.proc(len(refs)), cores
	}
	used := map[string]float64{}
	background := func(want ...string) {
		t.Helper()
		for range 4 { // the use it follows is measured from one reading to the next
			h.clock.Advance(2 * time.Second)
			h.prober.set(func(s *contract.Sample) {
				s.Attempts = nil
				for _, ref := range refs {
					used[ref.Job] += 2 * cpu[ref.Job]
					s.Attempts = append(s.Attempts, contract.AttemptReading{Ref: ref, CPUSeconds: used[ref.Job], Clean: true})
				}
			})
			h.cycle()
		}
		h.until(func() bool {
			for id, p := range procs {
				if _, _, is := p.state(); is != slices.Contains(want, id) {
					return false
				}
			}
			return true
		}, false)
	}
	run("card", "experiment", 1)
	h.w.mu.Lock()
	h.w.attempts[refs[0]].launch.Devices = []string{"metal:0"}
	h.w.mu.Unlock()
	for _, id := range []string{"a", "b", "c", "d"} {
		run(id, "experiment", 1)
	}
	background()
	run("render", "production", 2)
	background("b", "c", "d") // the render, the GPU job and a fill four cores
	cpu["render"], cpu["a"] = 1, 3
	h.w.mu.Lock()
	h.w.attempts[refs[1]].launch.Cores = 3
	h.w.mu.Unlock()
	background("a", "b", "c", "d")
	kept := func() []float64 {
		var out []float64
		for _, id := range []string{"a", "b", "c", "d"} {
			procs[id].mu.Lock()
			out = append(out, procs[id].keep)
			procs[id].mu.Unlock()
		}
		return out
	}
	h.until(func() bool { return slices.Equal(kept(), []float64{2, 0, 0, 0}) }, false) // two of its processes may stay
	cpu["render"], cpu["a"] = 2, 1
	h.w.mu.Lock()
	h.w.attempts[refs[1]].launch.Cores = 1
	h.w.mu.Unlock()
	background("b", "c", "d")
	h.w.mu.Lock()
	h.w.cfg.FastCores = 7 // an idle fast core helps nobody
	h.w.mu.Unlock()
	background()
	h.w.mu.Lock()
	h.w.cfg.FastCores = 4
	h.w.mu.Unlock()
	cpu["render"] = 0.1
	background() // it waits for something: the others may have the cores
	cpu["render"] = 2
	background("b", "c", "d")

	h.w.mu.Lock()
	h.w.haltLocked(h.w.attempts[contract.AttemptRef{Job: "d", Attempt: 1}], stopReq{cause: contract.StopYield, save: true})
	h.w.mu.Unlock()
	h.until(func() bool { _, _, is := procs["d"].state(); return !is }, false) // it has to save

	h.api.push(contract.CheckinReply{Directives: []contract.Directive{{Ref: refs[2], Action: contract.ActRank, Priority: "urgent"}}})
	h.cycle()
	background("a", "c") // b ranks before them from now on

	procs["render"].exit(contract.Exit{})
	h.until(func() bool {
		return !slices.ContainsFunc([]string{"b", "c", "d"}, func(id string) bool { _, _, is := procs[id].state(); return is })
	}, false)
}

// Two wide jobs fill 20 cores and one of four waits. What its workers report
// has to show the planner that the wide ones have turned to narrower work, and
// not take a few seconds of reading a file for that.
func TestAJobStartsOnceWiderOnesTurnNarrow(t *testing.T) {
	every := func(at, period, last time.Duration) bool { return at%period >= period-last } // the last of each period
	for name, c := range map[string]struct {
		width func(i int, at time.Duration) float64
		asks  time.Duration // when the job of four arrives
		by    time.Duration // it has started; zero is never
	}{
		"a minute in every twenty": {by: 19*time.Minute + 25*time.Second, width: func(_ int, at time.Duration) float64 {
			if every(at, 20*time.Minute, time.Minute) {
				return 1
			}
			return 10
		}},
		"half a minute in every ten": {by: 9*time.Minute + 55*time.Second, width: func(_ int, at time.Duration) float64 {
			if every(at, 10*time.Minute, 30*time.Second) {
				return 1
			}
			return 10
		}},
		"a minute each, by turns": {by: 9*time.Minute + 25*time.Second, width: func(i int, at time.Duration) float64 {
			if every(at+time.Duration(i)*10*time.Minute, 20*time.Minute, time.Minute) {
				return 1
			}
			return 10
		}},
		"a minute with a busy second in every ten": {by: 19*time.Minute + 30*time.Second, width: func(_ int, at time.Duration) float64 {
			if every(at, 20*time.Minute, time.Minute) && !every(at, 10*time.Second, time.Second) {
				return 1
			}
			return 10
		}},
		"for good": {by: 10*time.Minute + 25*time.Second, width: func(_ int, at time.Duration) float64 {
			if at >= 10*time.Minute {
				return 1
			}
			return 10
		}},
		"to nothing": {by: 10*time.Minute + 25*time.Second, width: func(_ int, at time.Duration) float64 {
			if at >= 10*time.Minute {
				return 0
			}
			return 10
		}},
		"never": {width: func(int, time.Duration) float64 { return 10 }},
		"wide once set up": {asks: 11 * time.Minute, width: func(_ int, at time.Duration) float64 {
			if at < 10*time.Minute {
				return 1
			}
			return 10
		}},
		"wide once set up, and reading a file now and then": {asks: 14 * time.Minute, width: func(_ int, at time.Duration) float64 {
			switch {
			case at < 10*time.Minute:
				return 1
			case every(at, 2*time.Minute, 5*time.Second):
				return 0
			}
			return 10
		}},
		"both read a file for five seconds a minute": {width: func(_ int, at time.Duration) float64 {
			if every(at, time.Minute, 5*time.Second) {
				return 0
			}
			return 10
		}},
		"both wait eight seconds for the network": {width: func(_ int, at time.Duration) float64 {
			if every(at, 2*time.Minute, 8*time.Second) {
				return 0.1
			}
			return 10
		}},
	} {
		for k := range 8 {
			class, lows, beat := []string{"production", "experiment"}[k&1], 18*(k>>1&1), []time.Duration{time.Second, 5 * time.Second}[k>>2]
			t.Run(fmt.Sprintf("%s, %s beside %d low ones, a reading every %s", name, class, lows, beat), func(t *testing.T) {
				t.Parallel()
				started := time.Duration(0)
				w := wideWorld{class: class, charge: 10, lows: lows, beat: beat, asks: c.asks, last: 21 * time.Minute, width: c.width}
				w.run(class, 1, 4, func(at time.Duration, starts int) bool {
					if starts > 0 {
						started = at
					}
					return starts == 0
				})
				if (started > 0) != (c.by > 0) || started > c.by || started > 0 && started < c.by-20*time.Second {
					t.Errorf("started after %v, not by %v", started, c.by)
				}
			})
		}
	}
}

// Cores are lent once: those a wide job has beyond its charge go to new work,
// and not again to the next while that waits for them.
func TestBusyCoresAreLentOnce(t *testing.T) {
	for name, c := range map[string]struct {
		asks  time.Duration
		width func(i int, at time.Duration) float64
	}{
		"wide once set up": {10*time.Minute + 30*time.Second, func(_ int, at time.Duration) float64 {
			if at < 10*time.Minute {
				return 1
			}
			return 10
		}},
		"a minute's pause in every ten": {0, func(_ int, at time.Duration) float64 {
			if at%(10*time.Minute) >= 9*time.Minute {
				return 0
			}
			return 10
		}},
	} {
		for k := range 6 {
			class, charge := []string{"production", "experiment"}[k&1], []float64{1, 9, 10}[k>>1]
			t.Run(fmt.Sprintf("%s, %s charged %v", name, class, charge), func(t *testing.T) {
				t.Parallel()
				all := 2
				w := wideWorld{class: class, charge: charge, beat: 5 * time.Second, asks: c.asks, last: 21 * time.Minute, width: c.width}
				w.run("experiment", 60, 1, func(_ time.Duration, starts int) bool {
					all += starts
					return true
				})
				if all > wideCores+2 {
					t.Errorf("%d jobs on %d cores", all, wideCores)
				}
			})
		}
	}
}

const wideCores = 20

// wideWorld is a machine of 20 cores with two jobs as wide as width says and
// some low ones of one core. Its planner sees what a worker reports of them.
type wideWorld struct {
	class            string  // of the wide ones
	charge           float64 // and the cores each was granted
	lows             int
	beat, asks, last time.Duration // between readings, until others arrive, and until the end
	width            func(i int, at time.Duration) float64
}

// run has n jobs of so many cores arrive, starts what the planner says, and
// tells planned how many until that returns false.
func (w wideWorld) run(class string, n, cores int, planned func(at time.Duration, starts int) bool) {
	const gb = uint64(1) << 30
	start := time.Unix(1e9, 0)
	job := func(id, class string, cores int) contract.JobView {
		return contract.JobView{ID: id, Project: "p", Class: class, State: contract.StateQueued, Ready: true, Preemptible: true, Queued: start, Work: contract.WorkKey(id), MemoryWork: contract.WorkKey(id),
			Variants: []contract.Variant{{Target: contract.ExecutionTarget{OS: "linux", Arch: "arm64", Platform: "cpu"}, CPUCores: cores, FirstRunHost: gb}},
			Estimates: map[contract.RouteKey]contract.Estimate{{Machine: "a"}: {Duration: 20 * time.Minute, Spread: time.Minute, Success: 1, Samples: 9, Cores: float64(cores), SaveTime: contract.Unknown,
				PeakHost: gb, HostSource: contract.MemoryLearned}}}
	}
	m := contract.MachineView{ID: "a", Session: "a", Role: "node", Fresh: true, Lending: true, Allowance: 3 * w.beat, SetupPermits: 64,
		Inventory: contract.Inventory{Kind: contract.MachineKind{OS: "linux", Arch: "arm64", Platforms: []string{"cpu"}, MemoryLayout: "discrete"},
			LogicalCPUs: wideCores, RAMBytes: 200 * gb, Chassis: "server", Fingerprint: "fp"},
		Sample: contract.Sample{Pools: []contract.Pool{{Name: "ram", CapacityBytes: 200 * gb, FreeBytes: 100 * gb}},
			Disk: []contract.DiskVolume{{ID: "root", StateRoot: true, CacheRoot: true, TotalBytes: 900 * gb, FreeBytes: 900 * gb, RoomBytes: 900 * gb, LentBytes: 900 * gb}}}}
	var jobs []contract.JobView
	var logs []coreLog
	var used []contract.AttemptReading
	var wants []float64
	var tiers []int
	begin := func(j *contract.JobView, cores float64, threads int, at time.Duration) {
		a := contract.RunningAttempt{Ref: contract.AttemptRef{Job: j.ID, Attempt: 1}, Machine: "a", Class: j.Class, Cores: cores, Threads: threads, Expected: map[string]uint64{"ram": gb}, StartedAt: start.Add(at)}
		j.Running, j.State = &a, contract.StateRunning
		m.Running, logs, wants = append(m.Running, a), append(logs, coreLog{}), append(wants, float64(threads))
		tiers = append(tiers, contract.JobTier(j.Class, j.Priority))
		used = append(used, contract.AttemptReading{Ref: a.Ref, Footprint: map[string]uint64{"ram": gb}, HighWater: map[string]uint64{"ram": gb}, Clean: true})
	}
	for i := range 2 + w.lows {
		if i < 2 {
			jobs = append(jobs, job(fmt.Sprint("wide", i), w.class, 10))
			begin(&jobs[i], w.charge, 10, 0)
			continue
		}
		jobs = append(jobs, job(fmt.Sprint("low", i), "experiment", 1))
		jobs[i].Priority = "low"
		begin(&jobs[i], 1, 1, 0)
	}
	for i := range n {
		jobs = append(jobs, job(fmt.Sprintf("new%02d", i), class, cores))
	}
	planner := pour.New()
	for at := time.Second; at <= w.last; at += time.Second {
		wants[0], wants[1] = w.width(0, at-time.Second), w.width(1, at-time.Second)
		left := float64(wideCores)
		for tier := range contract.JobTier("experiment", "low") + 1 { // each rank shares what those above it leave
			asked := 0.0
			for i := range used {
				if tiers[i] == tier {
					asked += wants[i]
				}
			}
			share := max(0.01, min(1, left/max(1e-9, asked))) // the kernel lets nothing starve altogether
			for i := range used {
				if tiers[i] == tier && wants[i] > 0 {
					used[i].CPUSeconds += wants[i] * share
					used[i].Waited += time.Duration((1 - share) * float64(time.Second))
				}
			}
			left = max(0, left-asked)
		}
		if at%w.beat != 0 {
			continue
		}
		now := start.Add(at)
		m.Sample.At, m.Sample.FreeCPUs, m.Sample.Attempts = now, left, slices.Clone(used)
		for i := range logs {
			if use := logs[i].now(m.Running[i].StartedAt, now, used[i]); use != nil {
				m.Sample.Attempts[i].Cores, m.Sample.Attempts[i].Wants = use.cores, &use.wants
			}
		}
		if at < w.asks {
			continue
		}
		pl := planner.Plan(contract.Snapshot{Now: now, Machines: []contract.MachineView{m}, Jobs: jobs})
		for _, s := range pl.Starts {
			begin(&jobs[slices.IndexFunc(jobs, func(j contract.JobView) bool { return j.ID == s.Job })], s.Cores, int(s.Cores), at)
		}
		for i := range jobs {
			jobs[i].Opening = pl.Openings[jobs[i].ID]
		}
		if !planned(at, len(pl.Starts)) {
			return
		}
	}
}

// What a job reports is its average until its use has changed for good, in
// either direction and under any worker, and what it would use without waiting
// is not what it got.
func TestCoresNow(t *testing.T) {
	noise := rand.New(rand.NewPCG(1, 2))
	const restart = 4000 // seconds in, another worker takes over
	for name, c := range map[string]struct {
		width       func(sec int) float64
		share       float64 // of the time it has a processor
		from        int     // seconds until what it reports has to be right
		least, most float64
	}{
		"steady":                         {func(int) float64 { return 10 }, 1, 1, 10, 10},
		"crowded":                        {func(int) float64 { return 10 }, 0.25, 1, 10, 10},
		"narrow since a minute":          {func(s int) float64 { return []float64{10, 1}[min(1, s/3600)] }, 0.5, 3660, 1, 1},
		"wide since a minute":            {func(s int) float64 { return []float64{1, 10}[min(1, s/3600)] }, 0.5, 3660, 10, 10},
		"uneven, and pauses a minute in": {func(s int) float64 { return (9 + 2*noise.Float64()) * float64(min(1, s%60/5)) }, 1, 600, 8.5, 11},
		"wide once set up, with pauses": {func(s int) float64 {
			switch {
			case s < 3600:
				return 1
			case s%60 < 5:
				return 0
			}
			return 10
		}, 1, 3900, 8.5, 10},
		"half the time since a burst": {func(s int) float64 {
			switch {
			case s < 3600:
				return 1
			case s < 3630 || s/5%2 == 0:
				return 10
			}
			return 0
		}, 1, 4200, 4.5, 6},
	} {
		start, r, l := time.Unix(1e9, 0), contract.AttemptReading{}, coreLog{}
		for s := range 4800 {
			r.CPUSeconds += c.width(s) * c.share
			r.Waited += time.Duration((1 - c.share) * float64(time.Second))
			if s == restart {
				l = coreLog{}
			}
			use := l.now(start, start.Add(time.Duration(s+1)*time.Second), r)
			// The estimate needs a second on a processor, and a restarted
			// worker needs time to build a new sample history.
			if s < c.from || float64(s+1)*c.share < 1 || s >= restart && s < restart+120 {
				continue
			}
			if use == nil {
				t.Errorf("%s: no estimate after %d s", name, s)
				break
			}
			if got := use.wants; got < c.least-0.01 || got > c.most+0.01 || math.Abs(use.cores-got*c.share) > 0.01 {
				t.Errorf("%s: after %d s it uses %.2f cores and wants %.2f", name, s, use.cores, got)
				break
			}
		}
	}
}

// Idle cores are an average over the last stretch that was measured. A job that
// has just ended must not count there, or the one waiting for its room seems not
// to fit, other work gets in, and that is stopped a moment later. Nor does it
// free more than it had, though it went quiet before it ended.
func TestEndedJobLeavesItsCoresAtOnce(t *testing.T) {
	for _, c := range []struct {
		name  string
		cores float64         // of 8, used by the job
		rest  float64         // used by everything else
		quiet time.Duration   // before it ends
		reads []time.Duration // when the readings after its end are taken, since the last one before it
	}{
		{name: "a second into a reading", cores: 6, rest: 1, reads: []time.Duration{5 * time.Second, 9 * time.Second}},
		{name: "quiet first", cores: 4, rest: 4, quiet: 900 * time.Millisecond, reads: []time.Duration{1100 * time.Millisecond, 2 * time.Second}},
		{name: "readings too soon to measure", cores: 6, rest: 1, reads: []time.Duration{1100 * time.Millisecond, 1300 * time.Millisecond, 2300 * time.Millisecond, 3300 * time.Millisecond}},
	} {
		t.Run(c.name, func(t *testing.T) {
			h := newHarness(t)
			h.api.push(contract.CheckinReply{Directives: []contract.Directive{start(ref1)}})
			h.cycle()
			h.until(h.phase(ref1, contract.PhaseRunning), false)
			begun := h.clock.Now()
			ended := begun.Add(time.Hour)
			used := func(at time.Time) float64 { // CPU seconds by then
				if last := ended.Add(-c.quiet); at.After(last) {
					at = last
				}
				return c.cores * at.Sub(begun).Seconds()
			}
			var from, to time.Time
			raw := 0.0
			read := func(at time.Time) {
				h.clock.Advance(at.Sub(h.clock.Now()))
				if to.IsZero() || at.Sub(to) >= 500*time.Millisecond { // as the meter does
					if from, to = to, at; !from.IsZero() {
						raw = 8 - c.rest - (used(to)-used(from))/to.Sub(from).Seconds()
					}
				}
				h.prober.set(func(s *contract.Sample) {
					s.FreeCPUs, s.CPUFrom, s.CPUTo, s.Attempts = raw, from, to, nil
					if at.Before(ended) {
						s.Attempts = []contract.AttemptReading{{Ref: ref1, CPUSeconds: used(at), Clean: true}}
					}
				})
				h.w.observe(h.ctx, true)
			}
			free := func(when string, want float64) {
				t.Helper()
				if s := h.w.checkin().Sample; math.Abs(s.FreeCPUs-want) > 1e-9 {
					t.Errorf("%s: %.2f cores are free, want %.2f", when, s.FreeCPUs, want)
				}
			}
			read(begun.Add(4 * time.Second))
			last := begun.Add(8 * time.Second)
			read(last)
			free("while it runs", 8-c.rest-c.cores)
			ended = last.Add(max(c.quiet, time.Second))
			h.clock.Advance(ended.Sub(last))
			h.runner.proc(0).exit(contract.Exit{At: ended})
			h.wait(h.phase(ref1, contract.PhaseExited), false, func() {})
			free("at its end", 8-c.rest)
			for _, at := range c.reads {
				read(last.Add(at))
				free(fmt.Sprintf("%v later", at), 8-c.rest)
			}
		})
	}
}

func TestInvalidProcessorWaitReceipt(t *testing.T) {
	dirs := contract.AttemptDirs{Root: t.TempDir()}
	if err := os.WriteFile(filepath.Join(dirs.Root, "waited"), []byte("-2h"), 0o600); err != nil {
		t.Fatal(err)
	}
	if got, err := waitedBefore(dirs); got != 0 || !errors.Is(err, os.ErrInvalid) {
		t.Fatalf("negative processor wait: %v, %v", got, err)
	}
	if err := os.WriteFile(filepath.Join(dirs.Root, "waited"), []byte("broken"), 0o600); err != nil {
		t.Fatal(err)
	}
	if got, err := waitedBefore(dirs); got != 0 || err == nil {
		t.Fatalf("malformed processor wait: %v, %v", got, err)
	}
}

// The time a job waits for a processor is not its own, also across a restart:
// the next worker has a limit to set before it has a reading, and a Mac's
// counts start again. Nor does it know what priority the last one left.
func TestRestartKeepsWaitingOutOfTheTimeLimit(t *testing.T) {
	h := newHarness(t)
	h.api.push(contract.CheckinReply{Directives: []contract.Directive{start(ref1, func(l *contract.Launch) { l.WallTime = time.Hour })}})
	h.cycle()
	h.until(h.phase(ref1, contract.PhaseRunning), false)
	waited := func(d time.Duration) {
		h.prober.set(func(s *contract.Sample) {
			s.Attempts = []contract.AttemptReading{{Ref: ref1, CPUSeconds: 60, Waited: d, Clean: true}}
		})
		h.cycle()
	}
	live := h.runner.proc(0)
	ended := func() bool { term, killed, _ := live.state(); return term+killed > 0 }
	waited(50 * time.Minute)
	h.clock.Advance(70 * time.Minute) // 20 of them its own
	waited(50 * time.Minute)
	if ended() {
		t.Fatal("stopped before the restart")
	}
	live.mu.Lock()
	live.background = true
	live.mu.Unlock()
	h.runner.adopt[ref1] = live
	h.restart()
	h.cycle()
	h.until(func() bool { _, _, background := live.state(); return !background }, false)
	for range 3 {
		waited(0)
	}
	if ended() {
		t.Fatal("the restart ended a job 20 minutes into its hour")
	}
	h.clock.Advance(41 * time.Minute)
	waited(0)
	h.until(ended, false)
}

// Off is the owner's, not the queue's: a laptop away from the fleet still
// stops at once, and the queue gets the result at the next On. A final save
// can't be published before then either, so the next worker reads the exit
// again. It must still know Mycelium asked for it: a job that saved and
// exited 0 has not finished its work, and one that was killed did not fail.
func TestOffWithoutTheQueue(t *testing.T) {
	for _, c := range []struct {
		name string
		now  bool // the owner presses again: "Stop now"
		exit contract.Exit
	}{
		{name: "the job saves and exits", exit: contract.Exit{Code: 0}},
		{name: "stop now", now: true, exit: contract.Exit{Code: -1, Signaled: true}},
	} {
		t.Run(c.name, func(t *testing.T) {
			h := makeHarness(t)
			h.publish = func(_ contract.AttemptRef, dir, _ string) Publisher {
				return queuePublisher{fakePublisher{ev: h.ev, xfer: h.xfer, dir: dir}, h.api}
			}
			off := make(chan os.Signal, 2)
			cfg := h.config()
			cfg.Off, cfg.Clock = off, contract.SystemClock{}
			h.api.push(contract.CheckinReply{Directives: []contract.Directive{start(ref1, resumable), start(contract.AttemptRef{Job: "plain", Attempt: 1})}})
			done := make(chan error, 1)
			go func() { done <- Run(t.Context(), cfg) }()
			h.wait(func() bool { return h.runner.count() == 2 }, false, func() {})
			saving, plain := h.runner.proc(0), h.runner.proc(1)
			if saving.ref != ref1 {
				saving, plain = plain, saving
			}
			h.api.mu.Lock()
			h.api.offline = true
			h.api.mu.Unlock()
			off <- os.Interrupt
			stopped := func(p *fakeProc) func() bool {
				return func() bool { term, killed, _ := p.state(); return term+killed > 0 }
			}
			h.wait(func() bool { return stopped(saving)() && stopped(plain)() }, false, func() {})
			plain.exit(contract.Exit{Code: 143})
			select {
			case <-done:
				t.Fatal("exited while a job was still saving")
			case <-time.After(20 * time.Millisecond):
			}
			if c.now {
				off <- os.Interrupt
				h.wait(func() bool { _, killed, _ := saving.state(); return killed == 1 }, false, func() {})
			} else {
				saving.exit(c.exit)
			}
			select {
			case err := <-done:
				if err != nil {
					t.Fatal(err)
				}
			case <-time.After(5 * time.Second):
				t.Fatal("Off waited for an unreachable queue")
			}
			h.api.mu.Lock()
			h.api.offline = false
			h.api.mu.Unlock()
			// The runtime keeps each exit until its result is recorded.
			for p, exit := range map[*fakeProc]contract.Exit{saving: c.exit, plain: {Code: 143}} {
				h.runner.adopt[p.ref] = newProc(p.ref, p.dirs, h.ev)
				h.runner.adopt[p.ref].exit(exit)
			}
			h.boot()
			h.until(func() bool {
				h.api.mu.Lock()
				defer h.api.mu.Unlock()
				return len(h.api.results) == 2
			}, false)
			for _, r := range h.api.results {
				if r.Success || r.Outcome != contract.OutcomePlanned || r.Cause.Code != string(contract.StopLeave) || r.StopKind != contract.StopLeave {
					t.Errorf("result: %+v, cause %+v", r, r.Cause)
				}
			}
		})
	}
}

// queuePublisher needs the queue to publish, as the real one does.
type queuePublisher struct {
	fakePublisher
	api *fakeAPI
}

func (p queuePublisher) Final(ctx context.Context) error {
	p.api.mu.Lock()
	offline := p.api.offline
	p.api.mu.Unlock()
	if offline {
		return errors.New("queue unreachable")
	}
	return p.fakePublisher.Final(ctx)
}

// Two answered check-ins can carry the same clock reading: Windows' clock
// moves in half-millisecond steps. Off once took that for an unreachable queue
// and exited with the finished attempt still in custody. Here the clock stands
// still while the queue answers, so Off must wait for the release.
func TestOffSettlesWhileTheQueueAnswers(t *testing.T) {
	h := makeHarness(t)
	off := make(chan os.Signal, 2)
	cfg := h.config()
	cfg.Off = off
	h.api.custodyProofs = true
	h.api.push(contract.CheckinReply{Directives: []contract.Directive{start(ref1, resumable)}})
	done := make(chan error, 1)
	go func() { done <- Run(t.Context(), cfg) }()
	h.wait(func() bool { return h.runner.count() == 1 }, false, func() {})
	off <- os.Interrupt
	proc := h.runner.proc(0)
	h.wait(func() bool { term, _, _ := proc.state(); return term > 0 }, false, func() {})
	proc.exit(contract.Exit{Code: 143})
	exited := func() int {
		h.api.mu.Lock()
		defer h.api.mu.Unlock()
		n := 0
		for _, c := range h.api.checkins {
			for _, r := range c.Attempts {
				if r.Phase == contract.PhaseExited {
					n++
				}
			}
		}
		return n
	}
	h.wait(func() bool { return exited() > 0 }, false, func() {})
	select {
	case err := <-done:
		t.Fatalf("Off ended before the queue released the attempt: %v, custody: %v", err, CheckStorageIdle(h.root))
	case <-time.After(50 * time.Millisecond):
	}
	h.api.push(contract.CheckinReply{Directives: []contract.Directive{{Ref: ref1, Action: contract.ActRelease}}})
	h.clock.Advance(firstPeriod)
	h.wait(func() bool {
		h.api.mu.Lock()
		defer h.api.mu.Unlock()
		last := h.api.checkins[len(h.api.checkins)-1]
		return len(last.Attempts) == 0 || last.Attempts[0].Phase == contract.PhaseReleased
	}, true, func() {})
	h.api.push(contract.CheckinReply{Leaving: true})
	h.wait(func() bool { return len(done) == 1 }, true, func() {})
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if err := CheckStorageIdle(h.root); err != nil {
		t.Fatal(err)
	}
}

// A restarted worker adopts a live tree and reports it with
// previous_session; a tree that cannot be adopted is preserved.
func TestInteractiveLaunchProofFollowsTheSupervisedAttempt(t *testing.T) {
	h := newHarness(t)
	h.runner.waiting = true // sidecar is authorizing before the main command
	h.api.push(contract.CheckinReply{Directives: []contract.Directive{start(ref1, func(l *contract.Launch) {
		l.Class = "interactive"
		l.Env = map[string]string{contract.EnvAttemptProof: "required"}
		l.Sidecars = []contract.Sidecar{{Name: "engine", Command: []string{"serve"}}}
	})}})
	h.cycle()
	h.until(h.phase(ref1, contract.PhaseRunning), false)
	proof := h.runner.spec(0).Env[contract.EnvAttemptProof]
	if proof == "" || proof == "required" {
		t.Fatal("worker did not issue a launch proof")
	}
	digest := fmt.Sprintf("%x", sha256.Sum256([]byte(proof)))
	check := func() {
		t.Helper()
		h.cycle()
		report, ok := h.report(ref1)
		if !ok || report.LaunchProofSHA256 != digest || report.Started {
			t.Fatal("missing launch proof while sidecar is waiting")
		}
		raw, err := os.ReadFile(recordPath(h.root, ref1))
		if err != nil || strings.Contains(string(raw), proof) {
			t.Fatal("expected a custody record containing only the digest")
		}
	}
	check()
	h.runner.adopt[ref1] = h.runner.proc(0)
	h.restart()
	check()
}

// upgradeTo repeats a check-in's release step until its fetch is settled.
func upgradeTo(w *worker, t *contract.ReleaseTarget) {
	reply := contract.CheckinReply{Release: t}
	w.upgrade(context.Background(), reply, false)
	if f := w.fetching; f != nil {
		f.done <- <-f.done // settled, and still there to read
		w.upgrade(context.Background(), reply, false)
	}
}

// A running job is served by its new priority. The next worker starts from the
// one it was launched with, and says so, so the queue can order the new one again.
func TestRunningJobIsServedByItsNewPriority(t *testing.T) {
	h := newHarness(t)
	h.api.push(contract.CheckinReply{Directives: []contract.Directive{start(ref1)}})
	h.cycle()
	h.until(h.phase(ref1, contract.PhaseRunning), false)
	h.runner.adopt[ref1] = h.runner.proc(0)
	share := fmt.Sprintf("share %d", contract.Share("experiment", "low"))
	for i := range 2 {
		for _, want := range []string{"normal", "low"} {
			h.cycle()
			if got := h.api.last().Attempts; len(got) != 1 || got[0].Priority != want {
				t.Fatalf("worker %d reports %+v, want priority %s", i, got, want)
			}
			h.api.push(contract.CheckinReply{Directives: []contract.Directive{{Ref: ref1, Action: contract.ActRank, Priority: "low"}}})
			h.cycle()
			if got := h.ev.all(); got[len(got)-1] != share {
				t.Fatalf("worker %d did not set its new share: %v", i, got)
			}
		}
		if i == 0 {
			h.restart()
		}
	}
}

func TestRestartAdoptsLiveAttempt(t *testing.T) {
	h := newHarness(t)
	h.api.custodyProofs = true
	ref2 := contract.AttemptRef{Job: "job-2", Attempt: 3}
	h.api.push(contract.CheckinReply{Directives: []contract.Directive{start(ref1, func(l *contract.Launch) { l.Class, l.Priority = "production", "urgent" }), start(ref2)}})
	h.cycle()
	h.until(func() bool { return h.phase(ref1, contract.PhaseRunning)() && h.phase(ref2, contract.PhaseRunning)() }, false)
	old := h.w.session
	live := h.runner.proc(0)
	if h.runner.spec(0).Ref != ref1 {
		live = h.runner.proc(1)
	}
	deadDirs := attemptDirs(h.root, "job-2-3")
	h.runner.adopt[ref1] = live
	h.prober.set(func(s *contract.Sample) {
		s.Disk = []contract.DiskVolume{{ID: "state", StateRoot: true, TotalBytes: 200 << 30, FreeBytes: 39 << 30}}
	})
	h.w.cfg.Upgrade = func(context.Context, contract.ReleaseTarget) error { return nil }
	h.api.drop = 1
	h.api.push(contract.CheckinReply{Release: &contract.ReleaseTarget{Version: "v7-next"}})
	h.cycle()
	if h.w.upgraded {
		t.Fatal("upgrade without a received release")
	}
	h.api.push(contract.CheckinReply{Release: &contract.ReleaseTarget{Version: "v7-next"}})
	h.cycle()
	h.w.fetching.done <- <-h.w.fetching.done // the release is here
	h.api.push(contract.CheckinReply{Release: &contract.ReleaseTarget{Version: "v7-next"}})
	h.cycle()
	if !h.w.upgraded {
		t.Fatal("busy binary did not hand off")
	}
	h.restart()
	if got := h.ev.all(); !slices.Contains(got, fmt.Sprintf("share %d", contract.Share("production", "urgent"))) {
		t.Fatalf("adopted attempt did not regain its launch's share: %v", got)
	}
	h.clock.Advance(75 * time.Second) // contact expired, a peer grant can still be withdrawn
	live.mu.Lock()
	live.verified = true
	live.mu.Unlock()
	if term, killed, _ := live.state(); term != 0 || killed != 0 {
		t.Fatal("shutdown touched a running tree")
	}
	// Custody can't be rewritten at first: the queue's rebind lands, the
	// record still names the old session, and the worker keeps naming it.
	if err := os.Chmod(custodyDir(h.root), 0o500); err != nil {
		t.Fatal(err)
	}
	h.cycle()
	c := h.api.last()
	if err := os.Chmod(custodyDir(h.root), 0o700); err != nil {
		t.Fatal(err)
	}
	if c.PreviousSession != old || c.Session == old {
		t.Fatalf("sessions: previous %q session %q, old %q", c.PreviousSession, c.Session, old)
	}
	if r, ok := h.report(ref1); !ok || !r.LiveTree {
		t.Fatalf("first check-in omitted the adopted tree's proof: %+v", r)
	}
	if r, ok := h.report(ref2); !ok || r.LiveTree {
		t.Fatalf("first check-in must distinguish unverified custody: %+v", r)
	}
	live.mu.Lock()
	live.verified = false
	live.mu.Unlock()
	h.cycle()
	if r, ok := h.report(ref1); !ok || r.LiveTree {
		t.Fatalf("reused an earlier live proof: %+v", r)
	}
	if h.api.last().PreviousSession != old {
		t.Fatal("previous_session dropped while custody still named it")
	}
	if recs, err := readRecords(h.root); err != nil || len(recs) != 2 || recs[0].Session != h.w.session || recs[1].Session != h.w.session {
		t.Fatalf("custody after rebind: %+v %v", recs, err)
	}
	if r, ok := h.report(ref1); !ok || r.Phase != contract.PhaseRunning || !r.Started {
		t.Fatalf("adopted attempt: %+v", r)
	}
	if r, ok := h.report(ref2); !ok || r.Phase != contract.PhaseRecovering {
		t.Fatalf("unverified custody report = %+v", r)
	}
	if _, err := os.Stat(deadDirs.Root); err != nil {
		t.Fatal("unverified attempt was removed")
	}
	h.cycle()
	if h.api.last().PreviousSession != "" {
		t.Fatal("previous_session kept after it was delivered")
	}
	live.exit(contract.Exit{Code: 0})
	h.until(func() bool { _, ok := h.api.result(); return ok }, false)
	if res, _ := h.api.result(); res.Session != h.w.session || !res.Success {
		t.Fatalf("result after adoption: %+v", res)
	}
	h.api.mu.Lock()
	defer h.api.mu.Unlock()
	if len(h.api.results) != 1 {
		t.Fatalf("accepted %d results", len(h.api.results))
	}
}

func TestRestartHoldsAdoptedPublicImage(t *testing.T) {
	h := newHarness(t)
	h.api.push(contract.CheckinReply{Directives: []contract.Directive{start(ref1)}})
	h.cycle()
	h.until(h.phase(ref1, contract.PhaseRunning), false)
	live := h.runner.proc(0)
	h.stop()
	h.w.wg.Wait()

	key, idle, projectKey := strings.Repeat("a", 64), strings.Repeat("b", 64), strings.Repeat("c", 64)
	cache := filepath.Join(h.root, "cache", "environments")
	for k, scope := range map[string]string{key: "public", idle: "public", projectKey: "project-wheels"} {
		image := filepath.Join(cache, scope, "envs-v2", k)
		if err := os.MkdirAll(image, 0700); err != nil {
			t.Fatal(err)
		}
		marker, err := json.Marshal(map[string]any{"key": k, "public": true, "wheel_records_checked": true})
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(image, ".myce-env.json"), marker, 0600); err != nil {
			t.Fatal(err)
		}
	}
	recs, err := readRecords(h.root)
	if err != nil || len(recs) != 1 {
		t.Fatalf("attempt custody: %+v, %v", recs, err)
	}
	rec := recs[0]
	if rec.EnvironmentHolds == nil || len(rec.EnvironmentHolds) != 0 {
		t.Fatalf("launch without an environment did not record an empty set: %v", rec.EnvironmentHolds)
	}
	rec.EnvironmentHolds = []string{projectKey}
	rec.PublicEnvironment = key
	rec.EnvironmentView = &contract.EnvironmentView{Method: "overlayfs"}
	if err := writeRecord(h.root, rec); err != nil {
		t.Fatal(err)
	}
	if err := writeEnvironmentHoldReceipt(rec); err != nil {
		t.Fatal(err)
	}
	h.runner.adopt[ref1] = live
	sweep := &registeredCaches{}
	h.envs = env.NewWithProjectWheels(cache, sweep, h.runner, nil, nil)
	h.boot()
	if !h.phase(ref1, contract.PhaseRunning)() {
		t.Fatal("attempt was not adopted")
	}
	var public, project contract.Evictable
	for _, owner := range sweep.owners {
		if slices.ContainsFunc(owner.Entries(), func(e contract.CacheEntry) bool { return e.Key == key }) {
			public = owner
		}
		if slices.ContainsFunc(owner.Entries(), func(e contract.CacheEntry) bool { return e.Key == projectKey }) {
			project = owner
		}
	}
	if public == nil || project == nil {
		t.Fatal("the image caches were not registered for eviction")
	}
	if err := public.Remove(t.Context(), key); err == nil {
		t.Fatal("the adopted attempt's public image was evicted")
	}
	if err := public.Remove(t.Context(), idle); err != nil {
		t.Fatalf("unrelated public image was held: %v", err)
	}
	if err := project.Remove(t.Context(), projectKey); err == nil {
		t.Fatal("the adopted attempt's project image was evicted")
	}

	h.cycle()
	live.exit(contract.Exit{})
	h.until(func() bool { _, ok := h.api.result(); return ok }, false)
	h.api.push(contract.CheckinReply{Directives: []contract.Directive{{Ref: ref1, Action: contract.ActRelease}}})
	h.cycle()
	for k, owner := range map[string]contract.Evictable{key: public, projectKey: project} {
		h.until(func() bool {
			return slices.ContainsFunc(owner.Entries(), func(e contract.CacheEntry) bool { return e.Key == k && !e.InUse })
		}, false)
		if err := owner.Remove(t.Context(), k); err != nil {
			t.Fatalf("adopted attempt's image hold survived release: %v", err)
		}
	}
}

type sharedSidecarCache struct{ contract.Environments }

func (e sharedSidecarCache) Prepare(ctx context.Context, req contract.EnvRequest) (contract.Activation, error) {
	act, err := e.Environments.Prepare(ctx, req)
	if err != nil {
		return act, err
	}
	req.Recipe = contract.EnvironmentRecipe{Binary: "helper",
		Files: map[string][]byte{"extension/helper": []byte("helper")}}
	sidecar, err := e.Environments.Prepare(ctx, req)
	act.HeldKeys = append(act.HeldKeys, sidecar.HeldKeys...)
	return act, err
}

func TestEnvironmentHoldRecoveryAtLaunchWriteBoundaries(t *testing.T) {
	state := t.TempDir()
	dirs := attemptDirs(state, "job-1-1")
	if err := os.MkdirAll(dirs.Root, 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(custodyDir(state), 0700); err != nil {
		t.Fatal(err)
	}
	rec := record{Ref: ref1, Dirs: dirs}
	for _, boundary := range []string{"before-custody", "after-custody", "before-go-ahead"} {
		t.Run(boundary, func(t *testing.T) {
			if boundary == "after-custody" {
				rec.Custody = &contract.Custody{Ref: ref1, Dirs: dirs, Leader: 42, Birth: "fixture"}
				rec.EnvironmentHolds = []string{}
			}
			if err := writeRecord(state, rec); err != nil {
				t.Fatal(err)
			}
			if boundary == "before-go-ahead" {
				if err := writeEnvironmentHoldReceipt(rec); err != nil {
					t.Fatal(err)
				}
			}
			records, err := readRecords(state)
			if err != nil || len(records) != 1 {
				t.Fatalf("restart read %d journals: %v", len(records), err)
			}
			prior := recoverLaunch(fakeEnvs{}, records[0])
			started := boundary != "before-custody"
			if prior.started != started || (prior.hold != nil) != started {
				t.Fatalf("recovery at %s: launch evidence=%t, hold=%t", boundary, prior.started, prior.hold != nil)
			}
			if prior.hold != nil {
				prior.hold()
			}
		})
	}
}

func TestRestartRestoresSharedEnvironmentHolds(t *testing.T) {
	for _, kind := range []string{"current", "legacy", "incomplete", "empty", "wrong", "missing-receipt", "missing-custody", "missing"} {
		t.Run(kind, func(t *testing.T) {
			h := makeHarness(t)
			root := filepath.Join(h.root, "cache")
			before := env.New(root, nil, h.runner)
			h.envs = sharedSidecarCache{before}
			h.boot()
			recipe := func(name string) contract.EnvironmentRecipe {
				return contract.EnvironmentRecipe{Binary: name,
					Files: map[string][]byte{"extension/" + name: []byte(name)}}
			}
			idle, err := before.Prepare(t.Context(), contract.EnvRequest{Recipe: recipe("idle")})
			if err != nil {
				t.Fatal(err)
			}
			before.Release(idle.HeldKeys...)
			launch := func(l *contract.Launch) {
				main := recipe("main")
				l.Variant.Environment = &main
			}
			refs := []contract.AttemptRef{ref1, {Job: "job-2", Attempt: 1}}
			for i, ref := range refs {
				h.api.push(contract.CheckinReply{Directives: []contract.Directive{start(ref, launch)}})
				h.cycle()
				h.until(h.phase(ref, contract.PhaseRunning), false)
				h.runner.adopt[ref] = h.runner.proc(i)
			}
			h.stop()
			h.w.wg.Wait()
			recs, err := readRecords(h.root)
			if err != nil || len(recs) != len(refs) {
				t.Fatalf("read custody: %d records, %v", len(recs), err)
			}
			keys := []string{env.RecipeKey(recipe("main")), env.RecipeKey(recipe("helper"))}
			var exited sync.Map
			h.runner.exited = func(c contract.Custody) bool {
				_, ok := exited.Load(c)
				return ok
			}
			for _, rec := range recs {
				if !slices.Equal(rec.EnvironmentHolds, keys) {
					t.Fatalf("custody recorded holds %v, want %v", rec.EnvironmentHolds, keys)
				}
				switch kind {
				case "legacy", "missing-receipt":
					if err := os.Remove(filepath.Join(rec.Dirs.Root, environmentHoldReceiptName)); err != nil {
						t.Fatal(err)
					}
					if kind == "legacy" {
						rec.EnvironmentHolds = nil
					}
				case "incomplete":
					rec.EnvironmentHolds = []string{keys[0], ""}
				case "empty":
					rec.EnvironmentHolds = []string{}
				case "wrong":
					rec.EnvironmentHolds = []string{idle.Key}
				case "missing-custody":
					rec.Custody = nil
				case "missing":
					if err := os.Remove(recordPath(h.root, rec.Ref)); err != nil {
						t.Fatal(err)
					}
					continue
				}
				if err := writeRecord(h.root, rec); err != nil {
					t.Fatal(err)
				}
			}
			if kind == "current" {
				// A legacy empty attempt directory has no evidence of a launch.
				if err := os.MkdirAll(attemptDirs(h.root, "old-job-1").Root, 0700); err != nil {
					t.Fatal(err)
				}
			}
			sweep := files.NewSweeper(0)
			h.envs = env.New(root, sweep, h.runner)
			h.boot()
			for _, ref := range refs {
				if kind != "missing" && !h.phase(ref, contract.PhaseRunning)() {
					t.Fatalf("%v was not adopted", ref)
				}
			}
			trim := func(held bool) {
				t.Helper()
				if err := sweep.Trim(t.Context(), root, true); err != nil {
					t.Fatal(err)
				}
				for name, key := range map[string]string{"main": keys[0], "helper": keys[1], "idle": idle.Key} {
					path := filepath.Join(root, "envs-v2", key, "bin", name)
					got, err := os.ReadFile(path)
					if held && (name != "idle" || kind != "current") {
						if err != nil || string(got) != name {
							t.Fatalf("reader lost %s: %q, %v", name, got, err)
						}
					} else if !errors.Is(err, os.ErrNotExist) {
						t.Fatalf("idle %s survived eviction: %v", name, err)
					}
				}
			}
			trim(true)
			if kind == "missing" {
				h.w.apply(contract.CheckinReply{Directives: []contract.Directive{start(refs[0], launch)}})
				h.w.mu.Lock()
				reopened := h.w.attempts[refs[0]] != nil
				h.w.mu.Unlock()
				if reopened {
					t.Fatal("a repeated grant reopened the orphan's tree")
				}
				for i, rec := range recs {
					h.runner.adopt[rec.Ref].exit(contract.Exit{})
					exited.Store(*rec.Custody, true)
					h.w.checkRecoveredExits()
					trim(i == 0)
				}
				return
			}
			for i, ref := range refs {
				h.runner.adopt[ref].exit(contract.Exit{})
				h.until(func() bool { res, ok := h.api.result(); return ok && res.Ref == ref }, false)
				h.api.push(contract.CheckinReply{Directives: []contract.Directive{{Ref: ref, Action: contract.ActRelease}}})
				h.cycle()
				h.untilReleased(ref, false)
				h.until(func() bool {
					return slices.ContainsFunc(h.envs.Entries(), func(e contract.CacheEntry) bool {
						return e.Key == keys[0] && e.InUse == (i == 0)
					})
				}, false)
				trim(i == 0)
			}
		})
	}
}

type registeredCaches struct {
	fakeSweeper
	owners []contract.Evictable
}

func (s *registeredCaches) Register(c contract.Evictable) { s.owners = append(s.owners, c) }

// A worker restart (an upgrade's re-exec) in any phase of a launch keeps
// the attempt (#2932: two attempts preparing their environment ended with
// "worker restart" when the worker upgraded). Granted, staging or preparing,
// the next process launches it again under the same attempt and reports it
// with previous_session; one inside Runner.Start holds the re-exec until its
// tree's custody and go-ahead are through, and the next process adopts it.
func TestRestartKeepsALaunchInEveryPhase(t *testing.T) {
	env := func(l *contract.Launch) { l.Variant.Environment = &contract.EnvironmentRecipe{} }
	for _, c := range []struct {
		phase string
		stall func(h *harness) // returns once the launch is in its phase
	}{
		{"granted", func(h *harness) {
			// The start directive's custody record, before the launch moved.
			l := *start(ref1).Launch
			rec := record{Ref: ref1, Session: h.w.session, Launch: l, Granted: h.clock.Now(), Dirs: attemptDirs(h.root, "job-1-1")}
			if err := writeRecord(h.root, rec); err != nil {
				h.t.Fatal(err)
			}
		}},
		{"staging", func(h *harness) {
			entered := make(chan struct{}, 1)
			h.w.cfg.Stager = stalledStager{entered: entered}
			h.api.push(contract.CheckinReply{Directives: []contract.Directive{start(ref1)}})
			h.cycle()
			<-entered
		}},
		{"preparing", func(h *harness) {
			entered := make(chan struct{}, 1)
			h.w.cfg.Envs = stalledEnvs{entered: entered}
			h.api.push(contract.CheckinReply{Directives: []contract.Directive{start(ref1, env)}})
			h.cycle()
			<-entered
		}},
		{"starting", func(h *harness) {
			h.runner.recorded, h.runner.proceed = make(chan struct{}), make(chan struct{})
			h.api.push(contract.CheckinReply{Directives: []contract.Directive{start(ref1)}})
			h.cycle()
			<-h.runner.recorded
			h.w.cfg.Upgrade = func(context.Context, contract.ReleaseTarget) error { return nil }
			upgraded := make(chan struct{})
			go func() {
				upgradeTo(h.w, &contract.ReleaseTarget{Version: "v7-next"})
				close(upgraded)
			}()
			select {
			case <-upgraded:
				close(h.runner.proceed)
				h.t.Fatal("the re-exec went ahead while a start was between its custody record and the go-ahead")
			case <-time.After(50 * time.Millisecond):
			}
			close(h.runner.proceed)
			<-upgraded
			h.runner.recorded = nil
			h.runner.adopt[ref1] = h.runner.proc(0)
		}},
	} {
		t.Run(c.phase, func(t *testing.T) {
			h := newHarness(t)
			h.cycle()
			old := h.w.session
			c.stall(h)
			h.restart()
			h.cycle()
			if last := h.api.last(); last.PreviousSession != old {
				t.Fatalf("previous_session %q, want %q", last.PreviousSession, old)
			}
			if _, ok := h.report(ref1); !ok {
				t.Fatalf("the restarted worker dropped the %s attempt", c.phase)
			}
			h.until(h.phase(ref1, contract.PhaseRunning), false)
			h.w.mu.Lock()
			used := h.w.setupUsedLocked()
			h.w.mu.Unlock()
			if used != 0 {
				t.Fatal("attempt retained a setup permit")
			}
			if n := h.runner.count(); n != 1 {
				t.Fatalf("started %d times", n)
			}
			if recs, err := readRecords(h.root); err != nil || len(recs) != 1 || recs[0].Custody == nil {
				t.Fatalf("custody after the relaunch: %+v %v", recs, err)
			}
		})
	}
}

// A persisted launch from an older worker cannot start with a missing
// translation. It must return the grant without executing the command.
func TestRetiredTranslationCannotRestartOnWorkerUpgrade(t *testing.T) {
	h := newHarness(t)
	h.cycle()
	l := *start(ref1).Launch
	l.Variant.Form, l.FormVersion = &contract.Form{Kind: contract.FormGPU, From: "cuda", Check: true}, "older"
	rec := record{Ref: ref1, Session: h.w.session, Launch: l, Granted: h.clock.Now(), Dirs: attemptDirs(h.root, "job-1-1")}
	if err := writeRecord(h.root, rec); err != nil {
		t.Fatal(err)
	}
	h.restart()
	h.until(h.phase(ref1, contract.PhaseRefused), false)
	h.cycle()
	if r, ok := h.report(ref1); h.runner.count() != 0 || !ok || r.Cause == nil || r.Cause.Code != contract.CauseFormRefused {
		t.Fatalf("retired translation started or gave the wrong refusal: %+v", r)
	}
}

func TestOptInRunsUnderItsGrantedTranslation(t *testing.T) {
	for version, runs := range map[string]bool{anygpu.Version(): true, "earlier": false} {
		h := newHarness(t)
		h.cycle()
		l := *start(ref1).Launch
		l.Variant.Form, l.FormVersion = &contract.Form{Kind: contract.FormCUDAOnMetal, From: "cuda"}, version
		rec := record{Ref: ref1, Session: h.w.session, Launch: l, Granted: h.clock.Now(), Dirs: attemptDirs(h.root, "job-1-1")}
		if err := writeRecord(h.root, rec); err != nil {
			t.Fatal(err)
		}
		h.restart()
		h.until(func() bool { return h.phase(ref1, contract.PhaseRunning)() || h.phase(ref1, contract.PhaseRefused)() }, false)
		h.cycle()
		if (h.runner.count() == 1) != runs {
			t.Errorf("granted under %s: started %d times", version, h.runner.count())
		}
		if r, ok := h.report(ref1); !runs && (!ok || r.Cause == nil || r.Cause.Code != contract.CauseImplementationChanged) {
			t.Errorf("handed back with %+v", r)
		}
	}
}

type liveQualification struct {
	fakeEnvs
	started chan contract.Custody
}

func (e liveQualification) Prepare(ctx context.Context, r contract.EnvRequest) (contract.Activation, error) {
	if err := os.Mkdir(r.QualificationRoot, 0700); err != nil {
		return contract.Activation{}, err
	}
	c := contract.Custody{Ref: contract.AttemptRef{Job: "env-check"}, Leader: 42, Birth: "first",
		Dirs: contract.AttemptDirs{Root: r.QualificationRoot}}
	data, err := json.Marshal(c)
	if err == nil {
		err = os.WriteFile(filepath.Join(r.QualificationRoot, ".myce-build-step.json"), data, 0600)
	}
	if err != nil {
		return contract.Activation{}, err
	}
	e.started <- c
	// The old worker goes away without its supervised tree exiting.
	<-ctx.Done()
	return contract.Activation{}, ctx.Err()
}

type checkEnvCapture struct {
	fakeEnvs
	env chan map[string]string
}

func (e checkEnvCapture) Prepare(ctx context.Context, r contract.EnvRequest) (contract.Activation, error) {
	if r.Check {
		e.env <- r.JobEnv(contract.Activation{})
	}
	return e.fakeEnvs.Prepare(ctx, r)
}

// A machine's first job on an unqualified extension runs the check in its
// own attempt. The verdict is reused for later jobs, so the check gets the
// job's models but never its input data.
func TestQualificationCheckNeverSeesJobInputs(t *testing.T) {
	h := newHarness(t)
	capture := checkEnvCapture{env: make(chan map[string]string, 1)}
	h.w.cfg.Envs = capture
	h.w.cfg.Stager = fakeStager{env: map[string]string{"MYCE_INPUT_RECORDING": "/job/recording", "MYCE_MODEL_LLM": "/models/llm"}}
	h.api.push(contract.CheckinReply{Directives: []contract.Directive{start(ref1, func(l *contract.Launch) {
		l.Extension = &contract.Extension{Name: "x", Version: "1"}
		l.Check = true
	})}})
	h.cycle()
	check := <-capture.env
	if _, ok := check["MYCE_INPUT_RECORDING"]; ok || check["MYCE_MODEL_LLM"] != "/models/llm" || check[contract.EnvJobID] == "" {
		t.Fatalf("check environment = %v", check)
	}
	h.until(h.phase(ref1, contract.PhaseRunning), false)
	if h.runner.spec(0).Env["MYCE_INPUT_RECORDING"] != "/job/recording" {
		t.Fatalf("the job's command lost its input: %v", h.runner.spec(0).Env)
	}
}

// A check job's declared inputs are its check data.
func TestCheckJobSeesItsOwnInputs(t *testing.T) {
	h := newHarness(t)
	capture := checkEnvCapture{env: make(chan map[string]string, 1)}
	h.w.cfg.Envs = capture
	h.w.cfg.Stager = fakeStager{env: map[string]string{"MYCE_INPUT_FIXTURE": "/job/fixture"}}
	h.api.push(contract.CheckinReply{Directives: []contract.Directive{start(ref1, func(l *contract.Launch) {
		l.Extension = &contract.Extension{Name: "x", Version: "1"}
		l.WorkerData = contract.WorkerDataEphemeral
		l.Check, l.CheckOnly = true, true
	})}})
	h.cycle()
	if check := <-capture.env; check["MYCE_INPUT_FIXTURE"] != "/job/fixture" {
		t.Fatalf("check job environment = %v", check)
	}
}

func TestUpgradeDuringQualificationRetainsCustody(t *testing.T) {
	for _, cancelled := range []bool{true, false} {
		t.Run(fmt.Sprintf("cancelled=%t", cancelled), func(t *testing.T) {
			h := newHarness(t)
			h.api.custodyProofs = true
			check := liveQualification{started: make(chan contract.Custody, 1)}
			h.w.cfg.Envs = check
			h.api.push(contract.CheckinReply{CustodyProofs: true, Directives: []contract.Directive{start(ref1, func(l *contract.Launch) { l.Check = true })}})
			h.cycle()
			var custody contract.Custody
			select {
			case custody = <-check.started:
			case <-time.After(5 * time.Second):
				t.Fatal("qualification did not start")
			}
			h.w.cfg.Upgrade = func(context.Context, contract.ReleaseTarget) error { return nil }
			upgradeTo(h.w, &contract.ReleaseTarget{Version: "v7-next"})
			var exited atomic.Bool
			probed := make(chan contract.Custody, 1)
			h.runner.exited = func(c contract.Custody) bool {
				select {
				case probed <- c:
				default:
				}
				return exited.Load() && c == custody
			}
			h.restart()
			if cancelled {
				h.api.push(contract.CheckinReply{CustodyProofs: true, Stale: []contract.AttemptRef{ref1}})
			}
			h.cycle()
			select {
			case got := <-probed:
				if got != custody {
					t.Fatalf("wrong qualification custody: %+v", got)
				}
			case <-time.After(5 * time.Second):
				t.Fatal("the successor did not inspect the old tree")
			}
			if r, ok := h.report(ref1); !ok || r.Phase != contract.PhaseStaging || h.runner.count() != 0 {
				t.Fatalf("handoff released or replayed a live qualification: %+v", r)
			}
			exited.Store(true)
			if cancelled {
				h.until(func() bool {
					r, ok := h.report(ref1)
					return ok && r.Phase == contract.PhaseReleased
				}, true)
				if h.runner.count() != 0 {
					t.Fatal("cancelled attempt replayed after exit")
				}
			} else {
				h.until(h.phase(ref1, contract.PhaseRunning), true)
				if h.runner.count() != 1 {
					t.Fatal("attempt did not replay once after exit")
				}
			}
		})
	}
}

type blockedAttachmentRunner struct {
	*fakeRunner
	entered chan struct{}
	ready   chan struct{}
	result  chan error
}

func (r blockedAttachmentRunner) Start(ctx context.Context, s contract.ProcessSpec) (contract.Process, error) {
	close(r.entered)
	select {
	case <-ctx.Done():
		r.result <- ctx.Err()
		return nil, ctx.Err()
	case <-r.ready:
		p, err := r.fakeRunner.Start(ctx, s)
		r.result <- err
		return p, err
	}
}

// The queue sharing this machine's binary replaces it. The worker follows once
// a queue running that build answers. The owner's Off outlasts that and every
// other reason to restart: the next process would start On again.
func TestRestartFollowsTheQueueAndNeverUndoesOff(t *testing.T) {
	for _, off := range []bool{false, true} {
		t.Run(fmt.Sprintf("off=%v", off), func(t *testing.T) {
			h := newHarness(t)
			h.w.cfg.Replaced = func() bool { return true }
			h.w.cfg.OnDisk = func(context.Context) (string, error) { return "v2", nil }
			h.w.off = off
			h.api.push(contract.CheckinReply{QueueRelease: "v1", QueueReplaced: true})
			h.cycle()
			if h.w.restarting() {
				t.Fatal("ran a binary its queue has not run")
			}
			h.api.push(contract.CheckinReply{QueueRelease: "v2"})
			h.cycle()
			if h.w.restarting() == off {
				t.Fatalf("restarting = %v with off = %v", !off, off)
			}
			h.w.restartInto() // as a queue move or cluster discovery does
			if h.w.restarting() == off {
				t.Fatalf("restarting = %v with off = %v", !off, off)
			}
		})
	}
}

// Someone installs a newer build on a machine its queue does not share. The
// older approved release cannot replace it, so the worker takes it over rather
// than stop starting jobs. On the queue's own machine an unfinished install
// waits for the queue, and status says so.
func TestNewerInstallDoesNotStrandTheWorker(t *testing.T) {
	for _, c := range []struct {
		name          string
		queueReplaced bool
		disk          error
		restart       bool
		status        string
	}{
		{"another machine's queue", false, nil, true, ""},
		{"unfinished queue install", true, nil, false, "the installed myce is v3 and the queue runs v2"},
		{"file that does not run", false, errors.New("cut short"), false, "the installed myce does not run"},
	} {
		t.Run(c.name, func(t *testing.T) {
			h := newHarness(t)
			h.w.cfg.Version = "v2"
			h.w.cfg.Replaced = func() bool { return true }
			h.w.cfg.OnDisk = func(context.Context) (string, error) { return "v3", c.disk }
			h.w.cfg.Upgrade = func(context.Context, contract.ReleaseTarget) error { return ErrReleaseRefused }
			h.api.push(contract.CheckinReply{QueueRelease: "v2", QueueReplaced: c.queueReplaced, Release: &contract.ReleaseTarget{Version: "v2"}})
			h.cycle()
			if h.w.restarting() != c.restart {
				t.Fatalf("restarting = %v", h.w.restarting())
			}
			if c.restart {
				return
			}
			h.cycle()
			last := h.api.checkins[len(h.api.checkins)-1]
			if last.Inventory == nil || !strings.Contains(last.Inventory.WorkerService, c.status) {
				t.Fatalf("the queue was not told why no job starts: %+v", last.Inventory)
			}
		})
	}
}

func TestUpgradeDoesNotWaitForEnvironmentAttachment(t *testing.T) {
	// The worker replaces its binary, or the queue sharing it does.
	for _, by := range []string{"worker", "queue"} {
		t.Run(by, func(t *testing.T) { testUpgradeDuringAttachment(t, by) })
	}
}

func testUpgradeDuringAttachment(t *testing.T, by string) {
	h := newHarness(t)
	runner := blockedAttachmentRunner{fakeRunner: h.runner, entered: make(chan struct{}),
		ready: make(chan struct{}), result: make(chan error, 1)}
	h.w.cfg.Runner = runner
	h.w.cfg.Upgrade = func(context.Context, contract.ReleaseTarget) error { return nil }
	var replaced atomic.Bool
	h.w.cfg.Replaced = replaced.Load
	h.api.push(contract.CheckinReply{Directives: []contract.Directive{start(ref1)}})
	h.cycle()
	select {
	case <-runner.entered:
	case <-time.After(5 * time.Second):
		t.Fatal("the launch did not reach attachment")
	}
	upgraded := make(chan struct{})
	go func() {
		if by == "queue" {
			replaced.Store(true)
		} else {
			upgradeTo(h.w, &contract.ReleaseTarget{Version: "v7-next"})
		}
		close(upgraded)
	}()
	select {
	case <-upgraded:
	case <-time.After(5 * time.Second):
		close(runner.ready)
		<-upgraded
		t.Fatal("upgrade blocked on the waiting attachment")
	}
	close(runner.ready)
	select {
	case err := <-runner.result:
		if !errors.Is(err, errLaunchReexec) {
			t.Fatalf("attachment was permitted to launch after re-exec: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the ready attachment did not attempt its final handoff")
	}
	h.w.mu.Lock()
	custody := h.w.attempts[ref1].rec.Custody
	h.w.mu.Unlock()
	if custody != nil || h.runner.count() != 0 {
		t.Fatalf("the old worker recorded or started the job: %+v", custody)
	}
}

func TestStopCancelsWaitingEnvironmentAttachment(t *testing.T) {
	h := newHarness(t)
	runner := blockedAttachmentRunner{fakeRunner: h.runner, entered: make(chan struct{}),
		ready: make(chan struct{}), result: make(chan error, 1)}
	t.Cleanup(func() { close(runner.ready) })
	h.w.cfg.Runner = runner
	h.api.push(contract.CheckinReply{Directives: []contract.Directive{start(ref1)}})
	h.cycle()
	select {
	case <-runner.entered:
	case <-time.After(5 * time.Second):
		t.Fatal("the launch did not reach attachment")
	}
	h.api.push(contract.CheckinReply{Directives: []contract.Directive{{Ref: ref1, Action: contract.ActStop, Cause: contract.StopLeave}}})
	h.cycle()
	select {
	case err := <-runner.result:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("attachment did not report cancellation: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the stop did not cancel the attachment wait")
	}
	if h.runner.count() != 0 {
		t.Fatal("the cancelled attachment started a payload")
	}
}

func TestStartWindowExcludesLateEnvironmentAttachment(t *testing.T) {
	h := newHarness(t)
	runner := blockedAttachmentRunner{fakeRunner: h.runner, entered: make(chan struct{}),
		ready: make(chan struct{}), result: make(chan error, 1)}
	h.w.cfg.Runner = runner
	deadline := h.clock.Now().Add(time.Minute)
	h.api.push(contract.CheckinReply{Directives: []contract.Directive{start(ref1, func(l *contract.Launch) {
		l.StartBy = &deadline
	})}})
	h.cycle()
	select {
	case <-runner.entered:
	case <-time.After(5 * time.Second):
		t.Fatal("the launch did not reach attachment")
	}
	h.clock.Advance(time.Minute + time.Second)
	close(runner.ready)
	h.until(h.phase(ref1, contract.PhaseRefused), false)
	h.cycle()
	report, _ := h.report(ref1)
	if report.Cause == nil || report.Cause.Code != "start_deadline_exceeded" || h.runner.count() != 0 {
		t.Fatalf("late attachment: %+v, %d started", report, h.runner.count())
	}
}

func TestStoppedWorkerChecksExtensionSetupCustody(t *testing.T) {
	state := t.TempDir()
	dirs := attemptDirs(state, "job-1-1")
	if err := os.MkdirAll(custodyDir(state), 0700); err != nil {
		t.Fatal(err)
	}
	if err := writeRecord(state, record{Ref: ref1, Dirs: dirs}); err != nil {
		t.Fatal(err)
	}
	views := environmentViewsRoot(dirs)
	if err := os.MkdirAll(views, 0700); err != nil {
		t.Fatal(err)
	}
	setup := contract.Custody{Leader: 42, Birth: "setup", Dirs: contract.AttemptDirs{Root: views}}
	data, err := json.Marshal(setup)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(views, ".myce-build-step.json"), data, 0600); err != nil {
		t.Fatal(err)
	}
	for _, empty := range []bool{false, true} {
		runner := &fakeRunner{exited: func(c contract.Custody) bool {
			if c != setup {
				t.Fatalf("checked another tree: %+v", c)
			}
			return empty
		}}
		if got, err := AttemptTreesExited(state, runner); err != nil || got != empty {
			t.Fatalf("setup exited=%t: worker proof %t, %v", empty, got, err)
		}
	}
}

type blockedProbes struct {
	blockedBuildProbe
	views wheelProbeEnvs
}

func (blockedProbes) SupportsWheelImages() bool { return true }

func (p blockedProbes) ProbeWheelViews(ctx context.Context, root string, changed func()) error {
	return p.views.ProbeWheelViews(ctx, root, changed)
}

func TestUpgradeKeepsCustodyLockUntilReexec(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := makeHarness(t)
		cfg := h.config()
		entered, canceled, release, cleaned := make(chan struct{}), make(chan struct{}), make(chan struct{}), make(chan struct{})
		viewEntered := make(chan struct{})
		releaseCleanup := sync.OnceFunc(func() { close(release) })
		var viewCleaned atomic.Bool
		cfg.Envs = blockedProbes{
			blockedBuildProbe{entered: entered, cleanup: func() {
				close(canceled)
				<-release
				close(cleaned)
			}},
			wheelProbeEnvs{probe: func(ctx context.Context, _ string) error {
				close(viewEntered)
				<-ctx.Done()
				<-release
				time.Sleep(time.Second)
				viewCleaned.Store(true)
				return ctx.Err()
			}},
		}
		cfg.Upgrade = func(ctx context.Context, _ contract.ReleaseTarget) error {
			// Exercise cleanup with both probes in flight. If cancellation
			// reaches a probe before it starts, there's nothing to clean up.
			for _, started := range []<-chan struct{}{entered, viewEntered} {
				select {
				case <-started:
				case <-ctx.Done():
					return ctx.Err()
				}
			}
			return nil
		}
		restart := errors.New("restart reached")
		cfg.Restart = func() error {
			select {
			case <-cleaned:
			default:
				t.Error("re-exec ran before the build probe released its volume")
			}
			if !viewCleaned.Load() {
				t.Error("re-exec ran before the view probe removed its folder")
			}
			if lock, err := lockCustody(cfg.Node.StateRoot); err == nil {
				lock.Close()
				t.Error("another worker took custody before re-exec")
			}
			return restart
		}
		w, err := newWorker(cfg)
		if err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		t.Cleanup(func() { cancel(); releaseCleanup(); w.wg.Wait() })
		h.api.approved = &contract.ReleaseTarget{Version: "v7-next"}
		done := make(chan error, 1)
		go func() { done <- w.run(ctx) }()
		select {
		case <-canceled:
			synctest.Wait()
			releaseCleanup()
		case err := <-done:
			t.Fatalf("worker returned before canceling the probe: %v", err)
		case <-ctx.Done():
			t.Fatal("upgrade did not cancel the probe")
		}
		if err := <-done; !errors.Is(err, restart) {
			t.Fatalf("worker returned before restart: %v", err)
		}
	})
}

func TestRecoveredLaunchWaitsForCompleteLedger(t *testing.T) {
	h := newHarness(t)
	h.cycle()
	ref2 := contract.AttemptRef{Job: "job-2", Attempt: 1}
	for _, ref := range []contract.AttemptRef{ref1, ref2} {
		launch := *start(ref).Launch
		name, _ := attemptName(ref)
		rec := record{Ref: ref, Session: h.w.session, Launch: launch, Granted: h.clock.Now(), Dirs: attemptDirs(h.root, name)}
		if err := writeRecord(h.root, rec); err != nil {
			t.Fatal(err)
		}
	}
	h.prober.set(func(s *contract.Sample) {
		s.Pools = []contract.Pool{{Name: "ram", CapacityBytes: 8 << 30, FreeBytes: 8 << 30}}
		s.Disk = []contract.DiskVolume{{StateRoot: true, CacheRoot: true}} // no room
	})
	h.restart()
	marker := filepath.Join(custodyDir(h.root), ledgerName)
	if err := os.Remove(marker); err != nil {
		t.Fatal(err)
	}
	h.cycle()
	if h.api.last().SetupPermits != 1 || h.freeSetups() != -1 {
		t.Fatal("both recovered setups should count against the smaller window")
	}
	if h.api.last().LedgerComplete || h.runner.count() != 0 {
		t.Fatal("incomplete check-in admitted a recovered launch")
	}
	if err := writeAtomic(marker, []byte(h.w.ledger)); err != nil {
		t.Fatal(err)
	}
	h.until(h.phase(ref1, contract.PhaseRunning), true)
	h.until(h.phase(ref2, contract.PhaseRunning), true)
	if h.freeSetups() != 1 {
		t.Fatal("replayed setup held its permit after launch")
	}
	if h.runner.count() != 2 {
		t.Fatal("recovery did not start each attempt exactly once")
	}
}

type drainingPublisher struct {
	fakePublisher
	drain chan struct{}
}

func (p drainingPublisher) Run(ctx context.Context) error {
	<-ctx.Done()
	<-p.drain
	return nil
}

func TestRestartWaitsForCheckpointPublisher(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := makeHarness(t)
		drain := make(chan struct{})
		h.publish = func(_ contract.AttemptRef, dir, _ string) Publisher {
			return drainingPublisher{fakePublisher{ev: h.ev, xfer: h.xfer, dir: dir}, drain}
		}
		h.boot()
		defer close(drain)
		h.api.push(contract.CheckinReply{Directives: []contract.Directive{start(ref1, resumable)}})
		h.cycle()
		synctest.Wait()
		if !h.phase(ref1, contract.PhaseRunning)() {
			t.Fatal("resumable attempt did not start")
		}
		h.stop()
		done := make(chan struct{})
		go func() {
			h.w.wg.Wait()
			close(done)
		}()
		synctest.Wait()
		select {
		case <-done:
			t.Fatal("worker returned while the old publisher still owned the checkpoint directory")
		default:
		}
	})
}

// A resumable attempt that exits while its worker is down, or after the
// restart but before the first check-in rebinds it, still publishes its
// final save, then its result, once the queue holds it under the new session.
func TestRestartPublishesAdoptedExitsFinalSave(t *testing.T) {
	t.Run("ready launcher", func(t *testing.T) { testRestartPublishesAdoptedExitsFinalSave(t, false) })
	t.Run("launcher keeps timing out", func(t *testing.T) { testRestartPublishesAdoptedExitsFinalSave(t, true) })
}

func testRestartPublishesAdoptedExitsFinalSave(t *testing.T, blocked bool) {
	h := newHarness(t)
	h.publish = func(ref contract.AttemptRef, dir, session string) Publisher {
		return files.NewPublisher(h.xfer, h.api, "node-a", session, dir, ref)
	}
	h.restart()
	h.api.push(contract.CheckinReply{Directives: []contract.Directive{start(ref1, resumable)}})
	h.cycle()
	h.until(h.phase(ref1, contract.PhaseRunning), false)
	live := h.runner.proc(0)
	h.runner.adopt[ref1] = live
	previous := h.w.session
	h.stop()
	h.w.wg.Wait()
	live.mu.Lock()
	live.verified = true
	live.mu.Unlock()
	var checks atomic.Int32
	retried := make(chan struct{})
	cfg := h.config()
	cfg.CheckLaunch = func(context.Context) error {
		check := checks.Add(1)
		if !blocked {
			return nil
		}
		switch check {
		case 1, 2:
			return context.DeadlineExceeded
		case 3:
			close(retried)
		}
		return errors.New("launcher still unavailable after two timeouts")
	}
	h.bootWith(cfg)
	if blocked {
		ref2 := contract.AttemptRef{Job: "job-2", Attempt: 1}
		// Even a reply from an older queue cannot start new work.
		h.api.push(contract.CheckinReply{Directives: []contract.Directive{start(ref2)}})
		h.cycle()
		report, ok := h.report(ref1)
		if c := h.api.last(); c.PreviousSession != previous || c.Session == previous ||
			!c.Sample.LauncherPending || !ok || report.Phase != contract.PhaseRunning || !report.LiveTree {
			t.Fatalf("first check-in: previous session matched=%t, new session=%t, launcher pending=%t, report=%+v",
				c.PreviousSession == previous, c.Session != previous, c.Sample.LauncherPending, report)
		}
		if !h.gone(ref2)() {
			t.Fatal("accepted a new start while the launcher was pending")
		}
		select {
		case <-retried:
		case <-time.After(5 * time.Second):
			t.Fatal("launcher check did not retry both timeouts")
		}
	} else {
		// The successful first probe makes the worker eligible without
		// advancing the check-in clock or waiting for a queue round.
		h.wait(func() bool {
			h.w.mu.Lock()
			defer h.w.mu.Unlock()
			return !h.w.launcherPending
		}, false, func() { h.w.sampleHost(h.ctx) })
		if got := checks.Load(); got != 1 {
			t.Fatalf("healthy launcher checks = %d, want 1", got)
		}
	}
	// The job writes its final save and exits, even while the launcher
	// is unavailable. The healthy case checks an exit before rebinding.
	h.api.mu.Lock()
	h.api.pendingCheckpoint = true
	h.api.mu.Unlock()
	dir := h.runner.spec(0).Dirs.Checkpoint
	writeGeneration(t, h, dir, 9, []byte(`{"step": 9}`))
	live.exit(contract.Exit{Code: 0})
	for deadline := time.Now().Add(5 * time.Second); !h.phase(ref1, contract.PhaseExited)(); time.Sleep(time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("the adopted exit was not seen")
		}
	}
	if got := h.ev.all(); !blocked && (slices.Contains(got, "checkpoint pending") || slices.Contains(got, "complete")) {
		t.Fatalf("published before full rebind: %v", got)
	}
	h.cycle()
	h.until(func() bool { return slices.Contains(h.ev.all(), "checkpoint pending") }, false)
	if _, ok := h.api.result(); ok {
		t.Fatal("result overtook the pending final checkpoint")
	}
	h.api.mu.Lock()
	h.api.pendingCheckpoint = false
	h.api.mu.Unlock()
	h.until(func() bool { return slices.Contains(h.ev.all(), "complete") }, true)
	trace := h.ev.all()
	if save, result := slices.Index(trace, "save"), slices.Index(trace, "complete"); save < 0 || save >= result {
		t.Fatalf("final save did not precede the result: %v", trace)
	}
	res, _ := h.api.result()
	h.api.mu.Lock()
	saves := h.api.saves
	h.api.mu.Unlock()
	if !res.Success || len(saves) != 1 || saves[0].Checkpoint.Generation != 9 || saves[0].Session != h.w.session {
		t.Fatalf("result %+v, saves %+v", res, saves)
	}
	if blocked && !h.api.last().Sample.LauncherPending {
		t.Fatal("the result should have arrived while the launcher was still pending")
	}
}

// A restarted worker resumes the adopted tree's log from the supervisor's
// file at the bytes its spool already holds from the tree, whatever came
// before the tree (environment preparation), so the queue's log has no gap
// and no repeat.
func TestRestartResumesAdoptedLog(t *testing.T) {
	t.Run("current worker", func(t *testing.T) { testRestartResumesAdoptedLog(t, false) })
	t.Run("older worker", func(t *testing.T) { testRestartResumesAdoptedLog(t, true) })
}

func testRestartResumesAdoptedLog(t *testing.T, legacy bool) {
	h := newHarness(t)
	h.api.logsOffline = legacy
	h.api.push(contract.CheckinReply{Directives: []contract.Directive{start(ref1, func(l *contract.Launch) {
		l.Variant.Environment = &contract.EnvironmentRecipe{}
	})}})
	h.cycle()
	h.until(h.phase(ref1, contract.PhaseRunning), false)
	if _, err := h.runner.spec(0).Logs.Write([]byte("one\n")); err != nil {
		t.Fatal(err)
	}
	live := h.runner.proc(0)
	h.runner.adopt[ref1] = live
	want := "environment ready\none\ntwo\n"
	if legacy {
		// Treat the preparation prefix as an older worker's spool, which
		// can contain raw installer output even though the job has started.
		h.w.mu.Lock()
		rec := h.w.attempts[ref1].rec
		h.w.mu.Unlock()
		rec.PrivateInstallerLogs = false
		if err := writeRecord(h.root, rec); err != nil {
			t.Fatal(err)
		}
		want = "one\ntwo\n"
	}
	h.restart()
	h.api.mu.Lock()
	h.api.logsOffline = false
	h.api.mu.Unlock()
	h.runner.mu.Lock()
	from, logs := h.runner.adoptFrom, h.runner.adoptLogs
	h.runner.mu.Unlock()
	if from != int64(len("one\n")) {
		t.Fatalf("adopted from byte %d of the tree's output, want %d", from, len("one\n"))
	}
	logs.Write([]byte("two\n")) // the supervisor's log from there
	h.cycle()
	live.exit(contract.Exit{Code: 0})
	h.until(func() bool { _, ok := h.api.result(); return ok }, false)
	h.api.mu.Lock()
	got := strings.Join(h.api.logs, "")
	h.api.mu.Unlock()
	if got != want {
		t.Fatalf("logs %q, want %q", got, want)
	}
}

// A job that was still being prepared when its worker restarted starts over in
// an empty folder, but the queue keeps the output it already has. Its later
// output follows that, so its result still arrives and its room comes free.
func TestRestartBeforeStartKeepsTheLogInStep(t *testing.T) {
	const sent = "environment ready\n"
	begin := func(t *testing.T) *harness {
		h := newHarness(t)
		h.cycle()
		l := *start(ref1).Launch
		dirs := attemptDirs(h.root, "job-1-1")
		leftover := filepath.Join(dirs.Work, "half staged")
		if err := errors.Join(makeDirs(dirs), os.WriteFile(leftover, nil, 0o600),
			os.WriteFile(filepath.Join(dirs.Root, "log"), []byte(sent), 0o600),
			os.WriteFile(filepath.Join(dirs.Root, contract.LogSentFile), fmt.Append(nil, len(sent)), 0o600),
			writeRecord(h.root, record{Ref: ref1, Session: h.w.session, Launch: l, Dirs: dirs, Granted: h.clock.Now(), PrivateInstallerLogs: true})); err != nil {
			t.Fatal(err)
		}
		h.api.mu.Lock()
		h.api.logs, h.api.logBytes = []string{sent}, map[contract.AttemptRef]int64{ref1: int64(len(sent))}
		h.api.mu.Unlock()
		h.restart()
		h.cycle()
		h.until(h.phase(ref1, contract.PhaseRunning), false)
		if _, err := os.Stat(leftover); !os.IsNotExist(err) {
			t.Fatalf("the folder of the earlier try was not emptied: %v", err)
		}
		return h
	}
	finish := func(t *testing.T, h *harness, want string) {
		h.runner.proc(0).exit(contract.Exit{Code: 143, Signaled: true})
		h.until(func() bool { _, ok := h.api.result(); return ok }, true)
		h.api.mu.Lock()
		defer h.api.mu.Unlock()
		if got := strings.Join(h.api.logs, ""); got != want {
			t.Fatalf("logs %q, want %q", got, want)
		}
	}
	t.Run("less than was sent", func(t *testing.T) {
		h := begin(t)
		h.runner.spec(0).Logs.Write([]byte("Terminated\n"))
		finish(t, h, sent+"Terminated\n")
	})
	t.Run("more than was sent", func(t *testing.T) {
		h := begin(t)
		h.runner.spec(0).Logs.Write([]byte("a first line longer than that\n"))
		finish(t, h, sent+"a first line longer than that\n")
	})
	t.Run("the queue takes no log", func(t *testing.T) {
		h := begin(t)
		h.runner.spec(0).Logs.Write([]byte("Terminated\n"))
		fail := func(v bool) { h.api.mu.Lock(); h.api.logsOffline = v; h.api.mu.Unlock() }
		fail(true)
		h.runner.proc(0).exit(contract.Exit{Code: 143, Signaled: true})
		h.until(func() bool { r, _ := h.report(ref1); return r.Phase == contract.PhaseExited && r.Held != "" }, false)
		fail(false)
		h.until(func() bool { _, ok := h.api.result(); return ok }, true)
	})
	// What an older worker left, and what losing power can leave.
	t.Run("its log is gone", func(t *testing.T) {
		h := begin(t)
		h.runner.spec(0).Logs.Write([]byte("Terminated\n"))
		h.api.setOffline(true)
		h.runner.proc(0).exit(contract.Exit{Code: 143, Signaled: true})
		// An exited attempt can still be settling. This fixture restores a
		// saved result with a missing log cursor, so wait for the journal.
		h.until(func() bool {
			h.w.mu.Lock()
			defer h.w.mu.Unlock()
			return h.w.attempts[ref1].rec.Result != nil
		}, false)
		h.stop()
		h.w.wg.Wait()
		root := attemptDirs(h.root, "job-1-1").Root
		if err := errors.Join(os.WriteFile(filepath.Join(root, "log"), []byte("Terminated\n"), 0o600),
			os.RemoveAll(filepath.Join(root, contract.LogSentFile))); err != nil {
			t.Fatal(err)
		}
		h.api.setOffline(false)
		h.boot()
		h.until(func() bool { _, ok := h.api.result(); return ok }, true)
		h.api.mu.Lock()
		defer h.api.mu.Unlock()
		if got := strings.Join(h.api.logs, ""); got != sent+"Terminated\n" {
			t.Fatalf("logs %q", got)
		}
	})
}

// The worker can restart again after it noticed that a log lost output. What
// the job writes from then on still follows what the queue has.
func TestLostLogStaysInStepAfterAnotherRestart(t *testing.T) {
	root, had := t.TempDir(), strings.Repeat("o", 45)
	api := &fakeAPI{stale: map[contract.AttemptRef]bool{}, logs: []string{had}, logBytes: map[contract.AttemptRef]int64{ref1: 45}, session: "s"}
	want := had
	for _, text := range []string{"Terminated\n", strings.Repeat("n", 60) + "\n", "last\n"} {
		s, err := openSpool(root)
		if err != nil {
			t.Fatal(err)
		}
		s.Write([]byte(text))
		w := &worker{session: "s"}
		w.cfg.API = api
		if err := w.flushAttempt(t.Context(), &attempt{ref: ref1, spool: s}, true); err != nil {
			t.Fatal(err)
		}
		s.close()
		if want += text; strings.Join(api.logs, "") != want {
			t.Fatalf("logs %q, want %q", api.logs, want)
		}
	}
}

type installerRecoveryRunner struct {
	*fakeRunner
	step    string
	grant   time.Time
	proved  atomic.Bool
	checked atomic.Bool
}

func (r *installerRecoveryRunner) PriorBootBuildExited(_ context.Context, step string, grant time.Time) bool {
	r.checked.Store(true)
	return step == r.step && grant.Equal(r.grant) && r.proved.Load()
}

func TestRestartReplaysPrivateAttemptWithoutLegacyInstallerLogs(t *testing.T) {
	for _, stage := range []string{"installer", "extension setup", "local qualification"} {
		t.Run(stage, func(t *testing.T) { restartPrivateInstall(t, stage) })
	}
}

func restartPrivateInstall(t *testing.T, stage string) {
	h := newHarness(t)
	h.cycle()
	l := *start(ref1, func(l *contract.Launch) {
		l.WorkerData = contract.WorkerDataEphemeral
		l.Variant.Environment = &contract.EnvironmentRecipe{}
		l.Check = stage == "extension setup"
	}).Launch
	dirs := attemptDirs(h.root, "job-1-1")
	if err := makeDirs(dirs); err != nil {
		t.Fatal(err)
	}
	const private = "private installer text from the previous worker\n"
	logPath := filepath.Join(dirs.Root, "log")
	if err := os.WriteFile(logPath, []byte(private), 0600); err != nil {
		t.Fatal(err)
	}
	rec := record{Ref: ref1, Session: h.w.session, Launch: l, Dirs: dirs, Granted: h.clock.Now(), PrivateData: true}
	if err := writeRecord(h.root, rec); err != nil {
		t.Fatal(err)
	}
	step := filepath.Join(privateEnvironmentRoot(dirs), "envs-v2", strings.Repeat("a", 64), ".myce-build-step.json")
	switch stage {
	case "extension setup":
		step = filepath.Join(environmentViewsRoot(dirs), ".myce-build-step.json")
	case "local qualification":
		step = filepath.Join(qualificationRoot(dirs), ".myce-build-step.json")
	}
	if err := os.MkdirAll(filepath.Dir(step), 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(step, nil, 0600); err != nil {
		t.Fatal(err)
	}
	h.stop()
	h.w.wg.Wait()
	proof := &installerRecoveryRunner{fakeRunner: h.runner, step: step, grant: rec.Granted}
	cfg := h.config()
	cfg.Runner = proof
	h.bootWith(cfg)
	h.cycle()
	h.until(proof.checked.Load, true)
	if _, err := os.Stat(step); err != nil || h.runner.count() != 0 {
		t.Fatalf("replayed or cleared an unverified installer: %v", err)
	}
	proof.proved.Store(true)
	h.until(h.phase(ref1, contract.PhaseRunning), true)
	if _, err := os.Stat(step); !os.IsNotExist(err) || h.runner.count() != 1 {
		t.Fatalf("installer journal after proven exit: %v, starts %d", err, h.runner.count())
	}
	if data, err := os.ReadFile(logPath); err != nil || !strings.HasPrefix(string(data), private) {
		t.Fatalf("old bytes were not preserved locally: %q, %v", data, err)
	}
	if _, err := io.WriteString(h.runner.spec(0).Logs, "job output\n"); err != nil {
		t.Fatal(err)
	}
	h.runner.proc(0).exit(contract.Exit{Code: 0})
	h.until(func() bool { _, ok := h.api.result(); return ok }, false)
	h.api.mu.Lock()
	got := strings.Join(h.api.logs, "")
	h.api.mu.Unlock()
	if got != "environment ready\njob output\n" {
		t.Fatalf("uploaded logs %q", got)
	}
}

func TestReleaseConfirmsResultAfterLostCompleteReply(t *testing.T) {
	h := newHarness(t)
	h.api.loseComplete = true
	h.api.push(contract.CheckinReply{Directives: []contract.Directive{start(ref1)}})
	h.cycle()
	h.until(h.phase(ref1, contract.PhaseRunning), false)
	root := h.runner.spec(0).Dirs.Root
	h.runner.proc(0).exit(contract.Exit{Code: 0})
	h.until(func() bool { _, ok := h.api.result(); return ok }, false)

	// The check-in proves transfer before the next retry of Complete.
	release := contract.Directive{Ref: ref1, Action: contract.ActRelease, ResultAccepted: true}
	h.api.push(contract.CheckinReply{Directives: []contract.Directive{release}})
	h.cycle()
	h.untilReleased(ref1, true)
	if _, err := os.Stat(root); !os.IsNotExist(err) {
		t.Fatalf("retained the accepted attempt's scratch: %v", err)
	}
	h.api.mu.Lock()
	defer h.api.mu.Unlock()
	if len(h.api.results) != 1 {
		t.Fatalf("sent the accepted result %d times", len(h.api.results))
	}
}

// A restarted worker sends nothing under its new session until a check-in
// has rebound the attempts, even across a second restart before that
// check-in: the queue would refuse it as stale, and a refused result is
// dropped with the attempt.
func TestRestartDeliversOnlyAfterRebind(t *testing.T) {
	h := newHarness(t)
	h.api.push(contract.CheckinReply{Directives: []contract.Directive{start(ref1)}})
	h.cycle()
	h.until(h.phase(ref1, contract.PhaseRunning), false)
	bound := h.w.session
	if _, err := h.runner.spec(0).Logs.Write([]byte("last words\n")); err != nil {
		t.Fatal(err)
	}
	h.api.setOffline(true)
	h.runner.proc(0).exit(contract.Exit{Code: 0})
	h.until(func() bool {
		h.w.mu.Lock()
		defer h.w.mu.Unlock()
		return h.w.attempts[ref1].rec.Result != nil
	}, false)
	h.restart()
	h.restart() // again before any check-in got through
	h.api.setOffline(false)
	for range 3 { // retries come due, but no check-in has been made
		h.clock.Advance(firstPeriod)
		time.Sleep(20 * time.Millisecond)
	}
	if _, ok := h.api.result(); ok {
		t.Fatal("result sent before the attempt was rebound")
	}
	if _, err := os.Stat(recordPath(h.root, ref1)); err != nil {
		t.Fatalf("custody record lost before delivery: %v", err)
	}
	h.cycle()
	if c := h.api.last(); c.PreviousSession != bound {
		t.Fatalf("previous_session %q, want the bound session %q", c.PreviousSession, bound)
	}
	h.until(func() bool { _, ok := h.api.result(); return ok }, false)
	if res, _ := h.api.result(); !res.Success || res.Session != h.w.session {
		t.Fatalf("result: %+v", res)
	}
	h.api.mu.Lock()
	logs := strings.Join(h.api.logs, "")
	h.api.mu.Unlock()
	if logs != "last words\n" {
		t.Fatalf("logs %q", logs)
	}
}

// An attempt draining its log backlog over a slow link before its result
// never holds up the machine's check-ins.
func TestLogDrainDoesNotDelayCheckins(t *testing.T) {
	h := newHarness(t)
	ref2 := contract.AttemptRef{Job: "job-2", Attempt: 1}
	h.api.push(contract.CheckinReply{Directives: []contract.Directive{start(ref1), start(ref2)}})
	h.cycle()
	h.until(func() bool { return h.phase(ref1, contract.PhaseRunning)() && h.phase(ref2, contract.PhaseRunning)() }, false)
	finishing := h.runner.proc(0)
	if _, err := h.runner.spec(0).Logs.Write([]byte("backlog\n")); err != nil {
		t.Fatal(err)
	}
	gate := make(chan struct{})
	h.api.mu.Lock()
	h.api.logGate = gate
	h.api.mu.Unlock()
	finishing.exit(contract.Exit{Code: 0})
	h.w.mu.Lock()
	sp := h.w.attempts[finishing.ref].spool
	h.w.mu.Unlock()
	for deadline := time.Now().Add(5 * time.Second); sp.send.TryLock(); { // until the drain holds the sender, waiting on the link
		sp.send.Unlock()
		if time.Now().After(deadline) {
			t.Fatal("the result's log drain never started")
		}
		time.Sleep(time.Millisecond)
	}
	done := make(chan struct{})
	go func() { h.cycle(); close(done) }()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		close(gate)
		t.Fatal("a check-in waited on another attempt's log delivery")
	}
	close(gate)
	h.until(func() bool { _, ok := h.api.result(); return ok }, false)
}

// A result refused because retention is removing a file it names sends the
// outputs again before it is retried, so the queue gets bytes the sweep
// cannot remove.
func TestRetentionRefusalResendsOutputs(t *testing.T) {
	h := newHarness(t)
	h.api.push(contract.CheckinReply{Directives: []contract.Directive{start(ref1, func(l *contract.Launch) { l.Outputs = map[string]string{"r.txt": "r.txt"} })}})
	h.cycle()
	h.until(h.phase(ref1, contract.PhaseRunning), false)
	if err := os.WriteFile(filepath.Join(h.runner.spec(0).Dirs.Work, "r.txt"), []byte("hi\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	h.api.mu.Lock()
	h.api.busy = 1
	h.api.mu.Unlock()
	h.runner.proc(0).exit(contract.Exit{Code: 0})
	h.until(func() bool { _, ok := h.api.result(); return ok }, true)
	h.xfer.mu.Lock()
	puts := h.xfer.puts
	h.xfer.mu.Unlock()
	if res, _ := h.api.result(); !res.Success || res.Outputs["r.txt"].SizeBytes != 3 || puts != 2 {
		t.Fatalf("result %+v after %d uploads", res, puts)
	}
}

// Outputs the command left broken are the job's fault; a file store that
// refuses them for good is Mycelium's, a host fault the queue requeues.
func TestCommandExitGuidance(t *testing.T) {
	const missing = "ModuleNotFoundError: No module named 'private_name'\n"
	// The spool can also contain preparation output from an older worker.
	spool, err := openSpool(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer spool.close()
	if _, err := io.WriteString(spool, missing+"ordinary exit\n"); err != nil || spool.commandHint(int64(len(missing))) != "" {
		t.Fatalf("consulted preparation output: %v", err)
	}
	for _, c := range []struct{ log, output, want string }{
		{"", missing, "Python"},
		{"", "Error [ERR_MODULE_NOT_FOUND]: Cannot find package 'private_name'\n", "Node"},
		{"", "./private_name: error while loading shared libraries: private.so\n", "libraries"},
		{"", "RuntimeError: CUDA error: no kernel image is available for execution on the device\n", "accelerator"},
		{"none", missing, ""},
		{"", missing + strings.Repeat("x", 16384) + "\nexit 1\n", ""},
		{"", "other error in private_name\n", ""},
	} {
		h := newHarness(t)
		h.api.push(contract.CheckinReply{Directives: []contract.Directive{start(ref1, func(l *contract.Launch) { l.Logs = c.log })}})
		h.cycle()
		h.until(h.phase(ref1, contract.PhaseRunning), false)
		spec := h.runner.spec(0)
		if spec.DiscardOutput != (c.log == "none") {
			t.Fatal("runtime did not receive the output policy")
		}
		if _, err := io.WriteString(spec.Logs, c.output); err != nil {
			t.Fatal(err)
		}
		if c.log == "none" {
			if info, err := os.Stat(filepath.Join(spec.Dirs.Root, "log")); err != nil || info.Size() != 0 {
				t.Fatalf("command output was spooled: %v, %v", info, err)
			}
		}
		h.runner.proc(0).exit(contract.Exit{Code: 1})
		h.until(func() bool { _, ok := h.api.result(); return ok }, false)
		r, _ := h.api.result()
		cause := r.Cause
		if r.Success || r.Outcome != contract.OutcomeJobFault || cause == nil || cause.Class != "command_exit" ||
			cause.ExitCode == nil || *cause.ExitCode != 1 || strings.Contains(cause.Reason, "private") ||
			(c.want == "") != (cause.Reason == "") || !strings.Contains(cause.Reason, c.want) {
			t.Fatalf("logs=%q want %q: %+v", c.log, c.want, cause)
		}
	}
}

// A job that crashed twice in production left no exit code, signal or log to
// say how it ended.
func TestCommandSignalIsReported(t *testing.T) {
	h := newHarness(t)
	h.api.push(contract.CheckinReply{Directives: []contract.Directive{start(ref1)}})
	h.cycle()
	h.until(h.phase(ref1, contract.PhaseRunning), false)
	h.runner.proc(0).exit(contract.Exit{Code: 139, Signaled: true})
	h.until(func() bool { _, ok := h.api.result(); return ok }, false)
	r, _ := h.api.result()
	if r.Outcome != contract.OutcomeJobFault || r.ExitCode != nil || r.Cause == nil || r.Cause.Class != "command_exit" ||
		!strings.Contains(r.Cause.Reason, "signal 11 (segmentation fault)") {
		t.Fatalf("signal lost from the result: %+v cause %+v", r, r.Cause)
	}
}

func TestOutputFaultsNameWhoseFault(t *testing.T) {
	for _, c := range []struct {
		name    string
		write   bool
		refuse  error
		outcome contract.Outcome
		class   string
		code    string
	}{
		{"a missing output", false, nil, contract.OutcomeJobFault, "job", "output_contract"},
		{"an upload the file store refuses", true, &contract.APIError{Status: 409, Code: "file_upload_conflict"}, contract.OutcomeHostFault, "host", "output_upload"},
	} {
		t.Run(c.name, func(t *testing.T) {
			h := newHarness(t)
			h.xfer.mu.Lock()
			h.xfer.refuse = c.refuse
			h.xfer.mu.Unlock()
			h.api.push(contract.CheckinReply{Directives: []contract.Directive{start(ref1, func(l *contract.Launch) { l.Outputs = map[string]string{"r.txt": "r.txt"} })}})
			h.cycle()
			h.until(h.phase(ref1, contract.PhaseRunning), false)
			if c.write {
				if err := os.WriteFile(filepath.Join(h.runner.spec(0).Dirs.Work, "r.txt"), []byte("hi\n"), 0o600); err != nil {
					t.Fatal(err)
				}
			}
			h.runner.proc(0).exit(contract.Exit{Code: 0})
			h.until(func() bool { _, ok := h.api.result(); return ok }, false)
			res, _ := h.api.result()
			if res.Success || res.Outcome != c.outcome || res.Cause == nil || res.Cause.Class != c.class || res.Cause.Code != c.code ||
				c.class == "job" && !strings.Contains(res.Cause.Reason, `"r.txt"`) {
				t.Fatalf("result %+v cause %+v, want %s (%s %s)", res, res.Cause, c.outcome, c.class, c.code)
			}
		})
	}
}

// A stale directive ends the tree through the stop path and preserves the
// local files once it exits, sending no result. A plain tree is killed at once;
// an XPU tree, returning after a partition, is asked to stop and drains
// cooperatively, never killed, and holds both of its cards until it exits.
func TestStaleStopsAndPreserves(t *testing.T) {
	for _, xpu := range []bool{false, true} {
		t.Run(fmt.Sprint("xpu=", xpu), func(t *testing.T) {
			h := newHarness(t)
			h.api.custodyProofs = xpu
			h.w.mu.Lock()
			h.w.inventory.Devices = append(h.w.inventory.Devices, contract.Device{ID: "fake:1", Platform: "fake", Selector: "1"})
			h.w.mu.Unlock()
			h.api.push(contract.CheckinReply{Directives: []contract.Directive{start(ref1, func(l *contract.Launch) {
				if xpu {
					l.Variant.Target.Platform, l.Variant.Cards, l.Devices = "xpu", 1, []string{"fake:0", "fake:1"}
					l.WholeDevices = true
				}
			})}})
			h.cycle()
			h.until(h.phase(ref1, contract.PhaseRunning), false)
			root := h.runner.spec(0).Dirs.Root
			h.api.push(contract.CheckinReply{Stale: []contract.AttemptRef{ref1}, CustodyProofs: xpu})
			h.cycle()
			p := h.runner.proc(0)
			if !xpu {
				h.until(func() bool { _, killed, _ := p.state(); return killed == 1 }, false)
			}
			term, killed, _ := p.state()
			if !xpu && killed != 1 {
				t.Fatal("stale tree not killed")
			}
			if xpu {
				if term != 1 || killed != 0 {
					t.Fatalf("stale XPU tree: terminate %d kill %d", term, killed)
				}
				for i, device := range []string{"fake:0", "fake:1"} {
					ref := contract.AttemptRef{Job: fmt.Sprintf("job-%d", i+2), Attempt: 1}
					h.api.push(contract.CheckinReply{Directives: []contract.Directive{start(ref, func(l *contract.Launch) {
						l.Variant.Target.Platform, l.Variant.Cards, l.Devices, l.WholeDevices = "xpu", 1, []string{device}, true
					})}})
					h.cycle()
					h.until(h.phase(ref, contract.PhaseRefused), false)
				}
				h.clock.Advance(time.Hour) // no grace ends a cooperative stop
				time.Sleep(20 * time.Millisecond)
				if _, killed, _ := p.state(); killed != 0 {
					t.Fatal("stale XPU tree killed")
				}
				if _, err := os.Stat(root); err != nil {
					t.Fatal("cleaned before the XPU tree exited")
				}
				h.api.setOffline(true)
				p.exit(contract.Exit{Code: 0})
				h.until(h.phase(ref1, contract.PhaseReleased), false)
				// Restart after cooperative exit but before the queue can
				// acknowledge release. The record must survive re-exec.
				h.restart()
				h.api.setOffline(false)
				h.cycle()
				if r, ok := h.report(ref1); !ok || r.Phase != contract.PhaseReleased {
					t.Fatalf("lost release evidence on re-exec: %+v", r)
				}
			}
			h.until(h.gone(ref1), false)
			if _, err := os.Stat(root); err != nil {
				t.Fatal("stale attempt was removed")
			}
			if _, err := os.Stat(recordPath(h.root, ref1)); !os.IsNotExist(err) {
				t.Fatal("custody record left")
			}
			if _, ok := h.api.result(); ok {
				t.Fatal("a stale attempt sent a result")
			}
		})
	}
}

// Offline for N periods: jobs keep running, nothing new starts, and the
// buffered logs arrive in order, before the result.
func TestOfflineBuffersLogsInOrder(t *testing.T) {
	h := newHarness(t)
	h.api.push(contract.CheckinReply{Directives: []contract.Directive{start(ref1)}})
	h.cycle()
	h.until(h.phase(ref1, contract.PhaseRunning), false)
	logs := h.runner.spec(0).Logs
	h.api.setOffline(true)
	var want strings.Builder
	for i := range 5 {
		line := "line " + string(rune('0'+i)) + "\n"
		want.WriteString(line)
		if _, err := logs.Write([]byte(line)); err != nil {
			t.Fatal(err)
		}
		h.clock.Advance(firstPeriod)
		h.cycle()
	}
	h.runner.proc(0).exit(contract.Exit{Code: 0})
	for range 3 {
		h.clock.Advance(firstPeriod)
		h.cycle()
	}
	if h.runner.count() != 1 {
		t.Fatal("started work while offline")
	}
	if _, killed, _ := h.runner.proc(0).state(); killed != 0 {
		t.Fatal("offline killed a running job")
	}
	h.api.setOffline(false)
	h.until(func() bool { _, ok := h.api.result(); return ok }, true)
	h.api.mu.Lock()
	got := strings.Join(h.api.logs, "")
	h.api.mu.Unlock()
	if got != want.String() {
		t.Fatalf("logs %q, want %q", got, want.String())
	}
}

// A reader shows each chunk as text, so a chunk never splits a character.
func TestLogChunksKeepCharactersWhole(t *testing.T) {
	s, err := openSpool(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer s.close()
	write := func(text string) {
		if _, err := s.Write([]byte(text)); err != nil {
			t.Fatal(err)
		}
	}
	read := func(last bool, want string) {
		t.Helper()
		got, err := s.next(last)
		if err != nil || string(got) != want {
			t.Fatalf("chunk of %d bytes, want %d: %v", len(got), len(want), err)
		}
		s.sent += int64(len(got))
	}
	write("caf\xc3")
	read(false, "caf")
	read(false, "") // wait for the rest
	write("\xa9 ")
	read(false, "\u00e9 ")
	long := strings.Repeat("\u20ac", contract.LogSpanLimit/3+1) // no line break, and 3 does not divide the limit
	write(long)
	whole := contract.LogSpanLimit / 3 * 3
	read(true, long[:whole])
	read(true, long[whole:])
	write("end\xe2\x82") // not text, and nothing follows
	read(false, "end")
	read(true, "\xe2\x82")
}

// Round-9 B5: a production command never begins after its start cutoff:
// the worker refuses the launch, and nothing runs. A command that begins
// is reported started only once main itself has (after its sidecars were
// ready), stamped with when it began.
func TestStartWindowAtLaunch(t *testing.T) {
	h := newHarness(t)
	past := h.clock.Now().Add(-time.Second)
	h.api.push(contract.CheckinReply{Directives: []contract.Directive{start(ref1, func(l *contract.Launch) { l.StartBy = &past })}})
	h.cycle()
	h.until(h.phase(ref1, contract.PhaseRefused), false)
	h.cycle()
	if r, _ := h.report(ref1); r.Cause == nil || r.Cause.Code != "start_deadline_exceeded" || r.Started || h.runner.count() != 0 {
		t.Fatalf("late launch: %+v, %d started", r, h.runner.count())
	}

	h = newHarness(t)
	h.runner.waiting = true
	soon := h.clock.Now().Add(time.Minute)
	h.api.push(contract.CheckinReply{Directives: []contract.Directive{start(ref1, func(l *contract.Launch) { l.StartBy = &soon })}})
	h.cycle()
	h.until(h.phase(ref1, contract.PhaseRunning), false)
	h.cycle()
	if r, _ := h.report(ref1); r.Started || r.StartedAt != nil {
		t.Fatalf("reported started before main began: %+v", r)
	}
	began := time.Unix(1_000_000, 0)
	p := h.runner.proc(0)
	p.mu.Lock()
	p.started = began
	p.mu.Unlock()
	h.cycle()
	if r, _ := h.report(ref1); !r.Started || r.StartedAt == nil || !r.StartedAt.Equal(began) {
		t.Fatalf("start report: %+v", r)
	}
	p.exit(contract.Exit{Code: 0})
	h.until(func() bool { _, ok := h.api.result(); return ok }, false)
	if res, _ := h.api.result(); res.StartedAt == nil || !res.StartedAt.Equal(began) {
		t.Fatalf("result start %v", res.StartedAt)
	}
}

// logQueue serves only the log route of the real handler.
type logQueue struct {
	contract.Queue
	logs *fakeAPI
}

func (q logQueue) AppendLogs(ctx context.Context, b contract.LogBatch) error {
	return q.logs.AppendLogs(ctx, b)
}

type noBlobs struct{ contract.Blobs }

func (noBlobs) Handler() http.Handler { return http.NotFoundHandler() }

// A local log bookkeeping failure (the sent offset can't be written:
// scratch is full) never costs a finished attempt its result: the logs the
// queue accepted count as sent, and the result with its uploaded outputs
// is delivered, logs first. After a lost reply the queue's refusal names
// the byte it stands at, and the worker carries on from there.
func TestLogCursorFailureKeepsTheResult(t *testing.T) {
	t.Run("replicated lost append across restart", func(t *testing.T) {
		root := t.TempDir()
		prefix := "private installer output\n"
		first := "command output\xff\n"
		if err := os.WriteFile(filepath.Join(root, "log"), []byte(prefix+first), 0600); err != nil {
			t.Fatal(err)
		}
		rec := record{Dirs: contract.AttemptDirs{Root: root}, LogBase: int64(len(prefix)), Custody: &contract.Custody{}}
		logs := &fakeAPI{session: "first", loseLogReply: true}
		open := func() (*worker, *attempt) {
			spool, err := openAttemptSpool(rec)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(spool.close)
			server := httptest.NewServer(api.Handler(logQueue{logs: logs}, noBlobs{}, api.Options{Token: "test"}))
			t.Cleanup(server.Close)
			c, err := client.New(client.Config{Queue: server.URL, Token: "test", HTTP: server.Client()})
			if err != nil {
				t.Fatal(err)
			}
			w := &worker{cfg: Config{Cluster: "cluster", API: c}, session: logs.session}
			return w, &attempt{ref: ref1, spool: spool}
		}
		w, a := open()
		if err := w.flushAttempt(t.Context(), a, false); !retryable(err) {
			t.Fatalf("expected lost reply, got %v", err)
		}
		a.spool.close()
		logs.session = "next"
		w, a = open()
		more := strings.Repeat("x", contract.LogSpanLimit+1)
		if _, err := a.spool.Write([]byte(more)); err != nil {
			t.Fatal(err)
		}
		if err := w.flushAttempt(t.Context(), a, true); err != nil {
			t.Fatal(err)
		}
		if strings.Join(logs.logs, "") != first+more || a.spool.sent != a.spool.length() {
			t.Fatal("private prefix, missing bytes or duplicate log after rebind")
		}
		// A copied job ended: what no copy holds goes apart from what one does.
		a.launch.SavesWhole = true
		tail := fmt.Sprint(a.spool.length() - a.spool.base + 6)
		if err := os.WriteFile(filepath.Join(root, contract.LogTailFile), []byte(tail), 0o600); err != nil {
			t.Fatal(err)
		}
		if _, err := a.spool.Write([]byte("copiednot copied")); err != nil {
			t.Fatal(err)
		}
		if err := w.flushAttempt(t.Context(), a, true); err != nil {
			t.Fatal(err)
		}
		if logs.logsTail != "not copied" || !strings.HasSuffix(strings.Join(logs.logs, "|"), "|copied|not copied") {
			t.Fatalf("its tail came as %q", logs.logsTail)
		}
	})
	h := newHarness(t)
	h.api.push(contract.CheckinReply{Directives: []contract.Directive{start(ref1, func(l *contract.Launch) { l.Outputs = map[string]string{"r.txt": "r.txt"} })}})
	h.cycle()
	h.until(h.phase(ref1, contract.PhaseRunning), false)
	spec := h.runner.spec(0)
	// The offset's temporary file can't be written.
	if err := os.MkdirAll(filepath.Join(spec.Dirs.Root, "log.sent.tmp", "x"), 0o700); err != nil {
		t.Fatal(err)
	}
	if _, err := spec.Logs.Write([]byte("one\n")); err != nil {
		t.Fatal(err)
	}
	h.clock.Advance(firstPeriod)
	h.cycle() // a background flush: the chunk is accepted, the offset write fails
	if r, ok := h.report(ref1); !ok || r.Phase != contract.PhaseRunning {
		t.Fatalf("a log offset failure let the attempt go: %+v", r)
	}
	spec.Logs.Write([]byte("two\n"))
	os.WriteFile(filepath.Join(spec.Dirs.Work, "r.txt"), []byte("hi\n"), 0o600)
	h.runner.proc(0).exit(contract.Exit{Code: 0})
	h.until(func() bool { _, ok := h.api.result(); return ok }, false)
	res, _ := h.api.result()
	if !res.Success || res.Outputs["r.txt"].SizeBytes != 3 {
		t.Fatalf("result %+v", res)
	}
	h.api.mu.Lock()
	got := strings.Join(h.api.logs, "")
	h.api.mu.Unlock()
	if got != "one\ntwo\n" {
		t.Fatalf("logs %q", got)
	}
}

// writeGeneration writes generation gen as the helper does: its folder,
// then the marker. The running publisher may take the save as soon as the
// marker exists, so a local failure meant to meet it goes in by spoil,
// between the two.
func writeGeneration(t *testing.T, h *harness, dir string, gen int, state []byte, spoil ...func(dir string) error) {
	t.Helper()
	g := fmt.Sprintf("generation-%d", gen)
	if err := os.MkdirAll(filepath.Join(dir, g), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, g, "state.json"), state, 0o600); err != nil {
		t.Fatal(err)
	}
	for _, f := range spoil {
		if err := f(dir); err != nil {
			t.Fatal(err)
		}
	}
	marker := fmt.Sprintf(`{"protocol":%q,"myce_checkpoint":{"generation":%d,"files":{"%s/state.json":{"sha256":%q,"size_bytes":%d}}}}`,
		contract.CheckpointProtocolFiles, gen, g, h.xfer.ref(string(state)).SHA256, len(state))
	if err := os.WriteFile(filepath.Join(dir, contract.CheckpointMarker), []byte(marker), 0o600); err != nil {
		t.Fatal(err)
	}
}

func (h *harness) saves() []contract.CheckpointPublication {
	h.api.mu.Lock()
	defer h.api.mu.Unlock()
	return slices.Clone(h.api.saves)
}

type observedFinalSave struct {
	Publisher
	result chan<- error
}

func (p observedFinalSave) Final(ctx context.Context) error {
	err := p.Publisher.Final(ctx)
	select {
	case p.result <- err:
	default:
	}
	return err
}

type stalledFinalSave struct {
	Publisher
	started chan struct{}
}

func (p stalledFinalSave) Final(ctx context.Context) error {
	close(p.started)
	<-ctx.Done()
	return ctx.Err()
}

func TestHostFaultReleasesAfterFinalSaveStalls(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clock := contract.NewFakeClock(time.Unix(0, 0))
		bound := make(chan struct{})
		close(bound)
		w := &worker{clock: clock, bound: bound, period: time.Second}
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		started := make(chan struct{})
		a := &attempt{ctx: ctx, pub: stalledFinalSave{started: started},
			launch: contract.Launch{Resumable: true, SaveTime: 40 * time.Millisecond, CheckpointGrace: time.Second}}
		res := contract.AttemptResult{Outcome: contract.OutcomeHostFault}
		done := make(chan bool, 1)
		go func() { done <- w.publishFinal(a, &res) }()
		synctest.Wait()
		select {
		case <-started:
		default:
			t.Fatal("worker did not try its final save")
		}
		clock.Advance(contract.FirstSaveGrace - time.Second)
		synctest.Wait()
		select {
		case <-done:
			t.Fatal("the worker discarded the save before the first-save allowance")
		default:
		}
		clock.Advance(time.Second)
		synctest.Wait()
		select {
		case release := <-done:
			if !release {
				t.Fatal("the exited attempt did not report release")
			}
		default:
			t.Fatal("stalled final save kept the exited attempt")
		}
	})
}

// A final save the worker can't publish for a local reason costs a result
// that ends the job nothing: the successful command's outputs are still
// delivered, at once.
func TestFinalSaveLocalFailureKeepsTheResult(t *testing.T) {
	h := newHarness(t)
	final := make(chan error, 1)
	h.publish = func(ref contract.AttemptRef, dir, session string) Publisher {
		return observedFinalSave{files.NewPublisher(h.xfer, h.api, "node-a", session, dir, ref), final}
	}
	h.restart()
	h.api.push(contract.CheckinReply{Directives: []contract.Directive{start(ref1, resumable, func(l *contract.Launch) { l.Outputs = map[string]string{"r.txt": "r.txt"} })}})
	h.cycle()
	h.until(h.phase(ref1, contract.PhaseRunning), false)
	spec := h.runner.spec(0)
	dir := spec.Dirs.Checkpoint
	t.Cleanup(func() { os.Chmod(filepath.Join(dir, "generation-3"), 0o700) })
	// The generation's folder can't be read.
	writeGeneration(t, h, dir, 3, []byte(`{"step": 3}`), func(dir string) error {
		return os.Chmod(filepath.Join(dir, "generation-3"), 0)
	})
	if err := os.WriteFile(filepath.Join(spec.Dirs.Work, "r.txt"), []byte("hi\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	h.runner.proc(0).exit(contract.Exit{Code: 0})
	h.until(func() bool { _, ok := h.api.result(); return ok }, false)
	select {
	case err := <-final:
		if !errors.Is(err, os.ErrPermission) {
			t.Fatalf("final save: %v, want a local permission failure", err)
		}
	default:
		t.Fatal("result arrived without trying the final save")
	}
	if res, _ := h.api.result(); !res.Success || res.Outputs["r.txt"].SizeBytes != 3 {
		t.Fatalf("result %+v", res)
	}
}

// A planned stop that requeues the job never settles before the save the
// job made on SIGTERM is published, and the attempt's folder, which holds
// it, stays until then. The final publication writes nothing new on the
// disk the save may have filled; a local failure it does meet is reported,
// kept and tried again each period, or by the next worker process.
func TestPlannedStopKeepsTheFinalSaveUntilPublished(t *testing.T) {
	for _, c := range []struct {
		name    string
		spoil   func(dir string) error // a local failure in place before exit
		fix     func(dir string) error // nil: the failure must not hold the result
		restart bool                   // the worker stops while the save is held
	}{
		{name: "no room for a sending record", spoil: func(dir string) error {
			return os.MkdirAll(filepath.Join(dir, contract.CheckpointSending, "x"), 0o700)
		}},
		{name: "no room for the acknowledgement", spoil: func(dir string) error {
			return os.MkdirAll(filepath.Join(dir, contract.CheckpointAccepted, "x"), 0o700)
		}},
		{name: "a generation file can't be read yet", spoil: func(dir string) error {
			return os.Chmod(filepath.Join(dir, "generation-3"), 0)
		}, fix: func(dir string) error { return os.Chmod(filepath.Join(dir, "generation-3"), 0o700) }},
		{name: "the next worker process publishes it", spoil: func(dir string) error {
			return os.Chmod(filepath.Join(dir, "generation-3"), 0)
		}, fix: func(dir string) error { return os.Chmod(filepath.Join(dir, "generation-3"), 0o700) }, restart: true},
	} {
		t.Run(c.name, func(t *testing.T) {
			h := newHarness(t)
			h.publish = func(ref contract.AttemptRef, dir, session string) Publisher {
				return files.NewPublisher(h.xfer, h.api, "node-a", session, dir, ref)
			}
			h.restart()
			h.api.push(contract.CheckinReply{Directives: []contract.Directive{start(ref1, resumable)}})
			h.cycle()
			h.until(h.phase(ref1, contract.PhaseRunning), false)
			spec := h.runner.spec(0)
			dir := spec.Dirs.Checkpoint
			h.api.push(contract.CheckinReply{Directives: []contract.Directive{{Ref: ref1, Action: contract.ActStop, Save: true, Grace: time.Minute, Cause: contract.StopPreempt}}})
			h.cycle()
			t.Cleanup(func() { os.Chmod(filepath.Join(dir, "generation-3"), 0o700) })
			writeGeneration(t, h, dir, 3, []byte(`{"step": 3}`), c.spoil)
			h.runner.proc(0).exit(contract.Exit{Code: 0, Signaled: false})
			if c.fix != nil {
				h.until(func() bool {
					r, ok := h.report(ref1)
					return ok && r.Cause != nil && r.Cause.Code == causePublishPending
				}, false)
				if _, ok := h.api.result(); ok || len(h.saves()) != 0 {
					t.Fatalf("the stop settled before its final save was published: saves %+v", h.saves())
				}
				if _, err := os.Stat(filepath.Join(dir, contract.CheckpointMarker)); err != nil {
					t.Fatalf("the unpublished final save was removed: %v", err)
				}
				if err := c.fix(dir); err != nil {
					t.Fatal(err)
				}
				if c.restart {
					h.runner.adopt[ref1] = newProc(ref1, spec.Dirs, h.ev)
					h.runner.adopt[ref1].exit(contract.Exit{Code: 0})
					h.restart()
				}
			}
			h.until(func() bool { _, ok := h.api.result(); return ok }, true)
			if res, _ := h.api.result(); res.Success || res.Outcome != contract.OutcomePlanned || res.Cause.Code != string(contract.StopPreempt) {
				t.Fatalf("result %+v, cause %+v", res, res.Cause)
			}
			saves := h.saves()
			if len(saves) != 1 || saves[0].Checkpoint.Generation != 3 {
				t.Fatalf("saves %+v", saves)
			}
			got := h.ev.all()
			if i, j := slices.Index(got, "save"), slices.Index(got, "complete"); i < 0 || j < i {
				t.Fatalf("order %v: the result went before the save", got)
			}
			h.cycle()
			if r, ok := h.report(ref1); ok && r.Cause != nil && r.Cause.Code == causePublishPending {
				t.Fatalf("still reported pending: %+v", r)
			}
		})
	}
}

// A tree whose exit Mycelium lost (contract.CauseExitUnknown) settles as the
// host's fault, never the command's: the queue requeues it without blame,
// and its folder, with what the command wrote, survives a worker restart.
func TestLostExitIsTheHostsFaultAndKeepsFiles(t *testing.T) {
	h := newHarness(t)
	h.api.push(contract.CheckinReply{Directives: []contract.Directive{start(ref1, func(l *contract.Launch) {
		l.Outputs = map[string]string{"r.txt": "r.txt"}
		l.KeepOnFailure = []contract.KeepFile{{Path: "r.txt"}}
	})}})
	h.cycle()
	h.until(h.phase(ref1, contract.PhaseRunning), false)
	spec := h.runner.spec(0)
	out := filepath.Join(spec.Dirs.Work, "r.txt")
	os.WriteFile(out, []byte("hi\n"), 0o600)
	h.runner.proc(0).exit(contract.Exit{Code: -1, Signaled: true, Cause: &contract.Cause{Operation: "run", Class: "host", Code: contract.CauseExitUnknown}})
	h.until(func() bool { _, ok := h.api.result(); return ok }, false)
	res, _ := h.api.result()
	if res.Success || res.Outcome != contract.OutcomeHostFault || res.Cause == nil || res.Cause.Code != contract.CauseExitUnknown || res.ExitCode != nil || res.Kept != nil {
		t.Fatalf("result %+v cause %+v", res, res.Cause)
	}
	h.api.push(contract.CheckinReply{Directives: []contract.Directive{{Ref: ref1, Action: contract.ActRelease}}})
	h.cycle()
	h.untilReleased(ref1, false)
	if _, err := os.Stat(out); err != nil {
		t.Fatalf("the attempt's files were removed: %v", err)
	}
	if _, err := os.Stat(recordPath(h.root, ref1)); !os.IsNotExist(err) {
		t.Fatal("custody record left")
	}
	h.restart()
	if data, err := os.ReadFile(out); err != nil || string(data) != "hi\n" {
		t.Fatalf("preserved output after restart: %q, %v", data, err)
	}
	if receipt, err := os.ReadFile(filepath.Join(h.root, "preserved", filepath.Base(spec.Dirs.Root)+".json")); err != nil ||
		!strings.Contains(string(receipt), "exit or result custody unconfirmed") {
		t.Fatalf("preservation receipt: %s, %v", receipt, err)
	}
	// The queue has moved on. Another attempt's release cannot authorize
	// this tree's deletion, even though the job has been superseded.
	status := contract.Job{ID: ref1.Job, State: contract.StateQueued, Attempt: 2,
		ReleasedAttempts: map[int]string{2: h.w.cfg.Node.Host}}
	h.api.mu.Lock()
	h.api.jobs = map[string]contract.Job{ref1.Job: status}
	h.api.mu.Unlock()
	for range 2 {
		h.w.reclaimPreserved(h.ctx)
		if _, err := os.Stat(out); err != nil {
			t.Fatalf("reclaimed before exact release: %v", err)
		}
		note, err := os.ReadFile(filepath.Join(h.root, "preserved", filepath.Base(spec.Dirs.Root)+".json"))
		if err != nil || !strings.Contains(string(note), `"escalated":true`) {
			t.Fatalf("unconfirmed custody was not escalated: %s, %v", note, err)
		}
	}
	// An empty guest disk left by a machine that died is long but takes no room.
	if f, err := os.Create(filepath.Join(spec.Dirs.Root, "follow.disk")); err != nil || runtime.GOOS != "windows" && f.Truncate(1<<40) != nil || f.Close() != nil {
		t.Fatal(err)
	}
	entries := preservedAttempts{h.root}.Entries()
	if len(entries) != 1 || !entries[0].InUse || entries[0].Bytes < 3 || entries[0].Bytes > 1<<30 {
		t.Fatalf("retained files were not charged as pinned storage: %+v", entries)
	}
	sweep := files.NewSweeper(3)
	sweep.Register(preservedAttempts{h.root})
	if err := files.CheckHeadroom(h.ctx, sweep, h.root, 3); !errors.Is(err, files.ErrNoRoom) {
		t.Fatalf("retained bytes did not constrain admission: %v", err)
	}
	status.ReleasedAttempts = map[int]string{1: h.w.cfg.Node.Host}
	h.api.mu.Lock()
	h.api.jobs[ref1.Job], h.api.offline = status, true
	h.api.mu.Unlock()
	h.w.reclaimPreserved(h.ctx)
	if _, err := os.Stat(out); err != nil {
		t.Fatalf("interrupted confirmation deleted the tree: %v", err)
	}
	h.api.setOffline(false)
	h.w.reclaimPreserved(h.ctx)
	if _, err := os.Stat(spec.Dirs.Root); !os.IsNotExist(err) {
		t.Fatalf("kept the folder after exact release: %v", err)
	}
	if _, err := os.Stat(filepath.Join(h.root, "preserved", filepath.Base(spec.Dirs.Root)+".json")); !os.IsNotExist(err) {
		t.Fatalf("kept the preservation receipt: %v", err)
	}
	if entries := (preservedAttempts{h.root}).Entries(); len(entries) != 0 {
		t.Fatalf("preserved disk remains charged: %+v", entries)
	}
	if err := files.CheckHeadroom(h.ctx, sweep, h.root, 3); err != nil {
		t.Fatalf("reclamation did not return the budget: %v", err)
	}
}

// The publisher restores the newest accepted generation before launch; a
// newer local save is reported.
func TestCheckpointRestore(t *testing.T) {
	h := newHarness(t)
	data := h.xfer.ref("state")
	files := contract.FileManifest{"generation-4/model.pt": data}
	h.api.push(contract.CheckinReply{Directives: []contract.Directive{start(ref1, resumable, func(l *contract.Launch) {
		l.Resume = &contract.FileCheckpoint{Generation: 4, Files: files}
		l.SaveTime = 3 * time.Second
	})}})
	h.cycle()
	h.until(h.phase(ref1, contract.PhaseRunning), false)
	dir := h.runner.spec(0).Dirs.Checkpoint
	if got, _ := os.ReadFile(filepath.Join(dir, "generation-4", "model.pt")); string(got) != "state" {
		t.Fatalf("restored %q", got)
	}
	h.cycle()
	if r, _ := h.report(ref1); r.Checkpoint != nil {
		t.Fatal("the accepted generation reported as unaccepted")
	}
	var newer marker
	newer.Protocol, newer.Myce.Generation, newer.Myce.Files = contract.CheckpointProtocolFiles, 5, contract.FileManifest{"generation-5/model.pt": data}
	writeJSONFile(t, filepath.Join(dir, contract.CheckpointMarker), newer)
	h.cycle()
	h.cycle()
	if r, _ := h.report(ref1); r.Checkpoint == nil || r.Checkpoint.Generation != 5 {
		t.Fatalf("newer local save not reported: %+v", r.Checkpoint)
	}
}

// A save the store no longer has is reported as checkpoint_floor_missing.
func TestCheckpointFloorMissing(t *testing.T) {
	h := newHarness(t)
	missing := contract.FileRef{SHA256: strings.Repeat("0", 64), SizeBytes: 1}
	h.api.push(contract.CheckinReply{Directives: []contract.Directive{start(ref1, resumable, func(l *contract.Launch) {
		l.Resume = &contract.FileCheckpoint{Generation: 2, Files: contract.FileManifest{"generation-2/x": missing}}
	})}})
	h.cycle()
	h.until(h.phase(ref1, contract.PhaseRefused), false)
	h.cycle()
	if r, _ := h.report(ref1); r.Cause == nil || r.Cause.Code != "checkpoint_floor_missing" {
		t.Fatalf("report: %+v", r)
	}
}

// Wall time ends the attempt as the job's fault.
func TestWallTime(t *testing.T) {
	h := newHarness(t)
	h.api.push(contract.CheckinReply{Directives: []contract.Directive{start(ref1, func(l *contract.Launch) { l.WallTime = time.Hour })}})
	h.cycle()
	h.until(h.phase(ref1, contract.PhaseRunning), false)
	h.clock.Advance(time.Hour)
	h.until(func() bool { _, ok := h.api.result(); return ok }, false)
	if res, _ := h.api.result(); res.Outcome != contract.OutcomeJobFault || res.Cause.Code != "wall_time_exceeded" || !strings.Contains(res.Cause.Reason, "1h0m0s") {
		t.Fatalf("result: %+v", res)
	}
}

// The limit is for the job's own run. Time in which work that outranks it had
// the processors doesn't count.
func TestWallTimeLeavesOutWaitingForAProcessor(t *testing.T) {
	h := newHarness(t)
	h.api.push(contract.CheckinReply{Directives: []contract.Directive{start(ref1, func(l *contract.Launch) { l.WallTime = time.Hour })}})
	h.cycle()
	h.until(h.phase(ref1, contract.PhaseRunning), false)
	h.prober.set(func(s *contract.Sample) {
		s.Attempts = []contract.AttemptReading{{Ref: ref1, CPUSeconds: 60, Waited: 20 * time.Minute, Clean: true}}
	})
	h.cycle()
	h.clock.Advance(time.Hour)
	for range 5 {
		h.cycle()
	}
	if _, done := h.api.result(); done || !h.phase(ref1, contract.PhaseRunning)() {
		t.Fatal("stopped for the time it waited for a processor")
	}
	h.clock.Advance(20 * time.Minute)
	h.until(func() bool { _, ok := h.api.result(); return ok }, false)
	if res, _ := h.api.result(); res.Cause == nil || res.Cause.Code != "wall_time_exceeded" {
		t.Fatalf("result: %+v", res)
	}
}

// A stop before the command starts ends the attempt planned and never runs it.
func TestStopBeforeStart(t *testing.T) {
	h := newHarness(t)
	h.api.push(contract.CheckinReply{Directives: []contract.Directive{
		start(ref1), {Ref: ref1, Action: contract.ActStop, Cause: contract.StopLeave},
	}})
	h.cycle()
	h.until(func() bool { _, ok := h.api.result(); return ok }, false)
	res, _ := h.api.result()
	if res.Outcome != contract.OutcomePlanned || h.runner.count() != 0 {
		t.Fatalf("result %+v, starts %d", res, h.runner.count())
	}
}

func writeJSONFile(t *testing.T, path string, v any) {
	t.Helper()
	data, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	if err := writeAtomic(path, data); err != nil {
		t.Fatal(err)
	}
}

// A sleep notice the queue received lets every local attempt go: they
// resume elsewhere from their last accepted save at once.
func TestSleepNoticeLetsAttemptsGo(t *testing.T) {
	h := newHarness(t)
	h.api.push(contract.CheckinReply{Directives: []contract.Directive{start(ref1)}})
	h.cycle()
	h.until(h.phase(ref1, contract.PhaseRunning), false)
	h.w.signal(h.ctx, contract.SignalSleepSoon)
	p := h.runner.proc(0)
	h.until(func() bool { _, killed, _ := p.state(); return killed == 1 }, false)
	h.until(h.gone(ref1), false)
	if _, ok := h.api.result(); ok {
		t.Fatal("a slept attempt sent a result")
	}
}

// A worker told to stop says goodbye unless attempts keep running here for
// the next worker process to adopt.
func TestStoppingWorkerSaysGoodbye(t *testing.T) {
	for _, c := range []struct {
		name              string
		running           bool
		ends, final       bool
		notices, survives int
	}{
		{"nothing runs here", false, false, false, 1, 0},
		{"a restart keeps the attempt", true, false, false, 0, 1},
		{"the machine is switching off", true, true, false, 1, 0},
		{"it is taken out, and the queue doesn't answer", true, false, true, 1, 0},
	} {
		t.Run(c.name, func(t *testing.T) {
			h := newHarness(t)
			h.w.cfg.Ends = func() bool { return c.ends }
			h.w.cfg.Final = func() bool { return c.final }
			h.api.loseSleep = c.final
			if c.running {
				h.api.push(contract.CheckinReply{Directives: []contract.Directive{start(ref1)}})
			}
			h.cycle()
			if c.running {
				h.until(h.phase(ref1, contract.PhaseRunning), false)
			}
			h.w.goodbye()
			h.api.mu.Lock()
			slept := h.api.slept
			h.api.mu.Unlock()
			if slept != c.notices {
				t.Fatalf("%d notices, want %d", slept, c.notices)
			}
			if c.running {
				if _, killed, _ := h.runner.proc(0).state(); killed+c.survives != 1 {
					t.Fatalf("killed %d times", killed)
				}
			}
		})
	}
}

// A leaving machine's worker exits only once it holds nothing: the stopped
// attempt's result is delivered and released first (myce leave, the
// menu-bar Off). Starting it again rejoins.
func TestLeavingWorkerExitsOnceEmpty(t *testing.T) {
	h := newHarness(t)
	h.api.push(contract.CheckinReply{Directives: []contract.Directive{start(ref1, resumable)}})
	h.cycle()
	h.until(h.phase(ref1, contract.PhaseRunning), false)
	leaving := func() bool {
		h.w.mu.Lock()
		defer h.w.mu.Unlock()
		return h.w.left
	}
	h.api.push(contract.CheckinReply{Leaving: true, Directives: []contract.Directive{{Ref: ref1, Action: contract.ActStop, Save: true, Grace: time.Minute, Cause: contract.StopLeave}}})
	h.cycle()
	if leaving() {
		t.Fatal("left while an attempt was running")
	}
	h.runner.proc(0).exit(contract.Exit{Code: 0})
	h.until(func() bool { _, ok := h.api.result(); return ok }, false)
	h.api.push(contract.CheckinReply{Leaving: true, Directives: []contract.Directive{{Ref: ref1, Action: contract.ActRelease}}})
	h.cycle()
	h.untilReleased(ref1, false)
	if leaving() {
		t.Fatal("left before the queue acknowledged the release")
	}
	h.api.push(contract.CheckinReply{Leaving: true})
	h.cycle() // reports released; the queue no longer holds the attempt
	if !leaving() {
		t.Fatal("an empty leaving worker kept running")
	}
	exited := make(chan struct{})
	go func() { h.w.exit(); close(exited) }()
	select {
	case <-exited:
	case <-time.After(5 * time.Second):
		t.Fatal("a leaving worker hung waiting for its log sender") // seen live
	}
}

// A failed transfer or local install can succeed when the next check-in
// repeats the target. A refused manifest waits for a changed target.
func TestUpgradeRetriesUntilManifestRefused(t *testing.T) {
	target := &contract.ReleaseTarget{Version: "v2"}
	for _, c := range []struct {
		first     error
		wantCalls int
	}{
		{&contract.APIError{Code: contract.CodeQueueStalled}, 2},
		{&contract.APIError{Status: 502}, 2},
		{io.ErrUnexpectedEOF, 2},
		{errors.New("approved version changed during upgrade"), 2},
		{&os.PathError{Op: "rename", Err: syscall.ENOSPC}, 2},
		{fmt.Errorf("%w: artifact digest differs", ErrReleaseRefused), 1},
	} {
		calls := 0
		w := &worker{cfg: Config{Version: "v1", Upgrade: func(context.Context, contract.ReleaseTarget) error {
			if calls++; calls == 1 {
				return c.first
			}
			return nil
		}}}
		upgradeTo(w, target)
		upgradeTo(w, target)
		if calls != c.wantCalls || w.upgraded != (c.wantCalls == 2) {
			t.Errorf("after %v: %d calls, upgraded %v", c.first, calls, w.upgraded)
		}
		if c.wantCalls == 1 {
			corrected := *target
			corrected.SHA256 = "corrected"
			upgradeTo(w, &corrected)
			if calls != 2 || !w.upgraded {
				t.Errorf("corrected target after %v: %d calls, upgraded %v", c.first, calls, w.upgraded)
			}
		}
	}
}

// While the download server is down, the worker keeps its contact, its jobs
// and its place for new ones, and moves on once the release arrives.
func TestDownloadOutageKeepsTheWorkerWorking(t *testing.T) {
	h := newHarness(t)
	up := make(chan struct{})
	var canceled atomic.Int32
	h.w.cfg.Upgrade = func(ctx context.Context, _ contract.ReleaseTarget) error {
		select {
		case <-up:
			return nil
		case <-ctx.Done():
			canceled.Add(1)
			return ctx.Err()
		}
	}
	named := func(version string, d ...contract.Directive) {
		h.api.push(contract.CheckinReply{Release: &contract.ReleaseTarget{Version: version}, Directives: d})
		h.cycle()
	}
	settled := func() { f := h.w.fetching; f.done <- <-f.done }
	named("v2")
	named("v2", start(ref1))
	h.wait(h.phase(ref1, contract.PhaseRunning), false, func() {})
	named("v3") // a newer one replaces it
	settled()
	named("v3")
	named("v3")
	if f := h.w.fetching; canceled.Load() != 1 || f == nil || f.target.Version != "v3" || h.w.upgraded {
		t.Fatalf("canceled=%d fetching=%+v upgraded=%t", canceled.Load(), f, h.w.upgraded)
	}
	close(up)
	settled()
	named("v3")
	if !h.w.upgraded {
		t.Fatal("the release arrived and the worker stayed on its old one")
	}
}

func TestRestartAfterLostRegistrationReply(t *testing.T) {
	h := newHarness(t)
	q, err := core.Open(core.Config{
		DB: filepath.Join(t.TempDir(), "queue.db"), Clock: h.clock, Planner: pour.New(),
		Variants: env.Variants, Register: env.Register,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer q.Close()

	// The queue commits the first registration, but the worker never sees
	// the reply and has no launch record or saved session to adopt.
	first := h.w.checkin()
	first.LedgerComplete = h.w.ledgerComplete()
	if _, err := q.Checkin(h.ctx, first); err != nil {
		t.Fatal(err)
	}
	restart := func() {
		t.Helper()
		h.restart()
		h.w.cfg.API = q
		h.cycle()
		select {
		case <-h.w.bound:
		default:
			t.Fatal("successor could not bind immediately with the original ledger")
		}
	}
	// The second worker can check in, but cannot save its own session.
	block := sessionPath(h.root) + ".tmp"
	if err := os.Mkdir(block, 0o700); err != nil {
		t.Fatal(err)
	}
	restart()
	h.clock.Advance(h.w.currentPeriod())
	h.cycle()
	if err := os.Remove(block); err != nil {
		t.Fatal(err)
	}
	restart()
	if got, err := os.ReadFile(sessionPath(h.root)); err != nil || string(got) != h.w.session {
		t.Fatalf("successor session was not recorded: %v", err)
	}
}

// A restarted worker names the session the queue holds, with or without
// attempts and however often it restarts, so it takes over at once (seen
// live: an upgraded idle worker, and a twice-restarted one, were refused as
// a second worker and reported silent).
func TestRestartNamesTheSessionTheQueueHolds(t *testing.T) {
	h := newHarness(t)
	h.cycle()
	held := h.w.session
	h.restart()
	h.cycle()
	if got := h.api.last().PreviousSession; got != held {
		t.Fatalf("previous session %q, want %q", got, held)
	}
	h.api.push(contract.CheckinReply{Directives: []contract.Directive{start(ref1)}})
	h.cycle()
	h.until(h.phase(ref1, contract.PhaseRunning), false)
	held = h.w.session
	h.runner.adopt[ref1] = h.runner.proc(0)
	h.restart() // custody still names an older session
	h.restart()
	h.cycle()
	if got := h.api.last().PreviousSession; got != held {
		t.Fatalf("after two restarts: previous session %q, want %q", got, held)
	}
}

// A check-in reports completed PATH checks, including misses. A tool
// installed later is reported when a reply asks for it again.
func TestCheckinsCarryOnlyTheToolsJobsName(t *testing.T) {
	h := newHarness(t)
	check := func() {
		h.cycle()
		h.w.mu.Lock()
		done := h.w.toolCheck
		h.w.mu.Unlock()
		if done != nil {
			<-done
		}
	}
	h.cycle()
	if inv := h.api.last().Inventory; inv == nil || len(inv.Tools) != 0 || len(inv.ToolsAsked) != 0 {
		t.Fatalf("first inventory %+v", inv)
	}
	h.api.push(contract.CheckinReply{Tools: []string{"myce-no-such-tool"}})
	check()
	h.cycle()
	if inv := h.api.last().Inventory; inv == nil || len(inv.Tools) != 0 || !slices.Equal(inv.ToolsAsked, []string{"myce-no-such-tool"}) {
		t.Fatalf("negative answer %+v", inv)
	}
	asked := contract.CheckinReply{Tools: []string{"myce-no-such-tool", "sh"}}
	h.api.push(asked)
	check()   // the queue asks
	h.cycle() // the worker answers
	if inv := h.api.last().Inventory; inv == nil || !slices.Equal(inv.Tools, []string{"sh"}) || !slices.Equal(inv.ToolsAsked, asked.Tools) {
		t.Fatalf("answer %+v", inv)
	}
	h.api.push(asked, asked)
	check()
	check()
	if inv := h.api.last().Inventory; inv != nil {
		t.Fatalf("an unchanged answer was sent again: %+v", inv)
	}
	bin := t.TempDir()
	if err := os.WriteFile(filepath.Join(bin, "myce-no-such-tool"), []byte("#!/bin/sh\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", bin+string(os.PathListSeparator)+os.Getenv("PATH"))
	h.api.push(asked)
	check()   // the queue asks again
	h.cycle() // the worker answers
	if inv := h.api.last().Inventory; inv == nil || !slices.Equal(inv.Tools, []string{"myce-no-such-tool", "sh"}) {
		t.Fatalf("a tool installed later: %+v", inv)
	}
}

func TestToolReplacementOnJobPathCannotReuseServiceComparison(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("Unix executable search")
	}
	service, project := t.TempDir(), t.TempDir()
	const name = "trial-compiler"
	for _, dir := range []string{service, project} {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(dir), 0755); err != nil {
			t.Fatal(err)
		}
	}
	t.Setenv("PATH", service+":"+os.Getenv("PATH"))
	h := newHarness(t)
	h.w.inventory.Fingerprint = "machine"
	req := env.ToolCheck{Names: []string{name}}
	before := h.w.probeTools(h.ctx, req)
	h.api.push(contract.CheckinReply{Directives: []contract.Directive{start(ref1, func(l *contract.Launch) {
		l.Env = map[string]string{"PATH": project + ":" + os.Getenv("PATH")}
		l.Variant.Tools, l.Variant.CompareTools = req.Names, true
		l.ComparisonFingerprint = before.ComparisonFingerprint(l.Variant)
	})}})
	h.cycle()
	h.until(func() bool { return h.runner.count() != 0 || h.phase(ref1, contract.PhaseRefused)() }, false)
	h.cycle()
	report, ok := h.report(ref1)
	if !ok || report.Cause == nil || report.Cause.Code != "tool_path_conflict" || h.runner.count() != 0 {
		t.Fatalf("shadowed compiler ran or lost refusal: %+v", report)
	}
	if after := h.w.probeTools(h.ctx, req); after.ToolVersions[name] != before.ToolVersions[name] {
		t.Fatal("job-specific compiler polluted the worker inventory")
	}
}

func TestToolReplacementRefusesStaleComparisonBeforeStart(t *testing.T) {
	dir := t.TempDir()
	name := "trial-compiler"
	if runtime.GOOS == "windows" {
		name += ".exe"
	}
	path := filepath.Join(dir, name)
	t.Setenv("PATH", dir+string(os.PathListSeparator)+os.Getenv("PATH"))
	if err := os.WriteFile(path, []byte("before"), 0755); err != nil {
		t.Fatal(err)
	}
	h := newHarness(t)
	h.w.inventory.Fingerprint = "machine"
	req := env.ToolCheck{Names: []string{name}}
	before := h.w.probeTools(h.ctx, req)
	if before.ToolVersions[name] == "" {
		t.Fatal("no executable revision")
	}
	info, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	// Keep identity, size and mtime. Metadata alone is insufficient at launch.
	if err := os.WriteFile(path, []byte("update"), 0755); err != nil {
		t.Fatal(err)
	}
	if err := os.Chtimes(path, info.ModTime(), info.ModTime()); err != nil {
		t.Fatal(err)
	}
	h.api.push(contract.CheckinReply{Directives: []contract.Directive{start(ref1, func(l *contract.Launch) {
		l.Variant.Tools, l.Variant.CompareTools = req.Names, true
		l.ComparisonFingerprint = before.ComparisonFingerprint(l.Variant)
	})}})
	h.cycle()
	h.until(h.phase(ref1, contract.PhaseRefused), false)
	h.cycle()
	report, ok := h.report(ref1)
	if !ok || report.Cause == nil || report.Cause.Code != contract.CauseImplementationChanged || h.runner.count() != 0 {
		t.Fatalf("changed executable ran or lost refusal: %+v", report)
	}
	after := h.w.probeTools(h.ctx, req)
	if after.ToolVersions[name] == "" || after.ToolVersions[name] == before.ToolVersions[name] {
		t.Fatal("replacement was not published separately from the frozen inventory")
	}
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	removed := h.w.probeTools(h.ctx, req)
	if slices.Contains(removed.Tools, name) || !slices.Contains(removed.ToolsAsked, name) || removed.ToolVersions[name] != "" {
		t.Fatal("removed compiler remained eligible")
	}
}

type laneToolResults map[string]map[string]string

func (p laneToolResults) LaneTools(context.Context, env.ToolCheck) map[string]map[string]string {
	return p
}

func TestLaneToolChecksRequireAnAnswerFromTheLane(t *testing.T) {
	h := newHarness(t)
	h.w.inventory.Lanes = []contract.ExecutionLane{
		{Kind: contract.MachineKind{OS: "windows", Arch: "amd64"}},
		{Kind: contract.MachineKind{OS: "linux", Arch: "amd64"}},
		{Kind: contract.MachineKind{OS: "linux", Arch: "arm64"}},
	}
	h.w.sentInv = true
	asked := []string{"tar"}
	h.w.answerLaneTools(h.ctx, laneToolResults{"windows/amd64": nil}, env.ToolCheck{Names: asked})
	lanes := h.w.inventory.Lanes
	if h.w.sentInv || !slices.Equal(lanes[0].ToolsAsked, asked) || len(lanes[0].Tools) != 0 || len(lanes[1].ToolsAsked) != 0 {
		t.Fatalf("one lane answered: %+v", lanes)
	}
	if lanes[0].ToolProbeFailed || !lanes[1].ToolProbeFailed {
		t.Fatalf("failed probe must identify only the unanswered lane: %+v", lanes)
	}
	h.w.sentInv = true
	h.w.answerLaneTools(h.ctx, laneToolResults{"windows/amd64": nil, "linux/amd64": {"tar": "guest"}}, env.ToolCheck{Names: asked})
	lanes = h.w.inventory.Lanes
	if h.w.sentInv || lanes[1].ToolProbeFailed || !lanes[2].ToolProbeFailed || len(lanes[2].Tools) != 0 || !slices.Equal(lanes[1].ToolsAsked, asked) || !slices.Equal(lanes[1].Tools, asked) {
		t.Fatalf("two lanes of three answered: %+v", lanes)
	}
}

func TestShardPeaks(t *testing.T) {
	expected := map[string]uint64{"ram": 8, "xpu:0": 18, "xpu:1": 18}
	r := contract.AttemptReading{HighWater: map[string]uint64{"ram": 6, "xpu:0": 19, "xpu:1": 15}, Clean: true}
	if got := peaks(r, expected)["card"]; got.Bytes != 38 || got.Expected != 36 || !got.OverE || !got.Clean {
		t.Fatalf("balanced peak: %+v", got)
	}
	delete(r.HighWater, "xpu:1")
	if got := peaks(r, expected)["card"]; got.Clean {
		t.Fatalf("learned a clean peak from an incomplete shard reading: %+v", got)
	}
}

// A memory kill that lands between two samples still records what the
// attempt was charged: the kernel's peak at exit, not a zero reading (seen
// on the shadow canary).
func TestMemoryKillRecordsTheKernelPeak(t *testing.T) {
	h := newHarness(t)
	h.api.push(contract.CheckinReply{Directives: []contract.Directive{start(ref1, func(l *contract.Launch) { l.MemoryLimit = 64 << 20 })}})
	h.cycle()
	h.until(h.phase(ref1, contract.PhaseRunning), false)
	h.runner.proc(0).exit(contract.Exit{Code: 137, Signaled: true, OOM: true, MemoryLimitHit: true, RAMPeak: 64 << 20})
	h.until(func() bool { _, ok := h.api.result(); return ok }, false)
	res, _ := h.api.result()
	if peak := res.Peaks["ram"]; res.Cause == nil || res.Cause.Code != "memory_killed" || !peak.Killed || peak.Bytes != 64<<20 {
		t.Fatalf("result %+v, ram peak %+v", res, peak)
	}
}

// A command that ends before it was ever read still says how much it took.
func TestShortCommandRecordsTheKernelPeak(t *testing.T) {
	h := newHarness(t)
	h.api.push(contract.CheckinReply{Directives: []contract.Directive{start(ref1)}})
	h.cycle()
	h.until(h.phase(ref1, contract.PhaseRunning), false)
	h.runner.proc(0).exit(contract.Exit{RAMPeak: 64 << 20})
	h.until(func() bool { _, ok := h.api.result(); return ok }, false)
	res, _ := h.api.result()
	if peak := res.Peaks["ram"]; !res.Success || !peak.Clean || peak.Bytes != 64<<20 {
		t.Fatalf("result %+v, ram peak %+v", res, peak)
	}
}

// A run adopted across a worker restart may have read any amount of files
// before, so what the kernel counted says nothing about its size.
func TestAdoptedRunRecordsNoKernelPeak(t *testing.T) {
	h := newHarness(t)
	h.api.push(contract.CheckinReply{Directives: []contract.Directive{start(ref1)}})
	h.cycle()
	h.until(h.phase(ref1, contract.PhaseRunning), false)
	live := h.runner.proc(0)
	h.stop()
	done := newProc(live.ref, live.dirs, h.ev)
	done.exit(contract.Exit{RAMPeak: 100 << 30})
	h.runner.adopt[ref1] = done
	h.boot()
	h.until(func() bool { _, ok := h.api.result(); return ok }, false)
	if res, _ := h.api.result(); !res.Success || len(res.Peaks) != 0 {
		t.Fatalf("result %+v, want no peaks", res)
	}
}

// A job can plant symlinks anywhere in its folders, including a parent
// folder that points outside them, at a protected file such as the fleet
// token. No collector the worker runs for it (keep_on_failure files,
// outputs, checkpoint files) may read through one: nothing of the file
// reaches the file store.
func TestJobSymlinksNeverLeadAWorkerReadOutside(t *testing.T) {
	secret := []byte("fleet-token-must-stay-home")
	outside := t.TempDir()
	if err := os.WriteFile(filepath.Join(outside, "state.json"), secret, 0o600); err != nil {
		t.Fatal(err)
	}
	for _, c := range []struct {
		name   string
		launch func(*contract.Launch)
		plant  func(t *testing.T, h *harness, dirs contract.AttemptDirs)
		exit   int
	}{
		{"keep_on_failure through a symlinked folder", func(l *contract.Launch) {
			l.KeepOnFailure = []contract.KeepFile{{Path: "logs/state.json"}}
		}, func(t *testing.T, h *harness, d contract.AttemptDirs) {
			if err := os.Symlink(outside, filepath.Join(d.Work, "logs")); err != nil {
				t.Fatal(err)
			}
		}, 1},
		{"an output whose folder is swapped after collection", func(l *contract.Launch) {
			l.Outputs = map[string]string{"logs/": ""}
		}, func(t *testing.T, h *harness, d contract.AttemptDirs) {
			if err := os.MkdirAll(filepath.Join(d.Work, "logs"), 0o700); err != nil {
				t.Fatal(err)
			}
			os.WriteFile(filepath.Join(d.Work, "logs", "state.json"), []byte("{}"), 0o600)
		}, 0},
		{"a checkpoint generation folder that is a symlink", resumable, func(t *testing.T, h *harness, d contract.AttemptDirs) {
			writeGeneration(t, h, d.Checkpoint, 3, secret)
			os.RemoveAll(filepath.Join(d.Checkpoint, "generation-3"))
			if err := os.Symlink(outside, filepath.Join(d.Checkpoint, "generation-3")); err != nil {
				t.Fatal(err)
			}
		}, 0},
	} {
		t.Run(c.name, func(t *testing.T) {
			h := newHarness(t)
			h.publish = func(ref contract.AttemptRef, dir, session string) Publisher {
				return files.NewPublisher(h.xfer, h.api, "node-a", session, dir, ref)
			}
			h.collect = func(dir string, launch contract.Launch) ([]string, error) {
				names, err := files.Collect(dir, launch)
				// The job's race: the listed folder becomes a symlink.
				os.RemoveAll(filepath.Join(dir, "logs"))
				os.Symlink(outside, filepath.Join(dir, "logs"))
				return names, err
			}
			h.restart()
			h.api.push(contract.CheckinReply{Directives: []contract.Directive{start(ref1, c.launch)}})
			h.cycle()
			h.until(h.phase(ref1, contract.PhaseRunning), false)
			c.plant(t, h, h.runner.spec(0).Dirs)
			// The planted secret's identity is known to the store only if a read reached it.
			h.xfer.mu.Lock()
			delete(h.xfer.blobs, h.xfer.refLocked(string(secret)).SHA256)
			h.xfer.mu.Unlock()
			h.runner.proc(0).exit(contract.Exit{Code: c.exit})
			h.until(func() bool { _, ok := h.api.result(); return ok }, false)
			res, _ := h.api.result()
			h.xfer.mu.Lock()
			defer h.xfer.mu.Unlock()
			for _, data := range h.xfer.blobs {
				if strings.Contains(string(data), string(secret)) {
					t.Fatalf("a worker read followed the job's symlink: result %+v", res)
				}
			}
			if len(res.Kept) != 0 || len(res.Outputs) != 0 || len(h.api.saves) != 0 {
				t.Fatalf("result %+v saves %+v", res, h.api.saves)
			}
		})
	}
}

// A sample that blocks, as nvidia-smi does while a large unified-memory
// model load holds the driver, never stops the check-ins that keep the
// machine alive to the queue (#2928). They carry the last finished sample.
func TestBlockedSampleKeepsCheckingIn(t *testing.T) {
	h := newHarness(t)
	firstGate := make(chan struct{})
	h.prober.mu.Lock()
	h.prober.gate = firstGate
	h.prober.mu.Unlock()
	ctx, stop := context.WithCancel(context.Background())
	defer stop()
	done := make(chan error, 1)
	go func() { done <- Run(ctx, h.config()) }()
	checkins := func() []contract.Checkin {
		h.api.mu.Lock()
		defer h.api.mu.Unlock()
		return slices.Clone(h.api.checkins)
	}
	waitFor := func(what string, ready func([]contract.Checkin) bool) {
		t.Helper()
		deadline := time.Now().Add(5 * time.Second)
		for !ready(checkins()) {
			if time.Now().After(deadline) {
				t.Fatalf("after %d check-ins: %s", len(checkins()), what)
			}
			h.clock.Advance(firstPeriod)
			time.Sleep(time.Millisecond)
		}
	}
	waitFor("check-ins continue while the first sample is blocked", func(c []contract.Checkin) bool { return len(c) >= 8 })
	if c := h.api.last(); !c.Sample.At.IsZero() || len(c.Sample.Pools) != 0 {
		t.Fatalf("blocked first sample reported RAM: %+v", c.Sample)
	}
	close(firstGate)
	waitFor("first completed sample arrives", func(c []contract.Checkin) bool { return !c[len(c)-1].Sample.At.IsZero() })
	gate := make(chan struct{})
	h.prober.mu.Lock()
	h.prober.gate = gate
	h.prober.mu.Unlock()
	n := len(checkins())
	waitFor("check-ins continue while a later sample is blocked", func(c []contract.Checkin) bool { return len(c) >= n+8 })
	got := checkins()
	if a, b := got[len(got)-2].Sample.At, got[len(got)-1].Sample.At; !a.Equal(b) || a.IsZero() {
		t.Fatalf("check-ins carried samples at %v and %v; want the last finished one while the sampler is blocked", a, b)
	}
	close(gate)
	stop()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}

type interruptedInventoryProbe struct {
	contract.Prober
	calls int
}

func (p *interruptedInventoryProbe) Inventory(ctx context.Context) (contract.Inventory, error) {
	p.calls++
	if p.calls == 1 {
		return contract.Inventory{}, errors.New("temporary inventory read failure")
	}
	inv, err := p.Prober.Inventory(ctx)
	inv.Devices = nil
	return inv, err
}

func TestInventoryRefreshRetriesAfterTransientFailure(t *testing.T) {
	h := newHarness(t)
	h.cycle() // Publish the original inventory with its device.
	h.w.cfg.Prober = &interruptedInventoryProbe{Prober: h.prober}
	h.w.signal(h.ctx, contract.SignalInventory)
	h.w.sampleHost(h.ctx)
	h.w.cycle(h.ctx)
	if inv := h.api.last().Inventory; inv != nil {
		t.Fatalf("failed probe replaced the last good inventory: %+v", inv)
	}
	h.w.sampleHost(h.ctx)
	h.w.cycle(h.ctx)
	if inv := h.api.last().Inventory; inv == nil || len(inv.Devices) != 0 {
		t.Fatalf("next full sample did not report the removed device: %+v", inv)
	}
}

type recordingDiskSweep struct {
	fakeSweeper
	needed chan uint64
}

func (s recordingDiskSweep) Need(_ context.Context, _ string, want uint64) (contract.DiskReservation, error) {
	s.needed <- want
	return fakeDiskReservation{}, nil
}

type accountRepairRunner struct {
	*fakeRunner
	err error
}

func (r *accountRepairRunner) RepairDarwinJobSlots() error { return r.err }

func (r *accountRepairRunner) DarwinJobSlots() (int, []contract.AttemptRef) {
	if r.err != nil {
		return 1, []contract.AttemptRef{ref1}
	}
	return 1, nil
}

type accountCleanupRunner struct {
	*accountRepairRunner
	pending int
	retired int
}

func (r *accountCleanupRunner) DarwinJobRetirement() contract.DarwinJobRetirement {
	return contract.DarwinJobRetirement{PendingCleanup: r.pending, Retired: r.retired}
}

func TestDarwinAccountRepairSchedulesPendingCleanup(t *testing.T) {
	h := newHarness(t)
	runner := &accountCleanupRunner{accountRepairRunner: &accountRepairRunner{fakeRunner: h.runner}, pending: 1}
	h.w.cfg.Runner = runner
	h.w.checkin()
	select {
	case <-h.w.repairWake:
	default:
		t.Error("new retirement did not wake maintenance")
	}
	if got := h.w.repairDarwinAccounts(); got != time.Minute {
		t.Errorf("pending cleanup retry = %v, want 1m", got)
	}
	runner.pending = 0
	if got := h.w.repairDarwinAccounts(); got != 0 {
		t.Errorf("empty cleanup retry = %v, want none", got)
	}
	// A new retirement can arrive before check-in observes the empty backlog.
	runner.pending, runner.retired = 1, 2
	h.w.checkin()
	select {
	case <-h.w.repairWake:
	default:
		t.Error("missed a retirement after cleanup finished between check-ins")
	}
}

func TestDarwinRepairRestartRequiresFreshEvidence(t *testing.T) {
	h := newHarness(t)
	runner := &accountRepairRunner{h.runner, errors.New("retire macOS job account: private helper output")}
	h.w.cfg.Runner = runner
	h.w.repairDarwinAccounts()
	h.restart()
	h.w.cfg.Runner = runner
	var logged bytes.Buffer
	log.SetOutput(&logged)
	defer log.SetOutput(os.Stderr)
	if got := h.w.checkin().Sample.DarwinRepair; got.Repeated {
		t.Fatal("reported stale evidence before startup repair")
	}
	h.w.repairDarwinAccounts()
	if got := h.w.checkin().Sample.DarwinRepair; !got.Repeated || got.Operation != "delete" {
		t.Fatalf("lost repeated deletion evidence: %+v", got)
	}
	h.w.repairDarwinAccounts()
	if n := strings.Count(logged.String(), "private helper output"); n != 1 {
		t.Fatalf("logged one lasting fault %d times", n)
	}
	runner.err = nil
	h.w.repairDarwinAccounts()
	runner.err = errors.New("retire macOS job account: private helper output")
	h.w.repairDarwinAccounts()
	if got := h.w.checkin().Sample.DarwinRepair; got.Repeated {
		t.Fatal("a failure after recovery reused old evidence")
	}
}

type leasingRunner struct {
	*fakeRunner
	refs []contract.AttemptRef
}

func (r leasingRunner) DarwinJobLeases() []contract.AttemptRef { return r.refs }

// The queue knows which accounts this worker's own attempts use.
func TestCheckinTellsAccountsOthersTook(t *testing.T) {
	h := newHarness(t)
	h.w.cfg.Runner = leasingRunner{h.runner, []contract.AttemptRef{ref1, {Job: "another worker's", Attempt: 1}}}
	h.api.push(contract.CheckinReply{Directives: []contract.Directive{start(ref1)}})
	h.cycle()
	h.until(h.phase(ref1, contract.PhaseRunning), false)
	if got := h.w.checkin().Sample.DarwinJobsTaken; got != 1 {
		t.Fatalf("%d accounts taken by others, want 1", got)
	}
}

func TestDarwinAccountRepairReportsSafeFaultUntilRecovery(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t)
		runner := &accountRepairRunner{h.runner, errors.New("retire macOS job account: signal: killed\nprivate directory")}
		h.w.cfg.Runner = runner
		h.cycle()
		go h.w.maintainDisk(h.ctx)
		defer h.stop()
		synctest.Wait()
		h.cycle()
		first := h.api.last().Sample.DarwinRepair
		if first.Operation != "delete" || first.Repeated || !first.RetryAt.Equal(h.clock.Now().Add(h.w.currentPeriod())) {
			t.Fatalf("first deletion failure: %+v", first)
		}
		h.clock.Advance(first.RetryAt.Sub(h.clock.Now()))
		synctest.Wait()
		h.cycle()
		repeated := h.api.last().Sample.DarwinRepair
		if repeated.Operation != "delete" || !repeated.Repeated {
			t.Fatalf("missing evidence of recurrence: %+v", repeated)
		}
		runner.err = nil
		h.clock.Advance(repeated.RetryAt.Sub(h.clock.Now()))
		synctest.Wait()
		h.cycle()
		if got := h.api.last().Sample; got.DarwinRepair != (contract.DarwinRepair{}) || len(got.DarwinJobsUnavailable) != 0 {
			t.Fatalf("repaired account still withheld: %+v, %+v", got.DarwinRepair, got.DarwinJobsUnavailable)
		}
	})
}

type keptEnvironment struct {
	contract.Evictable
	entry contract.CacheEntry
}

func (k keptEnvironment) Entries() []contract.CacheEntry { return []contract.CacheEntry{k.entry} }

// Without contact with the queue the cleaner may remove nothing. It asked for
// a reading when it was done, which woke it again, tens of thousands of times.
func TestSharedMachineWaitsToCleanWithoutContact(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t)
		h.cycle()
		cache := t.TempDir()
		sweep := files.NewSweeper(0)
		const maxReads = 100
		var looks atomic.Int64
		files.SetDisk(sweep, func(string) (uint64, uint64, error) {
			if looks.Add(1) > maxReads {
				h.stop() // let a busy loop settle so the test can report it
			}
			return files.Floor(926<<30) + 3<<30, 926 << 30, nil
		})
		sweep.Register(keptEnvironment{entry: contract.CacheEntry{Key: "env", Volume: cache, Bytes: 5 << 30, Environment: true}})
		sweep.(contract.GuardedSweeper).SetEvictionGuard(h.w.guardEviction)
		h.w.cfg.Sweeper, h.w.cfg.Node.CacheRoot, h.w.noRetainedData = sweep, cache, true
		var running sync.WaitGroup
		running.Go(func() { h.w.sampleLoop(h.ctx) })
		running.Go(func() { h.w.maintainDisk(h.ctx) })
		defer func() { h.stop(); running.Wait() }()
		checkReads := func() {
			t.Helper()
			synctest.Wait()
			if n := looks.Swap(0); n == 0 || n > maxReads {
				t.Fatalf("looked at the disk %d times in one check-in period", n)
			}
		}
		checkReads()
		h.clock.Advance(h.w.currentPeriod())
		checkReads()
	})
}

func TestDiskPressureWakesMaintenanceBetweenHourlyPasses(t *testing.T) {
	h := newHarness(t)
	sweep := recordingDiskSweep{needed: make(chan uint64, 8)}
	h.w.cfg.Sweeper = sweep
	setRoom := func(room uint64) {
		h.prober.sample.Disk = []contract.DiskVolume{{ID: "root", Roots: []string{h.root}, FreeBytes: 100 << 30, RoomBytes: room}}
	}
	awaitSweep := func(want uint64) {
		t.Helper()
		select {
		case got := <-sweep.needed:
			if got != want {
				t.Fatalf("sweep requested %d bytes, want %d", got, want)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("maintenance did not sweep")
		}
	}
	setRoom(1 << 30)
	h.cycle()
	done := make(chan struct{})
	go func() {
		defer close(done)
		h.w.maintainDisk(h.ctx)
	}()
	defer func() { h.stop(); <-done }()
	awaitSweep(0)
	setRoom(0) // the reservation is full
	h.cycle()
	awaitSweep(0)

	h.api.push(contract.CheckinReply{DiskNeed: map[string]uint64{"root": 3 << 30}})
	h.cycle()
	awaitSweep(0) // the floor first
	awaitSweep(3 << 30)

	// Files in use at that sweep can be idle a minute later.
	h.clock.Advance(time.Minute)
	h.api.push(contract.CheckinReply{DiskNeed: map[string]uint64{"root": 3 << 30}})
	h.cycle()
	awaitSweep(0)
	awaitSweep(3 << 30)
}

func TestDeletionReceiptIncludesVerifiedWheelsAfterPublicFallback(t *testing.T) {
	h := newHarness(t)
	h.w.cfg.Node.CacheRoot = t.TempDir()
	root := filepath.Join(h.w.cfg.Node.CacheRoot, "environments", "public")
	key, verified, missing := strings.Repeat("a", 64), strings.Repeat("b", 64), strings.Repeat("c", 64)
	write := func(rel string) {
		p := filepath.Join(root, rel)
		if err := os.MkdirAll(filepath.Dir(p), 0700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, nil, 0600); err != nil {
			t.Fatal(err)
		}
	}
	write(filepath.Join("wheel-uses", key, verified))
	write(filepath.Join("wheel-uses", key, missing))
	write(filepath.Join("downloads", "public-wheels", verified))
	a := h.w.newAttempt(contract.Launch{Ref: ref1}, record{
		Ref: ref1, Session: h.w.session, PrivateData: true, PublicEnvironment: key,
		Dirs: attemptDirs(h.w.cfg.Node.StateRoot, "job-1-1"),
	})
	h.w.finishDeletion(a)
	got := a.rec.Deletion
	if got == nil || !got.Verified || got.EnvironmentView != nil ||
		!slices.Equal(got.Retained, []string{contract.RetainedPublicDownloads}) ||
		!slices.Equal(got.RetainedArtifacts, []string{"wheel:sha256:" + verified}) {
		t.Fatalf("unexpected partial download receipt: %+v", got)
	}
}

type cleanupRunner struct {
	*fakeRunner
	remove func(string) error
}

func (r cleanupRunner) RemoveReleasedAttempt(_ context.Context, root string) error {
	return r.remove(root)
}

type mountedCleanupRunner struct {
	*fakeRunner
	root     string
	detached atomic.Bool
}

func (r *mountedCleanupRunner) OverlayViewsIdle(root string) error {
	if root == r.root && !r.detached.Load() {
		return &localfs.MountBoundaryError{Path: filepath.Join(root, "work", "volume")}
	}
	return nil
}

func TestFinishedTreeWithMountDoesNotBlockAnotherJob(t *testing.T) {
	for _, preserved := range []bool{false, true} {
		t.Run(fmt.Sprintf("preserved=%t", preserved), func(t *testing.T) {
			h := makeHarness(t)
			h.api.custodyProofs = true
			cfg := h.config()
			dirs := attemptDirs(h.root, "job-1-1")
			if err := makeDirs(dirs); err != nil {
				t.Fatal(err)
			}
			if !preserved {
				path := recordPath(h.root, ref1)
				if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
					t.Fatal(err)
				}
				journal, err := json.Marshal(record{Ref: ref1, Dirs: dirs, Session: "previous", Released: true, DeleteTree: true})
				if err != nil {
					t.Fatal(err)
				}
				if err := writeAtomic(path, journal); err != nil {
					t.Fatal(err)
				}
			}
			runner := &mountedCleanupRunner{fakeRunner: h.runner, root: dirs.Root}
			cfg.Runner = runner
			h.bootWith(cfg)
			if preserved {
				if err := h.w.preserveAttempt(dirs.Root, "fixture custody pending"); err != nil {
					t.Fatal(err)
				}
				h.api.mu.Lock()
				h.api.jobs = map[string]contract.Job{ref1.Job: {
					ID: ref1.Job, State: contract.StateSucceeded,
					Spec: contract.Spec{WorkerData: contract.WorkerDataEphemeral}, ReleasedAttempts: map[int]string{1: h.w.cfg.Node.Host},
				}}
				h.api.mu.Unlock()
				done := make(chan struct{})
				go func() {
					defer close(done)
					h.w.reclaimPreserved(h.ctx)
				}()
				defer func() { h.stop(); <-done; h.w.preservedCleanup.Wait() }()
				h.wait(func() bool {
					select {
					case <-done:
						return true
					default:
						return false
					}
				}, false, func() {})
			}
			h.cycle()
			h.until(func() bool {
				r, ok := h.report(ref1)
				return ok && r.Phase == contract.PhaseExited && r.FilesStay &&
					strings.Contains(r.Held, filepath.Join(dirs.Work, "volume"))
			}, false)

			next := contract.AttemptRef{Job: "job-2", Attempt: 1}
			h.api.push(contract.CheckinReply{Directives: []contract.Directive{start(next)}})
			h.until(h.phase(next, contract.PhaseRunning), false)
			if _, err := os.Stat(dirs.Root); err != nil {
				t.Fatalf("blocked attempt folder changed: %v", err)
			}
			runner.detached.Store(true)
			h.untilReleased(ref1, true)
		})
	}
}

func TestCustodyDeletionSlowsDownAndOnlyLogsChangedErrors(t *testing.T) {
	var logs bytes.Buffer
	out := log.Writer()
	log.SetOutput(&logs)
	t.Cleanup(func() { log.SetOutput(out) })
	synctest.Test(t, func(t *testing.T) {
		w := &worker{clock: contract.SystemClock{}, period: firstPeriod}
		reasons := []error{
			fmt.Errorf("fixture tree blocked: %w", os.ErrPermission),
			fmt.Errorf("fixture tree blocked: %w", os.ErrPermission),
			fmt.Errorf("fixture tree still blocked: %w", os.ErrPermission),
			nil,
		}
		var tried []time.Time
		if !w.retryCustodyWhile(t.Context(), &attempt{}, func() error {
			tried = append(tried, time.Now())
			return reasons[len(tried)-1]
		}) {
			t.Fatal("deletion never finished")
		}
		want := []time.Duration{firstPeriod, 30 * time.Second, 30 * time.Second}
		for i, period := range want {
			if got := tried[i+1].Sub(tried[i]); got != period {
				t.Errorf("retry %d after %s, want %s", i+1, got, period)
			}
		}
	})
	log.SetOutput(out)
	for _, reason := range []string{"fixture tree blocked", "fixture tree still blocked"} {
		if n := strings.Count(logs.String(), reason); n != 1 {
			t.Errorf("%q logged %d times, want once", reason, n)
		}
	}
}

func TestRestartChecksInWhileReleasedTreeCannotBeRemoved(t *testing.T) {
	if os.Getuid() == 0 {
		t.Skip("root can remove the permission fixture")
	}
	h := newHarness(t)
	h.stop()
	h.w.wg.Wait()
	cfg := h.config()
	dirs := attemptDirs(cfg.Node.StateRoot, "job-1-1")
	if err := makeDirs(dirs); err != nil {
		t.Fatal(err)
	}
	// Use the on-disk shape so the same restart fixture runs on the previous worker.
	journal, err := json.Marshal(map[string]any{
		"ref": ref1, "dirs": dirs, "session": h.w.session, "released": true, "delete_tree": true,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := writeAtomic(recordPath(cfg.Node.StateRoot, ref1), journal); err != nil {
		t.Fatal(err)
	}
	parent := filepath.Dir(dirs.Root)
	if err := os.Chmod(parent, 0500); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chmod(parent, 0700) })
	var helperReady atomic.Bool
	helperCalled := make(chan struct{}, 1)
	cfg.Runner = cleanupRunner{h.runner, func(root string) error {
		if !helperReady.Load() {
			select {
			case helperCalled <- struct{}{}:
			default:
			}
			return nil // a helper exit alone is insufficient proof of deletion
		}
		if err := os.Chmod(parent, 0700); err != nil {
			return err
		}
		return os.RemoveAll(root)
	}}

	restarted, err := newWorker(cfg)
	if err != nil {
		t.Fatal(err)
	}
	ctx, stop := context.WithCancel(t.Context())
	defer func() { stop(); restarted.wg.Wait() }()
	if err := restarted.start(ctx); err != nil {
		t.Fatalf("released tree blocked startup: %v", err)
	}
	select {
	case <-helperCalled:
	case <-time.After(5 * time.Second):
		t.Fatal("worker did not ask the helper to remove the tree")
	}
	h.wait(func() bool { // it has failed again
		restarted.mu.Lock()
		defer restarted.mu.Unlock()
		a := restarted.attempts[ref1]
		return a != nil && a.filesStay
	}, true, func() {})
	h.api.custodyProofs = true
	restarted.cycle(ctx)
	checkin := h.api.last()
	if !checkin.LedgerComplete || len(checkin.Attempts) != 1 ||
		checkin.Attempts[0].Ref != ref1 || checkin.Attempts[0].Phase != contract.PhaseExited ||
		checkin.Attempts[0].Deletion != nil || !checkin.Attempts[0].FilesStay {
		t.Fatalf("check-in while removal is blocked: %+v", checkin)
	}
	if _, err := os.Stat(recordPath(cfg.Node.StateRoot, ref1)); err != nil {
		t.Fatalf("cleanup journal did not survive check-in: %v", err)
	}
	helperReady.Store(true)
	h.w, h.ctx = restarted, ctx
	h.until(func() bool {
		// The fake queue acknowledges release in the reporting round, so
		// the worker can already have retired its in-memory attempt.
		return slices.ContainsFunc(h.api.last().Attempts, func(a contract.AttemptReport) bool {
			return a.Ref == ref1 && a.Phase == contract.PhaseReleased
		})
	}, true)
	if _, err := os.Lstat(dirs.Root); !os.IsNotExist(err) {
		t.Fatalf("attempt tree after release: %v", err)
	}
	h.cycle()
	if _, err := os.Stat(recordPath(cfg.Node.StateRoot, ref1)); !os.IsNotExist(err) {
		t.Fatalf("cleanup journal after release acknowledgement: %v", err)
	}
}

func TestRestartPreservesReleasedTreeWithoutDeletionAuthorization(t *testing.T) {
	h := newHarness(t)
	dirs := attemptDirs(h.root, "job-1-1")
	if err := makeDirs(dirs); err != nil {
		t.Fatal(err)
	}
	output := filepath.Join(dirs.Work, "result")
	if err := os.WriteFile(output, []byte("local result"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := writeRecord(h.root, record{Ref: ref1, Session: h.w.session, Dirs: dirs, Released: true}); err != nil {
		t.Fatal(err)
	}
	h.api.custodyProofs = true
	h.restart()
	h.cycle()
	if r, ok := h.report(ref1); !ok || r.Phase != contract.PhaseReleased || r.Deletion != nil {
		t.Fatalf("report of preserved legacy tree: %+v", r)
	}
	if b, err := os.ReadFile(output); err != nil || string(b) != "local result" {
		t.Fatalf("preserved result: %q, %v", b, err)
	}
}

func TestPreservedReleaseRemovesLaunchCopy(t *testing.T) {
	for _, restart := range []bool{false, true} {
		t.Run(fmt.Sprintf("restart=%t", restart), func(t *testing.T) {
			h := newHarness(t)
			h.api.custodyProofs = true
			h.w.custodyProofs = true
			h.w.cfg.Node.CacheRoot = t.TempDir()
			dirs := attemptDirs(h.root, "job-1-1")
			if err := makeDirs(dirs); err != nil {
				t.Fatal(err)
			}
			output := filepath.Join(dirs.Work, "result")
			if err := os.WriteFile(output, []byte("local result"), 0600); err != nil {
				t.Fatal(err)
			}
			copy := h.w.imageCopyRoot(dirs.Root)
			if err := os.MkdirAll(filepath.Join(copy, "main"), 0700); err != nil {
				t.Fatal(err)
			}
			rec := record{Ref: ref1, Session: h.w.session, Dirs: dirs, PrivateData: true}
			if !restart {
				a := h.w.newAttempt(contract.Launch{Ref: ref1}, rec)
				h.w.end(a)
			} else {
				rec.Released, rec.Preserved = true, true
				if err := writeRecord(h.root, rec); err != nil {
					t.Fatal(err)
				}
				cfg := h.w.cfg
				h.stop()
				h.w.wg.Wait()
				w, err := newWorker(cfg)
				if err != nil {
					t.Fatal(err)
				}
				ctx, stop := context.WithCancel(t.Context())
				defer func() { stop(); w.wg.Wait() }()
				if err := w.start(ctx); err != nil {
					t.Fatal(err)
				}
				h.w, h.ctx = w, ctx
				h.until(h.gone(ref1), false)
				if _, err := os.Stat(recordPath(h.root, ref1)); !errors.Is(err, os.ErrNotExist) {
					t.Fatalf("release journal survived acknowledgement: %v", err)
				}
			}
			if _, err := os.Stat(copy); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("released attempt retained its launch copy: %v", err)
			}
			if b, err := os.ReadFile(output); err != nil || string(b) != "local result" {
				t.Fatalf("preserved result = %q, %v", b, err)
			}
		})
	}
}

func TestSweepRemovesOnlyReleasedLaunchCopies(t *testing.T) {
	h := newHarness(t)
	h.stop()
	h.w.wg.Wait()
	cfg := h.config()
	cfg.Node.CacheRoot = t.TempDir()
	cfg.Sweeper = files.NewSweeper(0)
	w, err := newWorker(cfg)
	if err != nil {
		t.Fatal(err)
	}
	liveRef := contract.AttemptRef{Job: "job-1", Attempt: 2}
	live := w.imageCopyRoot(attemptDirs(h.root, "job-1-2").Root)
	released := w.imageCopyRoot(attemptDirs(h.root, "job-1-1").Root)
	// Simulate a restart after the exact-release rename but before unlinking.
	orphan := filepath.Join(filepath.Dir(filepath.Dir(released)), "released-launch-copies", "job-1-1")
	unverified := w.imageCopyRoot(attemptDirs(h.root, "job-1-3").Root)
	for _, copy := range []string{orphan, live, unverified} {
		path := filepath.Join(copy, "main", "package")
		if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, []byte("fixture"), 0600); err != nil {
			t.Fatal(err)
		}
	}
	liveDirs := attemptDirs(h.root, "job-1-2")
	if err := writeRecord(h.root, record{Ref: liveRef, Session: h.w.session, Dirs: liveDirs,
		Launch: contract.Launch{Ref: liveRef}}); err != nil {
		t.Fatal(err)
	}
	ctx, stop := context.WithCancel(t.Context())
	defer func() { stop(); w.wg.Wait() }()
	if err := w.start(ctx); err != nil {
		t.Fatal(err)
	}
	if err := cfg.Sweeper.Trim(ctx, cfg.Node.CacheRoot, true); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(orphan); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("released launch copy survived sweep: %v", err)
	}
	for _, copy := range []string{live, unverified} {
		if data, err := os.ReadFile(filepath.Join(copy, "main", "package")); err != nil || string(data) != "fixture" {
			t.Fatalf("sweep touched a copy without release proof: %q, %v", data, err)
		}
	}
}

type interruptedCleanup struct {
	*fakeRunner
	entered chan struct{}
}

func (r interruptedCleanup) OverlayViewsIdle(string) error {
	select {
	case r.entered <- struct{}{}:
	default:
	}
	return errors.New("cleanup interrupted")
}

func TestNoRetainedDataCrashDuringCleanup(t *testing.T) {
	h := newHarness(t)
	w := h.w
	w.inventory.StorageRole = contract.NoRetainedData
	sweep := files.NewSweeper(0)
	cache := filepath.Join(h.root, "cache")
	stager := files.NewStager(cache, "", h.xfer, sweep)
	w.cfg.Sweeper, w.cfg.Stager = sweep, stager
	interrupted := interruptedCleanup{h.runner, make(chan struct{}, 1)}
	w.cfg.Runner = interrupted
	envs := &unavailableViewEnvs{}
	w.cfg.Envs = envs
	ref := h.xfer.ref("input")
	launch := start(ref1, func(l *contract.Launch) {
		l.Inputs = contract.FileManifest{"file": ref}
		l.Variant.Environment = &contract.EnvironmentRecipe{Key: "env", LockFile: "requirements.txt", PublicPackages: true}
		l.RetainEnvironment, l.CacheOnly = true, true
	})
	h.api.push(contract.CheckinReply{Directives: []contract.Directive{launch},
		PrepareKey: "env", Recipe: launch.Launch.Variant.Environment, Needed: map[string]string{"env": "production"}})
	h.cycle()
	h.until(h.phase(ref1, contract.PhaseRunning), false)
	spec := h.runner.spec(0)
	if c := w.checkin(); c.PublicEnvironments || c.Prewarm || len(c.Ready)+len(c.Cached) != 0 || len(envs.requests) != 1 {
		t.Fatalf("cache or prewarm advertised: %+v, prepares: %d", c, len(envs.requests))
	}
	req := envs.requests[0]
	if req.PrivateRoot != privateEnvironmentRoot(spec.Dirs) || !req.AttemptOnly || req.CacheOnly || req.ViewRoot != "" {
		t.Fatalf("ordinary public packages escaped the attempt: %+v", req)
	}
	output := filepath.Join(spec.Dirs.Work, "output")
	if err := os.WriteFile(output, []byte("pending"), 0600); err != nil {
		t.Fatal(err)
	}
	check := func() {
		t.Helper()
		if err := sweep.Trim(h.ctx, cache, true); err != nil {
			t.Fatal(err)
		}
		if len(stager.Cached()) != 0 {
			t.Fatal("wrote a shared input")
		}
		for _, path := range []string{output, filepath.Join(spec.Dirs.Work, "file"), filepath.Join(spec.Dirs.Scratch, "inputs", contract.FileKey(ref))} {
			if _, err := os.Stat(path); err != nil {
				t.Fatal(err)
			}
		}
	}
	check()
	h.api.setOffline(true)
	h.runner.proc(0).exit(contract.Exit{})
	h.until(h.phase(ref1, contract.PhaseExited), false)
	check()
	h.api.setOffline(false)
	h.until(func() bool { _, ok := h.api.result(); return ok }, true)
	select {
	case <-interrupted.entered:
	case <-time.After(5 * time.Second):
		t.Fatal("accepted attempt never entered cleanup")
	}
	h.stop()
	w.wg.Wait()
	recs, err := readRecords(h.root)
	if err != nil || len(recs) != 1 || recs[0].Deletion == nil || recs[0].Deletion.Verified || recs[0].Result != nil {
		t.Fatalf("interrupted deletion lost its journal: %+v, %v", recs, err)
	}
	h.boot()
	h.until(h.phase(ref1, contract.PhaseReleased), false)
	if _, err := os.Lstat(spec.Dirs.Root); !os.IsNotExist(err) {
		t.Fatalf("tree after replay: %v", err)
	}
	if d := h.w.checkin().Attempts[0].Deletion; d == nil || !d.Verified || len(d.Retained) != 0 {
		t.Fatalf("receipt %+v", d)
	}
}

func TestNoRetainedDataUnadoptedExit(t *testing.T) {
	h := newHarness(t)
	h.api.push(contract.CheckinReply{NoRetainedData: true, Directives: []contract.Directive{start(ref1)}})
	h.cycle()
	h.until(h.phase(ref1, contract.PhaseRunning), false)
	root := h.runner.spec(0).Dirs.Root
	h.restart()
	h.cycle()
	if !h.phase(ref1, contract.PhaseRecovering)() {
		t.Fatal("missing exit proof")
	}
	h.api.setOffline(true)
	h.runner.exited = func(c contract.Custody) bool { return c.Ref == ref1 }
	h.until(h.phase(ref1, contract.PhaseExited), false)
	if _, err := os.Stat(root); err != nil {
		t.Fatal("exit alone released the result", err)
	}
	h.api.setOffline(false)
	h.until(h.phase(ref1, contract.PhaseReleased), true)
	if r, ok := h.api.result(); !ok || r.Cause == nil || r.Cause.Code != contract.CauseExitUnknown {
		t.Fatalf("lost exit was not settled: %+v", r)
	}
	if _, err := os.Stat(root); !os.IsNotExist(err) {
		t.Fatalf("settled tree remains: %v", err)
	}
}

// A grant the queue abandoned (lost contact, moved) leaves nothing on a machine
// that may not keep its files, whether the queue's rule or the job's says so,
// and a verified receipt proves it.
func TestAbandonedGrantSendsDeletionReceipt(t *testing.T) {
	for _, name := range []string{"queue keeps no data", "refused", "ephemeral job"} {
		t.Run(name, func(t *testing.T) {
			refused, ephemeral := name == "refused", name == "ephemeral job"
			h := newHarness(t)
			h.api.custodyProofs = true
			h.api.push(contract.CheckinReply{NoRetainedData: !ephemeral, Directives: []contract.Directive{start(ref1, func(l *contract.Launch) {
				if refused {
					l.Workdir = "../invalid"
				}
				if ephemeral {
					l.WorkerData = contract.WorkerDataEphemeral
				}
			})}})
			h.cycle()
			phase := contract.PhaseRunning
			if refused {
				phase = contract.PhaseRefused
			}
			h.until(h.phase(ref1, phase), false)
			h.api.push(contract.CheckinReply{Directives: []contract.Directive{{Ref: ref1, Action: contract.ActRelease, ResultAbandoned: !refused}}})
			h.cycle()
			h.until(h.phase(ref1, contract.PhaseReleased), false)
			h.cycle()
			if r, ok := h.report(ref1); !ok || r.Deletion == nil || !r.Deletion.Verified {
				t.Fatalf("abandoned grant sent no deletion receipt: %+v", r)
			}
			if _, err := os.Stat(attemptDirs(h.root, "job-1-1").Root); !os.IsNotExist(err) {
				t.Fatalf("abandoned grant: %v", err)
			}
		})
	}
}

func TestStaleEphemeralAttemptPreservesUnacceptedOutput(t *testing.T) {
	h := newHarness(t)
	h.api.custodyProofs = true
	h.api.push(contract.CheckinReply{Directives: []contract.Directive{start(ref1, func(l *contract.Launch) {
		l.WorkerData = contract.WorkerDataEphemeral
	})}})
	h.cycle()
	h.until(h.phase(ref1, contract.PhaseRunning), false)
	if !h.runner.spec(0).PrivateData {
		t.Fatal("runner was not told the command is private")
	}
	output := filepath.Join(h.runner.spec(0).Dirs.Work, "result")
	if err := os.WriteFile(output, []byte("local result"), 0600); err != nil {
		t.Fatal(err)
	}
	h.api.push(contract.CheckinReply{Stale: []contract.AttemptRef{ref1}})
	h.cycle()
	h.until(h.gone(ref1), false)
	h.restart()
	if b, err := os.ReadFile(output); err != nil || string(b) != "local result" {
		t.Fatalf("preserved result after stale settlement and restart: %q, %v", b, err)
	}
}

func TestRestartPreservesLegacyDeletionScopes(t *testing.T) {
	h := newHarness(t)
	cfg := h.config()
	cfg.Node.CacheRoot = t.TempDir()
	legacyWheel := filepath.Join(cfg.Node.CacheRoot, "environments", "public", "downloads", "public-uv", "legacy.whl")
	if err := os.MkdirAll(filepath.Dir(legacyWheel), 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(legacyWheel, []byte("wheel"), 0600); err != nil {
		t.Fatal(err)
	}
	dirs := attemptDirs(cfg.Node.StateRoot, "job-1-1")
	if err := makeDirs(dirs); err != nil {
		t.Fatal(err)
	}
	want := []string{contract.RetainedPublicEnvironment, contract.RetainedPublicDownloads}
	if err := writeRecord(cfg.Node.StateRoot, record{Ref: ref1, Session: h.w.session, Dirs: dirs, PrivateData: true,
		Deletion: &contract.DeletionReceipt{Retained: want}}); err != nil {
		t.Fatal(err)
	}
	h.stop()
	h.w.wg.Wait()

	restarted, err := newWorker(cfg)
	if err != nil {
		t.Fatal(err)
	}
	restarted.ctx = t.Context()
	if err := restarted.recover(t.Context(), nil); err != nil {
		t.Fatal(err)
	}
	restarted.wg.Wait()
	recs, err := readRecords(cfg.Node.StateRoot)
	if err != nil || len(recs) != 1 {
		t.Fatalf("recovered custody: %+v, %v", recs, err)
	}
	got := recs[0].Deletion
	if got == nil || !got.Verified || !slices.Equal(got.Retained, want) {
		t.Fatalf("verified receipt omitted legacy exclusions: %+v", got)
	}
	if _, err := os.Stat(legacyWheel); err != nil {
		t.Fatalf("legacy cache: %v", err)
	}
	if _, err := os.Stat(dirs.Root); !os.IsNotExist(err) {
		t.Fatalf("attempt tree: %v", err)
	}
}

type unavailableViewEnvs struct {
	fakeEnvs
	requests []contract.EnvRequest
}

func (e *unavailableViewEnvs) Prepare(ctx context.Context, req contract.EnvRequest) (contract.Activation, error) {
	e.requests = append(e.requests, req)
	return e.fakeEnvs.Prepare(ctx, req)
}

func TestCloneUnavailableUsesOrdinaryEnvironmentRequest(t *testing.T) {
	for _, shared := range []bool{false, true} {
		t.Run(fmt.Sprintf("shared=%t", shared), func(t *testing.T) {
			h := newHarness(t)
			envs := &unavailableViewEnvs{}
			h.w.cfg.Envs = envs
			req := contract.EnvRequest{
				CacheOnly: shared, Recipe: contract.EnvironmentRecipe{LockFile: "requirements.txt", PublicPackages: shared},
			}
			dirs := attemptDirs(h.w.cfg.Node.StateRoot, "job-1-1")
			if !shared {
				req.PrivateRoot = privateEnvironmentRoot(dirs)
			}
			a := h.w.newAttempt(contract.Launch{Ref: ref1, RetainEnvironment: shared}, record{Dirs: dirs, PrivateData: true})
			h.w.attempts[ref1] = a
			act, err := h.w.prepareEnvironment(a, req)
			if err != nil || act.View != nil || act.ViewReason != "the worker could not create a copy-on-write environment view" ||
				act.Key != "env" || len(envs.requests) != 2 {
				t.Fatalf("fallback = %+v, %v, requests=%+v", act, err, envs.requests)
			}
			first, fallback := envs.requests[0], envs.requests[1]
			if first.ViewRoot == "" || fallback.ViewRoot != "" || fallback.RecordPublicEnvironment != nil ||
				fallback.PrivateRoot != req.PrivateRoot || fallback.CacheOnly != req.CacheOnly ||
				fallback.Recipe.PublicPackages != req.Recipe.PublicPackages {
				t.Fatalf("ordinary request changed in fallback: %+v", fallback)
			}
		})
	}
}

func TestRetainedEnvironmentInterpreterGrants(t *testing.T) {
	for _, isolation := range []string{"sandboxed", "ci", "unsandboxed"} {
		t.Run(isolation, func(t *testing.T) {
			h := newHarness(t)
			h.w.cfg.Node.CacheRoot = t.TempDir()
			entry := start(ref1, func(l *contract.Launch) {
				l.RetainEnvironment = true
				l.Variant.Isolation = isolation
				l.Variant.Environment = &contract.EnvironmentRecipe{LockFile: "requirements.txt", PublicPackages: true}
			})
			h.api.push(contract.CheckinReply{Directives: []contract.Directive{entry}})
			h.cycle()
			h.until(func() bool { return h.runner.count() == 1 }, false)
			spec := h.runner.spec(0)
			python := filepath.Join(h.w.cfg.Node.CacheRoot, "environments", "python")
			want := runtime.GOOS == "windows" || isolation == "unsandboxed"
			if slices.Contains(spec.ReadRoots, python) != want || slices.Contains(spec.ExecRoots, python) != want {
				t.Fatalf("interpreter cache grants: read %v exec %v", spec.ReadRoots, spec.ExecRoots)
			}
		})
	}
}

func TestLaunchViewFailureWithdrawsCapability(t *testing.T) {
	const reason = "the worker could not create a copy-on-write environment view"
	for builds, after := range map[string]string{"ready": reason, "bounded staging requires fuse2fs on PATH": "bounded staging requires fuse2fs on PATH"} {
		w := newHarness(t).w
		w.isolatesBuilds, w.inventory.IsolatedEnvironmentBuilds = builds == "ready", builds
		w.setWheelViewsProven(true)
		if inv := w.checkin().Inventory; inv == nil || !inv.WheelImages || inv.IsolatedEnvironmentBuilds != builds {
			t.Fatalf("initial inventory = %+v", inv)
		}
		w.withdrawWheelViews(t.Context(), reason)
		// An already-started inventory probe can finish after the failure.
		w.setWheelViewsProven(true)
		if inv := w.checkin().Inventory; inv == nil || inv.WheelImages || inv.IsolatedEnvironmentBuilds != after || inv.WheelImageViewFailure != reason {
			t.Fatalf("inventory after launch failure = %+v", inv)
		}
	}
}

func TestDeletionReceiptIncludesAttemptView(t *testing.T) {
	h := newHarness(t)
	h.w.cfg.Node.CacheRoot = t.TempDir()
	key := strings.Repeat("a", 64)
	marker := filepath.Join(h.w.cfg.Node.CacheRoot, "environments", "public", "envs-v2", key, ".myce-env.json")
	if err := os.MkdirAll(filepath.Dir(marker), 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(marker, fmt.Appendf(nil, `{"key":%q,"public":true,"wheel_records_checked":true}`, key), 0600); err != nil {
		t.Fatal(err)
	}
	dirs := attemptDirs(h.w.cfg.Node.StateRoot, "job-1-1")
	path := filepath.Join(dirs.Scratch, "environment-view")
	if err := os.MkdirAll(path, 0700); err != nil {
		t.Fatal(err)
	}
	method := contract.EnvironmentView{Method: "apfs_clonefile", Duration: time.Second}
	a := h.w.newAttempt(contract.Launch{Ref: ref1}, record{
		Ref: ref1, Session: h.w.session, PrivateData: true, PublicEnvironment: key, EnvironmentView: &method, Dirs: dirs,
	})
	h.w.finishDeletion(a)
	got := a.rec.Deletion
	if got == nil || !got.Verified || got.EnvironmentView == nil || *got.EnvironmentView != method ||
		!slices.Equal(got.Retained, []string{contract.RetainedPublicEnvironment}) ||
		!slices.Equal(got.RetainedArtifacts, []string{"environment:sha256:" + key}) {
		t.Fatalf("unexpected view receipt: %+v", got)
	}
	if _, err := os.Stat(path); !os.IsNotExist(err) {
		t.Fatalf("attempt view remains: %v", err)
	}
	if _, err := os.Stat(marker); err != nil {
		t.Fatalf("shared image was removed: %v", err)
	}
}

func TestRemoveReleasedAttemptWithVolatileWorkdir(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("requires Unix directory permissions")
	}
	root := filepath.Join(t.TempDir(), "attempt")
	work := filepath.Join(root, "scratch", "environment-views", "main", "work", "work")
	marker := filepath.Join(work, "incompat", "volatile")
	if err := os.MkdirAll(marker, 0700); err != nil {
		t.Fatal(err)
	}
	dirs := []string{marker, filepath.Dir(marker), work}
	t.Cleanup(func() {
		for i := len(dirs) - 1; i >= 0; i-- {
			_ = os.Chmod(dirs[i], 0700)
		}
	})
	for _, dir := range dirs {
		if err := os.Chmod(dir, 0); err != nil {
			t.Fatal(err)
		}
	}
	if err := (&worker{}).removeReleasedTree(root); err != nil {
		t.Fatal(err)
	}
}

type viewAndSidecarFallbackEnvs struct{ fakeEnvs }

type lateLaunchViewEnvs struct {
	fakeEnvs
	preparationError bool
	sidecarOnly      bool
	copyErr          error
}

func (e lateLaunchViewEnvs) Prepare(_ context.Context, req contract.EnvRequest) (contract.Activation, error) {
	if req.ForceImageCopy {
		return contract.Activation{Key: "image", Dir: "/copy", ImageCopies: []string{"/copy"}}, e.copyErr
	}
	if req.RecordReusedImageView != nil {
		if err := req.RecordReusedImageView(strings.Repeat("a", 64)); err != nil {
			return contract.Activation{}, err
		}
	}
	if err := req.RecordPublicEnvironment(strings.Repeat("b", 64)); err != nil {
		return contract.Activation{}, err
	}
	act := contract.Activation{View: &contract.EnvironmentView{Method: "overlayfs"}}
	if e.preparationError {
		act.ViewStartFailed = true
		return act, fmt.Errorf("extension setup: %w", contract.ErrPublicViewUnavailable)
	}
	act.Key, act.Dir = "image", "/image"
	if e.sidecarOnly {
		act.View = nil
		act.SidecarOverlays = []contract.EnvironmentOverlay{{Image: "/helper"}}
	} else {
		act.Overlay = &contract.EnvironmentOverlay{Image: act.Dir}
	}
	return act, nil
}

type lateLaunchViewRunner struct {
	*fakeRunner
	recorded              bool
	err, idleErr, copyErr error
}

func (r lateLaunchViewRunner) OverlayViewsIdle(string) error { return r.idleErr }

func (r lateLaunchViewRunner) Start(ctx context.Context, spec contract.ProcessSpec) (contract.Process, error) {
	if spec.EnvOverlay != nil || len(spec.SidecarOverlays) > 0 {
		if r.recorded {
			if err := spec.ReleaseSupervisor(contract.Custody{Ref: spec.Ref, Dirs: spec.Dirs, Leader: 42}, func() error { return nil }); err != nil {
				return nil, err
			}
		}
		if r.err != nil {
			return nil, r.err
		}
		return nil, fmt.Errorf("attach mount: %w", contract.ErrPublicViewUnavailable)
	}
	if len(spec.ImageCopies) > 0 && r.copyErr != nil {
		return nil, r.copyErr
	}
	return r.fakeRunner.Start(ctx, spec)
}

func TestLaunchRetriesLateViewFailureWithCopy(t *testing.T) {
	for _, tc := range []struct {
		name                    string
		prep, sidecar, recorded bool
		err, idleErr, copyErr   error
	}{
		{name: "main"}, {name: "sidecar", sidecar: true}, {name: "preparation", prep: true},
		{name: "unrelated start error", err: errors.New("failed to start")},
		{name: "custody already recorded", recorded: true},
		{name: "previous view is not idle", idleErr: errors.New("view lease held")},
		{name: "copy cannot be protected", copyErr: contract.ErrImageCopyUnavailable},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newHarness(t)
			h.w.cfg.Envs = lateLaunchViewEnvs{preparationError: tc.prep, sidecarOnly: tc.sidecar}
			h.w.cfg.Runner = lateLaunchViewRunner{fakeRunner: h.runner, recorded: tc.recorded, err: tc.err, idleErr: tc.idleErr, copyErr: tc.copyErr}
			h.w.setWheelViewsProven(true)
			h.api.push(contract.CheckinReply{Directives: []contract.Directive{start(ref1, func(l *contract.Launch) {
				l.WorkerData = contract.WorkerDataEphemeral
				recipe := contract.EnvironmentRecipe{LockFile: "pylock.toml"}
				if tc.sidecar {
					l.Variant.SidecarEnvironments = []contract.EnvironmentRecipe{recipe}
					l.Extension = &contract.Extension{}
				} else {
					l.Variant.Environment = &recipe
				}
			})}})
			h.cycle()
			h.until(func() bool { return h.phase(ref1, contract.PhaseRunning)() || h.phase(ref1, contract.PhaseRefused)() }, false)
			if tc.recorded || tc.err != nil || tc.idleErr != nil || tc.copyErr != nil {
				if h.runner.count() != 0 || !h.phase(ref1, contract.PhaseRefused)() {
					t.Fatal("retried a start error without pre-custody view failure")
				}
				want := contract.CauseEnvironmentNotReady
				if tc.err != nil {
					want = "launch_failed"
				}
				h.cycle()
				r, _ := h.report(ref1)
				if r.Cause == nil || r.Cause.Code != want {
					t.Fatalf("start refusal cause = %+v, want %s", r.Cause, want)
				}
				if want == contract.CauseEnvironmentNotReady {
					if r.Cause.DetailCode != contract.EnvironmentViewWithdrawn {
						t.Fatalf("missing evidence of the withdrawn capability: %+v", r.Cause)
					}
					h.w.mu.Lock()
					inv := h.w.inventory
					h.w.mu.Unlock()
					if inv.WheelImages || inv.WheelImageViewFailure == "" || inv.WheelImageViewFailure != r.Cause.Reason {
						t.Fatalf("fallback verification failure did not withdraw views: %+v", inv)
					}
				}
				return
			}
			if h.runner.count() != 1 || len(h.runner.spec(0).ImageCopies) != 1 {
				t.Fatalf("late view failure did not launch with a copy, successful starts = %d", h.runner.count())
			}
			recs, err := readRecords(h.root)
			if err != nil || len(recs) != 1 || !slices.Equal(recs[0].RetainedImages, []string{strings.Repeat("b", 64)}) ||
				len(recs[0].ImageViews) != 0 || recs[0].EnvironmentView == nil ||
				recs[0].EnvironmentView.Method != "" || recs[0].EnvironmentView.Reason == "" {
				t.Fatalf("custody after fallback = %+v, %v", recs, err)
			}
			h.w.mu.Lock()
			inv := h.w.inventory
			h.w.mu.Unlock()
			if inv.WheelImages || inv.WheelImageViewFailure == "" {
				t.Fatalf("late failure did not withdraw views: %+v", inv)
			}
		})
	}
}

func TestExplicitExtensionCheckRetriesLateViewFailure(t *testing.T) {
	copyFailure := &contract.CauseError{Cause: contract.Cause{Operation: "environment", Class: "host",
		Code: contract.CauseEnvironmentNotReady, Reason: "the worker could not prepare a protected environment copy"}, Err: syscall.ENOSPC}
	for _, tc := range []struct {
		name string
		err  error
	}{
		{name: "copy works"},
		{name: "view unavailable during retry", err: contract.ErrPublicViewUnavailable},
		{name: "copy unavailable during retry", err: copyFailure},
		{name: "check fails after copy", err: env.ErrQualification},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newHarness(t)
			h.w.cfg.Envs = lateLaunchViewEnvs{preparationError: true, copyErr: tc.err}
			h.w.setWheelViewsProven(true)
			h.api.push(contract.CheckinReply{Directives: []contract.Directive{start(ref1, func(l *contract.Launch) {
				l.WorkerData = contract.WorkerDataEphemeral
				l.Variant.Environment = &contract.EnvironmentRecipe{LockFile: "pylock.toml"}
				l.Extension = &contract.Extension{}
				l.Check, l.CheckOnly = true, true
			})}})
			h.cycle()
			h.until(func() bool {
				_, delivered := h.api.result()
				return delivered || h.phase(ref1, contract.PhaseRefused)()
			}, false)
			if h.runner.count() != 0 {
				t.Fatal("an explicit check started the main command")
			}
			got, delivered := h.api.result()
			if errors.Is(tc.err, env.ErrQualification) {
				if !delivered || got.Outcome != contract.OutcomeJobFault || got.Cause == nil || got.Cause.Code != "qualification_failed" || got.Cause.Reason != tc.err.Error() {
					t.Fatalf("genuine check failure lost its verdict: %+v", got)
				}
				return
			}
			if tc.err == nil {
				if !delivered || !got.Success || got.Outcome != contract.OutcomeAccepted {
					t.Fatalf("fallback check result = %+v", got)
				}
				return
			}
			h.cycle()
			r, _ := h.report(ref1)
			if delivered || r.Cause == nil || r.Cause.Code != contract.CauseEnvironmentNotReady || r.Cause.Reason == "" {
				t.Fatalf("unavailable view reported as a qualification verdict: result %+v, refusal %+v", got.Cause, r.Cause)
			}
			if tc.err == copyFailure && r.Cause.Reason != copyFailure.Cause.Reason {
				t.Fatalf("copy refusal reason = %q, want %q", r.Cause.Reason, copyFailure.Cause.Reason)
			}
		})
	}
}

func (viewAndSidecarFallbackEnvs) Prepare(context.Context, contract.EnvRequest) (contract.Activation, error) {
	return contract.Activation{
		View:       &contract.EnvironmentView{Method: "overlayfs", Duration: time.Second},
		ViewReason: "the worker could not create a copy-on-write environment view",
	}, nil
}

func TestDeletionReceiptIncludesViewAndSidecarFallback(t *testing.T) {
	h := newHarness(t)
	h.w.cfg.Envs = viewAndSidecarFallbackEnvs{}
	h.api.push(contract.CheckinReply{Directives: []contract.Directive{start(ref1, func(l *contract.Launch) {
		l.WorkerData = contract.WorkerDataEphemeral
		l.Extension = &contract.Extension{}
	})}})
	h.cycle()
	h.until(h.phase(ref1, contract.PhaseRunning), false)
	h.runner.proc(0).exit(contract.Exit{Code: 0})
	h.until(h.phase(ref1, contract.PhaseReleased), false)
	h.cycle()
	r, ok := h.report(ref1)
	want := contract.EnvironmentView{Method: "overlayfs", Duration: time.Second,
		Reason: "the worker could not create a copy-on-write environment view"}
	if !ok || r.Deletion == nil || !r.Deletion.Verified || r.Deletion.EnvironmentView == nil || *r.Deletion.EnvironmentView != want {
		t.Fatalf("deletion report lost the main view or sidecar fallback: %+v", r.Deletion)
	}
}

type gatedEnvs struct {
	fakeEnvs
	entered, release chan struct{}
}

func (e gatedEnvs) Prepare(ctx context.Context, req contract.EnvRequest) (contract.Activation, error) {
	e.entered <- struct{}{}
	select {
	case <-e.release:
	case <-ctx.Done():
		return contract.Activation{}, ctx.Err()
	}
	return e.fakeEnvs.Prepare(ctx, req)
}

// An ephemeral attempt whose lock cannot become a reusable image installs
// into its own folder. Status names that while the install runs (a
// production start window once expired with no explanation) and the
// deletion receipt keeps it.
func TestPrivateInstallReasonShowsDuringPreparation(t *testing.T) {
	h := newHarness(t)
	gate := gatedEnvs{entered: make(chan struct{}, 1), release: make(chan struct{})}
	h.w.cfg.Envs = gate
	recipe := contract.EnvironmentRecipe{Key: "env", Backend: "uv", LockFile: "requirements.txt", Python: "3.12",
		Files: map[string][]byte{"requirements.txt": []byte("--index-url https://pypi.org/simple\npackaging>=25.0\n")}}
	h.api.push(contract.CheckinReply{Directives: []contract.Directive{start(ref1, func(l *contract.Launch) {
		l.WorkerData = contract.WorkerDataEphemeral
		l.Extension = &contract.Extension{}
		l.Variant.Environment = &recipe
	})}})
	h.cycle()
	<-gate.entered
	h.cycle()
	r, _ := h.report(ref1)
	if r.Phase != contract.PhasePreparing || r.EnvironmentView == nil ||
		!strings.Contains(r.EnvironmentView.Reason, "for this attempt only") || !strings.Contains(r.EnvironmentView.Reason, "SHA-256 hashes") {
		t.Fatalf("preparing report = phase %s, view %+v", r.Phase, r.EnvironmentView)
	}
	want := *r.EnvironmentView
	close(gate.release)
	h.until(h.phase(ref1, contract.PhaseRunning), false)
	h.runner.proc(0).exit(contract.Exit{Code: 0})
	h.until(h.phase(ref1, contract.PhaseReleased), false)
	h.cycle()
	r, _ = h.report(ref1)
	if r.Deletion == nil || !r.Deletion.Verified || r.Deletion.EnvironmentView == nil || *r.Deletion.EnvironmentView != want {
		t.Fatalf("deletion receipt lost the private install reason: %+v", r.Deletion)
	}
}

func TestDeletionReceiptVerifiesRemovalOfProtectedLaunchCopy(t *testing.T) {
	h := newHarness(t)
	w := h.w
	w.cfg.Node.CacheRoot = t.TempDir()
	dirs := attemptDirs(w.cfg.Node.StateRoot, "job-1-1")
	copy := filepath.Join(w.imageCopyRoot(dirs.Root), "main")
	if err := os.MkdirAll(copy, 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(copy, "package"), []byte("project package"), 0600); err != nil {
		t.Fatal(err)
	}
	l := contract.Launch{
		Ref: ref1, RetainEnvironment: true,
		Variant: contract.Variant{Environment: &contract.EnvironmentRecipe{LockFile: "uv.lock", ImageKey: strings.Repeat("a", 64), Key: strings.Repeat("a", 64)}},
	}
	view := contract.EnvironmentView{Reason: "the worker could not create a copy-on-write environment view"}
	a := w.newAttempt(l, record{
		Ref: ref1, Session: w.session, Launch: l, PrivateData: true, EnvironmentView: &view, Dirs: dirs,
	})
	w.finishDeletion(a)
	got := a.rec.Deletion
	if got == nil || !got.Verified || got.EnvironmentView == nil || *got.EnvironmentView != view ||
		len(got.Retained) != 0 || len(got.RetainedArtifacts) != 0 || len(got.IsolatedEnvironments) != 0 {
		t.Fatalf("unexpected fallback receipt: %+v", got)
	}
	if _, err := os.Stat(copy); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("verified receipt left a protected launch copy behind: %v", err)
	}
}

func TestPrivateWheelCapabilityWaitsForOlderAttempts(t *testing.T) {
	old := &attempt{phase: contract.PhaseRunning}
	current := &attempt{phase: contract.PhaseRunning, rec: record{ShieldsWheelCache: true}}
	w := &worker{shieldsWheelCache: true, wheelViewsProven: true, attempts: map[contract.AttemptRef]*attempt{
		{Job: "legacy"}: old, {Job: "current"}: current,
	}}
	if w.wheelImagesReadyLocked() {
		t.Fatal("advertised the project cache while an inherited attempt could read it")
	}
	old.phase = contract.PhaseReleased
	if !w.wheelImagesReadyLocked() {
		t.Fatal("the new worker's guarded attempts should allow project wheel images")
	}
}

type wheelProbeEnvs struct {
	fakeEnvs
	probe func(context.Context, string) error
}

func (wheelProbeEnvs) SupportsWheelImages() bool { return true }

func (e wheelProbeEnvs) ProbeWheelViews(ctx context.Context, root string, _ func()) error {
	return e.probe(ctx, root)
}

func TestWheelImageInventoryNeedsProvenView(t *testing.T) {
	for _, tc := range []struct {
		name string
		err  error
	}{
		{"no view", contract.ErrPublicViewUnavailable},
		{"copy on write", nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newHarness(t)
			h.stop()
			h.w.wg.Wait()
			cfg := h.config()
			entered, release := make(chan struct{}), make(chan struct{})
			var signaled atomic.Bool
			cfg.Envs = wheelProbeEnvs{probe: func(ctx context.Context, root string) error {
				if filepath.Dir(root) != attemptsDir(cfg.Node.StateRoot) {
					t.Errorf("probe outside the attempt volume: %s", root)
				}
				if !signaled.Swap(true) {
					close(entered)
				}
				select {
				case <-ctx.Done():
					return ctx.Err()
				case <-release:
					return tc.err
				}
			}}
			w, err := newWorker(cfg)
			if err != nil {
				t.Fatal(err)
			}
			ctx, stop := context.WithCancel(t.Context())
			started, startDone := make(chan error, 1), make(chan struct{})
			go func() {
				defer close(startDone)
				started <- w.start(ctx)
			}()
			t.Cleanup(func() { stop(); <-startDone; w.wg.Wait() })
			select {
			case <-entered:
			case <-time.After(5 * time.Second):
				t.Fatal("wheel proof never started")
			}
			select {
			case err := <-started:
				if err != nil {
					t.Fatal(err)
				}
			case <-time.After(5 * time.Second):
				t.Fatal("worker startup blocked on wheel proof")
			}
			h.w, h.ctx = w, ctx
			h.cycle()
			if inv := h.api.last().Inventory; inv == nil || inv.WheelImages || !inv.WheelImageProbePending {
				t.Fatalf("unproven capability on first check-in: %+v", inv)
			}
			close(release)
			h.until(func() bool {
				w.mu.Lock()
				defer w.mu.Unlock()
				return !w.inventory.WheelImageProbePending
			}, false)
			h.cycle()
			w.mu.Lock()
			got := w.inventory.WheelImages
			w.mu.Unlock()
			if got != (tc.err == nil) {
				t.Fatalf("advertised wheel capability = %v with probe error %v", got, tc.err)
			}
			if !w.shieldsWheelCache {
				t.Fatal("the runner must protect visibility of the wheel cache during the probe")
			}
		})
	}
}

func TestWheelImageInventoryRecoversAfterReadOnlyStartup(t *testing.T) {
	h := newHarness(t)
	q, err := core.Open(core.Config{
		DB: filepath.Join(t.TempDir(), "queue.db"), Clock: h.clock, Planner: pour.New(),
		Variants: env.Variants, Register: env.Register,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { q.Close() })

	cfg := h.config()
	cfg.API = q
	attempts := attemptsDir(cfg.Node.StateRoot)
	if err := os.MkdirAll(attempts, 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(attempts, 0500); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chmod(attempts, 0700) })
	cfg.Envs = wheelProbeEnvs{probe: func(_ context.Context, root string) error {
		st, err := os.Stat(filepath.Dir(root))
		if err != nil {
			return err
		}
		// Simulate a write denial even when the test runs with elevated permissions.
		if st.Mode().Perm()&0200 == 0 {
			return os.ErrPermission
		}
		return nil
	}}
	w, err := newWorker(cfg)
	if err != nil {
		t.Fatal(err)
	}
	ctx, stop := context.WithCancel(t.Context())
	t.Cleanup(func() { stop(); w.wg.Wait() })
	if err := w.start(ctx); err != nil {
		t.Fatal(err)
	}
	submit := contract.SubmitRequest{Spec: contract.Spec{
		Name: "wheel job", Project: "fixture", Run: contract.RunSpec{Command: []string{"python"}},
		Environment: contract.Environment{LockFile: "pylock.toml", Python: "3.12", Files: map[string][]byte{
			"pylock.toml": fmt.Appendf(nil, `lock-version = "1.0"
created-by = "uv"
[[packages]]
name = "fixture"
version = "1.0"
archive = {url = "https://files.pythonhosted.org/fixture-1.0-py3-none-any.whl", hashes = {sha256 = "%s"}}
`, strings.Repeat("a", 64)),
		}},
	}}
	worker := &harness{t: t, w: w, ctx: ctx, clock: h.clock}
	worker.until(func() bool {
		w.mu.Lock()
		defer w.mu.Unlock()
		return !w.inventory.WheelImageProbePending
	}, false)
	w.cycle(ctx)
	early, err := q.Submit(ctx, submit)
	if err != nil {
		t.Fatal(err)
	}
	held := func() bool {
		if err := q.Tick(ctx); err != nil {
			t.Fatal(err)
		}
		got, err := q.Job(ctx, early.ID)
		return err == nil && got.Hold != nil && got.Hold.Kind == contract.ReasonCantRunAnywhere
	}
	if !held() {
		t.Fatal("the only worker cannot create a view, but the job does not say so")
	}
	if err := os.Chmod(attempts, 0700); err != nil {
		t.Fatal(err)
	}
	worker.until(func() bool {
		w.mu.Lock()
		defer w.mu.Unlock()
		return w.wheelViewsProven
	}, true)
	w.cycle(ctx)
	if held() {
		t.Fatal("the job still cannot run after storage recovered in the same session")
	}
}

func TestPlainCheckinReportsStagingSizesForPlacement(t *testing.T) {
	h := newHarness(t)
	w := h.w
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "sizes.json"), []byte(`{"image":4294967296}`), 0600); err != nil {
		t.Fatal(err)
	}
	w.cfg.Envs = env.New(dir, files.NewSweeper(0), h.runner)
	const gb = 1 << 30
	now := w.clock.Now()
	m := contract.MachineView{
		ID: "a", Session: "s", Role: "node", Fresh: true, Lending: true, Prewarm: true,
		Inventory: contract.Inventory{
			Kind:        contract.MachineKind{OS: "linux", Arch: "amd64", Platforms: []string{"cpu"}, MemoryLayout: "discrete"},
			LogicalCPUs: 8, RAMBytes: 32 * gb, Chassis: "server", IsolatedEnvironmentBuilds: "ready",
		},
		Sample: contract.Sample{At: now, FreeCPUs: 8,
			Pools: []contract.Pool{{Name: "ram", CapacityBytes: 32 * gb, FreeBytes: 32 * gb}},
			Disk:  []contract.DiskVolume{{ID: "root", TotalBytes: 100 * gb, FreeBytes: 43 * gb, RoomBytes: 3 * gb, LentBytes: 60 * gb}},
		},
	}
	j := contract.JobView{
		ID: "job", Project: "p", Class: "production", State: contract.StateQueued, Ready: true, Queued: now.Add(-time.Hour),
		Variants: []contract.Variant{{
			Target: contract.ExecutionTarget{OS: "linux", Arch: "amd64", Platform: "cpu"}, CPUCores: 1, FirstRunHost: gb,
			Environment: &contract.EnvironmentRecipe{Key: "plain", ImageKey: "image"},
		}},
	}
	for _, private := range []bool{false, true} {
		w.noRetainedData = private
		host := m
		if private {
			host.Inventory.StorageRole = contract.NoRetainedData
		}
		host.BuildStaging = w.checkin().BuildStaging
		p := pour.New().Plan(contract.Snapshot{Now: now, Machines: []contract.MachineView{host}, Jobs: []contract.JobView{j}})
		if len(p.Starts) != 0 || len(p.Builds[m.ID]) != 0 || p.DiskNeed[m.ID] != 8*gb {
			t.Errorf("private=%t staging=%v prewarm=%v starts=%v disk=%v", private, host.BuildStaging, p.Builds, len(p.Starts), p.DiskNeed)
		}
	}
}

func TestRegisteredBuilderYieldsWithoutLiveDemand(t *testing.T) {
	for _, state := range []string{"superseded", "registered", "pending"} {
		t.Run(state, func(t *testing.T) {
			h := newHarness(t)
			w := h.w
			q, err := core.Open(core.Config{DB: filepath.Join(t.TempDir(), "queue.db"), Clock: h.clock, Planner: pour.New(), Variants: env.Variants, Register: env.Register})
			if err != nil {
				t.Fatal(err)
			}
			defer q.Close()
			register := func(version int) string {
				doc := fmt.Sprintf(`name: shared
version: '%d'
purpose: test
variants:
  - target: {os: linux, arch: amd64, platform: cuda}
    environments:
      one: {lock_file: requirements.txt, python: '3.12'}
    execution: {main: {command: [run], environment: one}}
`, version)
				bundle := contract.Extension{Files: map[string][]byte{"extension.yaml": []byte(doc), "requirements.txt": []byte(fmt.Sprintf("# revision %d\n", version))}}
				ext, err := env.Register(bundle)
				if err != nil {
					t.Fatal(err)
				}
				if _, err = q.AddExtension(h.ctx, bundle); err != nil {
					t.Fatal(err)
				}
				return ext.Variants[0].Environments["one"].Key
			}
			key := register(1)
			if state == "superseded" {
				register(2)
			}
			entered := make(chan struct{}, 1)
			w.cfg.Envs = stalledEnvs{entered: entered}
			w.sample.FreeCPUs = 2
			w.sample.Pools = []contract.Pool{{Name: "ram", FreeBytes: 4 << 30, CapacityBytes: 4 << 30}}
			w.applyPreparation(contract.CheckinReply{Recipe: &contract.EnvironmentRecipe{Key: key}, PrepareKey: key, PrepareID: "request", Needed: map[string]string{key: "experiment"}})
			select {
			case <-entered:
			case <-time.After(time.Second):
				t.Fatal("builder did not start")
			}
			w.mu.Lock()
			prep := onlyBuild(w)
			w.mu.Unlock()
			defer w.stopPreparations()
			c := w.checkin()
			c.LedgerComplete = w.ledgerComplete()
			reply, err := q.Checkin(h.ctx, c)
			if err != nil {
				t.Fatal(err)
			}
			if state == "pending" {
				w.cfg.Cluster = "test"
				reply.Demand = &contract.DemandVersion{Root: "v1"}
				reply.Needed = nil
			}
			w.mu.Lock()
			w.prepReports = map[string]contract.EnvironmentPreparation{"retry": {PrepareID: "failure"}}
			w.mu.Unlock()
			w.applyPreparation(contract.CheckinReply{Demand: reply.Demand, ReleasePreparations: map[string]string{key: "older", "retry": "older"}})
			if prep.ctx.Err() != nil || len(w.prepReports) != 1 {
				t.Fatal("stale release or pending download stopped a live preparation")
			}
			if reply.ReleasePreparations[key] != "request" {
				t.Fatal("missing release")
			}
			reply.ReleasePreparations["retry"] = "failure"
			w.applyPreparation(reply)
			if prep.ctx.Err() == nil {
				t.Fatal("builder still occupied")
			}
			<-prep.done
			if len(w.prepReports) != 0 {
				t.Fatal("retained released retry")
			}
			const gb = 1 << 30
			now := w.clock.Now()
			m := contract.MachineView{ID: "a", Role: "node", Fresh: true, Lending: true, Prewarm: true,
				Inventory: contract.Inventory{Kind: contract.MachineKind{OS: "linux", Arch: "amd64", Platforms: []string{"cpu", "cuda"}, MemoryLayout: "discrete"}, LogicalCPUs: 8, RAMBytes: 32 * gb, Chassis: "server", Fingerprint: "fp", Devices: []contract.Device{{ID: "cuda:0", Platform: "cuda", MemoryBytes: 24 * gb}}},
				Sample:    contract.Sample{At: now, FreeCPUs: 8, Pools: []contract.Pool{{Name: "ram", CapacityBytes: 32 * gb, FreeBytes: 32 * gb}, {Name: "cuda:0", CapacityBytes: 24 * gb, FreeBytes: 24 * gb}}, Disk: []contract.DiskVolume{{ID: "root", TotalBytes: 100 * gb, FreeBytes: 90 * gb, RoomBytes: 50 * gb, LentBytes: 60 * gb}}}}
			j := contract.JobView{ID: "job", Project: "p", Class: "experiment", State: contract.StateQueued, Ready: true, Queued: now.Add(-time.Hour), Work: "work",
				Variants: []contract.Variant{{Target: contract.ExecutionTarget{OS: "linux", Arch: "amd64", Platform: "cuda"}, Cards: 1, FirstRunDevice: gb, CPUCores: 1, FirstRunHost: gb, Environment: &contract.EnvironmentRecipe{Key: "new-build"}}}}

			m.Environments = w.checkin().Environments
			p := pour.New().Plan(contract.Snapshot{Now: now, Machines: []contract.MachineView{m}, Jobs: []contract.JobView{j}})
			if prep.ctx.Err() == nil || len(p.Builds[m.ID]) != 1 || len(p.Builds[m.ID][0].Jobs) != 1 {
				t.Fatalf("unexpected outcome %+v", p)
			}
		})
	}
}

// Memory updates and slow full probes leave the last paired disk evidence
// intact. A failed full probe invalidates it until a new sample is published.
func TestDiskFreshnessIndependentOfMemory(t *testing.T) {
	h := newHarness(t)
	h.prober.sample.Disk = []contract.DiskVolume{{ID: "root", StateRoot: true, CacheRoot: true}}
	h.w.observe(h.ctx, true)
	first := h.w.checkin().Sample
	h.clock.Advance(2 * h.w.period)
	h.w.observe(h.ctx, false)
	next := h.w.checkin().Sample
	if first.DiskAt.IsZero() || first.DiskStale || next.MemoryStale || next.DiskStale || !next.DiskAt.Equal(first.DiskAt) || !next.At.After(first.At) {
		t.Fatalf("disk %v -> %v stale=%t, memory %v -> %v stale=%t", first.DiskAt, next.DiskAt, next.DiskStale, first.At, next.At, next.MemoryStale)
	}
	gate, entered := make(chan struct{}), make(chan struct{}, 1)
	h.prober.mu.Lock()
	h.prober.gate, h.prober.entered = gate, entered
	h.prober.mu.Unlock()
	done := make(chan struct{})
	go func() { h.w.observe(h.ctx, true); close(done) }()
	<-entered
	h.clock.Advance(2 * h.w.period)
	if got := h.w.checkin().Sample; got.DiskStale || !got.DiskAt.Equal(first.DiskAt) {
		t.Fatalf("the in-flight sample changed completed disk evidence: %+v", got)
	}
	close(gate)
	<-done
	if h.w.checkin().Sample.DiskStale {
		t.Fatal("the full sample that finished did not restore the disk reading")
	}
	h.prober.mu.Lock()
	h.prober.gate, h.prober.entered = make(chan struct{}), nil
	h.prober.mu.Unlock()
	failed, cancel := context.WithCancel(h.ctx)
	cancel()
	h.w.observe(failed, true)
	h.prober.mu.Lock()
	h.prober.gate = nil
	h.prober.mu.Unlock()
	if !h.w.checkin().Sample.DiskStale {
		t.Fatal("a failed full sample left the old disk reading current")
	}
	h.w.observe(h.ctx, true)
	if got := h.w.checkin().Sample; got.DiskStale || !got.DiskAt.After(first.DiskAt) {
		t.Fatal("fresh full sample did not restore disk admission")
	}
}

type publishedRecipes struct {
	fakeEnvs
	keys []string
}

func (p publishedRecipes) Ready(contract.Inventory) []string { return p.keys }

type cachedStager struct {
	contract.Stager
	keys []string
}

func (s cachedStager) Cached() []string { return s.keys }

func TestDiskFreshnessCachePublication(t *testing.T) {
	h := newHarness(t)
	h.prober.sample.Disk = []contract.DiskVolume{{ID: "root", StateRoot: true, CacheRoot: true, FreeBytes: 50 << 30}}
	h.w.cfg.Envs = publishedRecipes{}
	h.w.observe(h.ctx, true)
	h.w.cfg.Envs = publishedRecipes{keys: []string{"build"}}
	h.w.cfg.Stager = cachedStager{keys: []string{"files/new"}}
	h.prober.sample.Disk = []contract.DiskVolume{{ID: "root", StateRoot: true, CacheRoot: true, FreeBytes: 43 << 30}}
	h.w.observe(h.ctx, false)
	if c := h.w.checkin(); len(c.Ready)+len(c.Cached) != 0 || c.Sample.Disk[0].FreeBytes != 50<<30 {
		t.Fatal("publication credited against free bytes from before the build")
	}
	h.w.observe(h.ctx, true)
	if c := h.w.checkin(); !slices.Contains(c.Ready, "build") || !slices.Contains(c.Cached, "files/new") || c.Sample.Disk[0].FreeBytes != 43<<30 {
		t.Fatal("published inventory missing from next full disk sample")
	}
}

func TestEnvironmentCacheMissWithdrawsPublication(t *testing.T) {
	h := newHarness(t)
	h.prober.sample.Disk = []contract.DiskVolume{{ID: "root", StateRoot: true, CacheRoot: true,
		FreeBytes: 50 << 30, RoomBytes: 15 << 30}}
	cache := env.New(t.TempDir(), nil, h.runner)
	h.w.cfg.Envs = cache
	publish := func(name string) contract.EnvironmentRecipe {
		t.Helper()
		r := contract.EnvironmentRecipe{Binary: name, Files: map[string][]byte{"extension/" + name: []byte("fixture")}}
		r.Key = env.RecipeKey(r)
		act, err := cache.Prepare(t.Context(), contract.EnvRequest{Recipe: r})
		if err != nil {
			t.Fatal(err)
		}
		cache.Release(act.Key)
		return r
	}
	missing, other := publish("missing"), publish("other")
	h.w.observe(h.ctx, true)
	if err := cache.Remove(t.Context(), missing.Key); err != nil {
		t.Fatal(err)
	}
	if !slices.Contains(h.w.checkin().Ready, missing.Key) {
		t.Fatal("expected a stale publication before the refusal")
	}
	_, err := cache.Prepare(t.Context(), contract.EnvRequest{CacheOnly: true, Recipe: missing})
	if err == nil {
		t.Fatal("missing cache was acquired")
	}
	a := h.w.newAttempt(contract.Launch{Ref: ref1, Logs: "none"}, record{})
	defer a.cancel()
	h.w.attempts[ref1] = a
	h.w.refuse(a, causeOf(err, contract.CauseEnvironmentBuildFailed), err)
	c := h.w.checkin()
	if !slices.Equal(c.Ready, []string{other.Key}) || len(c.Attempts) != 1 || c.Attempts[0].Cause == nil ||
		c.Attempts[0].Cause.DetailCode != contract.EnvironmentCacheMiss {
		t.Fatalf("missing recipe was not withdrawn with the refusal: ready %v, reports %+v", c.Ready, c.Attempts)
	}
}

// The owner changes the storage reservation in the installed config; the
// running worker applies it at its next disk pass, without a restart.
func TestStorageReservationChangesWithoutRestart(t *testing.T) {
	h := newHarness(t)
	sweep := files.NewSweeper(files.LentBytes(500))
	h.w.cfg.Sweeper = sweep
	h.w.cfg.Node.StorageGB = 500
	installed := 500.0
	h.w.cfg.Storage = func() (float64, error) { return installed, nil }
	lent := func() uint64 {
		id, err := localfs.Volume(h.root)
		if err != nil {
			t.Fatal(err)
		}
		return files.SampleWrites(sweep, []contract.DiskVolume{{ID: id, Roots: []string{h.root}}})[0].LentBytes
	}
	if h.w.lend() || lent() > 500<<30 {
		t.Fatalf("an unchanged reservation changed: lent %d", lent())
	}
	installed = 1
	if !h.w.lend() || lent() != 1<<30 {
		t.Fatalf("the new reservation did not apply: lent %d", lent())
	}
}

type prefetchAPI struct {
	*fakeAPI
	inputs contract.PrefetchInputs
}

func (a prefetchAPI) FetchPrefetch(_ context.Context, r contract.PrefetchRequest) (contract.PrefetchInputs, error) {
	if r.Job == "waiting" {
		return a.inputs, nil
	}
	return contract.PrefetchInputs{}, nil
}

type prefetchStager struct {
	fakeStager
	fetch func(ctx, next context.Context, l contract.Launch) error
}

func (prefetchStager) Idle(context.Context) {}
func (prefetchStager) Evictions() uint64    { return 0 }

func (s prefetchStager) Prefetch(ctx, next context.Context, l contract.Launch) error {
	return s.fetch(ctx, next, l)
}

func TestCheckinStartsPrefetchOfTheWaitingJob(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t)
		model := h.xfer.ref("model")
		source := h.xfer.ref("source")
		inputs := contract.PrefetchInputs{Inputs: contract.FileManifest{"model.bin": model}, Source: &source}
		h.w.cfg.API = prefetchAPI{h.api, inputs}
		var calls, all []context.Context
		finishFirst := make(chan struct{})
		h.w.cfg.Stager = prefetchStager{fetch: func(whole, ctx context.Context, l contract.Launch) error {
			calls, all = append(calls, ctx), append(all, whole)
			switch len(calls) {
			case 1:
				<-finishFirst
				return ctx.Err()
			case 3:
				if l.Inputs["model.bin"] != model || l.Source == nil || *l.Source != source || len(l.Inputs) != 1 {
					t.Errorf("prefetch staged %+v", l)
				}
				return nil
			default:
				<-ctx.Done()
				return ctx.Err()
			}
		}}
		check := func(job string, private bool, want int) {
			t.Helper()
			h.api.push(contract.CheckinReply{Prefetch: job, NoRetainedData: private})
			h.cycle()
			synctest.Wait()
			if len(calls) != want {
				t.Fatalf("hint %q private=%t started %d transfers, want %d", job, private, len(calls), want)
			}
		}
		check("waiting", false, 1)
		check("", false, 1)
		check("waiting", false, 1)
		check("other", false, 2)
		check("waiting", false, 3)
		// The first transfer fails after the replacement has succeeded.
		close(finishFirst)
		synctest.Wait()
		if calls[0].Err() == nil || calls[1].Err() == nil {
			t.Fatal("superseded transfers were not cancelled")
		}
		if all[0].Err() != nil {
			t.Fatal("a superseded copy from the NAS would lose its input")
		}
		check("waiting", false, 3)
		check("other", false, 4)
		check("other", true, 4)
		if calls[3].Err() == nil {
			t.Fatal("private worker continued prefetch")
		}
		for _, ctx := range all {
			if ctx.Err() == nil {
				t.Fatal("private worker continued a superseded copy")
			}
		}
		check("other", false, 5)
		h.api.push(contract.CheckinReply{Off: "maintenance", Prefetch: "other"})
		h.cycle()
		synctest.Wait()
		if len(calls) != 5 || calls[4].Err() == nil {
			t.Fatal("worker in maintenance continued prefetch")
		}
	})
}

func TestPrefetchRecoversPartialTransfer(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t)
		sweep := files.NewSweeper(0)
		stager := files.NewStager(t.TempDir(), "", h.xfer, sweep)
		h.w.cfg.Sweeper, h.w.cfg.Stager = sweep, stager
		data := strings.Repeat("x", 1<<20)
		model := h.xfer.ref(data)
		config := h.xfer.ref("config")
		delete(h.xfer.blobs, model.SHA256)
		inputs := contract.PrefetchInputs{Inputs: contract.FileManifest{"config": config, "model": model}}
		h.w.cfg.API = prefetchAPI{h.api, inputs}
		hint := contract.CheckinReply{Prefetch: "waiting"}
		h.api.push(hint, contract.CheckinReply{Prefetch: "other"}, hint)
		h.cycle()
		synctest.Wait()
		if got := stager.Cached(); !slices.Equal(got, []string{contract.FileKey(config)}) {
			t.Fatalf("partial transfer cached %v", got)
		}
		h.cycle()
		synctest.Wait()
		if f := h.w.checkin().Sample.InputFetch; f == nil || f.Refusal("waiting") == "" {
			t.Fatalf("unrelated success cleared the refusal: %+v", f)
		}
		h.xfer.ref(data)
		h.cycle()
		synctest.Wait()
		if !slices.Contains(stager.Cached(), contract.FileKey(model)) {
			t.Fatal("second hint did not complete the partial transfer")
		}
		// Eviction can precede the next cache report, or happen after
		// the queue sees the complete cache and withdraws the hint.
		for _, withdrawn := range []bool{false, true} {
			if withdrawn {
				h.api.push(contract.CheckinReply{})
				h.cycle()
			}
			if err := stager.Remove(t.Context(), contract.FileKey(model)); err != nil {
				t.Fatal(err)
			}
			h.api.push(hint)
			h.cycle()
			synctest.Wait()
			if !slices.Contains(stager.Cached(), contract.FileKey(model)) {
				t.Fatalf("evicted input still missing after hint (withdrawn=%t)", withdrawn)
			}
		}
		staged, err := stager.Stage(t.Context(), contract.Launch{Inputs: inputs.Inputs}, t.TempDir())
		if err != nil || staged.Bytes != 0 {
			t.Fatalf("launch fetched %d bytes after eviction and a renewed hint: %v", staged.Bytes, err)
		}
	})
}

type laneProber struct {
	contract.Prober
	lanes []contract.ExecutionLane
}

func (p laneProber) Inventory(ctx context.Context) (contract.Inventory, error) {
	inv, err := p.Prober.Inventory(ctx)
	inv.Sandbox, inv.Lanes = nil, p.lanes
	return inv, err
}

type registerAPI struct{ checkins []contract.Checkin }

func (a *registerAPI) Checkin(_ context.Context, c contract.Checkin) (contract.CheckinReply, error) {
	a.checkins = append(a.checkins, c)
	return contract.CheckinReply{}, nil
}
func (a *registerAPI) Leave(context.Context, string, bool) (bool, error) { return true, nil }

// The Windows app's host has no sandbox; its WSL lane does (Dec 14 join failure).
func TestRegisterOffAcceptsASandboxedLane(t *testing.T) {
	n := contract.NodeConfig{Host: "windows-test", StateRoot: t.TempDir()}
	windows := contract.ExecutionLane{Kind: contract.MachineKind{OS: "windows"}, PlainCommands: true}
	linux := contract.ExecutionLane{Kind: contract.MachineKind{OS: "linux"}, Sandbox: []string{"bwrap"}, PlainCommands: true}
	api := &registerAPI{}
	if err := RegisterOff(t.Context(), api, laneProber{probe.Fake(4, 8, nil), []contract.ExecutionLane{linux, windows}}, n, "test"); err != nil {
		t.Fatal(err)
	}
	if len(api.checkins) != 1 || len(api.checkins[0].Inventory.Lanes) != 2 {
		t.Fatalf("registration did not carry both lanes: %+v", api.checkins)
	}
	err := RegisterOff(t.Context(), &registerAPI{}, laneProber{probe.Fake(4, 8, nil), []contract.ExecutionLane{windows}}, n, "test")
	if err == nil || !strings.Contains(err.Error(), "kernel sandbox") {
		t.Fatalf("an unsandboxed worker joined: %v", err)
	}
}

// A preserved ephemeral folder is reclaimed with a deletion receipt once its
// job has ended, so the queue's pending entry settles.
func TestReclaimedPreservedEphemeralAttemptSendsReceipt(t *testing.T) {
	h := newHarness(t)
	h.api.custodyProofs = true
	dirs := attemptDirs(h.root, ref1.Job+"-1")
	if err := makeDirs(dirs); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dirs.Work, "request.json"), []byte("{}"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := h.w.preserveAttempt(dirs.Root, "exit or result custody unconfirmed"); err != nil {
		t.Fatal(err)
	}
	h.api.mu.Lock()
	h.api.jobs = map[string]contract.Job{ref1.Job: {
		ID: ref1.Job, Attempt: 2, State: contract.StateQueued,
		Spec: contract.Spec{WorkerData: contract.WorkerDataEphemeral}, ReleasedAttempts: map[int]string{1: h.w.cfg.Node.Host},
	}}
	h.api.mu.Unlock()
	h.w.reclaimPreserved(h.ctx)
	h.w.preservedCleanup.Wait()
	if _, err := os.Stat(dirs.Root); !os.IsNotExist(err) {
		t.Fatalf("preserved ephemeral tree remains: %v", err)
	}
	if _, err := os.Stat(filepath.Join(h.root, "preserved", filepath.Base(dirs.Root)+".json")); !os.IsNotExist(err) {
		t.Fatalf("kept the preservation note: %v", err)
	}
	h.cycle()
	r, ok := h.report(ref1)
	if !ok || r.Phase != contract.PhaseReleased || !r.PrivateData || r.Deletion == nil || !r.Deletion.Verified ||
		!slices.Equal(r.Deletion.Removed, []string{"attempt_tree", "custody_payload"}) {
		t.Fatalf("no deletion receipt for the reclaimed folder: %+v", r)
	}
	h.api.push(contract.CheckinReply{DeletionAcks: []contract.AttemptRef{ref1}})
	h.cycle()
	if _, err := os.Stat(recordPath(h.root, ref1)); !os.IsNotExist(err) {
		t.Fatalf("acknowledged deletion record left: %v", err)
	}
}

// Only the rest of the machine counts as beside an attempt, whichever
// process did it: a peer, a staging copy or a service.
func TestBesideExcludesOwnUse(t *testing.T) {
	var b besideUse
	at := time.Unix(100, 0)
	see := func(cpu, free float64, own, host uint64) {
		at = at.Add(10 * time.Second)
		b.observe(contract.Sample{At: at, FreeCPUs: free, DiskBytes: host},
			contract.AttemptReading{CPUSeconds: cpu, Disk: &contract.DiskUse{WriteBytes: own}}, 8)
	}
	see(5, 0, 50, 1000) // the first reading only starts the interval
	if b.load() != nil {
		t.Fatal("reported a load before observing an interval")
	}
	see(25, 2, 150, 1400) // 6 busy, 2 its own; 400 bytes, 100 its own
	see(25, 8, 150, 1400) // idle machine
	if got, want := *b.load(), (contract.Load{Cores: 2, DiskBytesPerSecond: 15}); got != want {
		t.Fatalf("got %+v, want %+v", got, want)
	}
	see(25, 8, 150, 10) // host counters restarted
	if got := b.load(); got.DiskBytesPerSecond != 15 {
		t.Fatalf("a counter reset changed the average: %+v", got)
	}
}

type neededSweeper struct {
	fakeSweeper
	keys map[string]string
}

func (s *neededSweeper) SetNeeded(keys map[string]string) { s.keys = keys }

// The queue leaves out demand the worker already protects. Its silence must
// not release those files.
func TestUnchangedDemandStaysProtected(t *testing.T) {
	h := newHarness(t)
	sweep := &neededSweeper{}
	h.w.cfg.Sweeper = sweep
	want := map[string]string{"file/1": "production"}
	h.api.push(contract.CheckinReply{Needed: want, NeededVersion: "v1"})
	h.cycle()
	for _, step := range []struct {
		reply contract.CheckinReply
		sent  string
		want  map[string]string
	}{
		{contract.CheckinReply{NeededVersion: "v1"}, "v1", want},
		{contract.CheckinReply{NeededVersion: "v2"}, "v1", nil}, // nothing is needed now
		{contract.CheckinReply{NoRetainedData: true, Needed: want, NeededVersion: "v3"}, "v2", nil},
		{contract.CheckinReply{Needed: want, NeededVersion: "v3"}, "", want}, // asks again after dropping it
	} {
		h.api.push(step.reply)
		h.cycle()
		if got := h.api.last().NeededVersion; got != step.sent {
			t.Fatalf("check-in named %q, want %q", got, step.sent)
		}
		if !maps.Equal(sweep.keys, step.want) {
			t.Fatalf("after %+v the worker protects %v, want %v", step.reply, sweep.keys, step.want)
		}
	}
}

// A queue from before Spec.Stays lets the machine save a networked job whole and
// leaves it to the worker not to.
func TestAnOlderQueuesNetworkedJobIsNotSavedWhole(t *testing.T) {
	for _, network := range []bool{false, true} {
		h := makeHarness(t)
		h.moves = true
		h.boot()
		h.api.push(contract.CheckinReply{Directives: []contract.Directive{start(ref1, func(l *contract.Launch) { l.SavesWhole, l.Variant.Network = true, network })}})
		h.until(func() bool { return h.runner.count() == 1 }, false)
		h.runner.mu.Lock()
		save := h.runner.starts[0].Save
		h.runner.mu.Unlock()
		if (save == "") != network {
			t.Errorf("network %v: saved whole in %q", network, save)
		}
		h.runner.proc(0).exit(contract.Exit{})
	}
}

// A frozen program can be far larger than the work in it. Its save is dropped
// once sending it costs more than the work, but never because the queue is away.
func TestASaveWorthLessThanSendingItIsDropped(t *testing.T) {
	h := makeHarness(t)
	h.moves = true
	h.publish = func(_ contract.AttemptRef, dir, _ string) Publisher {
		return slowPublisher{fakePublisher{ev: h.ev, xfer: h.xfer, dir: dir}}
	}
	h.boot()
	h.api.push(contract.CheckinReply{Directives: []contract.Directive{start(ref1, func(l *contract.Launch) { l.SavesWhole = true })}})
	h.until(func() bool { return h.runner.count() == 1 }, false)
	proc := h.runner.proc(0)
	h.clock.Advance(time.Minute)
	h.api.push(contract.CheckinReply{Directives: []contract.Directive{{Ref: ref1, Action: contract.ActStop, Save: true, Cause: contract.StopLeave}}})
	h.until(func() bool { term, _, _ := proc.state(); return term > 0 }, false)
	proc.exit(contract.Exit{})
	h.until(func() bool { return slices.Contains(h.ev.all(), "sending") }, false)
	results := func() int { h.api.mu.Lock(); defer h.api.mu.Unlock(); return len(h.api.results) }
	h.api.mu.Lock()
	h.api.offline = true
	h.api.mu.Unlock()
	h.cycle()
	h.clock.Advance(2 * time.Minute)
	time.Sleep(20 * time.Millisecond)
	if results() != 0 {
		t.Fatal("it gave up while the queue was away")
	}
	h.api.mu.Lock()
	h.api.offline = false
	h.api.mu.Unlock()
	h.until(func() bool { return results() == 1 }, true)
	if r := h.api.results[0]; r.Outcome != contract.OutcomePlanned || r.StopKind != contract.StopLeave {
		t.Fatalf("result: %+v", r)
	}
}

type slowPublisher struct{ fakePublisher }

func (p slowPublisher) Final(ctx context.Context) error {
	p.ev.add("sending")
	<-ctx.Done()
	return ctx.Err()
}

// The worker restarts while a job is being put away. The save finishes meanwhile
// and the process around the guest ends with follow.Moved (75).
func TestAJobPutAwayWhileItsWorkerRestartsIsNoFailure(t *testing.T) {
	for _, restart := range []bool{false, true} {
		h := makeHarness(t)
		h.moves = true
		h.boot()
		h.api.push(contract.CheckinReply{Directives: []contract.Directive{start(ref1, func(l *contract.Launch) { l.SavesWhole = true })}})
		h.until(func() bool { return h.runner.count() == 1 }, false)
		proc := h.runner.proc(0)
		h.clock.Advance(time.Minute)
		h.api.push(contract.CheckinReply{Directives: []contract.Directive{{Ref: ref1, Action: contract.ActStop, Save: true, Cause: contract.StopLeave}}})
		h.until(func() bool { n, _, _ := proc.state(); return n > 0 }, false)
		results := func() int { h.api.mu.Lock(); defer h.api.mu.Unlock(); return len(h.api.results) }
		if restart {
			h.runner.mu.Lock()
			h.runner.adopt[ref1] = proc
			h.runner.mu.Unlock()
			h.stop()
			h.w.wg.Wait()
			proc.exit(contract.Exit{Code: 75, PutAway: true})
			h.boot()
		} else {
			proc.exit(contract.Exit{Code: 75, PutAway: true})
		}
		h.until(func() bool { return results() == 1 }, true)
		r := h.api.results[0]
		if r.Outcome != contract.OutcomePlanned {
			t.Errorf("restart=%v: a job that was put away was reported as %s (%+v)", restart, r.Outcome, r.Cause)
		}
	}
}

// It asks again after the restart. The guest refuses the first time, so the stop
// is taken back, and then the second request, which was already waiting, works.
func TestAFreezeAfterARefusalIsNoFailure(t *testing.T) {
	h := makeHarness(t)
	h.moves = true
	h.boot()
	h.api.push(contract.CheckinReply{Directives: []contract.Directive{start(ref1, func(l *contract.Launch) { l.SavesWhole = true })}})
	h.until(func() bool { return h.runner.count() == 1 }, false)
	proc := h.runner.proc(0)
	h.clock.Advance(time.Minute)
	h.api.push(contract.CheckinReply{Directives: []contract.Directive{{Ref: ref1, Action: contract.ActStop, Save: true, Cause: contract.StopLeave}}})
	h.until(func() bool { n, _, _ := proc.state(); return n == 1 }, false)
	h.runner.mu.Lock()
	h.runner.adopt[ref1] = proc
	h.runner.mu.Unlock()
	h.restart()
	h.until(func() bool { n, _, _ := proc.state(); return n == 2 }, false)
	if err := os.WriteFile(filepath.Join(proc.dirs.Checkpoint, contract.CheckpointRefused), []byte("it left a background process running (x)"), 0o600); err != nil {
		t.Fatal(err)
	}
	h.until(func() bool {
		h.w.mu.Lock()
		defer h.w.mu.Unlock()
		return h.w.attempts[ref1].stop == nil
	}, true)
	proc.exit(contract.Exit{Code: 75, PutAway: true})
	results := func() int { h.api.mu.Lock(); defer h.api.mu.Unlock(); return len(h.api.results) }
	h.until(func() bool { return results() == 1 }, true)
	if r := h.api.results[0]; r.Outcome != contract.OutcomePlanned {
		t.Errorf("reported as %s (%+v)", r.Outcome, r.Cause)
	}
}

// Only the process around a guest says that a job can't be put away. A job that
// makes its own saves may have a file of that name.
func TestAJobsOwnFileIsNoRefusal(t *testing.T) {
	h := newHarness(t)
	h.api.push(contract.CheckinReply{Directives: []contract.Directive{start(ref1, func(l *contract.Launch) { l.Resumable = true })}})
	h.until(func() bool { return h.runner.count() == 1 }, false)
	proc := h.runner.proc(0)
	h.api.push(contract.CheckinReply{Directives: []contract.Directive{{Ref: ref1, Action: contract.ActStop, Save: true, Cause: contract.StopLeave}}})
	h.until(func() bool { n, _, _ := proc.state(); return n == 1 }, false)
	if err := os.WriteFile(filepath.Join(proc.dirs.Checkpoint, contract.CheckpointRefused), []byte("mine"), 0o600); err != nil {
		t.Fatal(err)
	}
	for range 5 {
		h.cycle()
		h.clock.Advance(time.Second)
		time.Sleep(5 * time.Millisecond)
	}
	h.w.mu.Lock()
	defer h.w.mu.Unlock()
	if h.w.attempts[ref1].stop == nil {
		t.Error("the stop was dropped")
	}
}

type lentTestEnvs struct {
	fakeEnvs
	released chan []string
}

func (e lentTestEnvs) Prepare(context.Context, contract.EnvRequest) (contract.Activation, error) {
	return contract.Activation{Key: "recipe", Lent: true, Loan: "loan", HeldKeys: []string{"loan"}}, nil
}

func (e lentTestEnvs) Release(keys ...string) { e.released <- keys }

func TestEphemeralAttemptReturnsEnvironmentLoan(t *testing.T) {
	h := newHarness(t)
	h.api.custodyProofs = true
	released := make(chan []string, 1)
	h.w.cfg.Envs = lentTestEnvs{released: released}
	h.api.push(contract.CheckinReply{Directives: []contract.Directive{start(ref1, func(l *contract.Launch) {
		l.WorkerData = contract.WorkerDataEphemeral
		l.Variant.Environment = &contract.EnvironmentRecipe{Key: "recipe"}
	})}})
	h.cycle()
	h.until(h.phase(ref1, contract.PhaseRunning), false)
	recs, err := readRecords(h.root)
	if err != nil || len(recs) != 1 || recs[0].EnvironmentHolds == nil || len(recs[0].EnvironmentHolds) != 0 {
		t.Fatalf("custody did not record an empty local set for a loan: %v, %v", recs, err)
	}
	h.api.push(contract.CheckinReply{Directives: []contract.Directive{{Ref: ref1, Action: contract.ActRelease, ResultAbandoned: true}}})
	h.cycle()
	select {
	case keys := <-released:
		if !slices.Equal(keys, []string{"loan"}) {
			t.Fatalf("released environment keys %v, want [loan]", keys)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("the ephemeral attempt did not release its environment")
	}
}

func TestFinalShutdownStopsUnboundAdoptedAttempt(t *testing.T) {
	h := newHarness(t)
	h.api.push(contract.CheckinReply{Directives: []contract.Directive{start(ref1)}})
	h.cycle()
	h.until(h.phase(ref1, contract.PhaseRunning), false)
	p := h.runner.proc(0)
	h.runner.adopt[ref1] = p
	h.api.setOffline(true)
	h.restart()
	h.cycle()
	if !h.w.lastCheckin.IsZero() || !h.phase(ref1, contract.PhaseRunning)() {
		t.Fatal("fixture did not recover a running attempt without check-in")
	}

	h.w.goodbye()
	if term, killed, _ := p.state(); term != 0 || killed != 0 {
		t.Fatal("an ordinary restart stopped the adopted attempt")
	}

	h.w.cfg.Final = func() bool { return true }
	h.w.goodbye()
	if term, killed, _ := p.state(); term != 1 || killed != 1 {
		t.Errorf("final shutdown sent TERM %d times and KILL %d times, want one of each", term, killed)
	}
	recs, err := readRecords(h.root)
	if err != nil || len(recs) != 1 || recs[0].Released {
		t.Fatalf("final shutdown lost unconfirmed custody: %v, %v", recs, err)
	}
}

func TestFinalShutdownEscalatesAdoptedStopWithoutCheckin(t *testing.T) {
	h := newHarness(t)
	h.api.push(contract.CheckinReply{Directives: []contract.Directive{start(ref1)}})
	h.cycle()
	h.until(h.phase(ref1, contract.PhaseRunning), false)
	p := h.runner.proc(0)
	(&stopReq{cause: contract.StopMove, save: true, grace: time.Hour}).keep(p.dirs)
	h.runner.adopt[ref1] = p
	h.api.setOffline(true)
	h.restart()
	h.cycle()
	if !h.w.lastCheckin.IsZero() || !h.phase(ref1, contract.PhaseSaving)() {
		t.Fatal("fixture did not recover a saving attempt without check-in")
	}

	h.w.cfg.Final = func() bool { return true }
	h.w.goodbye()
	if term, killed, _ := p.state(); term != 1 || killed != 1 {
		t.Fatalf("final shutdown sent TERM %d times and KILL %d times, want one of each", term, killed)
	}
}

func TestFinalShutdownPreservesAdoptedExitWhileLogsDrain(t *testing.T) {
	h := newHarness(t)
	h.api.push(contract.CheckinReply{Directives: []contract.Directive{start(ref1)}})
	h.cycle()
	h.until(h.phase(ref1, contract.PhaseRunning), false)
	p := h.runner.proc(0)
	h.runner.adopt[ref1] = p
	h.api.setOffline(true)
	h.restart()
	h.cycle()
	if !h.w.lastCheckin.IsZero() || !h.phase(ref1, contract.PhaseRunning)() {
		t.Fatal("fixture did not recover a live attempt without check-in")
	}
	p.mu.Lock()
	p.treeExit = h.clock.Now()
	p.mu.Unlock()

	h.w.cfg.Final = func() bool { return true }
	h.w.goodbye()
	if term, killed, _ := p.state(); term != 0 || killed != 0 {
		t.Fatalf("final shutdown sent TERM %d times and KILL %d times after exact exit", term, killed)
	}
	if _, err := os.Stat(stopFile(p.dirs)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("final shutdown wrote a stop receipt for an exited process: %v", err)
	}
}

type stalePrefetch struct {
	*fakeAPI
	calls int
}

func (a *stalePrefetch) FetchPrefetch(context.Context, contract.PrefetchRequest) (contract.PrefetchInputs, error) {
	a.calls++
	if a.calls == 1 {
		return contract.PrefetchInputs{}, &contract.APIError{Status: 409, Code: contract.CodeRequestStale}
	}
	return contract.PrefetchInputs{}, nil
}

func TestStalePrefetchRetriesWithoutGrant(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t)
		api := &stalePrefetch{fakeAPI: h.api}
		h.w.cfg.API = api
		copies := 0
		h.w.cfg.Stager = prefetchStager{fetch: func(context.Context, context.Context, contract.Launch) error { copies++; return nil }}
		for i := range 2 {
			h.api.push(contract.CheckinReply{Prefetch: "waiting"})
			h.cycle()
			synctest.Wait()
			f := h.w.checkin().Sample.InputFetch
			if f == nil || f.Failed != "" || api.calls != i+1 || copies != i {
				t.Fatalf("check-in %d, report %+v, calls %d, copies %d", i, f, api.calls, copies)
			}
		}
	})
}

type privateModelHub struct {
	revision string
	payloads int
}

func (h *privateModelHub) RoundTrip(r *http.Request) (*http.Response, error) {
	body := "private"
	if strings.HasPrefix(r.URL.Path, "/api/") {
		body = fmt.Sprintf(`{"sha":%q,"private":true,"gated":false,"siblings":[{"rfilename":"weights","lfs":{"size":7,"sha256":"%x"}}]}`, h.revision, sha256.Sum256([]byte(body)))
	} else {
		h.payloads++
	}
	return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader(body))}, nil
}

func TestOldQueueCannotPrefetchPrivateModel(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t)
		hub := &privateModelHub{revision: strings.Repeat("b", 40)}
		token := filepath.Join(t.TempDir(), "token")
		if err := os.WriteFile(token, []byte("fixture"), 0600); err != nil {
			t.Fatal(err)
		}
		stager := files.NewStager(t.TempDir(), "", h.xfer, nil, files.WithHub("https://hub.invalid", token, &http.Client{Transport: hub}))
		h.w.cfg.Stager = stager
		// The previous queue sends only the launch inputs, with no model policy.
		var inputs contract.PrefetchInputs
		if err := json.Unmarshal([]byte(fmt.Sprintf(`{"model_snapshots":{"m":{"repo":"org/model","revision":%q}}}`, hub.revision)), &inputs); err != nil {
			t.Fatal(err)
		}
		h.w.cfg.API = prefetchAPI{h.api, inputs}
		h.api.push(contract.CheckinReply{Prefetch: "waiting"})
		h.cycle()
		synctest.Wait()
		f := h.w.checkin().Sample.InputFetch
		if hub.payloads != 0 || len(stager.Entries()) != 0 || f.Refusal("waiting") != "model access requires launch" {
			t.Fatalf("old queue: %d payloads, entries %v, report %+v", hub.payloads, stager.Entries(), f)
		}
	})
}

// lateSandboxProbe is a machine whose sandbox check answers after its worker
// has checked in, and whose next inventory read fails once.
type lateSandboxProbe struct {
	contract.Prober
	calls atomic.Int32
}

func (p *lateSandboxProbe) Inventory(ctx context.Context) (contract.Inventory, error) {
	call := p.calls.Add(1)
	if call == 2 {
		return contract.Inventory{}, errors.New("temporary inventory read failure")
	}
	inv, err := p.Prober.Inventory(ctx)
	if call > 2 {
		inv.Sandbox = []string{"bwrap"}
	}
	return inv, err
}

// The queue turns away work a machine can't confine, so it must never see a
// ready launcher beside an inventory from before the sandbox check.
func TestLauncherIsReadyOnlyWithItsSandbox(t *testing.T) {
	h := newHarness(t)
	h.stop()
	h.w.wg.Wait()
	first := len(h.api.all())
	cfg := h.config()
	checked := make(chan struct{})
	cfg.CheckLaunch = func(ctx context.Context) error {
		select {
		case <-checked:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	cfg.Prober = &lateSandboxProbe{Prober: h.prober}
	h.bootWith(cfg)
	h.cycle()
	if c := h.api.last(); !c.Sample.LauncherPending || c.Inventory == nil || len(c.Inventory.Sandbox) != 0 {
		t.Fatalf("first check-in: launcher pending=%t, inventory=%+v", c.Sample.LauncherPending, c.Inventory)
	}
	close(checked)
	h.wait(func() bool { return !h.api.last().Sample.LauncherPending }, true, func() {
		h.w.sampleHost(h.ctx)
		h.cycle()
	})
	var known []string
	for _, c := range h.api.all()[first:] {
		if c.Inventory != nil {
			known = c.Inventory.Sandbox
		}
		if !c.Sample.LauncherPending && !slices.Equal(known, []string{"bwrap"}) {
			t.Fatalf("the launcher was ready with sandbox %v", known)
		}
	}
}

package env

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"mycelium/v7/contract"
)

type stalledBuildStep struct {
	contract.Process
	done    chan contract.Exit
	stopErr error
}

func (p stalledBuildStep) Done() <-chan contract.Exit { return p.done }
func (p stalledBuildStep) Kill() error                { return p.stopErr }

type stalledBuildRunner struct {
	contract.Runner
	done    chan contract.Exit
	stopErr error
}

func (r stalledBuildRunner) Start(_ context.Context, spec contract.ProcessSpec) (contract.Process, error) {
	if err := spec.Record(contract.Custody{Dirs: spec.Dirs}); err != nil {
		return nil, err
	}
	return stalledBuildStep{done: r.done, stopErr: r.stopErr}, nil
}

func TestWorkerBuildCancellationReportsFailedStop(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		root := t.TempDir()
		stopErr := errors.New("installer stop failed")
		runner := stalledBuildRunner{done: make(chan contract.Exit, 1), stopErr: stopErr}
		c := newCacheAt(root, nil, runner, nil)
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		start := time.Now()
		req := contract.EnvRequest{BuildRunning: func(bool) {}, BackgroundRAM: 1 << 30}
		_, err := c.runIsolatedBuildStep(ctx, root, root, "uv", []string{"uv"}, nil, req, installerLock{})
		var pending *BuildCleanupPending
		if time.Since(start) != 0 || !errors.Is(err, context.Canceled) || !errors.As(err, &pending) || pending.Settled() {
			t.Fatalf("cancellation after %s: %v", time.Since(start), err)
		}
		if returned, err := pending.StopResult(); !returned || !errors.Is(err, stopErr) {
			t.Fatalf("pending cleanup lost its stop result: returned=%t error=%v", returned, err)
		}
		runner.done <- contract.Exit{Signaled: true}
		if !pending.Settled() {
			t.Fatal("missed late exit")
		}
	})
}

func TestIsolatedStageRetryHoldsExit(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		killed, exit := make(chan struct{}), make(chan contract.Exit, 1)
		var calls atomic.Int32
		p := &BuildCleanupPending{KillReturned: killed, Exited: exit, cleanup: func(context.Context) error {
			if calls.Add(1) == 1 {
				return errors.New("detach busy")
			}
			return nil
		}}
		p.FinishStage(t.Context(), contract.SystemClock{}, time.Second)
		exit <- contract.Exit{Signaled: true}
		synctest.Wait()
		if calls.Load() != 0 || p.Settled() {
			t.Fatal("cleanup raced the stop request")
		}
		close(killed)
		synctest.Wait()
		if calls.Load() != 1 || p.Settled() {
			t.Fatal("failed detach released custody")
		}
		time.Sleep(time.Second)
		synctest.Wait()
		if calls.Load() != 2 || !p.Settled() {
			t.Fatal("successful retry did not release custody")
		}
	})
}

func TestCanceledIsolatedStepPreservesUnsettledCustody(t *testing.T) {
	root := t.TempDir()
	custody := filepath.Join(root, stepFile)
	c := newCacheAt(root, nil, stalledBuildRunner{stopErr: errors.New("installer stop failed")}, nil)
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Millisecond)
	defer cancel()
	ended := make(chan error, 1)
	go func() {
		_, err := c.runStep(ctx, contract.ProcessSpec{IsolatedBuild: true, Dirs: contract.AttemptDirs{Root: root}}, custody)
		ended <- err
	}()
	select {
	case err := <-ended:
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("cancellation lost the deadline: %v", err)
		}
	case <-time.After(4 * time.Second):
		t.Fatal("waiting for a canceled build exceeded its deadline")
	}
	if _, err := os.Stat(custody); err != nil {
		t.Fatalf("the still-running build lost custody: %v", err)
	}
}

func TestCanceledIsolatedStepWaitsForSlowExit(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		root := t.TempDir()
		custody := filepath.Join(root, stepFile)
		runner := stalledBuildRunner{done: make(chan contract.Exit, 1)}
		c := newCacheAt(root, nil, runner, nil)
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		ended := make(chan error, 1)
		go func() {
			_, err := c.runStep(ctx, contract.ProcessSpec{IsolatedBuild: true, Dirs: contract.AttemptDirs{Root: root}}, custody)
			ended <- err
		}()
		time.Sleep(3 * time.Second)
		synctest.Wait()
		select {
		case err := <-ended:
			t.Fatalf("the exit is pending after a successful stop: %v", err)
		default:
		}
		if _, err := os.Stat(custody); err != nil {
			t.Fatalf("the unsettled build lost custody: %v", err)
		}
		runner.done <- contract.Exit{Signaled: true}
		var pending *BuildCleanupPending
		if err := <-ended; !errors.Is(err, context.Canceled) || errors.As(err, &pending) {
			t.Fatalf("the recorded exit should settle canceled setup: %v", err)
		}
		if _, err := os.Stat(custody); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("settled custody remains: %v", err)
		}
	})
}

type exitingInstallerRunner struct {
	contract.Runner
	cancel context.CancelFunc
	exit   contract.Exit
}

type exitingInstaller struct {
	stalledBuildStep
	exit contract.Exit
}

func (p exitingInstaller) Kill() error {
	p.done <- p.exit
	return nil
}

func (p exitingInstaller) Reading() (contract.AttemptReading, error) {
	return contract.AttemptReading{}, nil
}

func (r exitingInstallerRunner) Start(_ context.Context, spec contract.ProcessSpec) (contract.Process, error) {
	_, _ = spec.Logs.Write([]byte("hash mismatch"))
	r.cancel()
	return exitingInstaller{stalledBuildStep: stalledBuildStep{done: make(chan contract.Exit, 1)}, exit: r.exit}, nil
}

func TestInstallerExitSurvivesCancellation(t *testing.T) {
	for _, mode := range []struct {
		name     string
		isolated bool
	}{{"ordinary", false}, {"isolated", true}} {
		t.Run(mode.name, func(t *testing.T) {
			testInstallerExitSurvivesCancellation(t, mode.isolated)
		})
	}
}

func testInstallerExitSurvivesCancellation(t *testing.T, isolated bool) {
	t.Helper()
	for _, tc := range []struct {
		name string
		exit contract.Exit
		hash bool
	}{
		{name: "recorded command exit", exit: contract.Exit{Code: 1}, hash: true},
		{name: "signaled", exit: contract.Exit{Code: 137, Signaled: true}},
		{name: "OOM", exit: contract.Exit{Code: 1, OOM: true}},
		{name: "runtime exit", exit: contract.Exit{Code: 1, Cause: &contract.Cause{Code: contract.CauseExitUnknown}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			stage := t.TempDir()
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			c := newCacheAt(stage, nil, exitingInstallerRunner{cancel: cancel, exit: tc.exit}, nil)
			req := contract.EnvRequest{BuildRunning: func(bool) {}}
			var err error
			if isolated {
				_, err = c.runIsolatedBuildStep(ctx, stage, stage, "uv", []string{"uv"}, nil, req, installerLock{})
			} else {
				var output installerOutput
				_, err = c.exec(ctx, []string{"uv"}, stage, nil, nil, nil, true, req, 0, &output, filepath.Join(stage, stepFile), nil, "", contract.OverlayMain)
				err = installerFailure("fixture", err, output, installerLock{}, nil)
			}
			if !tc.hash {
				if !errors.Is(err, context.Canceled) {
					t.Fatalf("a stopped build must surface cancellation: %v", err)
				}
				return
			}
			var cause *contract.CauseError
			if !errors.As(err, &cause) || cause.Cause.Code != contract.CauseEnvironmentBuildFailed || cause.Cause.DetailCode != contract.BuildDiagnosticHashMismatch {
				t.Fatalf("the installer exited with a bad hash before stopping: %v", err)
			}
		})
	}
}

func sourceLockFixture(t *testing.T, kind string) contract.EnvironmentRecipe {
	t.Helper()
	r := contract.EnvironmentRecipe{Backend: "uv", LockFile: "uv.lock", Python: "3.12", Files: map[string][]byte{}}
	for _, name := range []string{"pyproject.toml", "uv.lock"} {
		data, err := os.ReadFile(filepath.Join("testdata", "uv-locks", kind, name))
		if err != nil {
			t.Fatal(err)
		}
		r.Files[name] = data
	}
	return r
}

func addSourceLockWheels(t *testing.T, r contract.EnvironmentRecipe, wheels ...string) {
	t.Helper()
	raw := string(r.Files["uv.lock"])
	const root = "\n\n[[package]]\nname = \"environment-fixture\""
	before, after, ok := strings.Cut(raw, root)
	if !ok {
		t.Fatal("source lock fixture has no root package")
	}
	r.Files["uv.lock"] = []byte(before + "\nwheels = [\n" + strings.Join(wheels, ",\n") + "\n]" + root + after)
}

func sourceLockWheel(tag, size string) string {
	return `{ url = "https://example.org/docopt-0.6.2-py3-none-` + tag +
		`.whl?download=1", hash = "sha256:49b3a825280bd66b3aa83585ef59c4a8c82f2c8a522dbe754a8bc8d08c85c491"` + size + " }"
}

func TestIsolatedUVLockStagingFollowsInventory(t *testing.T) {
	t.Run("only foreign sizes", func(t *testing.T) {
		r := sourceLockFixture(t, "registry")
		r.Files["uv.lock"] = []byte(strings.ReplaceAll(string(r.Files["uv.lock"]), "size = 25901", "size = 0"))
		addSourceLockWheels(t, r, sourceLockWheel("win_amd64", ", size = 1048576"))
		selectIsolatedRecipe(&r, "fixture")
		target := contract.ExecutionTarget{OS: "darwin", Arch: "arm64"}
		if got := r.TargetStaging[target]; got != 512<<20 || r.StagingEstimate != 515<<20 {
			t.Fatalf("foreign wheel: target %d, all %d", got, r.StagingEstimate)
		}
	})
	r := sourceLockFixture(t, "registry")
	addSourceLockWheels(t, r,
		sourceLockWheel("manylinux2014_x86_64.manylinux_2_17_x86_64", ", size = 6442450944"),
		sourceLockWheel("musllinux_1_2_aarch64", ", size = 1073741824"),
		sourceLockWheel("win_amd64", ", size = 2147483648"),
		sourceLockWheel("macosx_11_0_universal2", ", size = 1048576"),
		sourceLockWheel("macosx_11_0_arm64", ", size = 2097152"),
		sourceLockWheel("any", ", size = 3145728"),
		sourceLockWheel("win_arm64.unfamiliar", ", size = 4194304"),
		sourceLockWheel("macosx_12_0_x86_64", ""),
	)
	variants, err := Variants(contract.Spec{Project: "fixture",
		Environment: contract.Environment{Backend: r.Backend, LockFile: r.LockFile, Python: r.Python, Files: r.Files}}, nil)
	if err != nil || len(variants) != 1 {
		t.Fatalf("compile wildcard variant: %v, %v", variants, err)
	}
	v := variants[0]
	v.SidecarEnvironments = []contract.EnvironmentRecipe{*v.Environment}
	key := imageKey(r, "fixture")
	const common = 25901 + 7<<20
	const all = common + 9<<30 + 3<<20
	for _, tc := range []struct {
		os, arch string
		archives uint64
	}{
		{"darwin", "arm64", common + 3<<20},
		{"darwin", "amd64", common + 1<<20},
		{"linux", "arm64", common + 1<<30},
		{"linux", "amd64", common + 6<<30},
		{"windows", "amd64", common + 2<<30},
		{"", "arm64", all},
		{"darwin", "unknown", all},
	} {
		t.Run(tc.os+"/"+tc.arch, func(t *testing.T) {
			inv := contract.Inventory{IsolatedEnvironmentBuilds: "ready", TargetedIsolatedStaging: true, StorageRole: contract.NoRetainedData,
				Kind: contract.MachineKind{OS: tc.os, Arch: tc.arch, Platforms: []string{"cpu"}}}
			saved, err := json.Marshal(v.ForPrewarmStage(inv))
			if err != nil {
				t.Fatal(err)
			}
			var stage contract.Variant
			if err := json.Unmarshal(saved, &stage); err != nil {
				t.Fatal(err)
			}
			selected := stage.ForInventory(inv)
			want := uint64(512<<20) + 3*tc.archives
			for _, got := range []*contract.EnvironmentRecipe{selected.Environment, &selected.SidecarEnvironments[0]} {
				if !got.IsolatedImage() || got.Key != key || got.StagingEstimate != want {
					t.Fatalf("image = %s, estimate = %d, want %s and %d", got.Key, got.StagingEstimate, key, want)
				}
			}
			changed := inv
			changed.Kind.Arch = ""
			if got := stage.ForInventory(changed).Environment.StagingEstimate; got != v.Environment.StagingEstimate {
				t.Fatalf("persisted staging hint survived an unknown architecture: %d", got)
			}
			var disk contract.DiskNeeds
			m := &contract.MachineView{Inventory: inv}
			if got, want := disk.DiskDemand(v, m, true), 4*selected.Environment.IsolatedStagingBytes(0); got != want {
				t.Fatalf("private disk admission = %d, want %d", got, want)
			}
			legacy := contract.JobView{LegacyPlan: true}
			if got, want := legacy.DiskDemand(v, m, true), 4*v.Environment.IsolatedStagingBytes(0); got != want {
				t.Fatalf("legacy private disk admission = %d, want %d", got, want)
			}
			m.BuildStaging = map[string]uint64{key: 1 << 30}
			if got := disk.DiskDemand(v, m, true); got != 4<<30 {
				t.Fatalf("measured private disk admission = %d, want 4 GiB", got)
			}
			m.Inventory.TargetedIsolatedStaging = false
			if got, want := disk.DiskDemand(v, m, true), uint64(4<<30); got != want {
				t.Fatalf("older worker lost its measured size: %d, want %d", got, want)
			}
			m.BuildStaging = nil
			if got, want := disk.DiskDemand(v, m, true), 4*v.Environment.IsolatedStagingBytes(0); got != want {
				t.Fatalf("older worker got reduced admission: %d, want %d", got, want)
			}
			old := legacy.VariantForInventory(v, inv)
			if want := uint64(512<<20 + 3*all); old.Environment.StagingEstimate != want || old.SidecarEnvironments[0].StagingEstimate != want ||
				v.Environment.StagingEstimate != want || v.SidecarEnvironments[0].StagingEstimate != want {
				t.Fatalf("legacy replay or compiled recipe lost its all-platform estimate of %d", want)
			}
		})
	}
	t.Logf("all-platform staging estimate %d bytes, darwin/arm64 %d bytes", 512<<20+3*all, 512<<20+3*(common+3<<20))
}

func TestUVSourceLocksSelectProjectImages(t *testing.T) {
	// These locks were produced by uv lock from the adjacent manifests.
	for _, kind := range []string{"direct", "registry", "git"} {
		t.Run(kind, func(t *testing.T) {
			r := sourceLockFixture(t, kind)
			first := imageKey(r, "project-a")
			if first == "" || first != imageKey(r, "project-a") || first == imageKey(r, "project-b") {
				t.Fatalf("expected a reusable project-scoped image key, got %q", first)
			}
		})
	}
}

func TestIsolatedInstallerDiagnostic(t *testing.T) {
	var output installerOutput
	output.Write([]byte("https://user:" + strings.Repeat("x", installerOutputLimit)))
	output.Write([]byte("partial-credential@example.invalid/\nfailed to build fixture from https://example.invalid/hidden-path?token=remote-value\n"))
	output.Write([]byte("open '/private/worker/customer project/report.fixture': permission denied\nopaque-customer-token-fixture"))
	if n := len(output.tail); n != installerOutputLimit {
		t.Fatalf("installer output tail has %d bytes", n)
	}
	err := isolatedInstallerFailure("fixture", &buildStepExit{exit: contract.Exit{Code: 1}}, output, installerLock{})
	var cause *contract.CauseError
	if !errors.As(err, &cause) || cause.Cause.Code != contract.CauseEnvironmentBuildFailed ||
		cause.Cause.DetailCode != contract.BuildDiagnosticBackend ||
		cause.Cause.Reason != contract.BuildDiagnosticReason(contract.BuildDiagnosticBackend) {
		t.Fatalf("expected only the fixed backend diagnostic, got %v (%+v)", err, cause)
	}
	err = isolatedInstallerFailure("fixture", &buildStepExit{exit: contract.Exit{
		Code: 125, Cause: &contract.Cause{Operation: "launch", Class: "host", Code: "launcher_failed"},
	}}, output, installerLock{})
	if !errors.As(err, &cause) || cause.Cause.Code != contract.CauseIsolatedBuildUnavailable ||
		cause.Cause.DetailCode != contract.BuildDiagnosticSandbox ||
		cause.Cause.Reason != contract.BuildDiagnosticReason(contract.BuildDiagnosticSandbox) {
		t.Errorf("expected an isolated capability failure: %v (%+v)", err, cause)
	}
	refused := &contract.CauseError{Cause: contract.Cause{Code: contract.CauseDiskHeadroom}}
	if got := installerFailure("fixture", refused, installerOutput{}, installerLock{}, nil); got != refused {
		t.Fatalf("installer setup changed a typed disk refusal into a build verdict: %v", got)
	}
	lost := &contract.CauseError{Cause: contract.Cause{Operation: "launch", Class: "host", Code: contract.CauseContactLost}}
	for _, got := range []error{installerFailure("fixture", lost, installerOutput{}, installerLock{}, nil),
		isolatedInstallerFailure("fixture", lost, installerOutput{}, installerLock{})} {
		if got != lost {
			t.Errorf("lost contact became a build or isolation verdict: %v", got)
		}
	}
}

func TestIsolatedInstallerDiagnosticCodes(t *testing.T) {
	for _, tc := range []struct{ output, code string }{
		{"Hash mismatch for fixture", contract.BuildDiagnosticHashMismatch},
		{"npm error code EINTEGRITY\nnpm error integrity checksum failed", contract.BuildDiagnosticHashMismatch},
		{"error sending request for a package", contract.BuildDiagnosticNetwork},
		{"error: command 'cc' failed: No such file or directory", contract.BuildDiagnosticMissingTool},
		{"No space left on device", contract.BuildDiagnosticDiskLimit},
		{"Git operation failed\nerror: unable to create file: No space\n      left on device", contract.BuildDiagnosticDiskLimit},
		{"Git operation failed\nfatal: cannot create directory: No\n      space left on device", contract.BuildDiagnosticDiskLimit},
		{"Failed to build fixture: Disk quota\r\n    exceeded", contract.BuildDiagnosticDiskLimit},
		{"Failed to download and build fixture\nGit operation failed", contract.BuildDiagnosticGit},
		{"  × No solution found when resolving dependencies:\n  ╰─▶ Because example==1 has no wheels with a matching platform tag\n      (e.g., `macosx_27_0_arm64`) and you require example==1, we\n      can conclude that your requirements are unsatisfiable.", contract.BuildDiagnosticPlatform},
		{"opaque-customer-token-fixture", contract.BuildDiagnosticInstaller},
	} {
		err := isolatedInstallerFailure("fixture", &buildStepExit{exit: contract.Exit{Code: 1}}, installerOutput{tail: []byte(tc.output)}, installerLock{})
		var cause *contract.CauseError
		if !errors.As(err, &cause) || cause.Cause.Code != contract.CauseEnvironmentBuildFailed ||
			cause.Cause.DetailCode != tc.code || cause.Cause.Reason != contract.BuildDiagnosticReason(tc.code) {
			t.Errorf("expected fixed diagnostic %s, got %v (%+v)", tc.code, err, cause)
		}
	}
}

func TestPublicFrozenRequirementsShareAnImage(t *testing.T) {
	r := pythonRequirements("example==1 --hash=sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef\n")
	if a, b := imageKey(r, "project-a"), imageKey(r, "project-b"); a == "" || a != b {
		t.Fatalf("pinned public recipe has separate or missing image keys: %q, %q", a, b)
	}
}

func TestPipCompileRequirements(t *testing.T) {
	data, err := os.ReadFile("testdata/pip-compile/requirements.txt")
	if err != nil {
		t.Fatal(err)
	}
	for _, ending := range []string{"\n", "\r\n", "\r"} {
		lock := strings.ReplaceAll(string(data), "\n", ending)
		if ending == "\r\n" {
			lock = "\uFEFF" + lock
		}
		r := pythonRequirements(lock)
		variants, err := Variants(contract.Spec{WorkerData: contract.WorkerDataEphemeral,
			Environment: contract.Environment{LockFile: r.LockFile, Python: r.Python, Files: r.Files}}, nil)
		if err != nil {
			t.Fatalf("submit preflight rejected pip-compile output with %q endings: %v", ending, err)
		}
		r = *variants[0].Environment
		if r.ImageKey == "" || r.ImageKey != imageKey(r, "another project") {
			t.Fatal("pip-compile pins must qualify for public reuse")
		}
		// uv treats bare CR as a line ending, including after a comment.
		withInclude := pythonRequirements(lock + "# generated" + ending + "-r other.txt" + ending)
		if len(LockFindings(withInclude)) == 0 || publicPythonRecipe(withInclude) {
			t.Errorf("an include after a comment escaped validation with %q endings", ending)
		}
	}
}

func TestUnfrozenRequirementsCannotSelectRetainedImage(t *testing.T) {
	for _, lines := range []string{
		"example==1",
		"--extra-index-url https://download.pytorch.org/whl/xpu\nexample[extra]==1+xpu ; sys_platform == 'linux'",
		"example @ https://download.pytorch.org/whl/example-1-py3-none-any.whl",
	} {
		r := pythonRequirements(lines + "\n")
		a, b := imageKey(r, "project-a"), imageKey(r, "project-b")
		if a == "" || a == b {
			t.Errorf("exact pins from a public registry need one image per project: %q, %q", a, b)
		}
	}
	for _, line := range []string{"example>=1", "--index-url https://registry.invalid/simple\nexample==1",
		"example @ https://example.invalid/example-1-py3-none-any.whl", "example @ https://files.pythonhosted.org/example-1.tar.gz", "example @ https://example.invalid/example-1.tar.gz", "example @ git+https://example.invalid/example@main"} {
		if key := imageKey(pythonRequirements(line+"\n"), "project-a"); key != "" {
			t.Errorf("%q selected retained image %s", line, key)
		}
	}
}

// The same uv.lock installed different content after the wheel behind it was
// replaced, so it follows the rule for requirements.txt.
func TestUnhashedUVLockCannotSelectRetainedImage(t *testing.T) {
	hash := "sha256:" + strings.Repeat("a", 64)
	for _, tc := range []struct {
		name, pkg string
		image     bool
	}{
		{"hashed", `source = { registry = "https://registry.invalid/simple" }
wheels = [{ url = "https://registry.invalid/example-1-py3-none-any.whl", hash = "` + hash + `" }]`, true},
		{"unhashed from PyTorch", `source = { registry = "https://download.pytorch.org/whl/xpu" }
wheels = [{ url = "https://download.pytorch.org/whl/xpu/example-1-py3-none-any.whl" }]`, true},
		{"unhashed wheel", `source = { registry = "https://registry.invalid/simple" }
wheels = [{ url = "https://registry.invalid/example-1-py3-none-any.whl" }]`, false},
		{"one unhashed file", `source = { registry = "https://registry.invalid/simple" }
sdist = { url = "https://registry.invalid/example-1.tar.gz" }
wheels = [{ url = "https://registry.invalid/example-1-py3-none-any.whl", hash = "` + hash + `" }]`, false},
		{"commit", `source = { git = "https://example.invalid/example?rev=main#` + strings.Repeat("b", 40) + `" }`, true},
		{"branch", `source = { git = "https://example.invalid/example?rev=main" }`, false},
		{"hashed URL", `source = { url = "https://example.invalid/example-1.tar.gz" }
sdist = { hash = "` + hash + `" }`, true},
		{"unhashed URL", `source = { url = "https://example.invalid/example-1.tar.gz" }`, false},
		{"unhashed URL file", `source = { url = "https://example.invalid/example-1.tar.gz" }
sdist = { size = 1 }`, false},
	} {
		r := contract.EnvironmentRecipe{LockFile: "uv.lock", Python: "3.12", Files: map[string][]byte{
			"uv.lock": []byte("version = 1\n[[package]]\nname = \"example\"\nversion = \"1\"\n" + tc.pkg + "\n"), "pyproject.toml": []byte("[project]\n")}}
		if key := imageKey(r, "project"); (key != "") != tc.image {
			t.Errorf("%s: image %q, want one: %t", tc.name, key, tc.image)
		}
	}
}

func pythonRequirements(lock string) contract.EnvironmentRecipe {
	return contract.EnvironmentRecipe{LockFile: "requirements.txt", Python: "3.12",
		Files: map[string][]byte{"requirements.txt": []byte(lock)}}
}

type buildAdmission struct {
	contract.Sweeper
	first, want uint64
	err         error
}

func (*buildAdmission) Register(contract.Evictable) {}

func (s *buildAdmission) Reserve(_ context.Context, writes ...contract.DiskWrite) (contract.DiskReservation, error) {
	var want uint64
	for _, write := range writes {
		want += write.Bytes
	}
	if s.first == 0 {
		s.first = want
	}
	s.want = want
	return fakeDiskReservation{}, s.err
}

func TestTargetedRetryPreservesLearnedSizeAcrossRollback(t *testing.T) {
	root := t.TempDir()
	c := newCacheAt(root, nil, nil, nil)
	r := contract.EnvironmentRecipe{Key: "fixture", AllPlatformStagingEstimate: 3 << 30}
	if err := c.recordBytes(r.Key, 768<<20); err != nil {
		t.Fatal(err)
	}
	c.recordDiskOverage(r, 768<<20, 1<<30, errIsolatedImageBudget)
	c = newCacheAt(root, nil, nil, nil)
	raw, err := c.readStoredSizes()
	if err != nil || raw[r.Key] != 768<<20 || c.IsolatedStaging()[r.Key] != 1<<30 {
		t.Fatalf("old and current workers need their respective budgets: %v, %v", raw, err)
	}
	// The old worker publishes successfully and updates only the image key.
	raw[r.Key] = 800 << 20
	data, err := json.Marshal(raw)
	if err != nil {
		t.Fatal(err)
	}
	if err := writeFile(filepath.Join(root, "sizes.json"), data); err != nil {
		t.Fatal(err)
	}
	if got := c.IsolatedStaging(); len(got) != 1 || got[r.Key] != 800<<20 {
		t.Fatalf("stale retry masked the newer measurement: %v", got)
	}
}

// Each corrective build grows the volume fourfold, past any fixed size.
func TestIsolatedStagingGrowsWithoutCeiling(t *testing.T) {
	c := newCacheAt(t.TempDir(), nil, nil, nil)
	const key = "fixture"
	staging := uint64(512 << 20)
	for _, want := range []uint64{2 << 30, 8 << 30, 32 << 30, 128 << 30} {
		err := c.recordDiskOverage(contract.EnvironmentRecipe{Key: key}, staging, 4*staging, errIsolatedImageBudget)
		var failure *contract.CauseError
		if !errors.As(err, &failure) || failure.Cause.Class != contract.BuildReservationGrew || c.measuredBytes(key) != want {
			t.Fatalf("staging %d should grow to %d: measured %d, error %v", staging, want, c.measuredBytes(key), err)
		}
		r := contract.EnvironmentRecipe{Key: key, ImageKey: key}
		if got := r.PreparationDisk(0, map[string]uint64{key: want}); got != 2*want {
			t.Fatalf("admission for a %d-byte build = %d", want, got)
		}
		staging = want
	}
}

func TestEvictedIsolatedImageRequiresPrewarm(t *testing.T) {
	c := newCacheAt(t.TempDir(), nil, nil, nil)
	recipe := contract.EnvironmentRecipe{Key: "isolated", ImageKey: "isolated"}
	_, err := c.prepareImage(t.Context(), contract.EnvRequest{Recipe: recipe, CacheOnly: true, PrivateRoot: t.TempDir()})
	var failure *contract.CauseError
	if !errors.As(err, &failure) || failure.Cause.Code != contract.CauseEnvironmentNotReady {
		t.Fatalf("evicted image must requeue for preparation, got %v", err)
	}
}

func TestPythonLocksRefuseJobPaths(t *testing.T) {
	for _, tc := range []struct {
		name, contents string
	}{
		{"requirements.txt", "fixture @ file:///job/source\n"},
		{"requirements.txt", "# comment \\\n-r job/requirements.txt\n"},
		{"requirements.txt", "fixture @ \\\n    file:///job/source\n"},
		{"requirements.txt", "fixture @ \\\r\n    ../job/archive.tar.gz\n"},
		{"requirements.txt", "fixture @ \\\n    job/archive.tar.gz\n"},
		{"requirements.txt", "--requirement \\\n    job/requirements.txt\n"},
		{"requirements.txt", "-r../job/requirements.txt\n"},
		{"requirements.txt", "../job/archive.tar.gz\n"},
		{"requirements.txt", "fixture @ git+file:///job/repo@main\n"},
		{"uv.lock", "[[package]]\nsource = { directory = '../job/project' }\n"},
		{"uv.lock", "[[package]]\nsource = { url = 'file:///job/wheel.whl' }\n"},
	} {
		r := contract.EnvironmentRecipe{LockFile: tc.name, Python: "3.12",
			Files: map[string][]byte{tc.name: []byte(tc.contents), "pyproject.toml": []byte("[project]\n")}}
		if len(LockFindings(r)) == 0 {
			t.Errorf("local source accepted: %q", tc.contents)
		}
	}
}

func TestIsolatedImageKeyUsesProjectAndFrozenRecipe(t *testing.T) {
	const digest = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
	r := pythonRequirements("example @ https://example.invalid/example-1.tar.gz#sha256=" + digest + "\n")
	key := imageKey(r, "project-a")
	if key == "" || key == RecipeKey(r) || key == imageKey(r, "project-b") {
		t.Fatal("isolated key must be distinct from the legacy key and from another project's key")
	}
	r.Files["requirements.txt"] = []byte("example @ https://example.invalid/example-2.tar.gz#sha256=" + digest + "\n")
	if next := imageKey(r, "project-a"); next == "" || next == key {
		t.Fatal("changing a frozen lock must change its image digest")
	}
}

//go:build darwin || linux

package env

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	goruntime "runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"testing/synctest"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/files"
	"mycelium/v7/internal/testhost"
	"mycelium/v7/localfs"
	"mycelium/v7/runtime"
)

func TestMain(m *testing.M) {
	runtime.RunTestChild()
	os.Exit(testhost.Run(m))
}

func TestIsolatedUVSourceBuild(t *testing.T) {
	if os.Getenv("MYCE_TEST_REAL_UV") != "1" {
		t.Skip("requires uv, build isolation, and public package downloads")
	}
	state := isolatedBuildTestDir(t)
	cache := filepath.Join(state, "cache")
	root := filepath.Join(cache, "environments")
	run := runtime.New(runtime.Config{
		StateRoot: state, BuildDataRoot: cache, Slice: runtime.WorkerSlice(os.Getenv("MYCE_TEST_WORKER_SLICE")),
		PublicImages: PublicImageRoot(root), PrivateWheelCache: ProjectWheelCache(root),
		EnvironmentCache: root, EnvironmentEntryParents: EnvironmentEntryParents(root),
	})
	c := NewWithProjectWheels(root, files.NewSweeper(0), run, nil, nil).(*Cache)
	t.Cleanup(func() { waitForTestBuildCleanup(t, c) })
	if reason := c.IsolatedBuildStatus(t.Context()); reason != nil {
		t.Fatal(reason)
	}
	for _, kind := range []string{"registry", "git", "git-version", "direct", "bad hash", "multi-platform", "unhashed pins beside a wheel link"} {
		t.Run(kind, func(t *testing.T) {
			fixture := kind
			if kind == "bad hash" || kind == "multi-platform" {
				fixture = "registry"
			}
			var r contract.EnvironmentRecipe
			if kind == "unhashed pins beside a wheel link" { // PyPI has no wheel for docopt
				r = pythonRequirements("docopt==0.6.2\nsix @ https://files.pythonhosted.org/packages/b7/ce/149a00dd41f10bc29e5921b496af8b574d8413afcd5e30dfa0ed46c2cc5e/six-1.17.0-py2.py3-none-any.whl#sha256=4721f391ed90541fddacab5acf947aa0d3dc7d27b2e1e8eda2be8970586c3274\n")
			} else {
				r = sourceLockFixture(t, fixture)
			}
			c.project.fixedStaging = 768 << 20
			if kind == "git-version" {
				r.Python = "3.11"
				c.project.fixedStaging = 384 << 20
			}
			if kind == "bad hash" {
				digest := []byte("49b3a825280bd66b3aa83585ef59c4a8c82f2c8a522dbe754a8bc8d08c85c491")
				if !bytes.Contains(r.Files["uv.lock"], digest) {
					t.Fatal("fixture does not contain the expected docopt hash")
				}
				r.Files["uv.lock"] = bytes.ReplaceAll(r.Files["uv.lock"], digest, []byte(strings.Repeat("0", 64)))
			}
			if kind == "multi-platform" {
				c.project.fixedStaging = 0
				addSourceLockWheels(t, r, sourceLockWheel("win_amd64", ", size = 6442450944"),
					sourceLockWheel("win_arm64", ", size = 2147483648"))
			}
			r = nativeIsolatedSourceRecipe(t, r)
			if !r.IsolatedImage() {
				t.Fatal("frozen lock did not select an isolated image")
			}
			if kind == "multi-platform" && r.IsolatedStagingBytes(0) != 513<<20 {
				t.Fatalf("expected a 513 MiB native staging volume, got %d bytes", r.IsolatedStagingBytes(0))
			}
			built, err := c.Prepare(t.Context(), contract.EnvRequest{Recipe: r, BackgroundRAM: 4 << 30, OOMScoreAdj: 1000})
			var cause *contract.CauseError
			if kind == "bad hash" {
				if !errors.As(err, &cause) || cause.Cause.Code != contract.CauseEnvironmentBuildFailed ||
					cause.Cause.DetailCode != contract.BuildDiagnosticHashMismatch ||
					cause.Cause.Reason != contract.BuildDiagnosticReason(contract.BuildDiagnosticHashMismatch) {
					t.Fatalf("expected the actual installer error without withdrawing isolation: %v (%+v)", err, cause)
				}
				return
			}
			if err != nil {
				if errors.As(err, &cause) {
					t.Fatal(cause.Cause.Reason)
				}
				t.Fatal(err)
			}
			c.Release(built.Key)
			if kind == "multi-platform" {
				waitForTestBuildCleanup(t, c)
				all := r
				selectIsolatedRecipe(&all, "fixture")
				if _, err := os.Stat(filepath.Join(c.project.root, publicBuilds, r.Key)); !errors.Is(err, os.ErrNotExist) {
					t.Fatalf("build left its stage: %v", err)
				}
				t.Logf("all-platform estimate %d bytes, native staging and publication %d bytes each, learned %d bytes",
					all.IsolatedStagingBytes(0), r.IsolatedStagingBytes(0), c.project.measuredBytes(r.Key))
			}
			// A grant for a published image can activate it after the
			// staging tools disappear. Only cold builds need those tools.
			t.Setenv("PATH", t.TempDir())
			warm, err := c.Prepare(t.Context(), contract.EnvRequest{Recipe: r, CacheOnly: true})
			if err != nil || warm.Key != built.Key {
				t.Fatalf("expected reuse of %s, got %s (%v)", built.Key, warm.Key, err)
			}
			c.Release(warm.Key)
			python := filepath.Join(c.project.envDir(r.Key), "venv", "bin", "python")
			if kind == "git-version" {
				if out, err := exec.CommandContext(t.Context(), python, "-c", `from importlib.metadata import version; assert version("iniconfig") == "2.1.0"`).CombinedOutput(); err != nil {
					t.Fatalf("published Git dependency: %v\n%s", err, out)
				}
				return
			}
			if out, err := exec.CommandContext(t.Context(), python, "-c", "import docopt").CombinedOutput(); err != nil {
				t.Fatalf("published interpreter: %v\n%s", err, out)
			}
			// The image starts from its builder's bytecode, and a job's edit to
			// a package still takes effect.
			python3 := func(script string) string {
				out, err := exec.CommandContext(t.Context(), python, "-B", "-v", "-c", "import docopt; "+script).CombinedOutput()
				if err != nil {
					t.Fatalf("published interpreter: %v\n%s", err, out)
				}
				return string(out)
			}
			image := c.project.envDir(r.Key)
			if out := python3("print('ran ' + docopt.docopt.__code__.co_filename)"); !strings.Contains(out, ".pyc matches "+image) ||
				strings.Contains(out, "bytecode is stale") || !strings.Contains(out, "ran "+image) {
				t.Fatalf("published image compiled its sources or names another path:\n%s", out)
			}
			sources, err := filepath.Glob(filepath.Join(image, "venv", "lib", "python*", "site-packages", "docopt.py"))
			if err != nil || len(sources) != 1 {
				t.Fatalf("docopt sources: %v, %v", sources, err)
			}
			source, err := os.ReadFile(sources[0])
			if err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(sources[0], append(source, "\nedited = True\n"...), 0600); err != nil {
				t.Fatal(err)
			}
			python3("assert docopt.edited")
		})
	}
}

func nativeIsolatedSourceRecipe(t *testing.T, r contract.EnvironmentRecipe) contract.EnvironmentRecipe {
	t.Helper()
	variants, err := Variants(contract.Spec{Project: "fixture", WorkerData: contract.WorkerDataEphemeral,
		Environment: contract.Environment{Backend: r.Backend, LockFile: r.LockFile, Python: r.Python, Files: r.Files}}, nil)
	if err != nil || len(variants) != 1 {
		t.Fatalf("compile native build variant: %v, %v", variants, err)
	}
	inv := contract.Inventory{IsolatedEnvironmentBuilds: "ready", TargetedIsolatedStaging: true, UnhashedImages: true,
		Kind: contract.MachineKind{OS: goruntime.GOOS, Arch: goruntime.GOARCH, Platforms: []string{"cpu"}}}
	return *variants[0].ForInventory(inv).Environment
}

func TestCapableWorkerSharesPublicImageAcrossProjects(t *testing.T) {
	requireBuildVolume(t)
	const digest = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
	state := isolatedBuildTestDir(t)
	root := filepath.Join(state, "cache", "environments")
	bin := filepath.Join(root, "tools", "fixture")
	if err := os.MkdirAll(bin, 0700); err != nil {
		t.Fatal(err)
	}
	// Synthetic installer. Run it through the native sandbox and real
	// staging volume, publication and copy-on-write activation.
	script := `#!/bin/sh
set -eu
if (printf tampered >> "$0"); then exit 14; fi
if [ "$1" = --version ]; then echo 'uv 0.8.22'; exit 0; fi
case "$2" in
venv)
	mkdir -p "$UV_PROJECT_ENVIRONMENT/bin" "$UV_PROJECT_ENVIRONMENT/lib/python3.12/site-packages"
	printf 'home = %s\n' "$UV_PYTHON_INSTALL_DIR" > "$UV_PROJECT_ENVIRONMENT/pyvenv.cfg"
	printf '#!/bin/sh\nexit 0\n' > "$UV_PROJECT_ENVIRONMENT/bin/python"
	chmod 700 "$UV_PROJECT_ENVIRONMENT/bin/python"
	;;
pip)
	case " $* " in *" --only-binary :all: "*) ;; *) exit 12 ;; esac
	printf 'public package\n' > "$UV_PROJECT_ENVIRONMENT/payload"
	;;
*) exit 13 ;;
esac
`
	if err := os.WriteFile(filepath.Join(bin, "uv"), []byte("#!/bin/sh\nexit 19\n"), 0700); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", bin+string(os.PathListSeparator)+os.Getenv("PATH"))
	fixturePinnedUV(t, script)

	run := runtime.New(runtime.Config{StateRoot: state, BuildDataRoot: filepath.Dir(root), PublicImages: PublicImageRoot(root), PrivateWheelCache: ProjectWheelCache(root)})
	sweep := files.NewSweeper(0)
	c := NewWithProjectWheels(root, sweep, run, nil, nil).(*Cache)
	t.Cleanup(func() { waitForTestBuildCleanup(t, c) })
	c.public.fixedStaging = 96 << 20
	if reason := c.IsolatedBuildStatus(t.Context()); reason != nil {
		t.Skip(reason)
	}
	if err := c.ProbeWheelViews(t.Context(), filepath.Join(root, "attempts", "probe"), func() {}); err != nil {
		t.Skip("worker cannot create a protected copy-on-write view on this storage")
	}

	inv := contract.Inventory{IsolatedEnvironmentBuilds: "ready", WheelImages: true}
	var shared string
	var ordinary string
	for i, project := range []string{"project-a", "project-b"} {
		recipe := pythonRequirements("example==1 --hash=sha256:" + digest + "\n")
		spec := contract.Spec{Project: project, WorkerData: contract.WorkerDataEphemeral,
			Environment: contract.Environment{LockFile: recipe.LockFile, Python: recipe.Python, Files: recipe.Files}}
		variants, err := Variants(spec, nil)
		if err != nil {
			t.Fatal(err)
		}
		selected := variants[0].ForInventory(inv).Environment
		if !selected.IsolatedImage() {
			t.Fatal("capable worker did not select an isolated image")
		}
		if i == 0 {
			ordinary = RecipeKey(recipe)
			act, err := c.Prepare(t.Context(), contract.EnvRequest{Recipe: *selected})
			if err != nil {
				t.Fatal(err)
			}
			c.Release(act.Key)
			shared = act.Key
			waitForTestBuildCleanup(t, c)
			if _, err := os.Stat(filepath.Join(c.public.root, publicBuilds, shared)); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("completed build left staging behind: %v", err)
			}
		}
		attempt := t.TempDir()
		view := filepath.Join(attempt, "view")
		var retained string
		act, err := c.Prepare(t.Context(), contract.EnvRequest{Recipe: *selected, CacheOnly: true,
			ViewRoot: view, PrivateRoot: attempt,
			RecordPublicEnvironment: func(key string) error { retained = key; return nil }})
		if err != nil {
			t.Fatal(err)
		}
		act.CloseViews()
		c.Release(act.Key)
		if err := removePartialView(view); err != nil {
			t.Fatal(err)
		}
		if act.Key != shared || retained != shared || act.View == nil {
			t.Fatalf("%s did not activate the same retained image: %+v, receipt %q", project, act, retained)
		}
		scopes, artifacts, err := PublicRetention(root, retained)
		if err != nil || !slices.Equal(scopes, []string{contract.RetainedPublicEnvironment}) ||
			!slices.Equal(artifacts, []string{"environment:sha256:" + shared}) || !IsolatedEnvironmentRetained(root, retained) {
			t.Fatalf("%s had unexpected retention evidence: %v %v %v", project, scopes, artifacts, err)
		}
		if payload, err := os.ReadFile(filepath.Join(PublicImageRoot(root), shared, "venv", "payload")); err != nil || string(payload) != "public package\n" {
			t.Fatalf("shared image was not published: %q, %v", payload, err)
		}
	}
	// Extension registration protects the recipe independently of which
	// consuming project's image was built from it.
	sweep.SetNeeded(map[string]string{contract.RegisteredImageProtection(ordinary): "production"})
	if err := sweep.Trim(t.Context(), root, true); err != nil {
		t.Fatal(err)
	}
	if !IsolatedEnvironmentRetained(root, shared) {
		t.Fatal("trim removed the image of a registered recipe")
	}
	sweep.SetNeeded(nil)
	if err := sweep.Trim(t.Context(), root, true); err != nil {
		t.Fatal(err)
	}
	if IsolatedEnvironmentRetained(root, shared) {
		t.Fatal("trim retained an image with no protection")
	}
}

type refusedBuildProbe struct {
	contract.Runner
	t *testing.T
}

func (refusedBuildProbe) IsolatesBuilds() bool { return true }

func (p refusedBuildProbe) Start(_ context.Context, spec contract.ProcessSpec) (contract.Process, error) {
	if len(spec.ReadRoots) != 1 || filepath.Base(spec.ReadRoots[0]) != "uv" ||
		!strings.Contains(strings.Join(spec.Command, " "), "--version") {
		p.t.Error("probe did not run the staged installer")
	}
	return nil, errors.New("fixture sandbox launch denied")
}

type probeAdmission struct {
	sweeper
	writes []contract.DiskWrite
}

func (s *probeAdmission) Reserve(ctx context.Context, writes ...contract.DiskWrite) (contract.DiskReservation, error) {
	s.writes = append(s.writes, writes...)
	if len(s.writes) == 1 {
		return nil, &contract.CauseError{
			Cause: contract.Cause{Operation: "disk", Class: "storage_full", Code: contract.CauseDiskHeadroom},
			Err:   files.ErrNoRoom,
		}
	}
	return s.sweeper.Reserve(ctx, writes...)
}

func TestIsolatedBuildProbePreservesInstallerReservationRefusal(t *testing.T) {
	fixturePinnedUV(t, "#!/bin/sh\necho uv\n")
	sweep := &probeAdmission{}
	c := NewWithProjectWheels(t.TempDir(), sweep, refusedBuildProbe{t: t}, nil, nil).(*Cache)
	err := c.probeBuildVolume(t.Context())
	if len(sweep.writes) != 1 || !sweep.writes[0].NoEvict || !strings.Contains(sweep.writes[0].Path, "/tools/uv-") {
		t.Fatalf("expected only the refused installer reservation, got %+v, err %v", sweep.writes, err)
	}
	if cause := preparationHeadroom(err); !errors.Is(err, files.ErrNoRoom) || cause == nil || cause.Code != contract.CauseDiskHeadroom {
		t.Fatalf("installer reservation classified as %+v, err %v", cause, err)
	}
	if _, err := c.project.isolatedUV(t.Context(), true); err != nil {
		t.Fatalf("installer after pressure cleared: %v", err)
	}
}

// Only the host's room bounds a build volume. A host without room for the
// measured size refuses the reservation as a disk headroom wait, never as a
// build disk limit.
func TestColdIsolatedImageReservesStagingRoom(t *testing.T) {
	fixturePinnedUV(t, "#!/bin/sh\nexit 0\n")
	recipe := sourceLockFixture(t, "registry")
	wheel := `wheels = [{ url = "https://example.org/docopt.whl", hash = "sha256:49b3a825280bd66b3aa83585ef59c4a8c82f2c8a522dbe754a8bc8d08c85c491", size = 1048576 }]`
	recipe.Files["uv.lock"] = []byte(strings.Replace(string(recipe.Files["uv.lock"]), "\n\n[[package]]\nname = \"environment-fixture\"", "\n"+wheel+"\n\n[[package]]\nname = \"environment-fixture\"", 1))
	selectIsolatedRecipe(&recipe, "fixture")
	recipe = recipe.SelectImage()
	if want := uint64(512<<20 + 3*(25901+1048576)); !recipe.IsolatedImage() || recipe.StagingEstimate != want {
		t.Fatalf("lock estimate = %d, want %d", recipe.StagingEstimate, want)
	}
	req := contract.EnvRequest{Recipe: recipe}
	full := newCacheAt(t.TempDir(), files.NewSweeper(1), nil, nil)
	_, err := full.preparePublic(t.Context(), req)
	if cause := preparationHeadroom(err); !errors.Is(err, files.ErrNoRoom) || cause == nil ||
		cause.Code != contract.CauseDiskHeadroom || files.ReservationRoom(err, 2) > 1 {
		t.Fatalf("pinned tool reservation did not return the sweeper's disk refusal: %v (%+v)", err, cause)
	}

	sweep := &buildAdmission{}
	c := newCacheAt(t.TempDir(), sweep, nil, nil)
	if _, err := c.isolatedUV(t.Context(), false); err != nil {
		t.Fatalf("install fixture tool: %v", err)
	}
	sweep.err = &contract.CauseError{
		Cause: contract.Cause{Operation: "disk", Class: "storage_full", Code: contract.CauseDiskHeadroom},
		Err:   files.ErrNoRoom,
	}
	check := func(want uint64) {
		t.Helper()
		_, err := c.preparePublic(t.Context(), req)
		cause := preparationHeadroom(err)
		if !errors.Is(err, files.ErrNoRoom) || cause == nil || cause.Code != contract.CauseDiskHeadroom || sweep.want != want {
			t.Fatalf("cold source build requested %d bytes, want %d, error %v", sweep.want, want, err)
		}
	}
	check(2 * (516 << 20))
	if err := c.recordBytes(recipe.Key, 3<<30); err != nil {
		t.Fatal(err)
	}
	check(6 << 30)
	if err := c.recordBytes(recipe.Key, 64<<30); err != nil {
		t.Fatal(err)
	}
	check(128 << 30)
}

type probeReservation struct {
	contract.Sweeper
	ctx context.Context
}

func (*probeReservation) Register(contract.Evictable) {}

func (s *probeReservation) Reserve(ctx context.Context, writes ...contract.DiskWrite) (contract.DiskReservation, error) {
	if filepath.Base(writes[0].Path) != buildVolumeBacking {
		return fakeDiskReservation{}, nil
	}
	s.ctx = ctx
	return nil, syscall.ENOSPC
}

func TestIsolatedBuildProbeUsesItsCallerContext(t *testing.T) {
	fixturePinnedUV(t, "#!/bin/sh\necho uv\n")
	sweep := &probeReservation{}
	c := NewWithProjectWheels(t.TempDir(), sweep, refusedBuildProbe{t: t}, nil, nil).(*Cache)
	ctx := t.Context()
	got := probeFailure(ctx, c.probeBuildVolume(ctx))
	if sweep.ctx != ctx || got == nil || got.Code != contract.CauseDiskHeadroom {
		t.Fatalf("probe should use the caller's context and report the actual disk refusal: %+v", got)
	}
}

type slowProbeBacking struct{ fakeDiskReservation }

func (slowProbeBacking) Allocate(_ string, _ uint64, allocate func() (bool, error)) (bool, error) {
	time.Sleep(9 * time.Second)
	return allocate()
}

// Exercise the actual volume and probe script even where the build-volume
// CI job cannot start a bubblewrap sandbox.
type buildVolumeProbeRunner struct{ execRunner }

func (r *buildVolumeProbeRunner) Start(ctx context.Context, spec contract.ProcessSpec) (contract.Process, error) {
	if err := os.MkdirAll(spec.Workdir, 0700); err != nil {
		return nil, err
	}
	return r.execRunner.Start(ctx, spec)
}

func TestIsolatedBuildProbeWaitsForSlowMount(t *testing.T) {
	requireBuildVolume(t)
	root := t.TempDir()
	uv := []byte("#!/bin/sh\necho 'uv fixture'\n")
	path := filepath.Join(root, "uv")
	if err := os.WriteFile(path, uv, 0700); err != nil {
		t.Fatal(err)
	}
	sum := sha256.Sum256(uv)
	installer := isolatedUVSource{path, fmt.Sprintf("%x", sum)}
	stage := filepath.Join(root, "stage")
	synctest.Test(t, func(t *testing.T) {
		c := Cache{run: &buildVolumeProbeRunner{}}
		if err := c.testBuildVolume(t.Context(), stage, installer, slowProbeBacking{}); err != nil {
			t.Fatal(err)
		}
	})
	if _, err := os.Stat(stage); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("probe stage remains after completion: %v", err)
	}
}

type cancelProbeBacking struct {
	fakeDiskReservation
	cancel context.CancelFunc
}

func (r cancelProbeBacking) Allocate(_ string, _ uint64, allocate func() (bool, error)) (bool, error) {
	ok, err := allocate()
	r.cancel()
	return ok, err
}

func TestIsolatedBuildProbeCleansUpWhenCanceledBeforeAttach(t *testing.T) {
	requireBuildVolume(t)
	stage := filepath.Join(t.TempDir(), "stage")
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	c := Cache{}
	// Cancel after the backing file is allocated, just before the mount.
	// Cancellation must reach the caller only after mounting and detaching.
	err := c.testBuildVolume(ctx, stage, isolatedUVSource{}, cancelProbeBacking{cancel: cancel})
	if err != context.Canceled {
		t.Fatalf("probe did not finish the mount and report cancellation: %v", err)
	}
	if _, err := os.Stat(stage); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("probe stage remains after cancellation: %v", err)
	}
}

func TestIsolatedBuildStatusRejectsSandboxLaunchFailure(t *testing.T) {
	requireBuildVolume(t)
	fixturePinnedUV(t, "#!/bin/sh\necho 'uv fixture'\n")
	c := NewWithProjectWheels(t.TempDir(), nil, refusedBuildProbe{t: t}, nil, nil).(*Cache)
	if reason := c.IsolatedBuildStatus(t.Context()); reason == nil || reason.Reason != contract.BuildDiagnosticReason(contract.BuildDiagnosticSandbox) {
		t.Fatalf("wanted a sandbox refusal in inventory, got %+v", reason)
	}
	if _, err := os.Stat(filepath.Join(c.project.root, publicBuilds, buildVolumeProbeKey)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("probe stage remains after sandbox launch failure: %v", err)
	}
}

func TestIsolatedBuildCleansStageAfterLateExit(t *testing.T) {
	requireBuildVolume(t)
	fixturePinnedUV(t, "#!/bin/sh\nexit 0\n")
	runner := stalledBuildRunner{done: make(chan contract.Exit, 1), stopErr: errors.New("stop failed")}
	const lent = 4 * probeBytes
	var sweep contract.Sweeper
	if goruntime.GOOS == "darwin" {
		sweep = files.NewSweeper(lent)
	}
	c := newCacheAt(isolatedBuildTestDir(t), sweep, runner, nil)
	c.fixedStaging = 96 << 20
	r := sourceLockFixture(t, "registry")
	selectIsolatedRecipe(&r, "fixture")
	r = r.SelectImage()
	stage := filepath.Join(c.root, publicBuilds, r.Key)
	t.Cleanup(func() {
		if err := removeBuildStage(context.Background(), stage); err != nil {
			t.Error(err)
		}
	})
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	_, _, err := c.acquirePublic(ctx, contract.EnvRequest{Recipe: r, BuildRunning: func(running bool) {
		if running {
			cancel()
		}
	}}, io.Discard)
	var pending *BuildCleanupPending
	if !errors.As(err, &pending) || pending.Settled() {
		t.Fatalf("expected pending stop, got %v", err)
	}
	if _, err := os.Stat(filepath.Join(stage, stepFile)); err != nil {
		t.Error(err)
	}
	late, err := os.Create(filepath.Join(stage, "work", "late"))
	if err != nil && !errors.Is(err, syscall.ENOSPC) {
		t.Fatal(err)
	}
	if n, _ := late.Write(make([]byte, 32<<20)); n > 2*volumeUnit {
		t.Errorf("the running installer could still write %d unreserved bytes", n)
	}
	late.Close()
	if unlock, ok := c.tryLockKey(r.Key); !ok {
		t.Error("an installer that has not exited holds every build of its recipe")
	} else {
		unlock()
	}
	if c.buildStage(r.Key) == stage {
		t.Error("a new build would share the folder of an installer that has not exited")
	}
	pending.FinishStage(t.Context(), contract.SystemClock{}, time.Second)
	if sweep != nil {
		assertBuildRoom(t, sweep, c.root, lent-c.fixedStaging)
	}
	runner.done <- contract.Exit{Signaled: true}
	select {
	case <-pending.Exited:
	case <-testhost.LastCall(t):
		t.Fatal("late exit did not settle")
	}
	if _, err := os.Stat(stage); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("staging volume remains after exit: %v", err)
	}
	if c.buildStage(r.Key) != stage {
		t.Fatal("the folder is still held after cleanup")
	}
	if sweep != nil {
		assertBuildRoom(t, sweep, c.root, lent)
	}
	if goruntime.GOOS != "linux" {
		return
	}
	// The next build of the recipe gets the same folder, before the canceled
	// one would have given up on its disk.
	volume, err := c.mountBuildVolume(t.Context(), stage, c.fixedStaging, 0, nil, 0)
	if err != nil {
		t.Fatal(err)
	}
	time.Sleep(leftoverRetry + time.Second)
	if err := os.WriteFile(filepath.Join(volume.work, "file"), []byte("x"), 0o600); err != nil {
		t.Fatalf("a canceled build aborted the disk of the build after it: %v", err)
	}
}

// Wheels install on the machine's own disk, where an installer that outlives
// its cancel may still write what it was granted. The room stays reserved
// until it exits.
func TestIsolatedWheelInstallHoldsRoomUntilLateExit(t *testing.T) {
	requireBuildVolume(t)
	fixturePinnedUV(t, "#!/bin/sh\nexit 0\n")
	runner := stalledBuildRunner{done: make(chan contract.Exit, 1), stopErr: errors.New("stop failed")}
	c := newCacheAt(t.TempDir(), files.NewSweeper(256<<20), runner, nil)
	c.fixedStaging = 96 << 20
	r := uvLockRecipe(nil)
	selectIsolatedRecipe(&r, "fixture")
	r = r.SelectImage()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	_, _, err := c.acquirePublic(ctx, contract.EnvRequest{Recipe: r, BuildRunning: func(running bool) {
		if running {
			cancel()
		}
	}}, io.Discard)
	var pending *BuildCleanupPending
	if !errors.As(err, &pending) || pending.Settled() {
		t.Fatalf("expected pending stop, got %v", err)
	}
	other := func() error {
		hold, err := c.sweep.Need(t.Context(), c.root, 128<<20)
		if err == nil {
			hold.Release()
		}
		return err
	}
	if err := other(); !errors.Is(err, files.ErrNoRoom) {
		t.Fatalf("room granted to a running installer was given away: %v", err)
	}
	pending.FinishStage(t.Context(), contract.SystemClock{}, time.Second)
	runner.done <- contract.Exit{Signaled: true}
	select {
	case <-pending.Exited:
	case <-testhost.LastCall(t):
		t.Fatal("late exit did not settle")
	}
	if err := other(); err != nil {
		t.Fatalf("room is still held after the installer exited: %v", err)
	}
}

func TestIsolatedBuildPreservesVerificationCancellation(t *testing.T) {
	requireBuildVolume(t)
	fixturePinnedUV(t, "#!/bin/sh\nexit 0\n")
	c := newCacheAt(isolatedBuildTestDir(t), nil, &stepRunner{}, nil)
	t.Cleanup(func() { waitForTestBuildCleanup(t, c) })
	c.fixedStaging = 96 << 20
	r := sourceLockFixture(t, "registry")
	r.Key = isolatedImageKey(r, "fixture")
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	installerFinished := false
	_, err := c.buildIsolated(ctx, contract.EnvRequest{Recipe: r, BuildRunning: func(running bool) {
		if !running {
			installerFinished = true
			cancel()
		}
	}}, io.Discard)
	var cause *contract.CauseError
	if !installerFinished || !errors.Is(err, context.Canceled) || errors.As(err, &cause) {
		t.Fatalf("verification cancellation became a build failure: %v", err)
	}
	if _, err := os.Stat(c.envDir(r.Key)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("canceled build must not publish an image: %v", err)
	}
}

func TestIsolatedBuildPreservesPublicationCancellation(t *testing.T) {
	requireBuildVolume(t)
	fixturePinnedUV(t, "#!/bin/sh\nexit 0\n")
	for _, tc := range []struct {
		name    string
		publish bool
	}{
		{name: "publisher killed"},
		{name: "rename committed", publish: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			runner := &stepRunner{install: func(spec contract.ProcessSpec) error {
				venv := spec.Env["UV_PROJECT_ENVIRONMENT"]
				if err := os.Rename(filepath.Join(spec.Workdir, "venv"), venv); err != nil {
					return err
				}
				return os.WriteFile(filepath.Join(venv, "pyvenv.cfg"), []byte("home = /usr/bin\n"), 0600)
			}}
			c := newCacheAt(isolatedBuildTestDir(t), nil, runner, nil)
			t.Cleanup(func() { waitForTestBuildCleanup(t, c) })
			c.fixedStaging = 96 << 20
			r := sourceLockFixture(t, "registry")
			r.Key = isolatedImageKey(r, "fixture")
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			var phase string
			c.publish = func(_ context.Context, _ string, rename func() error) error {
				if phase != "publish" {
					t.Errorf("installer reported phase %q at publication", phase)
				}
				cancel()
				if tc.publish {
					return rename()
				}
				return errors.New("signal: killed")
			}
			req := contract.EnvRequest{Recipe: r, BuildPhase: func(name string) { phase = name }}
			_, err := c.buildIsolated(ctx, req, io.Discard)
			if ctx.Err() == nil || err != context.Canceled {
				t.Errorf("publication did not return cancellation: %v (context: %v)", err, ctx.Err())
			}
			waitForTestBuildCleanup(t, c)
			if _, err := os.Stat(filepath.Join(c.root, publicBuilds, r.Key)); !errors.Is(err, os.ErrNotExist) {
				t.Errorf("publication left its staging directory: %v", err)
			}
			m, err := readMarker(c.envDir(r.Key))
			if tc.publish {
				if err != nil || m.Key != r.Key || !m.IsolatedBuild {
					t.Fatalf("cancellation lost the published image: %+v (%v)", m, err)
				}
			} else if !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("failed publication left a ready image: %v", err)
			}
		})
	}
}

func TestIsolatedBuildGrowsItsCopyReservation(t *testing.T) {
	requireBuildVolume(t)
	fixturePinnedUV(t, "#!/bin/sh\nexit 0\n")
	// The package's sparse file fits on the staging volume. The verified
	// copy requires room for its full logical size on the worker volume.
	const payloadBytes = 520 << 20
	runner := &stepRunner{install: func(spec contract.ProcessSpec) error {
		// The sandbox replaces HOME with the build's temporary directory.
		if config, err := os.ReadFile(filepath.Join(spec.Dirs.Tmp, ".pydistutils.cfg")); err != nil || string(config) != forceSourceBuilds {
			t.Fatalf("isolated install can reuse partial build output: %q, %v", config, err)
		}
		venv := spec.Env["UV_PROJECT_ENVIRONMENT"]
		if err := os.Rename(filepath.Join(spec.Workdir, "venv"), venv); err != nil {
			return err
		}
		if err := os.WriteFile(filepath.Join(venv, "pyvenv.cfg"), []byte("home = /usr/bin\n"), 0600); err != nil {
			return err
		}
		payload := filepath.Join(venv, "payload")
		if err := os.WriteFile(payload, nil, 0600); err != nil {
			return err
		}
		if goruntime.GOOS == "linux" {
			if spec.Env["UV_LINK_MODE"] != "hardlink" {
				t.Fatal("isolated install would duplicate unpacked wheels")
			}
			cache := spec.Env["UV_CACHE_DIR"]
			if err := os.MkdirAll(cache, 0700); err != nil {
				return err
			}
			if err := os.Link(payload, filepath.Join(cache, "wheel-file")); err != nil {
				return err
			}
		}
		return os.Truncate(payload, payloadBytes)
	}}
	root := isolatedBuildTestDir(t)
	c := newCacheAt(root, nil, runner, contract.SystemClock{})
	t.Cleanup(func() { waitForTestBuildCleanup(t, c) })
	r := sourceLockFixture(t, "registry")
	addSourceLockWheels(t, r, sourceLockWheel("win_amd64", ", size = 6442450944"),
		sourceLockWheel("win_arm64", ", size = 2147483648"))
	r = nativeIsolatedSourceRecipe(t, r)
	if cold := r.IsolatedStagingBytes(0); cold != 513<<20 {
		t.Fatalf("expected a 513 MiB native staging volume, got %d bytes", cold)
	}
	act, err := c.preparePublic(t.Context(), contract.EnvRequest{Recipe: r})
	if err != nil || act.Key != r.Key {
		t.Fatalf("a copy larger than its first reservation failed: %+v, %v", act, err)
	}
	c.Release(act.Key)
	p, err := os.Stat(filepath.Join(c.envDir(r.Key), "venv", "payload"))
	if err != nil || p.Size() != payloadBytes {
		t.Fatalf("published payload: %v, %v", p, err)
	}
	waitForTestBuildCleanup(t, c)
	if _, err := os.Stat(filepath.Join(root, publicBuilds, r.Key)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("build left its stage: %v", err)
	}
	// A fresh cache instance admits the next build by the measured size.
	if measured := newCacheAt(root, nil, runner, contract.SystemClock{}).measuredBytes(r.Key); measured <= payloadBytes || measured >= payloadBytes+(1<<20) {
		t.Fatalf("expected measured publication bytes near %d, got %d", payloadBytes, measured)
	}
}

// Both payloads exceed the 513 MiB cold volume. Leave room for filesystem
// metadata on the successful path: fuse2fs can exhaust a 768 MiB backing
// file before writing 700 MiB, and a 1172 MiB file before writing 1100 MiB.
const (
	narrowLoanScratch  = 640 << 20
	allPlatformScratch = 896 << 20
)

func stagingFillRunner(scratch uint64) *stepRunner {
	runner := &stepRunner{}
	runner.install = func(spec contract.ProcessSpec) error {
		// TestIsolatedStagingCannotExceedDiskBudget fills a real volume.
		free, _, err := localfs.Usage(spec.Workdir)
		if err != nil {
			return err
		}
		if free < scratch {
			runner.fail = true
			_, err := fmt.Fprintln(spec.Logs, "Git operation failed\nfatal: cannot create directory: No\n      space left on device")
			return err
		}
		runner.fail = false
		venv := spec.Env["UV_PROJECT_ENVIRONMENT"]
		if err := os.Rename(filepath.Join(spec.Workdir, "venv"), venv); err != nil {
			return err
		}
		return os.WriteFile(filepath.Join(venv, "pyvenv.cfg"), []byte("home = /usr/bin\n"), 0600)
	}
	return runner
}

// Every new large environment on one worker failed its first build on
// 2026-12-23: its lock had no size for the largest wheels, so the installer
// filled a volume made for the others and started again from nothing. The
// volume must grow under the running installer, in one step, while the machine
// has room. A full machine ends the build, and the next one waits for more.
func TestIsolatedBuildGrowsUnderRunningInstaller(t *testing.T) {
	requireBuildVolume(t)
	fixturePinnedUV(t, "#!/bin/sh\nexit 0\n")
	r := sourceLockFixture(t, "registry")
	selectIsolatedRecipe(&r, "fixture")
	r = r.SelectImage()
	first := r.IsolatedStagingBytes(0)
	for _, tc := range []struct {
		name string
		lent uint64
		fits bool
	}{
		{"room to grow", 6 * first, true},
		{"full machine", 2*first + 2<<20, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var steps int
			runner := &stepRunner{}
			runner.install = func(spec contract.ProcessSpec) error {
				steps++
				unpacked, err := os.Create(filepath.Join(spec.Workdir, "unpacked"))
				if err != nil {
					return err
				}
				defer unpacked.Close()
				block := make([]byte, 4<<20)
				for range first * 3 / 2 >> 22 {
					if _, err := unpacked.Write(block); errors.Is(err, syscall.ENOSPC) {
						runner.fail = true
						_, err := fmt.Fprintln(spec.Logs, "No space left on device")
						return err
					} else if err != nil {
						return err
					}
					time.Sleep(20 * time.Millisecond) // a fast download
				}
				venv := spec.Env["UV_PROJECT_ENVIRONMENT"]
				if err := os.Rename(filepath.Join(spec.Workdir, "venv"), venv); err != nil {
					return err
				}
				return os.WriteFile(filepath.Join(venv, "pyvenv.cfg"), []byte("home = /usr/bin\n"), 0600)
			}
			c := newCacheAt(isolatedBuildTestDir(t), files.NewSweeper(tc.lent), runner, contract.SystemClock{})
			t.Cleanup(func() { waitForTestBuildCleanup(t, c) })
			var output bytes.Buffer
			act, _, err := c.acquirePublic(t.Context(), contract.EnvRequest{Recipe: r}, &output)
			if steps != 1 {
				t.Errorf("the installer ran %d times: %s", steps, output.String())
			}
			if tc.fits {
				if err != nil {
					t.Fatal(err)
				}
				c.Release(act.Key)
				return
			}
			var failure *contract.CauseError
			if !errors.As(err, &failure) || !failure.Cause.BuildDiskReservationGrew() {
				t.Fatalf("a full machine did not ask for more room: %v", err)
			}
			if next := c.measuredBytes(r.Key); next <= first || next > 2*first {
				t.Fatalf("the next build reserves %d bytes after %d", next, first)
			}
		})
	}
}

type cachedInput struct {
	entries atomic.Pointer[[]contract.CacheEntry]
}

func (c *cachedInput) Entries() []contract.CacheEntry { return *c.entries.Load() }
func (c *cachedInput) Remove(context.Context, string) error {
	c.entries.Store(new([]contract.CacheEntry))
	return nil
}

// A growing experiment's build evicted what a waiting production job was about
// to read, even when the growth was then refused.
func TestIsolatedBuildGrowthKeepsWaitingInputs(t *testing.T) {
	requireBuildVolume(t)
	fixturePinnedUV(t, "#!/bin/sh\nexit 0\n")
	r := sourceLockFixture(t, "registry")
	selectIsolatedRecipe(&r, "fixture")
	r = r.SelectImage()
	first := r.IsolatedStagingBytes(0)
	for _, class := range []string{"experiment", "production"} {
		t.Run(class, func(t *testing.T) {
			root := isolatedBuildTestDir(t)
			input := &cachedInput{}
			input.entries.Store(&[]contract.CacheEntry{{Key: "input", Bytes: 2 << 30, Volume: root}})
			sweep := files.NewSweeper(2*first + 2<<30 + 64<<20)
			sweep.Register(input)
			sweep.SetNeeded(map[string]string{"input": "production"})
			var tries int
			evicted := func() bool { return len(input.Entries()) == 0 }
			runner := &stepRunner{fail: true, install: func(spec contract.ProcessSpec) error {
				if tries++; tries == 1 && evicted() {
					t.Error("the first reservation evicted the input")
				}
				if err := os.WriteFile(filepath.Join(spec.Workdir, "unpacked"), make([]byte, first*3/4), 0600); err != nil {
					return err
				}
				for deadline := time.Now().Add(2 * time.Second); time.Now().Before(deadline) && !evicted(); {
					time.Sleep(50 * time.Millisecond)
				}
				return nil
			}}
			c := newCacheAt(root, sweep, runner, contract.SystemClock{})
			t.Cleanup(func() { waitForTestBuildCleanup(t, c) })
			_, err := c.buildIsolated(t.Context(), contract.EnvRequest{Recipe: r, Share: contract.Share(class, "")}, io.Discard)
			if tries != 1 || !IsInstallerExit(err) {
				t.Fatalf("first installer ran %d times and returned %v, want its injected failure", tries, err)
			}
			if evicted() != (class == "production") {
				t.Errorf("evicted=%t", evicted())
			}
			// The next try reserves more from the start.
			c.recordBytes(r.Key, 2*first)
			_, err = c.buildIsolated(t.Context(), contract.EnvRequest{Recipe: r, Share: contract.Share(class, "")}, io.Discard)
			if class == "experiment" && (!errors.Is(err, files.ErrNoRoom) || evicted()) {
				t.Errorf("a larger reservation evicted=%t: %v", evicted(), err)
			}
		})
	}
}

// Builds growing at once share one reservation. Whichever finds it full has to
// stop there, and together they never write past it.
func TestIsolatedBuildsGrowWithinOneReservation(t *testing.T) {
	requireBuildVolume(t)
	fixturePinnedUV(t, "#!/bin/sh\nexit 0\n")
	const lent = 3 << 30
	root := isolatedBuildTestDir(t)
	used := func() (sum uint64) {
		images, _ := filepath.Glob(filepath.Join(root, publicBuilds, "*", buildVolumeBacking))
		for _, image := range images {
			n, _ := allocatedBytes(image)
			sum += n
		}
		return sum
	}
	runner := &stepRunner{fail: true, install: func(spec contract.ProcessSpec) error {
		unpacked, err := os.Create(filepath.Join(spec.Workdir, "unpacked"))
		if err != nil {
			return err
		}
		defer unpacked.Close()
		block := make([]byte, 4<<20)
		for range lent >> 22 {
			if _, err := unpacked.Write(block); err != nil {
				_, err := fmt.Fprintln(spec.Logs, "No space left on device")
				return err
			}
			if n := used(); n > lent {
				t.Errorf("builds wrote %d bytes of a %d-byte reservation", n, lent)
			}
			time.Sleep(10 * time.Millisecond)
		}
		return nil
	}}
	c := newCacheAt(root, files.NewSweeper(lent), runner, contract.SystemClock{})
	t.Cleanup(func() { waitForTestBuildCleanup(t, c) })
	r := sourceLockFixture(t, "registry")
	selectIsolatedRecipe(&r, "fixture")
	r = r.SelectImage()
	var builds sync.WaitGroup
	for _, key := range []string{r.Key, hash("another recipe")} {
		builds.Go(func() {
			r := r
			r.Key = key
			_, err := c.buildIsolated(t.Context(), contract.EnvRequest{Recipe: r}, io.Discard)
			var failure *contract.CauseError
			if !errors.As(err, &failure) || !failure.Cause.BuildDiskReservationGrew() {
				t.Errorf("a full reservation did not ask for more room: %v", err)
			}
		})
	}
	builds.Wait()
}

func TestIsolatedFilteredRetryWithinLoan(t *testing.T) {
	requireBuildVolume(t)
	fixturePinnedUV(t, "#!/bin/sh\nexit 0\n")
	r := sourceLockFixture(t, "registry")
	addSourceLockWheels(t, r, sourceLockWheel("win_amd64", ", size = 894758000"))
	r = nativeIsolatedSourceRecipe(t, r)
	root := isolatedBuildTestDir(t)
	const lent = 1536 << 20
	cache := func() *Cache {
		return newCacheAt(root, files.NewSweeper(lent), stagingFillRunner(narrowLoanScratch), contract.SystemClock{})
	}
	req := contract.EnvRequest{Recipe: r}
	c := cache()
	t.Cleanup(func() { waitForTestBuildCleanup(t, c) })
	act, err := c.preparePublic(t.Context(), req)
	if err != nil {
		t.Fatal(err)
	}
	c.Release(act.Key)
	sizes, err := c.readStoredSizes()
	if err != nil || sizes[r.Key] == 0 || sizes[stagingRetryPrefix+r.Key] != 0 {
		t.Fatalf("successful publication did not replace provisional sizing: %v, %v", sizes, err)
	}
	waitForTestBuildCleanup(t, c)
	if _, err := os.Stat(filepath.Join(root, publicBuilds, r.Key)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("retry left a stage: %v", err)
	}
}

func TestIsolatedFilteredBuildRecoversAtAllPlatformBudget(t *testing.T) {
	requireBuildVolume(t)
	fixturePinnedUV(t, "#!/bin/sh\nexit 0\n")
	r := sourceLockFixture(t, "registry")
	addSourceLockWheels(t, r, sourceLockWheel("win_amd64", ", size = 230660819"))
	all := r
	selectIsolatedRecipe(&all, "fixture")
	all = all.SelectImage()
	r = nativeIsolatedSourceRecipe(t, r)
	const lent = 3 << 30
	if all.Key != r.Key || all.IsolatedStagingBytes(0) != 1172<<20 || r.IsolatedStagingBytes(0) != 513<<20 {
		t.Fatalf("expected the same image at 1172 MiB all-platform and 513 MiB native")
	}
	baseline := newCacheAt(isolatedBuildTestDir(t), files.NewSweeper(lent), stagingFillRunner(allPlatformScratch), contract.SystemClock{})
	t.Cleanup(func() { waitForTestBuildCleanup(t, baseline) })
	act, err := baseline.preparePublic(t.Context(), contract.EnvRequest{Recipe: all})
	if err != nil {
		t.Fatalf("the all-platform build must fit the reservation: %v", err)
	}
	baseline.Release(act.Key)
	waitForTestBuildCleanup(t, baseline)
	root := isolatedBuildTestDir(t)
	c := newCacheAt(root, files.NewSweeper(lent), stagingFillRunner(allPlatformScratch), contract.SystemClock{})
	t.Cleanup(func() { waitForTestBuildCleanup(t, c) })
	req := contract.EnvRequest{Recipe: r}
	act, err = c.preparePublic(t.Context(), req)
	if err != nil || act.Key != r.Key {
		t.Fatalf("the native build did not grow to its all-platform budget: %v", err)
	}
	c.Release(act.Key)
	waitForTestBuildCleanup(t, c)
	if _, err := os.Stat(filepath.Join(root, publicBuilds, r.Key)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("build left its stage: %v", err)
	}
}

func TestIsolatedBuildHoldsDiskHeadroomDuringInstaller(t *testing.T) {
	requireBuildVolume(t)
	fixturePinnedUV(t, "#!/bin/sh\nexit 0\n")
	root := isolatedBuildTestDir(t)
	sweep := files.NewSweeper(0)
	c := newCacheAt(root, sweep, &stepRunner{}, contract.SystemClock{})
	t.Cleanup(func() { waitForTestBuildCleanup(t, c) })
	// The installer writes no packages. Use a small real volume so the
	// reservation and both competing writes fit above the disk floor.
	const staging = 256 << 20
	c.fixedStaging = staging
	r := sourceLockFixture(t, "registry")
	selectIsolatedRecipe(&r, "fixture")
	r = r.SelectImage()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	var probeErr, fitsErr error
	var competing uint64
	_, err := c.buildIsolated(ctx, contract.EnvRequest{Recipe: r, BuildRunning: func(running bool) {
		if !running {
			cancel()
			return
		}
		free, total, err := localfs.Usage(root)
		if err != nil {
			probeErr = err
			return
		}
		if free <= files.Floor(total)+3*staging {
			probeErr = fmt.Errorf("fixture lacks headroom after mount: %d bytes free", free)
			return
		}
		aboveFloor := free - files.Floor(total)
		// The volume and the pending copy hold their room. Confirm that
		// another write fits beside them.
		fitsErr = files.CheckHeadroom(t.Context(), sweep, root, aboveFloor-5*staging/2)
		competing = aboveFloor - staging/2
		probeErr = files.CheckHeadroom(t.Context(), sweep, root, competing)
	}}, io.Discard)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("build fixture did not reach the installer: %v", err)
	}
	if !errors.Is(probeErr, files.ErrNoRoom) {
		t.Fatalf("competing %d-byte admission should have been refused during staging: %v", competing, probeErr)
	}
	if fitsErr != nil {
		t.Fatalf("competing admission with room for the pending copy was refused: %v", fitsErr)
	}
	waitForTestBuildCleanup(t, c)
	if err := files.CheckHeadroom(t.Context(), sweep, root, competing); err != nil {
		t.Fatalf("canceled build did not release the headroom: %v", err)
	}
}

func isolatedBuildTestDir(t *testing.T) string {
	t.Helper()
	dir, err := os.MkdirTemp("", "myce-isolated-build-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := localfs.CheckRemoveMounts(dir); err != nil {
			t.Error(err)
			return
		}
		err := filepath.WalkDir(dir, func(path string, entry os.DirEntry, err error) error {
			if err != nil {
				return err
			}
			if entry.Name() == buildVolumeBacking {
				return fmt.Errorf("test cleanup still owns a build image at %q", path)
			}
			return nil
		})
		if err == nil {
			err = os.RemoveAll(dir)
		}
		if err != nil {
			t.Error(err)
		}
	})
	return dir
}

func assertBuildRoom(t *testing.T, sweep contract.Sweeper, root string, want uint64) {
	t.Helper()
	write := contract.DiskWrite{Path: filepath.Join(root, "competing-write"), Bytes: want + 1, NoEvict: true}
	if hold, err := sweep.Reserve(t.Context(), write); !errors.Is(err, files.ErrNoRoom) {
		if hold != nil {
			hold.Release()
		}
		t.Fatalf("%d bytes should exceed the remaining room: %v", write.Bytes, err)
	}
	write.Bytes = want
	hold, err := sweep.Reserve(t.Context(), write)
	if err != nil {
		t.Fatalf("remaining room should be %d bytes, got %d: %v", want, files.ReservationRoom(err, 0), err)
	}
	hold.Release()
}

func waitForTestBuildCleanup(t *testing.T, c *Cache) {
	t.Helper()
	// One eject may take up to its two-minute limit on a busy Mac, and then retry.
	deadline := time.Now().Add(5 * time.Minute)
	for _, cache := range []*Cache{c, c.public, c.project} {
		if cache == nil {
			continue
		}
		for {
			cache.mu.Lock()
			pending := len(cache.leftovers)
			cache.mu.Unlock()
			if pending == 0 {
				break
			}
			if time.Now().After(deadline) {
				t.Fatalf("%d build stages have not finished cleanup", pending)
			}
			time.Sleep(10 * time.Millisecond)
		}
	}
}

func fixturePinnedUV(t *testing.T, script string) {
	t.Helper()
	var archive bytes.Buffer
	gz := gzip.NewWriter(&archive)
	tw := tar.NewWriter(gz)
	if err := tw.WriteHeader(&tar.Header{Name: "uv-dist/uv", Mode: 0755, Size: int64(len(script)), Typeflag: tar.TypeReg}); err != nil {
		t.Fatal(err)
	}
	if _, err := tw.Write([]byte(script)); err != nil {
		t.Fatal(err)
	}
	if err := errors.Join(tw.Close(), gz.Close()); err != nil {
		t.Fatal(err)
	}
	key := goruntime.GOOS + "/" + goruntime.GOARCH
	old, oldDigest, oldFetch := toolChecksums[key], isolatedUVChecksums[key], fetchTool
	t.Cleanup(func() { toolChecksums[key], isolatedUVChecksums[key], fetchTool = old, oldDigest, oldFetch })
	toolChecksums[key] = [2]string{fmt.Sprintf("%x", sha256.Sum256(archive.Bytes())), old[1]}
	isolatedUVChecksums[key] = fmt.Sprintf("%x", sha256.Sum256([]byte(script)))
	fetchTool = func(context.Context, string) (io.ReadCloser, error) {
		return io.NopCloser(bytes.NewReader(archive.Bytes())), nil
	}
}

func TestStageIsolatedUVRejectsForgedCacheReceipt(t *testing.T) {
	const script = "#!/bin/sh\necho 'uv fixture'\n"
	fixturePinnedUV(t, script)
	c := newCacheAt(t.TempDir(), nil, nil, nil)
	release, _ := pinnedTool("uv", goruntime.GOOS, goruntime.GOARCH)
	path, err := c.cachedTool(t.Context(), release, "", false)
	if err != nil {
		t.Fatal(err)
	}
	bad := []byte("unverified uv")
	if err := os.WriteFile(path, bad, 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path+".sha256", []byte(fmt.Sprintf("%x", sha256.Sum256(bad))), 0600); err != nil {
		t.Fatal(err)
	}
	installer, err := c.isolatedUV(t.Context(), false)
	if err != nil {
		t.Fatal(err)
	}
	uv, err := installer.stage(t.Context(), t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	if data, err := os.ReadFile(uv); err != nil || string(data) != script {
		t.Fatalf("wanted the pinned executable after cache tampering, read %q (%v)", data, err)
	}
}

func TestBuildProbeFetchesInstallerBeforeMounting(t *testing.T) {
	fixturePinnedUV(t, "#!/bin/sh\necho uv\n")
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	sweep := &probeAdmission{}
	c := NewWithProjectWheels(t.TempDir(), sweep, refusedBuildProbe{t: t}, nil, nil).(*Cache)
	stage := filepath.Join(c.project.root, publicBuilds, buildVolumeProbeKey)
	fetching := make(chan error, 1)
	fetchTool = func(ctx context.Context, _ string) (io.ReadCloser, error) {
		body, response := io.Pipe()
		go func() {
			_, err := os.Stat(stage)
			fetching <- err
			<-ctx.Done()
			response.CloseWithError(ctx.Err())
		}()
		return body, nil
	}
	result := make(chan error, 1)
	go func() { result <- c.probeBuildVolume(ctx) }()
	select {
	case err := <-fetching:
		if !errors.Is(err, os.ErrNotExist) {
			t.Errorf("installer download held a staging directory: %v", err)
		}
		if len(sweep.writes) != 0 {
			t.Errorf("installer download held disk room: %+v", sweep.writes)
		}
	case reason := <-result:
		t.Fatalf("probe exited before fetching the installer: %s", reason)
	case <-time.After(10 * time.Second):
		t.Error("probe did not fetch the installer")
	}
	cancel()
	if err := <-result; err != context.Canceled {
		t.Fatalf("probe cancellation was reported as a setup failure: %v", err)
	}
}

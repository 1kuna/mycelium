//go:build darwin || linux

package env

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	goruntime "runtime"
	"slices"
	"strings"
	"syscall"
	"testing"
	"testing/synctest"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/files"
	"mycelium/v7/localfs"
	"mycelium/v7/runtime"
)

func TestMain(m *testing.M) {
	runtime.RunChild()
	os.Exit(m.Run())
}

func TestIsolatedUVSourceBuild(t *testing.T) {
	if os.Getenv("MYCE_TEST_REAL_UV") != "1" {
		t.Skip("requires uv, build isolation, and public package downloads")
	}
	state := t.TempDir()
	cache := filepath.Join(state, "cache")
	root := filepath.Join(cache, "environments")
	run := runtime.New(runtime.Config{
		StateRoot: state, BuildDataRoot: cache, Slice: runtime.WorkerSlice(os.Getenv("MYCE_TEST_WORKER_SLICE")),
		PublicImages: PublicImageRoot(root), PrivateWheelCache: ProjectWheelCache(root),
		EnvironmentCache: root, EnvironmentEntryParents: EnvironmentEntryParents(root),
	})
	c := NewWithProjectWheels(root, files.NewSweeper(0), run, nil, nil).(*Cache)
	if reason := c.IsolatedBuildStatus(t.Context()); reason != nil {
		t.Fatal(reason)
	}
	for _, kind := range []string{"registry", "git", "direct", "bad hash", "multi-platform", "unhashed source pin", "unhashed wheel pin"} {
		t.Run(kind, func(t *testing.T) {
			fixture := kind
			if kind == "bad hash" || kind == "multi-platform" {
				fixture = "registry"
			}
			var r contract.EnvironmentRecipe
			switch kind {
			case "unhashed source pin": // PyPI has no wheel for it
				r = pythonRequirements("docopt==0.6.2\n")
			case "unhashed wheel pin":
				r = pythonRequirements("docopt-ng==0.9.0\n")
			default:
				r = sourceLockFixture(t, fixture)
			}
			c.project.fixedStaging = 768 << 20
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
			// Another machine of this kind starts from the published copy,
			// with every installer step refused.
			share := queueImageShare(t)
			marker, err := readMarker(c.project.envDir(r.Key))
			if err != nil {
				t.Fatal(err)
			}
			c.project.images = share
			_, _, err = c.project.publishImage(t.Context(), r, marker)
			c.project.images = nil // the next case has its own queue
			if err != nil {
				t.Fatal(err)
			}
			peer := sharingCache(t, filepath.Join(t.TempDir(), "peer"), share, &stepRunner{fail: true})
			started := time.Now()
			if _, ok := peer.public.fetchImage(t.Context(), contract.EnvRequest{Recipe: r}, os.Stderr); !ok {
				t.Fatal("the second machine would build")
			}
			t.Logf("second machine ready in %s", time.Since(started))
			python := filepath.Join(c.project.envDir(r.Key), "venv", "bin", "python")
			if out, err := exec.CommandContext(t.Context(), python, "-c",
				"import docopt, os, sysconfig; assert os.path.isfile(os.path.join(sysconfig.get_config_var('INCLUDEPY'), 'Python.h'))").CombinedOutput(); err != nil {
				t.Fatalf("published interpreter: %v\n%s", err, out)
			}
			python = filepath.Join(peer.public.envDir(r.Key), "venv", "bin", "python")
			// The fetched image starts from the builder's bytecode, and a
			// job's edit to a package still takes effect.
			python3 := func(script string) string {
				out, err := exec.CommandContext(t.Context(), python, "-B", "-v", "-c", "import docopt; "+script).CombinedOutput()
				if err != nil {
					t.Fatalf("fetched interpreter: %v\n%s", err, out)
				}
				return string(out)
			}
			module := peer.public.envDir(r.Key)
			if out := python3("print('ran ' + docopt.docopt.__code__.co_filename)"); !strings.Contains(out, ".pyc matches "+module) || strings.Contains(out, "bytecode is stale") || !strings.Contains(out, "ran "+module) {
				t.Fatalf("fetched image compiled its sources or names another path:\n%s", out)
			}
			sources, err := filepath.Glob(filepath.Join(module, "venv", "lib", "python*", "site-packages", "docopt*", "__init__.py"))
			if single, _ := filepath.Glob(filepath.Join(module, "venv", "lib", "python*", "site-packages", "docopt.py")); err == nil {
				sources = append(sources, single...)
			}
			if len(sources) != 1 {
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
			if out, err := exec.CommandContext(t.Context(), python, "-c", "import docopt").CombinedOutput(); err != nil {
				t.Fatalf("fetched interpreter: %v\n%s", err, out)
			}
		})
	}
}

func nativeIsolatedSourceRecipe(t *testing.T, r contract.EnvironmentRecipe) contract.EnvironmentRecipe {
	t.Helper()
	variants, err := Variants(contract.Spec{Project: "fixture",
		Environment: contract.Environment{Backend: r.Backend, LockFile: r.LockFile, Python: r.Python, Files: r.Files}}, nil)
	if err != nil || len(variants) != 1 {
		t.Fatalf("compile native build variant: %v, %v", variants, err)
	}
	inv := contract.Inventory{IsolatedEnvironmentBuilds: "ready", TargetedIsolatedStaging: true,
		Kind: contract.MachineKind{OS: goruntime.GOOS, Arch: goruntime.GOARCH, Platforms: []string{"cpu"}}}
	return *variants[0].ForInventory(inv).Environment
}

func TestCapableWorkerSharesPublicImageAcrossProjects(t *testing.T) {
	requireBuildVolume(t)
	const digest = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
	state := t.TempDir()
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
			if _, err := os.Stat(filepath.Join(c.public.root, publicBuilds, shared)); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("completed build left staging behind: %v", err)
			}
		}
		attempt := t.TempDir()
		view := filepath.Join(attempt, "view")
		var retained string
		act, err := c.Prepare(t.Context(), contract.EnvRequest{Recipe: *selected, CacheOnly: true,
			ViewRoot: view, PrivateRoot: attempt,
			RecordReusedImageView: func(key string) error { retained = key; return nil }})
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
	_, err := full.prepareImage(t.Context(), req)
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
		_, err := c.prepareImage(t.Context(), req)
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
	c := newCacheAt(t.TempDir(), nil, runner, nil)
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
	_, _, err := c.acquireImage(ctx, contract.EnvRequest{Recipe: r, BuildRunning: func(running bool) {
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
	if unlock, ok := c.tryLockKey(r.Key); ok {
		unlock()
		t.Error("released the recipe before its installer exited")
	}
	pending.FinishStage(t.Context(), contract.SystemClock{}, time.Second)
	runner.done <- contract.Exit{Signaled: true}
	select {
	case <-pending.Exited:
	case <-time.After(15 * time.Second):
		t.Fatal("late exit did not settle")
	}
	if _, err := os.Stat(stage); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("staging volume remains after exit: %v", err)
	}
	if unlock, ok := c.tryLockKey(r.Key); !ok {
		t.Fatal("recipe still held after cleanup")
	} else {
		unlock()
	}
}

func TestIsolatedBuildPreservesVerificationCancellation(t *testing.T) {
	requireBuildVolume(t)
	fixturePinnedUV(t, "#!/bin/sh\nexit 0\n")
	c := newCacheAt(t.TempDir(), nil, &stepRunner{}, nil)
	c.fixedStaging = 96 << 20
	r := sourceLockFixture(t, "registry")
	r.Key = imageKey(r, "fixture")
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

// Bytecode is optional: an image that fits without it is published, and the
// next build reserves room for both.
func TestBytecodeNeverForcesAnotherBuild(t *testing.T) {
	requireBuildVolume(t)
	fixturePinnedUV(t, "#!/bin/sh\nexit 0\n")
	c := newCacheAt(t.TempDir(), nil, &stepRunner{install: func(spec contract.ProcessSpec) error {
		venv := spec.Env["UV_PROJECT_ENVIRONMENT"]
		site := filepath.Join(venv, "lib", "python3.12", "site-packages")
		if !slices.Contains(spec.Command, compileImage) {
			mustWrite(t, filepath.Join(venv, "pyvenv.cfg"), []byte("home = /usr/bin\n"), 0600)
			mustWrite(t, filepath.Join(venv, "bin", "python"), nil, 0700)
			return os.MkdirAll(site, 0700)
		}
		for i := range 8000 { // a block each, more than the volume in all
			mustWrite(t, filepath.Join(site, "__pycache__", fmt.Sprint(i, ".pyc")), nil, 0600)
		}
		return nil
	}}, nil)
	c.fixedStaging = 96 << 20
	r := sourceLockFixture(t, "registry")
	r.Key = imageKey(r, "fixture")
	if _, err := c.buildIsolated(t.Context(), contract.EnvRequest{Recipe: r}, io.Discard); err != nil {
		t.Fatal(err)
	}
	left, err := os.ReadDir(filepath.Join(c.envDir(r.Key), "venv", "lib", "python3.12", "site-packages", "__pycache__"))
	if err != nil || len(left) != 0 || c.measuredBytes(r.Key) <= c.fixedStaging {
		t.Fatalf("published %d compiled files, learned %d bytes, %v", len(left), c.measuredBytes(r.Key), err)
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
			c := newCacheAt(t.TempDir(), nil, runner, nil)
			c.fixedStaging = 96 << 20
			r := sourceLockFixture(t, "registry")
			r.Key = imageKey(r, "fixture")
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

func TestIsolatedBuildRetriesWithMeasuredDisk(t *testing.T) {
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
	root := t.TempDir()
	c := newCacheAt(root, nil, runner, contract.SystemClock{})
	r := sourceLockFixture(t, "registry")
	addSourceLockWheels(t, r, sourceLockWheel("win_amd64", ", size = 6442450944"),
		sourceLockWheel("win_arm64", ", size = 2147483648"))
	r = nativeIsolatedSourceRecipe(t, r)
	if cold := r.IsolatedStagingBytes(0); cold != 513<<20 {
		t.Fatalf("expected a 513 MiB native staging volume, got %d bytes", cold)
	}
	req := contract.EnvRequest{Recipe: r}
	_, err := c.prepareImage(t.Context(), req)
	var failure *contract.CauseError
	if !errors.As(err, &failure) || failure.Cause.Code != contract.CauseEnvironmentBuildFailed ||
		failure.Cause.DetailCode != contract.BuildDiagnosticDiskLimit || failure.Cause.Class != contract.BuildReservationGrew {
		t.Fatalf("underestimate did not produce a retryable disk limit: %v", err)
	}
	for _, dir := range []string{c.envDir(r.Key), filepath.Join(root, publicBuilds, r.Key)} {
		if _, err := os.Stat(dir); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("failed build left a directory behind: %v", err)
		}
	}
	// A fresh cache instance must use the persisted measurement for admission.
	sweep := &buildAdmission{}
	c = newCacheAt(root, sweep, runner, contract.SystemClock{})
	measured := c.measuredBytes(r.Key)
	if measured <= payloadBytes || measured >= payloadBytes+(1<<20) {
		t.Fatalf("expected measured publication bytes near %d, got %d", payloadBytes, measured)
	}
	act, err := c.prepareImage(t.Context(), req)
	if err != nil || act.Key != r.Key {
		t.Fatalf("measured retry failed: %+v, %v", act, err)
	}
	c.Release(act.Key)
	if sweep.first != 2*r.IsolatedStagingBytes(measured) {
		t.Fatalf("retry reserved %d bytes using measurement %d", sweep.first, measured)
	}
	p, err := os.Stat(filepath.Join(c.envDir(r.Key), "venv", "payload"))
	if err != nil || p.Size() != payloadBytes {
		t.Fatalf("retry did not publish full payload: %v, %v", p, err)
	}
	if _, err := os.Stat(filepath.Join(root, publicBuilds, r.Key)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("successful retry left its stage: %v", err)
	}
	t.Logf("cold staging %d bytes, retry staging %d bytes, retry total reservation %d bytes",
		r.IsolatedStagingBytes(0), r.IsolatedStagingBytes(measured), sweep.first)
}

// Both payloads exceed the 513 MiB cold volume. Leave room for filesystem
// metadata on the successful path: fuse2fs can exhaust a 768 MiB backing
// file before writing 700 MiB, and a 1172 MiB file before writing 1100 MiB.
const (
	narrowLoanScratch  = 640 << 20
	allPlatformScratch = 896 << 20
)

func stagingFillRunner(scratch int64) *stepRunner {
	runner := &stepRunner{}
	runner.install = func(spec contract.ProcessSpec) error {
		if slices.Contains(spec.Command, compileImage) {
			return nil
		}
		f, err := os.Create(filepath.Join(spec.Workdir, "installer-scratch"))
		if err != nil {
			return err
		}
		_, err = io.CopyN(f, zeroes{}, scratch)
		if err = errors.Join(err, f.Close()); errors.Is(err, syscall.ENOSPC) {
			// uv removes its partial extraction before exiting, so the
			// volume looks nearly empty afterwards.
			runner.fail = true
			fmt.Fprintln(spec.Logs, "Git operation failed\nfatal: cannot create directory: No\n      space left on device")
			return os.Remove(f.Name())
		}
		if err != nil {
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

// Two production builds on 2026-12-18 ran out of staging twice in a row.
// Each retry must grow from the size that just failed.
func TestIsolatedBuildGrowsAfterEachOverflow(t *testing.T) {
	requireBuildVolume(t)
	fixturePinnedUV(t, "#!/bin/sh\nexit 0\n")
	runner := &stepRunner{fail: true, install: func(spec contract.ProcessSpec) error {
		_, err := fmt.Fprintln(spec.Logs, "No space left on device")
		return err
	}}
	r := sourceLockFixture(t, "registry")
	selectIsolatedRecipe(&r, "fixture")
	r = r.SelectImage()
	root := t.TempDir()
	want := r.IsolatedStagingBytes(0)
	for range 2 {
		c := newCacheAt(root, nil, runner, contract.SystemClock{})
		_, err := c.prepareImage(t.Context(), contract.EnvRequest{Recipe: r})
		var failure *contract.CauseError
		if !errors.As(err, &failure) || !failure.Cause.BuildDiskReservationGrew() {
			t.Fatalf("full staging did not request a larger reservation: %v", err)
		}
		want *= 4
		if got := c.measuredBytes(r.Key); got != want {
			t.Fatalf("the next build reserves %d staging bytes, want %d", got, want)
		}
	}
}

func TestIsolatedFilteredRetryWithinLoan(t *testing.T) {
	requireBuildVolume(t)
	fixturePinnedUV(t, "#!/bin/sh\nexit 0\n")
	r := sourceLockFixture(t, "registry")
	addSourceLockWheels(t, r, sourceLockWheel("win_amd64", ", size = 894758000"))
	r = nativeIsolatedSourceRecipe(t, r)
	root := t.TempDir()
	const lent = 1536 << 20
	cache := func() *Cache {
		return newCacheAt(root, files.NewSweeper(lent), stagingFillRunner(narrowLoanScratch), contract.SystemClock{})
	}
	req := contract.EnvRequest{Recipe: r}
	_, err := cache().prepareImage(t.Context(), req)
	var failure *contract.CauseError
	if !errors.As(err, &failure) || !failure.Cause.BuildDiskReservationGrew() {
		t.Fatalf("expected installer overflow, got %v", err)
	}
	// A previous worker reads sizes.json directly by image key.
	raw, err := os.ReadFile(filepath.Join(root, "sizes.json"))
	var legacy map[string]uint64
	if err != nil || json.Unmarshal(raw, &legacy) != nil || legacy[r.Key] != 0 {
		t.Errorf("old worker inherited provisional budget %d, read error %v", legacy[r.Key], err)
	}
	c := cache()
	if got := c.IsolatedStaging()[r.Key]; got != lent/2 {
		t.Fatalf("retry needs %d MiB per copy, want 768", got>>20)
	}
	act, err := c.prepareImage(t.Context(), req)
	if err != nil {
		t.Fatal(err)
	}
	c.Release(act.Key)
	sizes, err := c.readStoredSizes()
	if err != nil || sizes[r.Key] == 0 || sizes[stagingRetryPrefix+r.Key] != 0 {
		t.Fatalf("successful publication did not replace provisional sizing: %v, %v", sizes, err)
	}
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
	baseline := newCacheAt(t.TempDir(), files.NewSweeper(lent), stagingFillRunner(allPlatformScratch), contract.SystemClock{})
	act, err := baseline.prepareImage(t.Context(), contract.EnvRequest{Recipe: all})
	if err != nil {
		t.Fatalf("the all-platform build must fit the reservation: %v", err)
	}
	baseline.Release(act.Key)
	root := t.TempDir()
	c := newCacheAt(root, files.NewSweeper(lent), stagingFillRunner(allPlatformScratch), contract.SystemClock{})
	req := contract.EnvRequest{Recipe: r}
	_, err = c.prepareImage(t.Context(), req)
	var failure *contract.CauseError
	if !errors.As(err, &failure) || failure.Cause.DetailCode != contract.BuildDiagnosticDiskLimit ||
		failure.Cause.Class != contract.BuildReservationGrew {
		t.Fatalf("filled staging should request a larger reservation: %v", err)
	}
	stage := filepath.Join(root, publicBuilds, r.Key)
	if _, err := os.Stat(stage); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("overflow left its stage: %v", err)
	}
	c = newCacheAt(root, files.NewSweeper(lent), stagingFillRunner(allPlatformScratch), contract.SystemClock{})
	corrected := r.IsolatedStagingBytes(c.measuredBytes(r.Key))
	act, err = c.prepareImage(t.Context(), req)
	if err != nil || act.Key != r.Key {
		t.Fatalf("retry with %d MiB staging and %d MiB total against a %d MiB loan: %v",
			corrected>>20, (2*corrected)>>20, lent>>20, err)
	}
	c.Release(act.Key)
	if corrected != 1172<<20 {
		t.Fatalf("retry used %d bytes, want the 1172 MiB all-platform staging budget", corrected)
	}
	if _, err := os.Stat(stage); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("retry left its stage: %v", err)
	}
	t.Logf("native overflow grew from 513 MiB to %d MiB staging and publication each within a 3 GiB loan", corrected>>20)
}

type zeroes struct{}

func (zeroes) Read(b []byte) (int, error) {
	clear(b)
	return len(b), nil
}

func TestIsolatedBuildHoldsDiskHeadroomDuringInstaller(t *testing.T) {
	requireBuildVolume(t)
	fixturePinnedUV(t, "#!/bin/sh\nexit 0\n")
	root := t.TempDir()
	sweep := files.NewSweeper(0)
	c := newCacheAt(root, sweep, &stepRunner{}, contract.SystemClock{})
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
		staging := r.IsolatedStagingBytes(0)
		if free <= files.Floor(total)+3*staging/2 {
			probeErr = fmt.Errorf("fixture lacks headroom after mount: %d bytes free", free)
			return
		}
		aboveFloor := free - files.Floor(total)
		// The backing file has already been charged to free space. Leave
		// enough for the pending copy and confirm another write fits.
		fitsErr = files.CheckHeadroom(t.Context(), sweep, root, aboveFloor-3*staging/2)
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
	if err := files.CheckHeadroom(t.Context(), sweep, root, competing); err != nil {
		t.Fatalf("canceled build did not release the headroom: %v", err)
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

// #3377: with another machine of its kind in the fleet, the first build is
// the only one. The other machine never asked, runs no installer and so
// needs no package index. A machine of another kind causes no upload.
func TestFirstBuildServesTheNextMachine(t *testing.T) {
	requireBuildVolume(t)
	fixturePinnedUV(t, "#!/bin/sh\nexit 0\n")
	recipe := testImageRecipe(emptyWheelLock())
	for name, kind := range map[string]string{"same kind": HostKind(), "another kind": "plan9/mips/4"} {
		t.Run(name, func(t *testing.T) {
			share := queueImageShare(t)
			run := &stepRunner{install: func(s contract.ProcessSpec) error {
				if slices.Contains(s.Command, "sync") {
					prefix := s.Env["UV_PROJECT_ENVIRONMENT"]
					mustWrite(t, filepath.Join(prefix, "bin", "python"), nil, 0700)
					mustWrite(t, filepath.Join(prefix, "pyvenv.cfg"), []byte("home = /usr/bin\n"), 0600)
					return os.MkdirAll(filepath.Join(prefix, "lib", "python3.12", "site-packages"), 0700)
				}
				return nil
			}}
			idle := &stepRunner{}
			first := sharingCache(t, filepath.Join(t.TempDir(), "a"), share, run)
			second := sharingCache(t, filepath.Join(t.TempDir(), "b"), share, idle)
			for machine, kind := range map[string]string{first.root: HostKind(), second.root: kind} {
				body, _ := json.Marshal(contract.Holdings{Machine: machine, Session: "s", Kind: kind, Version: contract.HoldingsVersion(nil, nil)})
				resp, err := share.queue.Client().Post(share.queue.URL+"/api/files/holdings", "application/json", bytes.NewReader(body))
				if err != nil || resp.StatusCode != 200 {
					t.Fatalf("report %s: %v %v", machine, resp, err)
				}
				resp.Body.Close()
			}
			act, err := first.public.prepareImage(t.Context(), contract.EnvRequest{Recipe: recipe})
			if err != nil {
				t.Fatal(err)
			}
			waitForOffers(t, first.public)
			first.public.Release(act.Key)
			if name == "another kind" {
				if record, _, err := share.GetEnvironmentImage(t.Context(), sharedImageID(recipe)); err != nil || record.Published() {
					t.Fatalf("uploaded an image no other machine can run: %+v, %v", record, err)
				}
				return
			}
			act, err = second.public.prepareImage(t.Context(), contract.EnvRequest{Recipe: recipe})
			if err != nil {
				t.Fatal(err)
			}
			second.public.Release(act.Key)
			if len(run.starts) == 0 || len(idle.starts) != 0 {
				t.Fatalf("installer steps: first machine %v, second %v", run.starts, idle.starts)
			}
		})
	}
}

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
	"syscall"
	"testing"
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

func TestProjectImageFallbackIsPrivateFromPlainSibling(t *testing.T) {
	if goruntime.GOOS != "linux" {
		t.Skip("protected project image copies use Linux mount namespaces")
	}
	state := t.TempDir()
	cacheRoot := filepath.Join(state, "cache", "environments")
	projectCache := ProjectWheelCache(cacheRoot)
	run := runtime.New(runtime.Config{
		StateRoot: state, PublicImages: PublicImageRoot(cacheRoot), PrivateWheelCache: projectCache,
	}).(*runtime.Runner)
	if !run.ProtectsWheelImages() {
		t.Skip("requires the native boundary for project wheel images")
	}
	c := newCacheAt(projectCache, nil, nil, contract.SystemClock{})
	c.cloneTree = func(context.Context, string, string) string { return "" }
	key := strings.Repeat("a", 64)
	image := c.envDir(key)
	mustWrite(t, filepath.Join(image, markerFile), []byte(`{"key":"`+key+`","public":true,"wheel_records_checked":true}`), 0600)
	mustWrite(t, filepath.Join(image, "package"), []byte("project package"), 0600)
	mustWrite(t, filepath.Join(image, "venv", "pyvenv.cfg"), []byte("home = "+image+"\n"), 0600)
	mustWrite(t, filepath.Join(image, "venv", "bin", "python"), []byte("fixture"), 0700)
	view := filepath.Join(state, "attempts", "owner", "scratch", "environment-views", "main")
	act, err := c.preparePublic(t.Context(), contract.EnvRequest{
		Recipe:    contract.EnvironmentRecipe{Key: key, LockFile: "pylock.toml", WheelProject: "fixture"},
		CacheOnly: true, ViewRoot: view,
		ImageCopyRoot: filepath.Join(projectCache, contract.ImageCopiesDir, "owner"),
	})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Release(act.Key)
	if len(act.ImageCopies) != 1 || act.ImageCopies[0] != act.Dir {
		t.Fatalf("expected a protected launch copy, got %+v", act)
	}
	start := func(t *testing.T, job, isolation string, copies []string, command ...string) (contract.Process, *bytes.Buffer) {
		t.Helper()
		root := filepath.Join(state, "attempts", job)
		logs := &bytes.Buffer{}
		p, err := run.Start(t.Context(), contract.ProcessSpec{
			Ref: contract.AttemptRef{Job: job}, Dirs: contract.AttemptDirs{
				Root: root, Work: root, Tmp: filepath.Join(root, "tmp"), Scratch: filepath.Join(root, "scratch"),
			},
			PlainPayload: true, Isolation: isolation, Network: true, Logs: logs,
			ImageCopies: copies, Command: append([]string{"/bin/sh", "-ec"}, command...),
		})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = p.Kill() })
		return p, logs
	}
	wait := func(t *testing.T, p contract.Process, logs *bytes.Buffer) {
		t.Helper()
		select {
		case exit := <-p.Done():
			if exit.Code != 0 {
				t.Fatalf("unexpected payload exit %d: %s", exit.Code, logs.String())
			}
		case <-time.After(10 * time.Second):
			t.Fatal("payload did not exit")
		}
	}
	original, copy := filepath.Join(image, "package"), filepath.Join(act.Dir, "package")
	for _, isolation := range []string{"unsandboxed", "sandboxed"} {
		t.Run(isolation, func(t *testing.T) {
			job := "owner-" + isolation
			root := filepath.Join(state, "attempts", job)
			owner, ownerLogs := start(t, job, isolation, act.ImageCopies, `
				test "$(cat "$1")" = 'project package'
				test ! -r "$2"
				printf 'owner write\n' > "$1"
				touch ready
				while [ ! -f done ]; do sleep 0.05; done
			`, job, copy, original)
			sibling, siblingLogs := start(t, "sibling-"+isolation, "unsandboxed", nil, `
				for try in $(seq 1 100); do
					test ! -f "$3" || break
					sleep 0.05
				done
				test -f "$3"
				touch "$4"
				test ! -r "$1" && test ! -w "$1" || exit 11
				test ! -r "$2" && test ! -w "$2" || exit 12
			`, "sibling", original, copy, filepath.Join(root, "ready"), filepath.Join(root, "done"))
			wait(t, sibling, siblingLogs)
			wait(t, owner, ownerLogs)
			if payload, err := os.ReadFile(original); err != nil || string(payload) != "project package" {
				t.Fatalf("retained image changed: %q, %v", payload, err)
			}
			mustWrite(t, copy, []byte("project package"), 0600)
		})
	}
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
	c := NewWithProjectWheels(root, nil, run, nil).(*Cache)
	c.project.stagingBytes = 768 << 20
	if reason := c.IsolatedBuildStatus(t.Context()); reason != nil {
		t.Fatal(reason)
	}
	for _, kind := range []string{"registry", "git", "direct", "bad hash"} {
		t.Run(kind, func(t *testing.T) {
			fixture := kind
			if kind == "bad hash" {
				fixture = "registry"
			}
			r := sourceLockFixture(t, fixture)
			if kind == "bad hash" {
				digest := []byte("49b3a825280bd66b3aa83585ef59c4a8c82f2c8a522dbe754a8bc8d08c85c491")
				if !bytes.Contains(r.Files["uv.lock"], digest) {
					t.Fatal("fixture does not contain the expected docopt hash")
				}
				r.Files["uv.lock"] = bytes.ReplaceAll(r.Files["uv.lock"], digest, []byte(strings.Repeat("0", 64)))
			}
			r.ImageKey = isolatedImageKey(r, "fixture")
			r.Key = r.ImageKey
			if r.Key == "" {
				t.Fatal("frozen lock did not select an isolated image")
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
			// A grant for a published image can activate it after the
			// staging tools disappear. Only cold builds need those tools.
			t.Setenv("PATH", t.TempDir())
			warm, err := c.Prepare(t.Context(), contract.EnvRequest{Recipe: r, CacheOnly: true})
			if err != nil || warm.Key != built.Key {
				t.Fatalf("expected reuse of %s, got %s (%v)", built.Key, warm.Key, err)
			}
			c.Release(warm.Key)
			python := filepath.Join(c.project.envDir(r.Key), "venv", "bin", "python")
			if out, err := exec.CommandContext(t.Context(), python, "-c", "import docopt").CombinedOutput(); err != nil {
				t.Fatalf("published interpreter: %v\n%s", err, out)
			}
		})
	}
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
	sweep := files.NewSweeper()
	c := NewWithProjectWheels(root, sweep, run, nil).(*Cache)
	c.public.stagingBytes = 96 << 20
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
	if len(s.writes) == 2 {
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
	c := NewWithProjectWheels(t.TempDir(), sweep, refusedBuildProbe{t: t}, nil).(*Cache)
	err := c.probeBuildVolume(t.Context())
	if len(sweep.writes) != 2 || !sweep.writes[0].NoEvict || !sweep.writes[1].NoEvict ||
		!strings.Contains(sweep.writes[1].Path, "/tools/uv-") {
		t.Fatalf("expected probe and installer reservations, got %+v, err %v", sweep.writes, err)
	}
	if cause := preparationHeadroom(err); !errors.Is(err, files.ErrNoRoom) || cause == nil || cause.Code != contract.CauseDiskHeadroom {
		t.Fatalf("installer reservation classified as %+v, err %v", cause, err)
	}
	if _, err := c.project.isolatedUV(t.Context(), true); err != nil {
		t.Fatalf("installer after pressure cleared: %v", err)
	}
}

func TestIsolatedBuildStatusRejectsSandboxLaunchFailure(t *testing.T) {
	requireBuildVolume(t)
	fixturePinnedUV(t, "#!/bin/sh\necho 'uv fixture'\n")
	c := NewWithProjectWheels(t.TempDir(), nil, refusedBuildProbe{t: t}, nil).(*Cache)
	if reason := c.IsolatedBuildStatus(t.Context()); reason == nil || reason.Reason != contract.BuildDiagnosticReason(contract.BuildDiagnosticSandbox) {
		t.Fatalf("wanted a sandbox refusal in inventory, got %+v", reason)
	}
}

func TestIsolatedBuildPreservesVerificationCancellation(t *testing.T) {
	requireBuildVolume(t)
	fixturePinnedUV(t, "#!/bin/sh\nexit 0\n")
	c := newCacheAt(t.TempDir(), nil, &stepRunner{}, nil)
	c.stagingBytes = 96 << 20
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
			c := newCacheAt(t.TempDir(), nil, runner, nil)
			c.stagingBytes = 96 << 20
			r := sourceLockFixture(t, "registry")
			r.Key = isolatedImageKey(r, "fixture")
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			c.publish = func(_ context.Context, _ string, rename func() error) error {
				cancel()
				if tc.publish {
					return rename()
				}
				return errors.New("signal: killed")
			}
			_, err := c.buildIsolated(ctx, contract.EnvRequest{Recipe: r}, io.Discard)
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
	selectIsolatedRecipe(&r, "fixture")
	r = r.SelectImage()
	req := contract.EnvRequest{Recipe: r}
	_, err := c.preparePublic(t.Context(), req)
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
	act, err := c.preparePublic(t.Context(), req)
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
}

func TestIsolatedBuildGrowsAfterStagingFills(t *testing.T) {
	requireBuildVolume(t)
	fixturePinnedUV(t, "#!/bin/sh\nexit 0\n")
	runner := &stepRunner{}
	runner.install = func(spec contract.ProcessSpec) error {
		f, err := os.Create(filepath.Join(spec.Workdir, "installer-scratch"))
		if err != nil {
			return err
		}
		_, err = io.CopyN(f, zeroes{}, 1100<<20)
		if err = errors.Join(err, f.Close()); errors.Is(err, syscall.ENOSPC) {
			runner.fail = true
			fmt.Fprintln(spec.Logs, "No space left on device")
			return nil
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
	c := newCacheAt(t.TempDir(), nil, runner, contract.SystemClock{})
	c.stagingBytes = 2 << 30
	r := sourceLockFixture(t, "registry")
	selectIsolatedRecipe(&r, "fixture")
	r = r.SelectImage()
	req := contract.EnvRequest{Recipe: r}
	_, err := c.preparePublic(t.Context(), req)
	var failure *contract.CauseError
	if !errors.As(err, &failure) || failure.Cause.DetailCode != contract.BuildDiagnosticDiskLimit ||
		failure.Cause.Class != contract.BuildReservationGrew {
		t.Fatalf("full staging did not request a larger reservation: %v", err)
	}
	got := c.measuredBytes(r.Key)
	act, err := c.preparePublic(t.Context(), req)
	if err != nil {
		t.Fatalf("build needed another corrective retry after reserving %d staging bytes: %v", got, err)
	}
	c.Release(act.Key)
	if got != c.stagingBytes {
		t.Fatalf("first overflow reserved %d staging bytes, want %d", got, c.stagingBytes)
	}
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
	sweep := files.NewSweeper()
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
	if reason := buildVolumeDependencyProblem(); reason != "" {
		t.Skip(reason)
	}
	fixturePinnedUV(t, "#!/bin/sh\necho uv\n")
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	c := NewWithProjectWheels(t.TempDir(), nil, refusedBuildProbe{t: t}, nil).(*Cache)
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

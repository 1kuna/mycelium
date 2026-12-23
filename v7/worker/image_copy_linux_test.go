package worker

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/core"
	"mycelium/v7/env"
	"mycelium/v7/internal/testhost"
	"mycelium/v7/plan"
	run "mycelium/v7/runtime"
)

func TestMain(m *testing.M) {
	run.RunChild()
	os.Exit(testhost.Main(m))
}

type stoppingViewRunner struct {
	isolatedImageFallbackRunner
	preparing chan struct{}
}

func (r stoppingViewRunner) PrepareOverlay(ctx context.Context, _ *contract.EnvironmentOverlay, _, _ string) error {
	close(r.preparing)
	<-ctx.Done()
	return ctx.Err()
}

func TestStopDuringEnvironmentViewPreparation(t *testing.T) {
	// Use the overlay preparation path regardless of reflink support.
	dir := t.TempDir()
	writeCopyTestFile(t, filepath.Join(dir, "cp"), "#!/bin/sh\nexit 1\n", 0700)
	t.Setenv("PATH", dir+string(os.PathListSeparator)+os.Getenv("PATH"))

	for _, tc := range []struct {
		cause   contract.StopCause
		outcome contract.Outcome
	}{
		{contract.StopCancel, contract.OutcomeCancelled},
		{contract.StopPreempt, contract.OutcomePlanned},
	} {
		t.Run(string(tc.cause), func(t *testing.T) {
			h := newHarness(t)
			w := h.w
			w.cfg.Node.CacheRoot = t.TempDir()
			root := filepath.Join(w.cfg.Node.CacheRoot, "environments")
			runner := stoppingViewRunner{isolatedImageFallbackRunner{h.runner}, make(chan struct{})}
			w.cfg.Envs = env.NewWithProjectWheels(root, nil, runner, nil, nil)
			key := strings.Repeat("a", 64)
			image := filepath.Join(env.PublicImageRoot(root), key)
			writeCopyTestFile(t, filepath.Join(image, ".myce-env.json"),
				fmt.Sprintf(`{"key":%q,"isolated_build":true,"image_build_version":2,"wheel_records_checked":true}`, key), 0600)
			w.setWheelViewsProven(true)
			if inv := w.checkin().Inventory; inv == nil || !inv.WheelImages {
				t.Fatalf("initial wheel-image eligibility: %+v", inv)
			}

			h.api.push(contract.CheckinReply{Directives: []contract.Directive{start(ref1, func(l *contract.Launch) {
				l.WorkerData, l.CacheOnly = contract.WorkerDataEphemeral, true
				l.Variant.Environment = &contract.EnvironmentRecipe{Key: key, ImageKey: key, LockFile: "requirements.txt", Python: "3.12",
					Files: map[string][]byte{"requirements.txt": []byte("fixture==1 --hash=sha256:" + strings.Repeat("a", 64) + "\n")}}
			})}})
			h.cycle()
			select {
			case <-runner.preparing:
			case <-time.After(5 * time.Second):
				t.Fatal("attempt did not begin preparing an overlay")
			}
			h.api.push(contract.CheckinReply{Directives: []contract.Directive{{
				Ref: ref1, Action: contract.ActStop, Cause: tc.cause,
			}}})
			h.cycle()
			h.until(func() bool { _, ok := h.api.result(); return ok }, false)
			if got, _ := h.api.result(); got.Outcome != tc.outcome || got.Cause == nil ||
				got.Cause.Code != string(tc.cause) || h.runner.count() != 0 {
				t.Fatalf("stopped preparation settled as %+v with %d payload starts", got, h.runner.count())
			}
			w.checkin()
			w.mu.Lock()
			inv := w.inventory
			w.mu.Unlock()
			if !inv.WheelImages || inv.WheelImageViewFailure != "" {
				t.Fatalf("stop withdrew wheel images: eligible=%v reason=%q", inv.WheelImages, inv.WheelImageViewFailure)
			}
		})
	}
}

func TestProtectedImageCopyMountFailure(t *testing.T) {
	bwrap, err := exec.LookPath("bwrap")
	if err == nil {
		probe := exec.CommandContext(t.Context(), bwrap, "--unshare-user", "--unshare-pid", "--unshare-net",
			"--die-with-parent", "--ro-bind", "/", "/", "--dev", "/dev", "--proc", "/proc", "--", "/bin/true")
		if out, probeErr := probe.CombinedOutput(); probeErr != nil {
			err = fmt.Errorf("%w: %s", probeErr, out)
		}
	}
	if err != nil {
		if os.Getenv("MYCE_TEST_REQUIRE_BWRAP") == "1" {
			t.Fatal(err)
		}
		t.Skipf("real bubblewrap namespaces unavailable: %v", err)
	}
	// The runtime looks bwrap up once per process, and an earlier test may
	// have made it find the real one.
	const own = "MYCE_TEST_OWN_PROCESS"
	if os.Getenv(own) == "" {
		child := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^"+t.Name()+"$", "-test.v")
		child.Env = append(os.Environ(), own+"=1")
		out, err := child.CombinedOutput()
		if t.Logf("%s", out); err != nil {
			t.Fatal(err)
		}
		return
	}

	dir := t.TempDir()
	failBind := filepath.Join(dir, "fail-bind")
	mountError := filepath.Join(dir, "mount-error")
	writeCopyTestFile(t, filepath.Join(dir, "bwrap"), fmt.Sprintf(`#!/bin/sh
if [ -f %[1]q ]; then
    move_copy() {
        while [ "$#" -ge 3 ]; do
            case "$1:$2" in
                --bind:*/%[3]s/*/main)
                    /bin/mv "$2" "$2.moved" && return 0
                    exit 99 ;;
            esac
            shift
        done
        return 1
    }
    if move_copy "$@"; then
        exec %[4]q "$@" 2>%[2]q
    fi
fi
exec %[4]q "$@"
`, failBind, mountError, contract.ImageCopiesDir, bwrap), 0700)
	t.Setenv("PATH", dir+string(os.PathListSeparator)+os.Getenv("PATH"))

	for _, tc := range []struct {
		name, setup, check string
		failBind           bool
	}{
		{name: "main", failBind: true},
		{name: "setup", setup: "exit 99", failBind: true},
		{name: "qualification", check: "exit 99", failBind: true},
		{name: "genuine check failure", check: "exit 17"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if tc.failBind {
				writeCopyTestFile(t, failBind, "", 0600)
				t.Cleanup(func() {
					_ = os.Remove(failBind)
					_ = os.Remove(mountError)
				})
			}
			h := newHarness(t)
			h.prober.set(func(s *contract.Sample) {
				s.FreeCPUs = 8
				s.Pools = []contract.Pool{{Name: "ram", CapacityBytes: 8 << 30, FreeBytes: 8 << 30}}
			})
			q, err := core.Open(core.Config{
				DB: filepath.Join(t.TempDir(), "queue.db"), Clock: h.clock, Planner: plan.New(),
				Variants: env.Variants, Register: env.Register,
				LegacyFingerprint: func(contract.Spec) string { return "" },
			})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() {
				h.stop()
				h.w.wg.Wait()
				_ = q.Close()
			})

			root := filepath.Join(t.TempDir(), "environments")
			cache := env.ProjectWheelCache(root)
			if err := os.MkdirAll(cache, 0700); err != nil {
				t.Fatal(err)
			}
			runner := run.New(run.Config{PrivateWheelCache: cache, PublicImages: env.PublicImageRoot(root)})
			w := h.w
			w.cfg.API, w.cfg.Runner, w.cfg.Node.CacheRoot = q, runner, filepath.Dir(root)
			w.mu.Lock()
			w.inventory.Sandbox = []string{"bwrap"}
			w.inventory.RAMBytes = 8 << 30
			w.mu.Unlock()
			w.cfg.Envs = forcedImageCopyEnvs{env.NewWithProjectWheels(root, w.cfg.Sweeper, runner,
				func(context.Context, string, contract.FileRef, string) error {
					return errors.New("the reused fixture should not download wheels")
				}, nil)}
			w.mu.Lock()
			w.isolatesBuilds = true
			w.mu.Unlock()
			w.setWheelViewsProven(true)

			spec := contract.Spec{Name: "copy-mount", Project: "fixture", Extension: "copy-mount@1"}
			if tc.check != "" {
				spec.ExtensionCheck = []byte(`{"work":"extension:copy-mount"}`)
				spec.WallTime = "30s"
			}
			lock := `lock-version = '1.0'
created-by = 'uv'
[[packages]]
name = 'fixture'
version = '1'
archive = {url = 'https://files.pythonhosted.org/fixture-1-py3-none-any.whl', hashes = {sha256 = '` + strings.Repeat("a", 64) + `'}}
`
			definition := `name: copy-mount
version: "1"
purpose: test
variants:
  - target: {os: linux, arch: amd64, platform: cpu}
    environments: {tools: {lock_file: pylock.toml, python: "3.12"}}
    execution: {main: {command: [/bin/sh, -c, 'exit 99'], environment: tools}}
`
			if tc.setup != "" {
				definition += fmt.Sprintf("    setup: [/bin/sh, -c, %q]\n", tc.setup)
			}
			if tc.check != "" {
				definition += fmt.Sprintf(`    check: [/bin/sh, -c, %q]
    baselines: {'extension:copy-mount': {input: fixture.txt, output: fixture.txt, measure: exact, native: n, variation: v}}
`, tc.check)
			}
			input := contract.Extension{Files: map[string][]byte{
				"extension.yaml": []byte(definition), "pylock.toml": []byte(lock), "fixture.txt": []byte("same\n"),
			}}
			if _, err := q.AddExtension(h.ctx, input); err != nil {
				t.Fatal(err)
			}
			x, err := q.Extension(h.ctx, spec.Extension)
			if err != nil {
				t.Fatal(err)
			}
			variants, err := env.Variants(spec, &x)
			if err != nil {
				t.Fatal(err)
			}
			key := variants[0].Environment.SelectImage().Key
			image := filepath.Join(env.PublicImageRoot(root), key)
			writeCopyTestFile(t, filepath.Join(image, ".myce-env.json"), fmt.Sprintf(`{"key":%q,"public":true,"isolated_build":true,"image_build_version":2,"wheel_records_checked":true}`, key), 0600)
			writeCopyTestFile(t, filepath.Join(image, "venv", "pyvenv.cfg"), "home = /usr/bin\n", 0600)
			writeCopyTestFile(t, filepath.Join(image, "venv", "bin", "python"), "", 0700)

			h.cycle()
			job, err := q.Submit(h.ctx, contract.SubmitRequest{Spec: spec})
			if err != nil {
				t.Fatal(err)
			}
			if err := q.Tick(h.ctx); err != nil {
				t.Fatal(err)
			}
			id := job.ID
			var settledReason string
			h.until(func() bool {
				var page contract.LedgerPage
				page, err = q.Ledger(h.ctx, id, 0, -1, 100)
				if err != nil {
					return true
				}
				for _, entry := range page.Entries {
					state := contract.JobState(entry.State)
					if entry.Attempt == 1 && (state == contract.StateQueued || state.Terminal()) {
						settledReason = entry.Reason
						return true
					}
				}
				return false
			}, false)
			if err != nil {
				t.Fatal(err)
			}
			job, err = q.Job(h.ctx, id)
			if err != nil {
				t.Fatal(err)
			}
			ready := w.cfg.Envs.Ready(contract.Inventory{})
			failedCheck := slices.ContainsFunc(ready, func(key string) bool { return strings.HasPrefix(key, "check_failed:") })
			if !tc.failBind {
				logs, err := q.Logs(h.ctx, id, 0)
				if err != nil {
					t.Fatal(err)
				}
				exited := slices.ContainsFunc(logs, func(log contract.Log) bool { return strings.Contains(log.Text, "exit 17") })
				if job.State != contract.StateFailed || job.DiagnosticCode != "qualification_failed" || !failedCheck || !exited {
					t.Fatalf("real check failure lost its verdict: state=%s diagnostic=%s ready=%v logs=%v", job.State, job.DiagnosticCode, ready, logs)
				}
				return
			}
			out, err := os.ReadFile(mountError)
			if err != nil || !strings.Contains(string(out), "bwrap:") || !strings.Contains(string(out), "/main: No such file or directory") {
				t.Fatalf("expected bubblewrap to fail on the copy bind: %s, %v", out, err)
			}
			if job.State != contract.StateQueued || job.ExecutionCause == nil ||
				job.ExecutionCause.Code != contract.CauseEnvironmentNotReady || job.Starts != 0 ||
				job.Losses != 0 || job.InfrastructureRetries != 0 || failedCheck || strings.Contains(settledReason, "launcher_failed") {
				t.Fatalf("copy mount failure: state=%s cause=%+v starts=%d losses=%d retries=%d ready=%v ledger=%q",
					job.State, job.ExecutionCause, job.Starts, job.Losses, job.InfrastructureRetries, ready, settledReason)
			}

			// Tick with the capability still withdrawn. The same job must
			// stay queued without a second grant.
			if err := q.Tick(h.ctx); err != nil {
				t.Fatal(err)
			}
			h.cycle()
			job, err = q.Job(h.ctx, id)
			if err != nil || job.State != contract.StateQueued || job.Attempt != 1 {
				t.Fatalf("job was granted while wheel views were unavailable: state=%s attempt=%d err=%v", job.State, job.Attempt, err)
			}

			// The worker tries again by itself. It takes the job only once a
			// copy attaches, without a restart and without advancing the clock.
			copies := w.cfg.Envs.(forcedImageCopyEnvs).Environments.(*env.Cache)
			w.wheelViewProbe = func(context.Context, string, func()) error { return nil }
			w.imageAttachProbe = func(ctx context.Context, views, root string) error {
				err := copies.ProbeImageAttachment(ctx, views, root)
				if errors.Is(err, contract.ErrPublicViewUnavailable) {
					return nil // this volume has no views, and every launch here is a forced copy
				}
				return err
			}
			w.refreshWheelViews(h.ctx)
			if inv := w.checkin().Inventory; inv != nil && inv.WheelImageViewFailure == "" {
				t.Fatal("the worker takes image jobs while a copy still can't attach")
			}
			if err := os.Remove(failBind); err != nil {
				t.Fatal(err)
			}
			w.refreshWheelViews(h.ctx)
			h.cycle()
			h.until(func() bool {
				if err := q.Tick(h.ctx); err != nil {
					t.Fatal(err)
				}
				job, err = q.Job(h.ctx, id)
				if err != nil {
					t.Fatal(err)
				}
				return job.Attempt == 2
			}, false)
		})
	}
}

func writeCopyTestFile(t *testing.T, path, data string, mode os.FileMode) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte(data), mode); err != nil {
		t.Fatal(err)
	}
}

type forcedImageCopyEnvs struct{ contract.Environments }

func (e forcedImageCopyEnvs) Prepare(ctx context.Context, req contract.EnvRequest) (contract.Activation, error) {
	req.ForceImageCopy = true
	return e.Environments.Prepare(ctx, req)
}

type isolatedImageFallbackRunner struct{ *fakeRunner }

func (isolatedImageFallbackRunner) IsolatesBuilds() bool { return true }

func TestUnusableCopyDirectoryWithdrawsWheelViews(t *testing.T) {
	h := newHarness(t)
	w := h.w
	w.cfg.Node.CacheRoot = t.TempDir()
	root := filepath.Join(w.cfg.Node.CacheRoot, "environments")
	w.cfg.Envs = forcedImageCopyEnvs{env.NewWithProjectWheels(root, nil, isolatedImageFallbackRunner{h.runner}, nil, nil)}
	key := strings.Repeat("a", 64)
	image := filepath.Join(env.PublicImageRoot(root), key)
	if err := os.MkdirAll(image, 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(image, ".myce-env.json"), fmt.Appendf(nil, `{"key":%q,"isolated_build":true,"image_build_version":2,"wheel_records_checked":true}`, key), 0600); err != nil {
		t.Fatal(err)
	}
	parent := filepath.Join(env.ProjectWheelCache(root), contract.ImageCopiesDir)
	if err := os.MkdirAll(filepath.Dir(parent), 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(parent, nil, 0600); err != nil {
		t.Fatal(err)
	}
	w.setWheelViewsProven(true)
	if inv := w.checkin().Inventory; inv == nil || !inv.WheelImages {
		t.Fatalf("initial inventory = %+v", inv)
	}
	h.api.push(contract.CheckinReply{Directives: []contract.Directive{start(ref1, func(l *contract.Launch) {
		l.WorkerData, l.CacheOnly = contract.WorkerDataEphemeral, true
		l.Variant.Environment = &contract.EnvironmentRecipe{Key: key, ImageKey: key, LockFile: "requirements.txt", Python: "3.12",
			Files: map[string][]byte{"requirements.txt": []byte("fixture==1 --hash=sha256:" + strings.Repeat("a", 64) + "\n")}}
	})}})
	h.cycle()
	h.until(h.phase(ref1, contract.PhaseRefused), false)
	h.cycle()
	r, _ := h.report(ref1)
	w.mu.Lock()
	inv := w.inventory
	w.mu.Unlock()
	if r.Cause == nil || r.Cause.Code != contract.CauseEnvironmentNotReady || r.Cause.Class != "host" ||
		r.Cause.Reason == "" || inv.WheelImages || inv.WheelImageViewFailure != r.Cause.Reason || h.runner.count() != 0 {
		t.Fatalf("copy location failure: cause = %+v, wheel views = %v, withdrawal = %q", r.Cause, inv.WheelImages, inv.WheelImageViewFailure)
	}
}

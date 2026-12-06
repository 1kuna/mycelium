package myce

import (
	"context"
	"errors"
	"fmt"
	"io"
	"maps"
	"os"
	"path/filepath"
	"runtime"
	"strings"

	"mycelium/internal/bytestore"
)

// RunLocalSmoke stages a frozen plain-command entry from local files, then
// runs the caller's command with the main environment on this CPU host.
func RunLocalSmoke(ctx context.Context, spec Spec, scratch, packageCache string, copyFile func(context.Context, string, FileRef, string) error, argv []string, out, errOut io.Writer) error {
	if err := lowerExecution(&spec); err != nil {
		return err
	}
	if spec.Environment.Name != "" || len(spec.Run.Sidecars) != 0 {
		return errors.New("local smoke requires a single command with an inline lock or installed tools")
	}
	work := filepath.Join(scratch, "work")
	if err := os.Mkdir(work, 0700); err != nil {
		return err
	}
	err := stageAttemptFiles(ctx, work, spec.PrepareSource, spec.Files, func(ctx context.Context, name string, ref FileRef, dest string) error {
		return copyFile(ctx, "files/"+name, ref, dest)
	})
	if err != nil {
		return err
	}

	// Keep login settings and fleet variables out of package tools and payloads.
	base := map[string]string{"PATH": os.Getenv("PATH"), "HOME": scratch, "TMPDIR": scratch}
	env := maps.Clone(base)
	var environment string
	if spec.Environment.LockFile != "" {
		recipes, err := snapshotInlineEnvironment(spec.Environment)
		if err != nil {
			return err
		}
		// Inline recipes share the same lock on every accelerator platform.
		platform := "cpu"
		if len(spec.Environment.Platforms) != 0 {
			platform = spec.Environment.Platforms[0]
		}
		recipe, ok := recipes[platform]
		if !ok {
			return errors.New("inline lock has no valid platform recipe")
		}
		if packageCache != "" {
			packageCache, err = filepath.Abs(packageCache)
			if err != nil {
				return err
			}
		}
		cache := EnvironmentCache{
			Root: filepath.Join(scratch, "environment"), buildBase: maps.Clone(base), packageCache: packageCache,
			Run: func(ctx context.Context, args []string, dir string, env []string, stdout, stderr io.Writer) error {
				return runRecordedCommand(ctx, args, dir, env, stdout,
					commandScope{StateDir: dir, Stderr: stderr, offline: true}, "build-state.json")
			},
		}
		cache.buildBase["UV_OFFLINE"] = "1"
		cache.buildBase["UV_PYTHON_DOWNLOADS"] = "never"
		cache.buildBase["PIXI_OFFLINE"] = "true"
		path, release, err := cache.Acquire(ctx, recipe)
		if err != nil {
			if log, openErr := os.Open(filepath.Join(cache.Root, recipe.Key+".build.log")); openErr == nil {
				_, _ = io.Copy(errOut, log)
				_ = log.Close()
			}
			return fmt.Errorf("prepare local locked environment: %w", err)
		}
		defer release()
		environment = path
	}
	target := ExecutionTarget{OS: runtime.GOOS, Arch: runtime.GOARCH, Platform: "cpu"}
	spec.Run.Command = argv
	spec.Run.Env = maps.Clone(spec.Run.Env)
	expandExecution(&spec, work, environment, target)
	if spec.Run.Workdir == "" {
		spec.Run.Workdir = work
	}
	rel, err := filepath.Rel(work, spec.Run.Workdir)
	if err != nil || !filepath.IsLocal(rel) {
		return errors.New("local smoke workdir must be inside the staged source")
	}
	maps.Copy(env, spec.Run.Env)
	for name, input := range spec.SharedInputs {
		cache := bytestore.BundleCache{
			Cache: bytestore.Cache{Dir: filepath.Join(scratch, "shared"), Now: RealClock{}.Now},
			Fetch: func(ctx context.Context, _ string, ref bytestore.Ref, dest string) error {
				return copyFile(ctx, "shared/"+name, FileRef(ref), dest)
			},
		}
		path, err := cache.PreparePrivate(ctx, jobFileBundle(nil, input, ""), name)
		if err != nil {
			return fmt.Errorf("shared input %q: %w", name, err)
		}
		env["MYCE_INPUT_"+strings.ToUpper(name)] = path
	}
	if environment != "" {
		bindEnvironment(env, environment)
		if spec.Run.Workdir == work {
			if err := linkNodeModules(work, environment); err != nil {
				return err
			}
		}
	}
	for k, v := range env {
		if !jobEnvironmentValueAllowed(k, v) {
			delete(env, k)
		}
	}
	// The worker writes the shared-input manifest too (#2770 review).
	if err := bindManagedInputs(work, Job{Spec: spec}, maps.Clone(env), env); err != nil {
		return err
	}
	jobCPUEnvironment(env, nil, spec.Needs.CPUCores)
	if timeout := spec.wallTimeDuration(); timeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, timeout)
		defer cancel()
	}
	err = runRecordedCommand(ctx, spec.Run.Command, spec.Run.Workdir, environmentList(env), out, commandScope{StateDir: scratch, Stderr: errOut, offline: true}, "smoke-state.json")
	if ctx.Err() != nil {
		return ctx.Err()
	}
	return err
}

package worker

import (
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/env"
	"mycelium/v7/localfs"
)

const optionalNodeTimeout = 5 * time.Minute

func (w *worker) prepareOptionalNode(a *attempt, e contract.Environment, base contract.Activation) (act contract.Activation, err error) {
	r := contract.EnvironmentRecipe{Backend: e.Backend, LockFile: e.LockFile, Files: e.Files}
	if !r.NeedsNodePackageLocks() || !nodeRecipePath(r.LockFile) || env.NodeBackend(r.LockFile) != r.Backend {
		return act, errors.New("invalid package lock")
	}
	for name := range r.Files {
		if !nodeRecipePath(name) {
			return act, errors.New("invalid package setup file path")
		}
	}
	if err := contract.ValidationErrors(env.LockFindings(r)...); err != nil {
		return act, err
	}
	budget := optionalNodeTimeout
	if a.launch.StartBy != nil {
		budget = min(budget, a.launch.StartBy.Sub(w.clock.Now())-10*time.Second)
	}
	if budget <= 0 {
		return act, errors.New("the command's start window is closing")
	}
	ctx, cancel := context.WithTimeout(a.launchCtx, budget)
	defer cancel()
	root := privateNodeRoot(a.dirs)
	var cleanup *env.BuildCleanupPending
	defer func() {
		if err != nil && !errors.As(err, &cleanup) {
			_ = localfs.RemoveTree(root)
		}
	}()
	req := contract.EnvRequest{
		Recipe: r, Target: a.launch.Variant.Target, PrivateRoot: root, AttemptOnly: true,
		BuildPath: base.Env["PATH"], Logs: io.Discard, PrivateOutput: a.launch.Logs == "none", SharedHost: w.sharedHost(a),
		OOMScoreAdj: a.launch.OOMScoreAdj, Share: contract.Share(a.launch.Class, a.launch.Priority),
		PrepareStep: func(step *contract.ProcessSpec) func() {
			step.Record = func(contract.Custody) error { return w.admitStart(a) }
			step.MemoryLimit = a.launch.MemoryLimit
			step.ReadRoots = withRoot(step.ReadRoots, base.Dir)
			step.ExecRoots = withRoot(step.ExecRoots, base.Dir)
			return w.trackSupervisor(a, step)
		},
	}
	act, err = w.cfg.Envs.Prepare(ctx, req)
	if ctx.Err() != nil && !errors.As(err, &cleanup) {
		return act, ctx.Err()
	}
	if err == nil {
		err = placeNodeModules(ctx, a.dirs, r, &act)
	}
	return act, err
}

func privateNodeRoot(d contract.AttemptDirs) string {
	return filepath.Join(d.Scratch, "node-environment")
}

func usesPrivateNode(l *contract.Launch) bool {
	return l.OptionalNode != nil || l.Variant.Environment.NeedsNodePackageLocks()
}

func nodeRecipePath(name string) bool {
	return name != "." && fs.ValidPath(name) && filepath.IsLocal(name) && !strings.ContainsAny(name, `\:`)
}

func nodePreparationReason(err error) string {
	_, tail := env.InstallerEvidence(err)
	reason := err.Error()
	for _, line := range strings.Split(tail, "\n") {
		lower := strings.ToLower(line)
		if strings.Contains(lower, "error") || strings.Contains(lower, "err_") || strings.Contains(lower, "yn00") {
			reason = line
			break
		}
	}
	reason = strings.Join(strings.Fields(reason), " ")
	runes := []rune(reason)
	return string(runes[:min(320, len(runes))])
}

// Move the manager's private layout to the same relative paths in the
// checkout, where workspace links reach the submitted package source.
func placeNodeModules(ctx context.Context, dirs contract.AttemptDirs, r contract.EnvironmentRecipe, act *contract.Activation) (err error) {
	projectDir := filepath.Dir(filepath.FromSlash(r.LockFile))
	root, err := os.OpenRoot(dirs.Root)
	if err != nil {
		return err
	}
	defer root.Close()
	cache, err := filepath.Rel(dirs.Root, act.Dir)
	if err != nil || !filepath.IsLocal(cache) {
		return errors.New("package layout is outside the attempt")
	}
	project, err := filepath.Rel(dirs.Root, filepath.Join(dirs.Work, projectDir))
	if err != nil || !filepath.IsLocal(project) || !filepath.IsLocal(projectDir) {
		return errors.New("package project is outside the checkout")
	}
	layout := []string{"node_modules"}
	for _, name := range slices.Sorted(maps.Keys(r.Files)) {
		if name != "package.json" && filepath.Base(name) == "package.json" {
			layout = append(layout, filepath.Join(filepath.Dir(name), "node_modules"))
		}
	}
	if r.Backend == "yarn" {
		layout = append(layout, ".yarn/install-state.gz")
	}
	var moved []string
	var madeYarnDir bool
	defer func() {
		if err != nil {
			for _, name := range slices.Backward(moved) {
				_ = root.Rename(filepath.Join(project, name), filepath.Join(cache, name))
			}
			if madeYarnDir {
				_ = root.Remove(filepath.Join(project, ".yarn"))
			}
		}
	}()
	for _, name := range layout {
		if err := ctx.Err(); err != nil {
			return err
		}
		from, to := filepath.Join(cache, name), filepath.Join(project, name)
		info, err := root.Lstat(from)
		if name != "node_modules" && errors.Is(err, fs.ErrNotExist) {
			continue
		}
		if err != nil {
			return err
		}
		for dir := filepath.Dir(to); dir != "."; dir = filepath.Dir(dir) {
			parent, err := root.Lstat(dir)
			if name == ".yarn/install-state.gz" && dir == filepath.Dir(to) && errors.Is(err, fs.ErrNotExist) {
				continue
			}
			if err != nil {
				return err
			}
			if !parent.IsDir() {
				return fmt.Errorf("workspace path %s is not a directory", dir)
			}
		}
		if _, err := root.Lstat(to); !errors.Is(err, fs.ErrNotExist) {
			return fmt.Errorf("workspace already has %s", name)
		}
		if info.Mode().IsRegular() && name == ".yarn/install-state.gz" {
			err = root.Mkdir(filepath.Dir(to), 0o755)
			if err != nil && !errors.Is(err, fs.ErrExist) {
				return err
			}
			madeYarnDir = err == nil
		} else if !info.IsDir() {
			return fmt.Errorf("expected a package directory at %s", name)
		}
		if err := root.Rename(from, to); err != nil {
			return err
		}
		moved = append(moved, name)
	}
	if act.Env == nil {
		act.Env = make(map[string]string)
	}
	modules := filepath.Join(dirs.Root, project, "node_modules")
	act.Env["PATH"] = strings.ReplaceAll(act.Env["PATH"], filepath.Join(act.Dir, "node_modules", ".bin"), filepath.Join(modules, ".bin"))
	act.Env["NODE_PATH"] = modules
	if r.Backend == "pnpm" {
		act.Env["npm_config_store_dir"] = filepath.Join(privateNodeRoot(dirs), "downloads", "pnpm")
	}
	return nil
}

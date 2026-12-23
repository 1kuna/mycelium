package dev

import (
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	goruntime "runtime"
	"slices"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/env"
	"mycelium/v7/files"
	"mycelium/v7/localfs"
	"mycelium/v7/runtime"
)

// PrepareUnit is the systemd user unit a Linux preparation runs in. Its
// name admits one at a time.
const PrepareUnit = "myce-prepare.service"

// PrepareConfig describes a preparation beside the installed worker.
type PrepareConfig struct {
	Node   contract.NodeConfig // the installed worker's
	Unit   string              // Linux: the unit this process already runs in
	Args   []string            // Linux: this command's arguments, to run it again in that unit
	Prober func(contract.NodeConfig) contract.Prober
	Call   func(ctx context.Context, method, path string, in, out any) error
	Out    io.Writer // one line per environment
	Logs   io.Writer

	Adopted bool // only check that the worker's own cache has every environment
	Discard bool // only remove what an abandoned preparation left
}

// Prepare builds every environment the named extensions use on this machine
// under this release's keys, while an older worker keeps running. The next
// worker to start moves them into its cache. It prints one line for each
// environment, once all of them are present with the files they were built with.
func Prepare(ctx context.Context, cfg PrepareConfig, extensions []string) error {
	n := cfg.Node
	if goruntime.GOOS == "linux" && n.Slice != "" {
		if cfg.Unit == "" {
			return prepareInUnit(ctx, cfg)
		}
		n.Slice = runtime.WorkerSlice(cfg.Unit)
	}
	prober := cfg.Prober(n)
	inv, err := prober.Inventory(ctx)
	if err != nil {
		return err
	}
	inv.IsolatedEnvironmentBuilds, inv.TargetedIsolatedStaging = "ready", true
	var recipes []contract.EnvironmentRecipe
	for _, name := range extensions {
		found, err := extensionRecipes(ctx, cfg, inv, name)
		if err != nil {
			return fmt.Errorf("%s: %w", name, err)
		}
		for _, r := range found {
			if !slices.ContainsFunc(recipes, func(o contract.EnvironmentRecipe) bool { return o.Key == r.Key }) {
				recipes = append(recipes, r)
			}
		}
	}

	live := filepath.Join(n.CacheRoot, "environments")
	prepared := env.PreparedRoot(live)
	if cfg.Adopted {
		for env.PreparedUnchecked(live) {
			lock, err := env.LockPrepared(live)
			if err == nil {
				lock.Close()
				if env.PreparedUnchecked(live) {
					return errors.New("no worker is checking the environments it took over. Its log says why")
				}
			} else if !localfs.LockBusy(err) {
				return err
			}
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(time.Second):
			}
		}
		var failures error
		for _, r := range recipes {
			if dir, bytes, err := env.FindImage(live, r); err == nil {
				reportImage(cfg.Out, r, dir, bytes, "in the worker's cache")
			} else if _, _, err := env.FindImage(prepared, r); err == nil {
				failures = errors.Join(failures, fmt.Errorf("environment %s is prepared but waiting: a running job still uses a damaged copy, or the worker's log says why. It moves in when a job next needs it", r.Key))
			} else {
				failures = errors.Join(failures, fmt.Errorf("environment %s is not in the worker's cache, so its next job builds it. The worker's log says why", r.Key))
			}
		}
		return failures
	}
	lock, err := env.LockPrepared(live)
	if err != nil {
		if localfs.LockBusy(err) {
			return errors.New("another preparation, or a worker still taking over the last one, holds the prepared environments")
		}
		return err
	}
	defer lock.Close()
	home, _ := os.UserHomeDir()
	hidden, credentials := hiddenPaths(home, n)
	runner := runtime.New(runtime.Config{StateRoot: n.StateRoot, Installed: !n.Personal, Slice: n.Slice,
		Hide: hidden, Credentials: credentials, BuildDataRoot: n.CacheRoot,
		PublicImages: env.PublicImageRoot(prepared), PrivateWheelCache: env.ProjectWheelCache(prepared), EnvironmentCache: prepared,
		EnvironmentEntryParents: env.EnvironmentEntryParents(prepared)})
	sweep := files.NewSweeper(files.LentBytes(n.StorageGB))
	cache := env.NewPrepared(live, sweep, runner)
	if err := cache.RecoverBuilds(ctx); err != nil {
		return err
	}
	if cfg.Discard {
		return os.RemoveAll(prepared)
	}

	type image struct {
		dir   string
		bytes uint64
	}
	built, held := map[string]time.Duration{}, map[string]bool{}
	for {
		// A build can take many minutes, and the running worker can evict an
		// image from its own cache meanwhile. Finish on a pass that finds all.
		found := make([]image, len(recipes))
		var missing []contract.EnvironmentRecipe
		for i, r := range recipes {
			dir, bytes, err := env.CheckImage(ctx, live, r)
			if env.DamagedImage(err) {
				fmt.Fprintf(cfg.Logs, "environment %s: replacing the worker's copy: %v\n", r.Key, err)
				if err := env.RecordDamaged(live, dir); err != nil {
					return err
				}
			} else if err == nil {
				if err := env.ForgetDamaged(live, r.Key); err != nil {
					return err
				}
			}
			if err != nil {
				// Hold it first, so that no build here evicts it.
				if !held[r.Key] {
					_, miss := cache.Prepare(ctx, contract.EnvRequest{Recipe: r, CacheOnly: true})
					held[r.Key] = miss == nil
				}
				dir, bytes, err = env.CheckImage(ctx, prepared, r)
			}
			switch {
			case err == nil:
				found[i] = image{dir, bytes}
				continue
			case built[r.Key] != 0:
				return fmt.Errorf("environment %s was built but is no longer usable: %w", r.Key, err)
			case env.DamagedImage(err):
				fmt.Fprintf(cfg.Logs, "environment %s: building it again: %v\n", r.Key, err)
				if held[r.Key] {
					cache.Release(r.Key)
					held[r.Key] = false
				}
				if err := os.RemoveAll(dir); err != nil {
					return err
				}
			case !errors.Is(err, fs.ErrNotExist):
				return fmt.Errorf("environment %s: %w", r.Key, err)
			}
			if !r.IsolatedImage() {
				return fmt.Errorf("environment %s (%s) has no movable image, so only the running worker can build it", r.Key, r.LockFile)
			}
			missing = append(missing, r)
		}
		if len(missing) == 0 {
			for i, r := range recipes {
				how := "already present"
				if d := built[r.Key]; d != 0 {
					how = "built in " + d.Round(time.Second).String()
				}
				reportImage(cfg.Out, r, found[i].dir, found[i].bytes, how)
			}
			return nil
		}
		for _, r := range missing {
			start := time.Now()
			if err := buildImage(ctx, cfg, prober, cache, sweep, prepared, r); err != nil {
				return fmt.Errorf("environment %s: %w", r.Key, err)
			}
			built[r.Key], held[r.Key] = max(1, time.Since(start)), true
		}
	}
}

// buildImage builds one image and keeps it held.
func buildImage(ctx context.Context, cfg PrepareConfig, prober contract.Prober, cache contract.Environments, sweep contract.Sweeper, prepared string, r contract.EnvironmentRecipe) error {
	for {
		ram, err := preparationRAM(ctx, prober)
		if err != nil {
			return err
		}
		promised, err := promisedDisk(ctx, cfg)
		if err != nil {
			return err
		}
		hold, err := sweep.Reserve(ctx, contract.DiskWrite{Path: filepath.Join(prepared, "promised"), Bytes: promised, NoEvict: true})
		if err != nil {
			return fmt.Errorf("the running worker still has %.1f GiB to write: %w", float64(promised)/(1<<30), err)
		}
		_, err = cache.Prepare(ctx, contract.EnvRequest{Recipe: r, BackgroundRAM: ram, OOMScoreAdj: 1000, Logs: cfg.Logs})
		hold.Release()
		var failure *contract.CauseError
		if errors.As(err, &failure) && failure.Cause.BuildDiskReservationGrew() {
			continue // the next pass reserves what this one learned it needs
		}
		return err
	}
}

// promisedDisk is what the running worker has admitted to the cache volume
// and not written yet. Free space alone doesn't show it.
func promisedDisk(ctx context.Context, cfg PrepareConfig) (uint64, error) {
	var status struct {
		Machines []struct {
			ID     string          `json:"id"`
			Sample contract.Sample `json:"sample"`
		} `json:"machines"`
	}
	if err := cfg.Call(ctx, http.MethodGet, "/api/status?sections=machines", nil, &status); err != nil {
		return 0, err
	}
	var bytes uint64
	for _, m := range status.Machines {
		for _, v := range m.Sample.Disk {
			for _, w := range v.Writes {
				if m.ID == cfg.Node.Host && v.CacheRoot {
					bytes = contract.AddBytes(bytes, w.Remaining)
				}
			}
		}
	}
	return bytes, nil
}

func reportImage(out io.Writer, r contract.EnvironmentRecipe, dir string, bytes uint64, how string) {
	fmt.Fprintf(out, "%s ready, %.2f GiB, %s: %s\n", r.Key, float64(bytes)/(1<<30), how, dir)
}

// extensionRecipes compiles the extension as this release's queue will and
// returns the recipes of each variant this machine can run.
func extensionRecipes(ctx context.Context, cfg PrepareConfig, inv contract.Inventory, name string) ([]contract.EnvironmentRecipe, error) {
	var stored contract.Extension
	if err := cfg.Call(ctx, http.MethodGet, "/api/extensions/"+url.PathEscape(name), nil, &stored); err != nil {
		return nil, err
	}
	x, err := env.Register(stored)
	if err != nil {
		return nil, err
	}
	variants, err := env.Variants(contract.Spec{Project: contract.ExtensionCheckProject, Extension: x.Name + "@" + x.Version}, &x)
	if err != nil {
		return nil, err
	}
	var out []contract.EnvironmentRecipe
	runs := false
	for _, v := range variants {
		if _, ok := inv.Lane(v.Target); !ok {
			continue
		}
		runs = true
		v = v.ForInventory(inv)
		if v.Environment != nil {
			out = append(out, *v.Environment)
		}
		out = append(out, v.SidecarEnvironments...)
	}
	if !runs {
		return nil, errors.New("no variant runs on this machine")
	}
	return out, nil
}

// preparationRAM leaves the owner's reserve and everything in use alone.
func preparationRAM(ctx context.Context, prober contract.Prober) (uint64, error) {
	s, err := prober.Sample(ctx, nil, func(contract.Sample) {})
	if err != nil {
		return 0, err
	}
	for _, p := range s.Pools {
		if p.Name == "ram" && p.FreeBytes > p.ReserveBytes && !p.BlocksStart() {
			return p.FreeBytes - p.ReserveBytes, nil
		}
	}
	return 0, errors.New("running work leaves no memory for a build; run this again later")
}

// prepareInUnit runs this command again in its own transient unit. Only a
// process in a delegated cgroup can limit a build's memory, and the
// installed worker's cgroup is not ours to use.
func prepareInUnit(ctx context.Context, cfg PrepareConfig) error {
	exe, err := os.Executable()
	if err != nil {
		return err
	}
	args := []string{"--user", "--wait", "--pipe", "--collect", "--quiet", "--unit=" + PrepareUnit,
		"--property=Delegate=memory cpu io", "--property=DelegateSubgroup=worker",
		"--property=CPUWeight=1", "--property=IOWeight=1", "--property=OOMScoreAdjust=1000"}
	if cfg.Node.Path != "" {
		args = append(args, "--setenv=PATH="+cfg.Node.Path)
	}
	args = append(args, "--", exe, "prepare", "--unit", PrepareUnit)
	cmd := exec.CommandContext(ctx, "systemd-run", append(args, cfg.Args...)...)
	cmd.Stdout, cmd.Stderr = cfg.Out, cfg.Logs
	cmd.Cancel = func() error { return exec.Command("systemctl", "--user", "stop", PrepareUnit).Run() }
	return cmd.Run()
}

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
}

// Prepare builds every environment the named extensions use on this machine
// under this release's keys, while an older worker keeps running. The next
// worker to start moves them into its cache. Each line it prints is an
// environment that is present and whose installed files passed their check.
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
	lock, err := env.LockPrepared(live)
	if err != nil {
		if localfs.LockBusy(err) {
			return errors.New("another preparation or a starting worker holds the prepared environments")
		}
		return err
	}
	defer lock.Close()
	prepared := env.PreparedRoot(live)
	var missing []contract.EnvironmentRecipe
	for _, r := range recipes {
		if ok, err := reportImage(ctx, cfg.Out, r, 0, live, prepared); err != nil {
			return err
		} else if !ok {
			missing = append(missing, r)
		}
	}
	if len(missing) == 0 {
		return nil
	}
	for _, r := range missing {
		if !r.IsolatedImage() {
			return fmt.Errorf("environment %s (%s) has no movable image, so only the running worker can build it", r.Key, r.LockFile)
		}
	}
	home, _ := os.UserHomeDir()
	hidden, credentials := hiddenPaths(home, n)
	runner := runtime.New(runtime.Config{StateRoot: n.StateRoot, Installed: !n.Personal, Slice: n.Slice,
		Hide: hidden, Credentials: credentials, BuildDataRoot: n.CacheRoot,
		PublicImages: env.PublicImageRoot(prepared), PrivateWheelCache: env.ProjectWheelCache(prepared), EnvironmentCache: prepared,
		EnvironmentEntryParents: env.EnvironmentEntryParents(prepared)})
	cache := env.NewWithProjectWheels(prepared, files.NewSweeper(files.LentBytes(n.StorageGB)), runner, nil, nil)
	if err := cache.RecoverBuilds(ctx); err != nil {
		return err
	}
	for _, r := range missing {
		start := time.Now()
		for {
			ram, err := preparationRAM(ctx, prober)
			if err != nil {
				return err
			}
			// Keep each finished image held, so a later build can't evict it.
			_, err = cache.Prepare(ctx, contract.EnvRequest{Recipe: r, BackgroundRAM: ram, OOMScoreAdj: 1000, Logs: cfg.Logs})
			var failure *contract.CauseError
			if errors.As(err, &failure) && failure.Cause.BuildDiskReservationGrew() {
				continue // the next pass reserves what this one learned it needs
			}
			if err != nil {
				return fmt.Errorf("environment %s: %w", r.Key, err)
			}
			break
		}
		if ok, err := reportImage(ctx, cfg.Out, r, time.Since(start), prepared); err != nil {
			return err
		} else if !ok {
			return fmt.Errorf("environment %s was built but is not in the cache", r.Key)
		}
	}
	return nil
}

func reportImage(ctx context.Context, out io.Writer, r contract.EnvironmentRecipe, built time.Duration, roots ...string) (bool, error) {
	for _, root := range roots {
		bytes, err := env.CheckImage(ctx, root, r)
		if errors.Is(err, fs.ErrNotExist) {
			continue
		}
		if err != nil {
			return false, err
		}
		how := "already present"
		if built > 0 {
			how = "built in " + built.Round(time.Second).String()
		}
		_, err = fmt.Fprintf(out, "%s ready, %.2f GiB, %s\n", r.Key, float64(bytes)/(1<<30), how)
		return true, err
	}
	return false, nil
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

package main

import (
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"time"

	"mycelium/v7/dev"
	"mycelium/v7/install"
	"mycelium/v7/runtime"
	"mycelium/v7/wsl"
)

func platformCommand(args []string, in io.Reader, out io.Writer) (bool, error) {
	if len(args) == 0 || args[0] != install.WindowsPersonalCommand {
		return false, nil
	}
	if len(args) == 2 && args[1] == "run" {
		config, err := install.WindowsConfig()
		if err != nil {
			return true, err
		}
		return true, workerRole([]string{"--config", config})
	}
	return true, install.WindowsPersonal(context.Background(), args[1:], in, out)
}

func runPlatformWorker(ctx context.Context, cfg dev.WorkerConfig) (err error) {
	n := cfg.Node
	if !n.PersonalApp || !strings.HasPrefix(n.WSLDistro, "Mycelium-") {
		return errors.New("Windows workers need the personal app's dedicated WSL distro")
	}
	lending, err := install.OpenWindowsLending()
	if err != nil {
		return err
	}
	defer lending.Close()
	if lending.Node.Host != n.Host || lending.Node.StateRoot != n.StateRoot || lending.Node.WSLDistro != n.WSLDistro {
		return errors.New("worker settings changed before starting; switch On again")
	}
	defer func() { err = errors.Join(err, lending.Finish()) }()
	if err := os.MkdirAll(n.StateRoot, 0o700); err != nil {
		return err
	}
	if n.CacheRoot != filepath.Join(n.StateRoot, "cache") {
		return errors.New("the Windows worker's cache must be inside its data root")
	}
	ready, cancel := context.WithTimeout(ctx, 45*time.Second)
	guest, err := wsl.Open(ready, ctx, n.WSLDistro, n.StateRoot)
	cancel()
	if err != nil {
		return err
	}
	defer guest.Close()
	cfg.Upgrade = nil // Windows binaries are upgraded by the installer while Off.
	cfg.Runner = &wsl.Runner{Native: runtime.New(runtime.Config{}), Guest: guest}
	cfg.Prober = wsl.Probe{Prober: cfg.Prober, Guest: guest}
	return dev.RunWorker(ctx, cfg)
}

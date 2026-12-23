package main

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"mycelium/v7/dev"
	"mycelium/v7/install"
	"mycelium/v7/runtime"
	"mycelium/v7/winaccount"
	"mycelium/v7/worker"
	"mycelium/v7/wsl"
)

func platformCommand(args []string, in io.Reader, out io.Writer) (bool, error) {
	if len(args) == 0 || args[0] != install.WindowsPersonalCommand {
		return false, nil
	}
	if len(args) == 4 && args[1] == "runner-install" {
		return true, winaccount.Install(args[2], args[3])
	}
	if len(args) == 3 && args[1] == "runner-rollback" {
		return true, winaccount.Remove(args[2])
	}
	if len(args) == 2 && args[1] == "runner-remove" {
		return true, winaccount.Remove("")
	}
	if len(args) == 2 && args[1] == "remove-retired-host-bridge" {
		return true, install.RemoveRetiredHostBridge()
	}
	if len(args) >= 2 && args[1] == "qualify" {
		return true, windowsQualification(out, len(args) == 3 && args[2] == "--retry")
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
	defer func() { err = errors.Join(err, lending.Finish(err)) }()
	if err := os.MkdirAll(n.StateRoot, 0o700); err != nil {
		return err
	}
	if n.CacheRoot != filepath.Join(n.StateRoot, "cache") {
		return errors.New("the Windows worker's cache must be inside its data root")
	}
	// After an MSI upgrade refresh the guest when Off is fully settled.
	// A restart with outstanding custody first reconnects to its bridge.
	if worker.CheckStorageIdle(n.StateRoot) == nil {
		refresh, cancel := context.WithTimeout(ctx, 45*time.Second)
		err := refreshWindowsGuest(refresh, n.WSLDistro)
		cancel()
		if err != nil {
			return err
		}
	}
	ready, cancel := context.WithTimeout(ctx, 45*time.Second)
	guest, err := wsl.Open(ready, ctx, n.WSLDistro, n.StateRoot)
	cancel()
	if err != nil {
		return err
	}
	defer guest.Close()
	cfg.Upgrade = nil // Windows binaries are upgraded by the installer while Off.
	cfg.Runner = &wsl.Runner{Native: runtime.New(runtime.Config{StateRoot: n.StateRoot}), Guest: guest, Clock: cfg.Clock}
	cfg.Prober = &wsl.Probe{Prober: cfg.Prober, Guest: guest}
	cfg.Bound = func() { fmt.Println("ready") }
	return dev.RunWorker(ctx, cfg)
}

func refreshWindowsGuest(ctx context.Context, distro string) error {
	exe, err := os.Executable()
	if err != nil {
		return err
	}
	return wsl.RefreshRuntime(ctx, distro, filepath.Join(filepath.Dir(exe), "myce-linux-amd64"))
}

func ownerSwitch() <-chan os.Signal { return windowsSwitch(os.Stdin) }

// windowsSwitch reads the tray app's pipe. Each line is one press of its
// switch: Off, then Stop now. A tray that quits or crashes closes the pipe,
// which is Off too.
func windowsSwitch(in io.Reader) <-chan os.Signal {
	off := make(chan os.Signal, 2)
	go func() {
		pressed := false
		for lines := bufio.NewScanner(in); lines.Scan(); pressed = true {
			off <- syscall.SIGTERM
		}
		if !pressed {
			off <- syscall.SIGTERM
		}
	}()
	return off
}

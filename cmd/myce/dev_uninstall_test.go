package main

import (
	"context"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"mycelium/internal/myce"
)

func TestDevUninstall(t *testing.T) {
	binary := devTestBinary(t)
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	cmd := exec.CommandContext(ctx, binary, "dev", "--", os.Args[0], "-test.run=^TestDevUninstallJourney$")
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("dev uninstall journey: %v\n%s", err, out)
	}
}

func TestDevUninstallJourney(t *testing.T) {
	devRoot := os.Getenv("MYCE_DEV_SESSION_ROOT")
	if devRoot == "" {
		t.Skip("run by TestDevUninstall inside its temporary dev queue")
	}
	home := t.TempDir()
	address, token := os.Getenv("MYCE_QUEUE"), os.Getenv("MYCE_TOKEN")
	client := myce.Client{URL: address, Token: token}
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	const name = "install-fixture"
	c, err := myce.PlanInstall("worker", home, "", home, address, name, myce.Detection{
		OS: "linux", Arch: "amd64", Platform: "fake", MemoryMode: "fixed", MemoryGB: 2,
	})
	if err != nil {
		t.Fatal(err)
	}
	c.HostID, c.AllowDeviceless, c.Heartbeat = name, true, 10*time.Millisecond
	c.NAS, c.Checkpoints, c.ModelRoot, c.EnvironmentRoot = "", "", "", ""
	workerDone := make(chan error, 1)
	var stopped bool
	manager := func(ctx context.Context, command string, args ...string) ([]byte, error) {
		if command != "systemctl" {
			return nil, errors.New("unexpected command in simulated service manager")
		}
		if slices.Equal(args, []string{"--user", "disable", "--now", filepath.Base(c.Service)}) {
			select {
			case err := <-workerDone:
				stopped = true
				return nil, err
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		}
		if len(args) == 3 && args[1] == "show" {
			return []byte("FragmentPath=" + c.Service + "\nActiveState=active\n"), nil
		}
		return nil, nil
	}
	if err := myce.Install(ctx, c, os.Args[0], token, manager); err != nil {
		t.Fatal(err)
	}
	worker := myce.Worker{Client: client, StateDir: c.State, Interval: c.Heartbeat, FixedAcceleratorMemory: true,
		Machine: myce.Machine{ID: c.Name, HostID: c.HostID, GPU: "fake", Device: "0", FreeMemoryGB: 2}}
	go func() { workerDone <- worker.Run(ctx) }()
	t.Cleanup(func() {
		cancel()
		if !stopped {
			if err := <-workerDone; err != nil {
				t.Error(err)
			}
		}
	})
	// Use ordinary status on the dev queue to prove the installed worker
	// joined before the command removes it.
	read := func() myce.Snapshot {
		t.Helper()
		out, err := status(ctx, client)
		if err != nil {
			t.Fatal(err)
		}
		return out
	}
	hasWorker := func(out myce.Snapshot) bool {
		return slices.ContainsFunc(out.Machines, func(m *myce.Machine) bool { return m.ID == name })
	}
	for !hasWorker(read()) {
		select {
		case <-ctx.Done():
			t.Fatal("installed worker did not join the dev queue")
		case <-time.After(c.Heartbeat):
		}
	}
	probe := myce.MachineProbe{OS: c.Detection.OS, Arch: c.Detection.Arch, Command: manager}
	if err := setupCommandWithProbe([]string{"uninstall", "--config", c.Config}, probe, home); err != nil {
		t.Fatal(err)
	}
	snapshot := read()
	if hasWorker(snapshot) || snapshot.HostStates[name] != "" || !stopped {
		t.Fatalf("uninstall did not stop and retire the installed worker: hosts=%v stopped=%v", snapshot.HostStates, stopped)
	}
	for _, path := range []string{c.Service, c.State, c.Credentials} {
		if _, err := os.Lstat(path); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("%s remained after uninstall: %v", filepath.Base(path), err)
		}
	}
	trash := filepath.Join(filepath.Dir(filepath.Dir(c.Config)), ".Trash")
	entries, err := os.ReadDir(trash)
	if err != nil {
		t.Fatal(err)
	}
	if !slices.ContainsFunc(entries, func(e os.DirEntry) bool {
		if !e.IsDir() || !strings.HasSuffix(e.Name(), "-worker") {
			return false
		}
		archive := filepath.Join(trash, e.Name())
		_, stateErr := os.Stat(filepath.Join(archive, filepath.Base(c.State), "state.json"))
		_, credErr := os.Lstat(filepath.Join(archive, filepath.Base(c.Credentials)))
		return stateErr == nil && errors.Is(credErr, os.ErrNotExist)
	}) {
		t.Fatal("worker spool was not archived without its installed credential")
	}
}

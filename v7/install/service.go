package install

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"

	"mycelium/v7/client"
	"mycelium/v7/contract"
)

func workerUnitCmd(ctx context.Context, l Layout, dry bool, stdout io.Writer) error {
	if !dry {
		unlock, err := (Setup{Layout: l}).lockWorkerInstall()
		if err != nil {
			return err
		}
		defer unlock()
	}
	n, err := client.ReadInstalled(l.Config())
	if err != nil {
		return err
	}
	s := Setup{Layout: l, Node: n, priorSlice: n.Slice}
	if dry {
		_, err := io.WriteString(stdout, s.UnitText())
		return err
	}
	if err := s.checkWorkerIdle(ctx); err != nil {
		return err
	}
	if _, err := os.Stat(l.Binary()); err != nil {
		return err
	}
	return s.applyUnit(ctx)
}

// WorkerService reconciles the supported live change before the runner adopts
// attempts or starts new ones. Local unit overrides stay in operator custody.
func WorkerService(ctx context.Context, n contract.NodeConfig, config, exe string) string {
	l, err := localLayout("", "worker")
	if err != nil || config != l.Config() || exe != l.Binary() {
		return "unmanaged"
	}
	s := Setup{Layout: l, Node: n}
	status, err := s.workerService(ctx, installProbe, os.Getenv("INVOCATION_ID"))
	if err != nil {
		log.Printf("worker: %s: %v", status, err)
	}
	return status
}

const delegateChange = "pending: Delegate=memory cpu -> Delegate=memory cpu io"

func (s Setup) workerService(ctx context.Context, probe workerProbe, invocation string) (string, error) {
	want := s.UnitText()
	old := strings.Replace(want, "Delegate=memory cpu io\n", "Delegate=memory cpu\n", 1)
	read := func() (string, error) {
		got, err := os.ReadFile(s.Unit())
		return string(got), err
	}
	got, err := read()
	if err != nil {
		return "unknown: unit unreadable", err
	}
	if got != want && (s.OS != "linux" || got != old) {
		return "pending: local unit differs from generated unit", nil
	}
	if s.OS != "linux" {
		return "current", nil
	}
	if invocation == "" {
		return "unmanaged", nil
	}
	unlock, err := s.lockWorkerInstall()
	if err != nil {
		return delegateChange, err
	}
	defer unlock()
	if current, err := read(); err != nil || current != got {
		return delegateChange, errors.New("worker unit changed during update")
	}
	unit := filepath.Base(s.Unit())
	show := func() (map[string]string, error) {
		out, err := probe.output(ctx, "systemctl", "--user", "show",
			"--property=MainPID,FragmentPath,ControlGroup,NeedDaemonReload,DelegateControllers", unit)
		if err != nil {
			return nil, err
		}
		props := make(map[string]string)
		for _, line := range strings.Split(string(out), "\n") {
			if key, value, ok := strings.Cut(line, "="); ok {
				props[key] = value
			}
		}
		group := props["ControlGroup"]
		if props["MainPID"] != fmt.Sprint(os.Getpid()) || props["FragmentPath"] != s.Unit() ||
			!filepath.IsAbs(group) || filepath.Clean(group) != group || filepath.Base(group) != unit {
			return nil, errors.New("service manager does not own this worker and unit")
		}
		return props, nil
	}
	before, err := show()
	if err != nil {
		return delegateChange, err
	}
	group := filepath.Join(probe.cgroups, before["ControlGroup"])
	if s.Node.Slice != group {
		return "pending: worker uses another cgroup", nil
	}
	ctl := func(file string) bool {
		data, err := os.ReadFile(filepath.Join(group, file))
		return err == nil && slices.Contains(strings.Fields(string(data)), "io")
	}
	configured := func(props map[string]string) bool {
		return props["NeedDaemonReload"] == "no" && slices.Contains(strings.Fields(props["DelegateControllers"]), "io")
	}
	if got == old {
		if err := writeFile(s.Unit(), []byte(want), 0644); err != nil {
			return delegateChange, err
		}
	}
	if got == old || !configured(before) {
		if err := Service(ctx, "systemctl", "--user", "daemon-reload"); err != nil {
			return delegateChange, err
		}
		after, err := show()
		if err != nil {
			return delegateChange, err
		}
		if after["ControlGroup"] != before["ControlGroup"] || !configured(after) {
			return delegateChange, errors.New("systemd did not load the worker's io delegation")
		}
	}
	if !ctl("cgroup.controllers") {
		// Delegate is only settable on transient units. Requesting accounting
		// on this active unit makes systemd realize the controller in its
		// ancestors after reading the new Delegate setting.
		if err := Service(ctx, "systemctl", "--user", "set-property", "--runtime", unit, "IOAccounting=yes"); err != nil {
			return delegateChange, err
		}
	}
	if !ctl("cgroup.controllers") {
		return delegateChange + " (io unavailable in the worker cgroup)", nil
	}
	// The service manager leaves a live delegated subtree to its owner.
	// Enabling io here exposes it to the existing children without moving them.
	if !ctl("cgroup.subtree_control") {
		if err := os.WriteFile(filepath.Join(group, "cgroup.subtree_control"), []byte("+io"), 0); err != nil {
			return delegateChange, err
		}
	}
	// Older workers recorded the invocation they intended to restart.
	if err := os.Remove(filepath.Join(s.base(), "pending-delegate")); err != nil && !errors.Is(err, os.ErrNotExist) {
		return "current", err
	}
	return "current", nil
}

var installProbe = workerProbe{
	output: func(ctx context.Context, name string, args ...string) ([]byte, error) {
		return exec.CommandContext(ctx, name, args...).Output()
	},
	cgroups: "/sys/fs/cgroup",
}

type workerProbe struct {
	output  func(context.Context, string, ...string) ([]byte, error)
	cgroups string
}

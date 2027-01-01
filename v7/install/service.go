package install

import (
	"cmp"
	"context"
	"errors"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"mycelium/v7/client"
	"mycelium/v7/contract"
)

func serviceManager(ctx context.Context) bool {
	ctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	return Service(ctx, "systemctl", "--user", "show-environment") == nil
}

func (l Layout) checkServiceManager(ctx context.Context) error {
	if l.OS == "linux" && l.Root == "" && !serviceManager(ctx) {
		return errors.New("Mycelium can't reach this user's systemd service manager. Run myce install " + l.Role + " --foreground to set it up for running in a terminal")
	}
	return nil
}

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

// keepRunningText has systemd always start the service again, a little later
// each time. Its default gives up for good after five quick failures. It is a
// drop-in so a running install gains it without its unit changing under it.
const keepRunningText = `# Written by Mycelium.
[Unit]
StartLimitIntervalSec=0

[Service]
Restart=on-failure
RestartSec=1
RestartSteps=4
RestartMaxDelaySec=15
`

func (l Layout) keepRunningFile() string {
	return filepath.Join(l.Unit()+".d", "10-keep-running.conf")
}

// KeepRunning gives an installed role's service the current restart rule. Each
// role applies it as it starts, before anything that could fail, so an update
// carries it to every install. launchd needs none: it never gives up on a job.
func KeepRunning(ctx context.Context, role, config, exe string) error {
	l, err := localLayout("", role)
	if err != nil || l.OS != "linux" || cmp.Or(config, l.Config()) != l.Config() || exe != l.Binary() {
		return nil
	}
	if _, err := os.Stat(l.Unit()); err != nil {
		return nil // nothing installed here starts this process
	}
	changed, err := l.writeKeepRunning()
	if err != nil {
		return err
	}
	if !changed {
		// The file can already be on disk after a failed daemon-reload.
		out, err := exec.CommandContext(ctx, "systemctl", "--user", "show", "--property=NeedDaemonReload", "--value", filepath.Base(l.Unit())).Output()
		if err != nil {
			return err
		}
		switch strings.TrimSpace(string(out)) {
		case "no":
			return nil
		case "yes":
		default:
			return errors.New("systemd did not report whether the service needs a reload")
		}
	}
	return Service(ctx, "systemctl", "--user", "daemon-reload")
}

func (l Layout) writeKeepRunning() (changed bool, err error) {
	if l.OS != "linux" {
		return false, nil
	}
	if got, err := os.ReadFile(l.keepRunningFile()); err == nil && string(got) == keepRunningText {
		return false, nil
	}
	return true, writeFile(l.keepRunningFile(), []byte(keepRunningText), 0o644)
}

// WorkerService says whether the installed unit is the one this release
// generates. A changed unit applies through install worker --service-only.
func WorkerService(n contract.NodeConfig, config, exe string) string {
	l, err := localLayout("", "worker")
	if err != nil || config != l.Config() || exe != l.Binary() {
		return "unmanaged"
	}
	got, err := os.ReadFile(l.Unit())
	switch {
	case errors.Is(err, os.ErrNotExist):
		return "unmanaged"
	case err != nil:
		return "unknown: unit unreadable"
	case string(got) != (Setup{Layout: l, Node: n}).UnitText():
		return "pending: local unit differs from generated unit"
	}
	if l.OS != "linux" {
		return "current"
	}
	unit := filepath.Base(l.Unit())
	jobs := contract.JobsUnit(unit)
	// No unit has the last name, so systemd answers with its defaults.
	out, err := exec.Command("systemctl", "--user", "show", "--property="+limitProperties, unit, jobs, "myce-no-such-unit.service").Output()
	if err != nil {
		return "unknown: could not read service limits"
	}
	if limits := uncoveredLimits(string(out)); len(limits) > 0 {
		return "current, but its limits (" + strings.Join(limits, ", ") + ") no longer cover its jobs: to limit those, set them in " + filepath.Join(filepath.Dir(l.Unit()), jobs+".d", "limits.conf")
	}
	return "current"
}

const limitProperties = "CPUWeight,CPUQuotaPerSecUSec,AllowedCPUs,AllowedMemoryNodes,MemoryMin,MemoryLow,MemoryHigh,MemoryMax,MemorySwapMax,MemoryZSwapMax,TasksMax," +
	"IOWeight,IODeviceWeight,IOReadBandwidthMax,IOWriteBandwidthMax,IOReadIOPSMax,IOWriteIOPSMax"

// uncoveredLimits names what is set for the worker's unit and left at the
// default for its jobs. shown describes both units and one with the defaults.
func uncoveredLimits(shown string) []string {
	units := strings.Split(strings.TrimSpace(shown), "\n\n")
	if len(units) != 3 {
		return nil
	}
	values := make([]map[string]string, len(units))
	for i, unit := range units {
		values[i] = map[string]string{}
		for _, line := range strings.Split(unit, "\n") {
			key, value, _ := strings.Cut(line, "=")
			values[i][key] += value + "\n" // one line for each device
		}
	}
	worker, jobs, defaults := values[0], values[1], values[2]
	var limits []string
	for key := range worker {
		if worker[key] != jobs[key] && jobs[key] == defaults[key] {
			limits = append(limits, strings.TrimSuffix(key, "PerSecUSec"))
		}
	}
	slices.Sort(limits)
	return limits
}

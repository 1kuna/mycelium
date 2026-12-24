package install

import (
	"cmp"
	"context"
	"io"
	"maps"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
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
	if err != nil || !changed {
		return err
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
	case err != nil:
		return "unknown: unit unreadable"
	case string(got) != (Setup{Layout: l, Node: n}).UnitText():
		return "pending: local unit differs from generated unit"
	}
	units := filepath.Dir(l.Unit())
	drop := filepath.Join(units, contract.JobsUnit(filepath.Base(l.Unit()))+".d")
	if own, _ := filepath.Glob(filepath.Join(drop, "*.conf")); l.OS != "linux" || len(own) > 0 {
		return "current"
	}
	text, err := exec.Command("systemctl", "--user", "cat", filepath.Base(l.Unit())).Output()
	if limits := unitLimits(string(text)); err == nil && len(limits) > 0 {
		return "current, but its " + strings.Join(limits, ", ") + " no longer covers its jobs: to limit them, set it in " + filepath.Join(drop, "limits.conf")
	}
	return "current"
}

var limitSetting = regexp.MustCompile(`^(?:Startup)?(?:CPUWeight|CPUQuota|Allowed(?:CPUs|MemoryNodes)|Memory(?:Min|Low|High|Max|SwapMax|ZSwapMax)|TasksMax|IO(?:Device)?Weight|IO(?:Read|Write)(?:Bandwidth|IOPS)Max)$`)

// unitLimits names the resource limits a unit and its drop-ins end up with.
func unitLimits(text string) []string {
	set := map[string]bool{}
	for _, line := range strings.Split(text, "\n") {
		key, value, _ := strings.Cut(strings.TrimSpace(line), "=")
		if key = strings.TrimSpace(key); limitSetting.MatchString(key) {
			value = strings.TrimSpace(value)
			set[key] = value != "" && !strings.HasSuffix(value, "infinity")
		}
	}
	maps.DeleteFunc(set, func(_ string, on bool) bool { return !on })
	return slices.Sorted(maps.Keys(set))
}

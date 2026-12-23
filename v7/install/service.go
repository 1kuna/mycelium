package install

import (
	"cmp"
	"context"
	"io"
	"os"
	"path/filepath"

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
	return "current"
}

package install

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"

	"mycelium/v7/contract"
)

// WorkerService compares the installed file with the installer's rendering.
// A local override is never replaced. Keep paths and environment values off
// the wire. Only a known generated change gets an automatic activation.
func WorkerService(n contract.NodeConfig, config, exe string) (string, func(context.Context) error) {
	l, err := localLayout("", "worker")
	if err != nil || config != l.Config() || exe != l.Binary() {
		return "unmanaged", nil
	}
	s := Setup{Layout: l, Node: n}
	return s.workerService(os.Getenv("INVOCATION_ID"))
}

const delegateChange = "pending: Delegate=memory cpu -> Delegate=memory cpu io"

func (s Setup) workerService(invocation string) (string, func(context.Context) error) {
	got, err := os.ReadFile(s.Unit())
	if err != nil {
		return "unknown: unit unreadable", nil
	}
	want := s.UnitText()
	marker := filepath.Join(s.base(), "pending-delegate")
	prior, err := os.ReadFile(marker)
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return "unknown: activation record unreadable", nil
	}
	if string(got) == want && len(prior) == 0 {
		return "current", nil
	}
	old := strings.Replace(want, "Delegate=memory cpu io\n", "Delegate=memory cpu\n", 1)
	if s.OS != "linux" || (string(got) != old && string(got) != want) {
		return "pending: local unit differs from generated unit", nil
	}
	if invocation == "" {
		return delegateChange, nil
	}
	if string(got) == want && string(prior) != invocation && s.activeUnit(context.Background(), true) == nil {
		if os.Remove(marker) == nil {
			return "current", nil
		}
	}
	return delegateChange, func(ctx context.Context) error {
		unlock, err := s.lockWorkerInstall()
		if err != nil {
			return err
		}
		defer unlock()
		if err := s.activeUnit(ctx, false); err != nil {
			return err
		}
		current, err := os.ReadFile(s.Unit())
		if err != nil {
			return err
		}
		if string(current) != old && string(current) != want {
			return errors.New("worker unit changed during update")
		}
		// Re-exec keeps INVOCATION_ID. A new systemd invocation after
		// daemon-reload is the receipt, even if restart lost its reply.
		if err := writeFile(marker, []byte(invocation), 0600); err != nil {
			return err
		}
		if err := writeFile(s.Unit(), []byte(want), 0644); err != nil {
			return err
		}
		if err := Service(ctx, "systemctl", "--user", "daemon-reload"); err != nil {
			return err
		}
		return Service(ctx, "systemctl", "--user", "restart", "--no-block", filepath.Base(s.Unit()))
	}
}

func (s Setup) activeUnit(ctx context.Context, confirming bool) error {
	out, err := exec.CommandContext(ctx, "systemctl", "--user", "show", "--property=MainPID,FragmentPath,NeedDaemonReload", filepath.Base(s.Unit())).Output()
	if err != nil {
		return err
	}
	props := "\n" + string(out)
	if confirming && !strings.Contains(props, "\nNeedDaemonReload=no\n") {
		return errors.New("unit reload pending")
	}
	if !strings.Contains(props, fmt.Sprintf("\nMainPID=%d\n", os.Getpid())) || !strings.Contains(props, "\nFragmentPath="+s.Unit()+"\n") {
		return errors.New("service manager does not own this worker and unit")
	}
	return nil
}

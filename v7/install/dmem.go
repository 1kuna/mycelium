package install

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"
)

const dmemHelper = "myce-worker-dmem.service"
const dmemSlice = "mycejobs.slice"

func (l Layout) systemUnit(name string) string {
	return filepath.Join(l.Root, "/etc/systemd/system", name)
}

func (l Layout) dmemInstalled() bool {
	if l.OS != "linux" || l.Role != "worker" {
		return false
	}
	_, workerErr := os.Stat(l.systemUnit("myce-worker.service"))
	_, helperErr := os.Stat(l.systemUnit(dmemHelper))
	return workerErr == nil && helperErr == nil
}

// Systemd releases unaware of dmem preserve it once enabled. The helper
// enables it only under Mycelium's own slice, with a clean system service's
// environment. The worker itself always runs as the installed account.
func (s Setup) dmemUnits(uid int) map[string]string {
	worker := strings.Replace(s.UnitText(), "[Service]\n",
		"Requires="+dmemHelper+"\nAfter="+dmemHelper+"\n\n[Service]\n"+
			fmt.Sprintf("Slice=%s\nUser=%d\n", dmemSlice, uid), 1)
	worker = strings.Replace(worker, "WantedBy=default.target", "WantedBy=multi-user.target", 1)
	group := "/sys/fs/cgroup/" + dmemSlice
	helper := fmt.Sprintf(`[Unit]
Description=Enable device memory accounting in the Mycelium jobs slice

[Service]
Type=oneshot
RemainAfterExit=yes
Slice=%s
ExecStart=/bin/sh -ec 'if /bin/grep -qw dmem %s/cgroup.controllers; then printf +dmem > %s/cgroup.subtree_control; fi'
`, dmemSlice, group, group)
	return map[string]string{"myce-worker.service": worker, dmemHelper: helper,
		dmemSlice: "[Unit]\nDescription=Mycelium jobs slice\n"}
}

func (s Setup) startDmem(ctx context.Context) (err error) {
	already := s.dmemInstalled()
	dir, err := os.MkdirTemp("", "myce-systemd-")
	if err != nil {
		return err
	}
	defer os.RemoveAll(dir)
	if !already && s.Root == "" {
		defer func() {
			if err != nil && !already {
				rollbackCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), time.Minute)
				defer cancel()
				err = errors.Join(err, s.removeDmemUnits(rollbackCtx))
			}
		}()
	}
	units := s.dmemUnits(os.Getuid())
	for _, name := range []string{dmemSlice, dmemHelper, "myce-worker.service"} {
		unit := units[name]
		if s.Root != "" {
			if err := writeFile(s.systemUnit(name), []byte(unit), 0o644); err != nil {
				return err
			}
			continue
		}
		path := filepath.Join(dir, name)
		if err := os.WriteFile(path, []byte(unit), 0o644); err != nil {
			return err
		}
		if err := Service(ctx, "sudo", "-n", "/usr/bin/install", "-m", "0644", path, s.systemUnit(name)); err != nil {
			return err
		}
	}
	if s.Root != "" {
		return nil
	}
	if err := Service(ctx, "sudo", "-n", "systemctl", "daemon-reload"); err != nil {
		return err
	}
	if !already {
		if err := Service(ctx, "systemctl", "--user", "disable", "--now", "myce-worker.service"); err != nil {
			rollbackCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), time.Minute)
			defer cancel()
			return errors.Join(err, s.start(rollbackCtx))
		}
	}
	if err := Service(ctx, "sudo", "-n", "systemctl", "enable", "--now", "myce-worker.service"); err != nil && !already {
		rollbackCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), time.Minute)
		defer cancel()
		if rollback := s.disableDmem(rollbackCtx); rollback != nil {
			// Keep the installed unit available if its stop was not confirmed.
			already = true
			return errors.Join(err, rollback)
		}
		return errors.Join(err, s.start(rollbackCtx))
	} else {
		return err
	}
}

func (l Layout) stopDmem(ctx context.Context) error {
	if l.Root == "" {
		if err := l.disableDmem(ctx); err != nil {
			return err
		}
	}
	return l.removeDmemUnits(ctx)
}

func (l Layout) disableDmem(ctx context.Context) error {
	if err := Service(ctx, "sudo", "-n", "systemctl", "disable", "--now", "myce-worker.service"); err != nil {
		return err
	}
	return Service(ctx, "sudo", "-n", "systemctl", "stop", dmemHelper, dmemSlice)
}

func (l Layout) removeDmemUnits(ctx context.Context) error {
	units := []string{dmemSlice, dmemHelper, "myce-worker.service"}
	if l.Root != "" {
		for _, unit := range units {
			if err := os.Remove(l.systemUnit(unit)); err != nil && !os.IsNotExist(err) {
				return err
			}
		}
		return nil
	}
	for _, unit := range units {
		if err := Service(ctx, "sudo", "-n", "/usr/bin/rm", "-f", l.systemUnit(unit)); err != nil {
			return err
		}
	}
	return Service(ctx, "sudo", "-n", "systemctl", "daemon-reload")
}

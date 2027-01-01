//go:build darwin || linux

package install

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"syscall"

	"golang.org/x/sys/unix"

	"mycelium/v7/contract"
	"mycelium/v7/runtime"
	"mycelium/v7/worker"
)

// Hold through service activation so two installers cannot both pass the
// idle check and replace the same files.
func (s Setup) lockWorkerInstall() (func(), error) {
	if err := os.MkdirAll(s.base(), 0o700); err != nil {
		return nil, err
	}
	f, err := os.OpenFile(filepath.Join(s.base(), "install.lock"), os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return nil, err
	}
	if err := unix.Flock(int(f.Fd()), unix.LOCK_EX|unix.LOCK_NB); err != nil {
		f.Close()
		if errors.Is(err, unix.EWOULDBLOCK) {
			return nil, errors.New("worker_install_in_progress: another worker install is running")
		}
		return nil, err
	}
	return func() { f.Close() }, nil
}

func (s Setup) checkWorkerIdle(ctx context.Context) error {
	if s.Role != "worker" || s.Root != "" {
		return nil
	}
	var err error
	if s.OS == "linux" {
		err = installProbe.linuxIdle(ctx, s.Layout, s.priorSlice)
	} else {
		err = installProbe.macIdle(ctx, s.Layout)
	}
	if err != nil && !errors.Is(err, errWorkerBusy) {
		return fmt.Errorf("worker_install_idle_unknown: could not verify the worker and its job trees are stopped: %w", err)
	}
	return err
}

func (s Setup) checkInstallIdle(ctx context.Context, foreground bool) error {
	if !foreground {
		return s.checkWorkerIdle(ctx)
	}
	if s.Role != "worker" || s.Root != "" {
		return nil
	}
	if _, err := os.Stat(s.Config()); errors.Is(err, os.ErrNotExist) {
		return nil
	} else if err != nil {
		return err
	}
	return installProbe.executableIdle(ctx, s.Layout, "exe", strconv.Itoa(os.Getuid()))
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

func (p workerProbe) linuxIdle(ctx context.Context, l Layout, priorSlice string) error {
	unit := filepath.Base(l.Unit())
	out, err := p.output(ctx, "systemctl", "--user", "list-units", "--all", "--plain", "--no-legend", "--no-pager",
		unit, "myce-worker@*.service", "myce-attempt-*.scope")
	if err != nil {
		return err
	}
	for _, line := range strings.Split(strings.TrimSpace(string(out)), "\n") {
		fields := strings.Fields(line)
		if len(fields) >= 3 && fields[2] != "inactive" && fields[2] != "failed" {
			return errWorkerBusy
		}
	}
	// An inactive unit can still contain attempts. Walk the user manager's
	// slices to find its cgroup and any r6.77 sibling attempt scopes, even
	// after systemd stopped reporting the unit's ControlGroup property.
	out, err = p.output(ctx, "systemctl", "--user", "show", "--property=ControlGroup", "--value", "--", "-.slice")
	if err != nil {
		return err
	}
	group := strings.TrimSpace(string(out))
	if !filepath.IsAbs(group) || group == "/" {
		return errors.New("systemd did not report the user manager's cgroup")
	}
	root := filepath.Join(p.cgroups, group)
	if err := filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			if path != root && errors.Is(err, fs.ErrNotExist) {
				return nil // a scope can finish while we inspect it
			}
			return err
		}
		if path == root || !d.IsDir() || strings.HasSuffix(d.Name(), ".slice") {
			return nil
		}
		name := d.Name()
		if name == contract.JobsUnit(unit) {
			if err := probeJobsIdle(path); err != nil {
				return err
			}
		}
		if name == unit || name == priorSlice ||
			strings.HasPrefix(name, "myce-worker@") && strings.HasSuffix(name, ".service") ||
			strings.HasPrefix(name, "myce-attempt-") && strings.HasSuffix(name, ".scope") {
			if err := probeCgroupIdle(path); err != nil {
				return err
			}
		}
		return filepath.SkipDir
	}); err != nil {
		return err
	}
	if priorSlice != "" && (!strings.HasSuffix(priorSlice, ".service") || strings.Contains(priorSlice, "/")) {
		if err := probeCgroupIdle(filepath.Join(p.cgroups, strings.TrimPrefix(priorSlice, p.cgroups+"/"))); err != nil {
			return err
		}
	}
	return p.executableIdle(ctx, l, "exe", strconv.Itoa(os.Getuid()))
}

// probeJobsIdle leaves out the holder, which outlives every job.
func probeJobsIdle(path string) error {
	entries, err := os.ReadDir(path)
	if err != nil && !errors.Is(err, fs.ErrNotExist) {
		return err
	}
	for _, e := range entries {
		if e.IsDir() && e.Name() != contract.JobsHolder {
			if err := probeCgroupIdle(filepath.Join(path, e.Name())); err != nil {
				return err
			}
		}
	}
	return nil
}

func probeCgroupIdle(path string) error {
	data, err := os.ReadFile(filepath.Join(path, "cgroup.events"))
	if errors.Is(err, fs.ErrNotExist) {
		if _, statErr := os.Stat(path); errors.Is(statErr, fs.ErrNotExist) {
			return nil
		}
	}
	if err != nil {
		return err
	}
	for _, line := range strings.Split(string(data), "\n") {
		switch line {
		case "populated 0":
			return nil
		case "populated 1":
			return errWorkerBusy
		}
	}
	return errors.New("cgroup.events has no populated flag")
}

func (p workerProbe) macIdle(ctx context.Context, l Layout) error {
	return p.macJobsIdle(ctx, l, strconv.Itoa(os.Getuid()), "list")
}

func (p workerProbe) macJobsIdle(ctx context.Context, l Layout, uid string, launchArgs ...string) error {
	out, err := p.output(ctx, "/bin/launchctl", launchArgs...)
	if err != nil {
		return err
	}
	for _, line := range strings.Split(string(out), "\n") {
		fields := strings.Fields(line)
		if len(fields) == 3 && fields[0] != "-" &&
			(fields[2] == "local.mycelium.worker" || strings.HasPrefix(fields[2], "local.mycelium.attempt.")) {
			return errWorkerBusy
		}
	}
	return p.macProcessesIdle(ctx, l, uid)
}

func (s Setup) checkMacWorkerProcessesIdle(ctx context.Context) error {
	return installProbe.macProcessesIdle(ctx, s.Layout, strconv.Itoa(os.Getuid()))
}

func (p workerProbe) macProcessesIdle(ctx context.Context, l Layout, uid string) error {
	processErr := p.executableIdle(ctx, l, "comm", uid)
	if processErr != nil && !errors.Is(processErr, errWorkerProcess) {
		return processErr
	}
	if err := macAttemptTreesIdle(l); err != nil {
		return err
	}
	return processErr
}

// A supervisor that already exited can still have live descendants.
func macAttemptTreesIdle(l Layout) error {
	runner := runtime.New(runtime.Config{}).(interface{ Exited(contract.Custody) bool })
	idle, err := worker.AttemptTreesExited(l.State(), runner)
	if err != nil {
		return err
	}
	if !idle {
		return errWorkerBusy
	}
	return nil
}

var errWorkerProcess = fmt.Errorf("%w: worker process is still running", errWorkerBusy)

// The installed executable is also every other role on the machine and its
// CLI. Only a worker or an attempt's supervisor makes the worker busy.
func (p workerProbe) executableIdle(ctx context.Context, l Layout, column, uid string) error {
	out, err := p.output(ctx, "/bin/ps", "-xww", "-U", uid, "-o", "pid=,"+column+"=")
	if err != nil {
		if psNoMatch(err) {
			return nil
		}
		return err
	}
	self := strconv.Itoa(os.Getpid())
	var workerErr error
	for _, line := range strings.Split(string(out), "\n") {
		pid, executable, _ := strings.Cut(strings.TrimSpace(line), " ")
		if pid == self || strings.TrimSuffix(strings.TrimSpace(executable), " (deleted)") != l.Binary() {
			continue
		}
		args, err := p.output(ctx, "/bin/ps", "-ww", "-p", pid, "-o", "args=")
		if err != nil {
			if psNoMatch(err) {
				continue // This process exited between the two ps calls.
			}
			return err
		}
		words := strings.Fields(string(args))
		if slices.Contains(words, runtime.ChildArg) {
			return errWorkerBusy
		}
		if slices.Contains(words, "join") {
			workerErr = errWorkerProcess
		}
	}
	return workerErr
}

// ps exits 1 without a diagnostic when no process matches the selection.
func psNoMatch(err error) bool {
	var exit *exec.ExitError
	return errors.As(err, &exit) && exit.ExitCode() == 1 && len(exit.Stderr) == 0
}

// The LaunchAgent is loaded in the GUI domain of the installation's home.
func (l Layout) requireMacWorkerOwner(uid, euid int) error {
	info, err := os.Stat(l.Home)
	if err != nil {
		return fmt.Errorf("could not identify the Mac worker's account: %w", err)
	}
	owner := int(info.Sys().(*syscall.Stat_t).Uid)
	if uid != owner || euid != owner {
		return fmt.Errorf("run myce uninstall as the Mac worker's account (UID %d), without sudo", owner)
	}
	return nil
}

// A retry may find the service already unloaded. Check the same explicit
// target bootout uses, then verify its GUI domain is accessible.
func (l Layout) macServiceUnloaded(ctx context.Context) (unloaded, noSession bool) {
	return installProbe.macServiceUnloaded(ctx, l.Role, strconv.Itoa(os.Getuid()))
}

func (p workerProbe) macServiceUnloaded(ctx context.Context, role, uid string) (unloaded, noSession bool) {
	domain := "gui/" + uid
	_, err := p.output(ctx, "/bin/launchctl", "print", domain+"/local.mycelium."+role)
	const (
		domainNotFound  = 112
		serviceNotFound = 113
	)
	var serviceExit interface{ ExitCode() int }
	if !errors.As(err, &serviceExit) {
		return false, false
	}
	_, err = p.output(ctx, "/bin/launchctl", "print", domain)
	var domainExit interface{ ExitCode() int }
	return serviceExit.ExitCode() == serviceNotFound && err == nil,
		(serviceExit.ExitCode() == domainNotFound || serviceExit.ExitCode() == serviceNotFound) &&
			errors.As(err, &domainExit) && domainExit.ExitCode() == domainNotFound
}

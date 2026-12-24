package runtime

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"golang.org/x/sys/unix"

	"mycelium/v7/contract"
)

const procRealUIDOnly = 5 // PROC_RUID_ONLY

type darwinUIDGroup struct {
	mu        sync.Mutex
	leader    int
	birth     string
	user, exe string
	root      string
	lease     string
	uid       uint32
	empty     bool
	used      usageLedger
	split     split
}

func newDarwinUIDGroup(leader int, p *plan) *darwinUIDGroup {
	return &darwinUIDGroup{leader: leader, exe: p.Exe, user: p.Policy.JobUser, root: p.Dirs.Root, lease: p.Policy.JobLease, uid: p.Policy.JobUID}
}

func (g *darwinUIDGroup) id() string {
	if g.lease != "" {
		return fmt.Sprintf("darwin-uid:%d:%d:%s", g.uid, g.leader, g.lease)
	}
	return fmt.Sprintf("darwin-uid:%d:%d", g.uid, g.leader)
}

func (g *darwinUIDGroup) started(leader int, birth string) {
	g.leader, g.birth = leader, birth
}

func (*darwinUIDGroup) contained() bool         { return false }
func (*darwinUIDGroup) oomKilled() (bool, bool) { return false, false }
func (*darwinUIDGroup) peak() uint64            { return 0 }

// Real UIDs remain with children even if they call setsid or exec a setuid
// executable. Do not count an empty scan while a new fork is still becoming
// visible to proc_pidinfo.
func darwinJobMembers(uid uint32) (pids []int, pending bool, err error) {
	listed, err := listPids(procRealUIDOnly, uid)
	if err != nil {
		return nil, false, err
	}
	for _, pid := range listed {
		info, err := shortInfo(pid)
		if err == syscall.ESRCH {
			// An empty sysctl reply also means we can't distinguish an
			// unpublished fork from a process that has just exited.
			if data, err := unix.SysctlRaw("kern.proc.pid", pid); err != nil || len(data) == 0 {
				pending = true
			}
			continue
		}
		if err != nil {
			return nil, false, err
		}
		if info.RUID == uid && info.Status != 5 {
			pids = append(pids, pid)
		}
	}
	return pids, pending, nil
}

// Check the lease under the same lock as allocation and release. A stale
// custody record can report exit, but must never act on the next attempt.
func (g *darwinUIDGroup) own(fn func(string, darwinJobLease) error) error {
	if g.lease == "" {
		// Legacy attempts retain their one-use identity. The installer
		// never admits those accounts to the roster.
		return fn("", darwinJobLease{})
	}
	return withDarwinJobLease(darwinLeases, g.uid, func(path string, lease darwinJobLease) error {
		if lease.Key != g.lease {
			g.empty = true
			return nil
		}
		return fn(path, lease)
	})
}

func (g *darwinUIDGroup) members() (pids []int, err error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.empty {
		return nil, nil
	}
	err = g.own(func(string, darwinJobLease) error {
		var pending bool
		var scanErr error
		pids, pending, scanErr = darwinJobMembers(g.uid)
		if scanErr == nil && pending {
			return errors.New("plain macOS process inventory is incomplete")
		}
		return scanErr
	})
	return pids, err
}

func (g *darwinUIDGroup) changeLeader(sig syscall.Signal) error {
	return signalProcess(g.leader, g.birth, sig)
}

func (g *darwinUIDGroup) changeMonitor(sig syscall.Signal) error {
	data, err := os.ReadFile(jobMonitorPath(g.root))
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	var m jobMonitor
	if err := json.Unmarshal(data, &m); err != nil {
		return err
	}
	return signalProcess(m.PID, m.Birth, sig)
}

func signalMember(g group, pid int, birth string, sig syscall.Signal) error {
	if member, err := stillMember(g, pid); err != nil || !member {
		return err
	}
	return signalProcess(pid, birth, sig)
}

// Darwin has no pidfd. Checking the kernel unique ID immediately before
// kill narrows but cannot close the PID reuse window between the two calls.
func signalProcess(pid int, birth string, sig syscall.Signal) error {
	if pid <= 0 || birth == "" {
		return nil
	}
	alive, err := sameProcess(pid, birth)
	if err == nil && alive {
		err = syscall.Kill(pid, sig)
	}
	if err == syscall.ESRCH {
		return nil
	}
	return err
}

func (g *darwinUIDGroup) changeMembers(action string, keep ...string) error {
	u, err := darwinJobAccount(g.uid)
	if err != nil || g.user != u.Username {
		return errors.New("plain job process control no longer matches its UID")
	}
	return darwinSudo("#"+u.Uid, append([]string{g.exe, childArg, "darwin-job-processes", action, u.Uid}, keep...)...).Run()
}

func (g *darwinUIDGroup) freeze() error {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.empty {
		return nil
	}
	return g.own(func(string, darwinJobLease) error {
		if err := g.changeLeader(syscall.SIGSTOP); err != nil {
			return err
		}
		return g.changeMembers("freeze")
	})
}

func (g *darwinUIDGroup) thaw(background bool) error {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.empty {
		return nil
	}
	action := "thaw"
	if background {
		action = "thaw-background"
	}
	g.split = split{}
	return g.own(func(string, darwinJobLease) error {
		return errors.Join(g.changeMembers(action), g.changeMonitor(syscall.SIGCONT), g.changeLeader(syscall.SIGCONT))
	})
}

func (g *darwinUIDGroup) background(on bool, keep float64) error {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.empty {
		return nil
	}
	return g.split.change(on, keep, &g.used, func(stay map[int]bool) error {
		action, pids := "foreground", []string(nil)
		if on {
			action = "background"
		}
		for pid := range stay {
			pids = append(pids, strconv.Itoa(pid))
		}
		return g.own(func(string, darwinJobLease) error { return g.changeMembers(action, pids...) })
	})
}

func (g *darwinUIDGroup) kill() error {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.empty {
		return nil
	}
	return g.own(func(string, darwinJobLease) error { return g.killOwned() })
}

func (g *darwinUIDGroup) killOwned() error {
	if err := g.changeLeader(syscall.SIGKILL); err != nil {
		return err
	}
	if err := g.changeMonitor(syscall.SIGKILL); err != nil {
		return err
	}
	pause := time.Millisecond
	deadline := time.Now().Add(2 * time.Second)
	for {
		pids, pending, err := darwinJobMembers(g.uid)
		if err != nil {
			return err
		}
		if len(pids) == 0 && !pending {
			g.empty = true
			return nil
		}
		if len(pids) != 0 {
			err := g.changeMembers("kill")
			if err != nil && g.lease == "" {
				return err
			}
			if err != nil {
				return g.stopServicesAfterExit()
			}
		}
		if g.lease != "" && time.Now().After(deadline) {
			return g.stopServicesAfterExit()
		}
		time.Sleep(pause)
		pause = min(2*pause, 50*time.Millisecond)
	}
}

// launchd can replace a killed helper. Tear down the domain once the old
// supervisor and monitor cannot start more processes. Reset and rotation
// run separately when releasing the lease, after the exit has been recorded.
func (g *darwinUIDGroup) stopServicesAfterExit() error {
	if live, err := sameProcess(g.leader, g.birth); err != nil || live {
		return errors.Join(errors.New("plain macOS job supervisor has not exited"), err)
	}
	raw, err := os.ReadFile(jobMonitorPath(g.root))
	if err == nil {
		var monitor jobMonitor
		if err := json.Unmarshal(raw, &monitor); err != nil {
			return err
		}
		if live, err := sameProcess(monitor.PID, monitor.Birth); err != nil || live {
			return errors.Join(errors.New("plain macOS job monitor has not exited"), err)
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	if err := darwinJobHelperAction("bootout", g.uid); err != nil {
		return err
	}
	g.empty = true
	return nil
}

func (g *darwinUIDGroup) close() {
	g.mu.Lock()
	// An old release can leave a one-use account for the administrator.
	// Legacy identities are never admitted to the reusable pool.
	if g.lease == "" || (g.leader != 0 && !g.empty) {
		g.mu.Unlock()
		return
	}
	g.empty = true
	g.mu.Unlock()
	// With the tree gone, sampling and process control can finish while
	// filesystem cleanup holds only this UID's lease lock.
	err := withDarwinJobLease(darwinLeases, g.uid, func(path string, lease darwinJobLease) error {
		if g.lease != lease.Key {
			return nil
		}
		return retireDarwinJobLease(path, g.uid, lease, resetDarwinAccount)
	})
	if err != nil {
		fmt.Fprintln(os.Stderr, "mycelium runtime: return plain job account to pool:", err)
	}
}

type darwinUsage struct {
	PID  int
	RAM  uint64
	CPU  float64
	Disk *contract.DiskUse `json:",omitempty"` // nil from an older installed helper

	Runnable float64
}

func (g *darwinUIDGroup) usage() (usage, error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.empty {
		return g.used.total(nil), nil
	}
	var u usage
	err := g.own(func(string, darwinJobLease) error {
		var err error
		u, err = g.usageOwned()
		return err
	})
	return u, err
}

func (g *darwinUIDGroup) usageOwned() (usage, error) {
	// Darwin permits a foreign real-UID inventory but denies its physical
	// footprint. Use the administrator's non-interactive measurement path.
	out, err := darwinSudo("", darwinJobHelper, childArg, "darwin-job-processes", "read", strconv.FormatUint(uint64(g.uid), 10)).Output()
	if err != nil {
		return usage{}, fmt.Errorf("read plain macOS process footprint: %w", err)
	}
	var readings []darwinUsage
	if err := json.Unmarshal(out, &readings); err != nil {
		return usage{}, err
	}
	now := make(map[int]usage, len(readings))
	for _, r := range readings {
		now[r.PID] = usage{ram: r.RAM, cpu: r.CPU, disk: r.Disk, runnable: r.Runnable}
	}
	return g.used.total(now), nil
}

// darwinJobProcesses reads or changes the processes of a job account. keep
// lists those that stay out of the background.
func darwinJobProcesses(action, rawUID string, keep []string) error {
	uid, err := parseDarwinJobUID(rawUID)
	if err != nil {
		return err
	}
	if action == "reset" {
		if os.Geteuid() != 0 {
			return syscall.EPERM
		}
		return runDarwinRotationAction(45*time.Second, func(ctx context.Context) error {
			return resetDarwinUserDirs(ctx, uid)
		})
	}
	if action == "bootout" {
		if os.Geteuid() != 0 {
			return syscall.EPERM
		}
		return stopDarwinJobServices(uid)
	}
	if action == "maintain" {
		if os.Geteuid() != 0 {
			return syscall.EPERM
		}
		return runDarwinRotationAction(45*time.Second, maintainDarwinRotations)
	}
	if action == "read" {
		if os.Geteuid() != 0 {
			return syscall.EPERM
		}
		if _, err := darwinJobAccount(uid); err != nil {
			return err
		}
		pids, _, err := darwinJobMembers(uid)
		if err != nil {
			return err
		}
		var usage []darwinUsage
		for _, pid := range pids {
			u, err := procUsage(pid)
			if err == syscall.ESRCH {
				continue
			}
			if err != nil {
				return err
			}
			usage = append(usage, darwinUsage{PID: pid, RAM: u.ram, CPU: u.cpu, Disk: u.disk, Runnable: u.runnable})
		}
		return json.NewEncoder(os.Stdout).Encode(usage)
	}
	if uint32(os.Geteuid()) != uid || uint32(os.Getuid()) != uid {
		return syscall.EPERM
	}
	var sig syscall.Signal
	switch action {
	case "audit-peer":
		return auditDarwinResidueAsPeer()
	case "kill":
		sig = syscall.SIGKILL
	case "freeze":
		sig = syscall.SIGSTOP
	case "thaw", "thaw-background", "background", "foreground":
		stay := map[int]bool{}
		for _, k := range keep {
			pid, err := strconv.Atoi(k)
			if err != nil {
				return err
			}
			stay[pid] = true
		}
		return setTreeBackground(strings.HasSuffix(action, "background"), stay, func() ([]int, error) {
			pids, _, err := darwinJobMembers(uid)
			return slices.DeleteFunc(pids, func(pid int) bool { return pid == os.Getpid() }), err
		}, func(pid int) error {
			if strings.HasPrefix(action, "thaw") {
				return syscall.Kill(pid, syscall.SIGCONT)
			}
			return nil
		})
	default:
		return errors.New("invalid Darwin job process action")
	}
	seen := map[int]bool{os.Getpid(): true}
	for {
		pids, pending, err := darwinJobMembers(uid)
		if err != nil {
			return err
		}
		changed := false
		for _, pid := range pids {
			if seen[pid] {
				continue
			}
			info, err := shortInfo(pid)
			if err == syscall.ESRCH || (err == nil && info.RUID != uid) {
				continue
			}
			if err != nil {
				return err
			}
			seen[pid], changed = true, true
			if err := syscall.Kill(pid, sig); err != nil && err != syscall.ESRCH {
				return err
			}
		}
		if sig != syscall.SIGSTOP || (!changed && !pending) {
			return nil
		}
	}
}

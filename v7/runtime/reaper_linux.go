package runtime

import (
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"golang.org/x/sys/unix"

	"mycelium/v7/contract"
)

// A supervisor is the subreaper of exactly one launch. The kernel reparents
// detached descendants to it, independently of sessions and process groups.
type reaperGroup struct {
	root, key string
	leader    int
	birth     string
	rebooted  bool
	mu        sync.Mutex
	cpu       map[int]float64
	gone      float64
}

func bootID() (string, error) {
	data, err := os.ReadFile("/proc/sys/kernel/random/boot_id")
	if err != nil {
		return "", err
	}
	id := strings.TrimSpace(string(data))
	if len(id) != 36 {
		return "", errors.New("invalid boot identity")
	}
	return id, nil
}

// Legacy launches had no boot identity. Record the first adoption on a
// given boot so a later reboot can settle even a lost legacy supervisor.
// Exited is also used by read-only cache and maintenance probes.
func legacyReboot(c contract.Custody, adopting bool) (bool, error) {
	boot, err := bootID()
	if err != nil {
		return false, err
	}
	var stamp struct {
		Custody contract.Custody
		Boot    string
	}
	path := filepath.Join(c.Dirs.Root, ".myce-legacy-boot")
	data, err := os.ReadFile(path)
	if err == nil && json.Unmarshal(data, &stamp) == nil && stamp.Custody == c && len(stamp.Boot) == len(boot) {
		return stamp.Boot != boot, nil
	}
	if !adopting {
		return false, nil
	}
	stamp.Custody, stamp.Boot = c, boot
	data, err = json.Marshal(stamp)
	if err != nil {
		return false, err
	}
	return false, writeFileAtomic(path, data)
}

func newReaper(p *plan) (*reaperGroup, error) {
	boot, err := bootID()
	if err != nil {
		return nil, err
	}
	p.Reaper = boot + "." + rand.Text()
	return &reaperGroup{root: p.Dirs.Root, key: p.Reaper, cpu: map[int]float64{}}, nil
}

func openReaper(c contract.Custody, p *plan) (*reaperGroup, error) {
	g := &reaperGroup{root: c.Dirs.Root, key: p.Reaper, leader: c.Leader, birth: c.Birth, cpu: map[int]float64{}}
	if c.Group == "session:"+strconv.Itoa(c.Leader) && g.key == "" {
		return g, nil
	}
	boot, token, ok := strings.Cut(g.key, ".")
	if !ok || len(boot) != 36 || token == "" || !filepath.IsLocal(g.key) || filepath.Base(g.key) != g.key || c.Group != g.id() {
		return nil, errors.New("launch identity does not match custody")
	}
	current, err := bootID()
	if err != nil {
		return nil, err
	}
	g.rebooted = boot != current
	return g, nil
}

func (g *reaperGroup) id() string {
	if g.key == "" {
		return "session:" + strconv.Itoa(g.leader)
	}
	return "reaper:" + g.key
}
func (g *reaperGroup) started(pid int, birth string) { g.leader, g.birth = pid, birth }
func (*reaperGroup) contained() bool                 { return false }
func (*reaperGroup) peak() uint64                    { return 0 }
func (*reaperGroup) oomKilled() (bool, bool)         { return false, false }
func (*reaperGroup) close()                          {}

func (g *reaperGroup) receipt() error {
	if g.rebooted {
		return nil
	}
	data, err := os.ReadFile(exitPath(g.root))
	var rec exitRecord
	if err != nil || json.Unmarshal(data, &rec) != nil || rec.Pending || rec.At.IsZero() ||
		rec.Drained != g.key || g.key == "" && rec.Fault == faultSuper {
		return errMissingDrain
	}
	return nil
}

func reaperLock(root, key string) string { return filepath.Join(root, ".myce-reaper-"+key) }

// POSIX record locks are process-owned and never inherited. A new launch
// gets a new lock file even when an environment step reuses the directory.
func track(p *plan) (*os.File, error) {
	if err := unix.Prctl(unix.PR_SET_CHILD_SUBREAPER, 1, 0, 0, 0); err != nil {
		return nil, err
	}
	f, err := os.OpenFile(reaperLock(p.Dirs.Root, p.Reaper), os.O_CREATE|os.O_EXCL|os.O_RDWR, 0600)
	if err != nil {
		return nil, err
	}
	lock := unix.Flock_t{Type: unix.F_WRLCK}
	if err := unix.FcntlFlock(f.Fd(), unix.F_SETLK, &lock); err != nil {
		f.Close()
		return nil, err
	}
	return f, nil
}

// Pin *before* asking the kernel who holds this launch's lock. If the
// holder exits after F_GETLK, delivery can only reach a dead pidfd.
func (g *reaperGroup) pin() (int, error) {
	if g.rebooted {
		return -1, nil
	}
	if g.key == "" {
		if g.receipt() == nil {
			return -1, nil
		}
		return pinLegacySupervisor(g.root, g.leader, g.birth)
	}
	fd, err := unix.PidfdOpen(g.leader, 0)
	if err == unix.ESRCH {
		return -1, g.receipt()
	}
	if err != nil {
		return -1, err
	}
	live, err := sameProcess(g.leader, g.birth)
	if err != nil || !live {
		unix.Close(fd)
		if err != nil {
			return -1, err
		}
		return -1, g.receipt()
	}
	f, err := os.Open(reaperLock(g.root, g.key))
	if err == nil {
		defer f.Close()
		lock := unix.Flock_t{Type: unix.F_WRLCK}
		err = unix.FcntlFlock(f.Fd(), unix.F_GETLK, &lock)
		if err == nil && lock.Type == unix.F_WRLCK && int(lock.Pid) == g.leader {
			info, statErr := f.Stat()
			if statErr == nil && info.Size() == 0 {
				return fd, nil
			}
			err = errors.Join(errors.New("subreaper retrying child drain"), statErr)
		}
	}
	unix.Close(fd)
	if g.receipt() == nil {
		return -1, nil
	}
	return -1, errors.Join(errors.New("cannot verify launch lock"), err)
}

// Across an in-place upgrade the previous supervisor is still a direct
// child. Only that supervisor holds the attempt's reserved exit record.
// Check both kernel relationships after opening the pidfd, then check
// liveness last so neither lookup can refer to a replacement process.
func pinLegacySupervisor(root string, leader int, birth string) (int, error) {
	fd, err := unix.PidfdOpen(leader, 0)
	if err != nil {
		return -1, errors.Join(errLegacyOwnership, err)
	}
	var info unix.Siginfo
	err = unix.Waitid(unix.P_PIDFD, fd, &info, unix.WEXITED|unix.WNOHANG|unix.WNOWAIT, nil)
	if err == nil && holdsExitRecord(root, leader) {
		same, statErr := sameProcess(leader, birth)
		live, pollErr := running(fd)
		if same && live && statErr == nil && pollErr == nil {
			return fd, nil
		}
	}
	unix.Close(fd)
	return -1, errLegacyOwnership
}

func holdsExitRecord(root string, leader int) bool {
	// The worker's direct children include other supervisors and tools.
	// Require the inherited supervisor invocation as well as the open file.
	cmdline, err := os.ReadFile(fmt.Sprintf("/proc/%d/cmdline", leader))
	if err != nil || !strings.HasSuffix(string(cmdline), "\x00"+childArg+"\x00supervise\x00"+planPath(root)+"\x00") {
		return false
	}
	record, err := os.Stat(exitPath(root))
	if err != nil || !record.Mode().IsRegular() {
		return false
	}
	dir := fmt.Sprintf("/proc/%d/fd", leader)
	entries, err := os.ReadDir(dir)
	if err != nil {
		return false
	}
	for _, entry := range entries {
		f, err := os.Stat(filepath.Join(dir, entry.Name()))
		if err == nil && os.SameFile(record, f) {
			return true
		}
	}
	return false
}

// children is a list of candidates only. The kernel exposes one child list
// per thread. An exiting thread may vanish between the two reads.
func children(pid int) (map[int]bool, error) {
	dir := fmt.Sprintf("/proc/%d/task", pid)
	threads, err := os.ReadDir(dir)
	if os.IsNotExist(err) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	out := map[int]bool{}
	for _, t := range threads {
		path := filepath.Join(dir, t.Name(), "children")
		data, err := os.ReadFile(path)
		if os.IsNotExist(err) {
			if _, statErr := os.Stat(filepath.Dir(path)); os.IsNotExist(statErr) {
				continue
			}
		}
		if err != nil {
			return nil, err
		}
		for _, s := range strings.Fields(string(data)) {
			child, err := strconv.Atoi(s)
			if err != nil || child <= 0 {
				return nil, errors.New("invalid kernel child list")
			}
			out[child] = true
		}
	}
	return out, nil
}

func running(fd int) (bool, error) {
	fds := []unix.PollFd{{Fd: int32(fd), Events: unix.POLLIN}}
	n, err := unix.Poll(fds, 0)
	if err == nil && fds[0].Revents&unix.POLLNVAL != 0 {
		return false, unix.EBADF
	}
	return n == 0, err
}

// Prove each edge while both endpoints are pinned. Recheck the parent's
// liveness last: its number could otherwise have been recycled before the
// child list was read. Exited handles can never signal their replacements.
func walkChildren(pid, parent int, visit func(pid, fd int) error) error {
	candidates, err := children(pid)
	if err != nil || len(candidates) == 0 {
		return err
	}
	return visitChildren(pid, parent, candidates, visit)
}

func visitChildren(pid, parent int, candidates map[int]bool, visit func(pid, fd int) error) error {
	pins := make(map[int]int)
	defer func() {
		for _, fd := range pins {
			unix.Close(fd)
		}
	}()
	for child := range candidates {
		fd, err := unix.PidfdOpen(child, 0)
		if err == unix.ESRCH {
			continue
		}
		if err != nil {
			return err
		}
		pins[child] = fd
	}
	current, err := children(pid)
	if err != nil {
		return err
	}
	if live, err := running(parent); err != nil || !live {
		return err
	}
	for child, fd := range pins {
		if !current[child] {
			continue
		}
		if err := visit(child, fd); err != nil {
			return err
		}
		if err := walkChildren(child, fd, visit); err != nil {
			return err
		}
	}
	return nil
}

func sendPinned(fd int, sig syscall.Signal) error {
	err := unix.PidfdSendSignal(fd, sig, nil, 0)
	if err == unix.ESRCH {
		return nil
	}
	return err
}

func (g *reaperGroup) walk(visit func(pid, fd int) error) error {
	fd, err := g.pin()
	if fd < 0 {
		return err
	}
	defer unix.Close(fd)
	if err := visit(g.leader, fd); err != nil {
		return err
	}
	return walkChildren(g.leader, fd, visit)
}

func (g *reaperGroup) members() ([]int, error) {
	var pids []int
	err := g.walk(func(pid, fd int) error {
		pids = append(pids, pid)
		return nil
	})
	return pids, custodyError(err)
}

func (g *reaperGroup) memory() (uint64, float64, error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	pids, err := g.members()
	if err != nil {
		return 0, 0, err
	}
	return processUsage(pids, g.cpu, &g.gone)
}

func (g *reaperGroup) freeze() error {
	deadline := time.Now().Add(2 * time.Second)
	for {
		changed := false
		err := g.walk(func(pid, fd int) error {
			f, err := statFields(pid)
			if err == unix.ESRCH || err == nil && (f[0] == "T" || deadThreadGroup(f)) {
				return nil
			}
			if err != nil {
				return err
			}
			changed = true
			return sendPinned(fd, unix.SIGSTOP)
		})
		if err != nil || !changed {
			return err
		}
		if time.Now().After(deadline) {
			return os.ErrDeadlineExceeded
		}
		time.Sleep(time.Millisecond)
	}
}

func (g *reaperGroup) thaw(background bool) error {
	return g.walk(func(pid, fd int) error { return sendPinned(fd, unix.SIGCONT) })
}

// Never kill the proof owner. Stop its children, including the launcher.
// Only the supervisor's final wait and receipt can complete Done.
func (g *reaperGroup) kill() error {
	stop := time.Now().Add(2 * time.Second)
	for {
		alive := false
		err := g.walk(func(pid, fd int) error {
			if pid == g.leader {
				alive = true
				return sendPinned(fd, unix.SIGCONT)
			}
			return sendPinned(fd, unix.SIGKILL)
		})
		if err == nil && !alive {
			return nil
		}
		if errors.Is(err, errMissingDrain) || errors.Is(err, errLegacyOwnership) {
			return err
		}
		if time.Now().After(stop) {
			return errors.Join(os.ErrDeadlineExceeded, err)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func signalLeader(p *process) error {
	if g, ok := p.g.(*reaperGroup); ok {
		fd, err := g.pin()
		if fd < 0 {
			return err
		}
		defer unix.Close(fd)
		return sendPinned(fd, unix.SIGTERM)
	}
	return signalMember(p.g, p.leader, p.birth, unix.SIGTERM)
}

func checkSession(g group) error {
	if r, ok := g.(*reaperGroup); ok {
		return r.receipt()
	}
	return nil
}

// After the confiner exits, only this supervisor can reap its remaining
// children. __WALL includes non-SIGCHLD clone children. Even a scan that
// misses a concurrent fork cannot manufacture ECHILD.
func reapOrphans(lock *os.File, cooperative bool) {
	sent := deviceStops{}
	defer sent.close()
	// Dropping the subreaper on a transient error would strand orphans
	// outside any known tree. Flag the lock for workers (including an
	// adopter) and retain the children until wait proves their exit.
	for {
		err := drainChildren(cooperative, sent)
		if err == nil {
			return
		}
		if markErr := lock.Truncate(1); markErr != nil {
			fmt.Fprintln(os.Stderr, "mycelium runtime: mark blocked child drain:", markErr)
		}
		time.Sleep(capPeriod)
	}
}

func drainChildren(cooperative bool, sent deviceStops) error {
	self := os.Getpid()
	fd, err := unix.PidfdOpen(self, 0)
	if err != nil {
		return err
	}
	defer unix.Close(fd)
	for {
		pid, err := unix.Wait4(-1, nil, unix.WNOHANG|unix.WALL, nil)
		switch {
		case err == unix.EINTR || pid > 0:
			continue
		case err == unix.ECHILD:
			return nil
		case err != nil:
			return err
		}
		err = walkChildren(self, fd, func(pid, child int) error {
			if !cooperative {
				return sendPinned(child, unix.SIGKILL)
			}
			return sent.sendOnce(pid, child)
		})
		if err != nil {
			return err
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func leaderAlive(g group, leader int, birth string) (bool, error) {
	if r, ok := g.(*reaperGroup); ok {
		fd, err := r.pin()
		if fd < 0 {
			return false, err
		}
		unix.Close(fd)
		return true, nil
	}
	live, err := sameProcess(leader, birth)
	if !live || err != nil {
		return false, err
	}
	return stillMember(g, leader)
}

// Keep the exact signalled generations across scans and cleanup retries.
// A second TERM could interrupt a cooperative save after handlers reset.
type deviceStops map[int]int

func (sent deviceStops) close() {
	for _, fd := range sent {
		unix.Close(fd)
	}
}

func (sent deviceStops) terminate(g group, pid int) error {
	fd, err := unix.PidfdOpen(pid, 0)
	if err == unix.ESRCH {
		return nil
	}
	if err != nil {
		return err
	}
	defer unix.Close(fd)
	if member, err := stillMember(g, pid); err != nil || !member {
		return err
	}
	return sent.sendOnce(pid, fd)
}

func (sent deviceStops) sendOnce(pid, child int) error {
	if previous, ok := sent[pid]; ok {
		if live, err := running(previous); err != nil || live {
			return err
		}
		unix.Close(previous)
		delete(sent, pid)
	}
	held, err := unix.FcntlInt(uintptr(child), unix.F_DUPFD_CLOEXEC, 0)
	if err != nil {
		return err
	}
	if err := sendPinned(child, unix.SIGTERM); err != nil {
		unix.Close(held)
		return err
	}
	sent[pid] = held
	return nil
}

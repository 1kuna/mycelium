package runtime

import (
	"bufio"
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"log"
	"maps"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	goruntime "runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"golang.org/x/sys/unix"

	"mycelium/v7/contract"
)

const (
	cgroupRoot = "/sys/fs/cgroup"
	workerLeaf = "worker"
)

// cgroupGroup is one attempt's cgroup under the worker slice: memory cap,
// CPU weight, freeze and exact kill by the kernel.
type cgroupGroup struct {
	path  string
	fd    *os.File // held until the supervisor is placed (CLONE_INTO_CGROUP)
	probe bool     // its limit is outside the payload namespace

	mu      sync.Mutex
	tasks   map[int]taskTime // as last read
	tasksAt float64          // the group's CPU seconds then
	pressed time.Duration    // how long any of them had waited then
	delayed float64          // seconds they waited for a processor, all together
	cores   int              // that those which waited may use
	due     time.Time        // when to look at them again
}

// taskTime is what a task ran, and waited for a processor, in nanoseconds.
type taskTime struct{ ran, waited int64 }

// setupSlice prepares the delegated slice: the worker moves itself into a
// leaf when it lives in the slice (cgroup v2 forbids processes beside
// enabled controllers), then enables the controllers attempts use.
func setupSlice(ctx context.Context, slice string) (string, error) {
	if isUnit(slice) {
		group, err := jobsGroup(ctx, slice)
		if err != nil {
			return "", err
		}
		slice = group
	}
	if !filepath.IsAbs(slice) || !strings.HasPrefix(slice, cgroupRoot+"/") {
		slice = filepath.Join(cgroupRoot, slice)
	}
	if _, err := os.Stat(filepath.Join(slice, "cgroup.controllers")); err != nil {
		return "", fmt.Errorf("runtime: worker slice %s is not a cgroup v2 directory: %w", slice, err)
	}
	self, err := ownCgroup()
	if err != nil {
		return "", err
	}
	if err := keepOldJobs(slice, self); err != nil {
		log.Printf("worker: jobs of an earlier release: %v", err)
	}
	return slice, prepare(slice, self)
}

// prepare makes room for jobs in slice, where self is the worker's cgroup.
func prepare(slice, self string) error {
	if self == slice {
		self = filepath.Join(slice, workerLeaf)
		if err := moveInto(self, strconv.Itoa(os.Getpid())); err != nil {
			return fmt.Errorf("runtime: move worker into its leaf: %w", err)
		}
	}
	if err := enableControllers(slice); err != nil {
		return err
	}
	preferWorker(slice, self)
	return nil
}

// keepOldJobs prepares the worker's own unit too while jobs of a release that
// kept them there still run in it. Without that, a worker which systemd started
// anew would have no more of the processors than one of those jobs.
//
// Delete it, and besideUnit's callers, once no job runs in a worker's unit.
func keepOldJobs(slice, self string) error {
	unit := workerUnit(slice, self)
	if unit == "" {
		return nil
	}
	entries, err := os.ReadDir(unit)
	if err != nil || !slices.ContainsFunc(entries, func(e fs.DirEntry) bool { return e.IsDir() && e.Name() != workerLeaf }) {
		return err
	}
	return prepare(unit, self)
}

func moveInto(group string, pids ...string) error {
	if err := os.MkdirAll(group, 0o755); err != nil {
		return err
	}
	for _, pid := range pids {
		if err := os.WriteFile(filepath.Join(group, "cgroup.procs"), []byte(pid), 0); err != nil && !errors.Is(err, syscall.ESRCH) {
			return err
		}
	}
	return nil
}

func enableControllers(group string) error {
	controllers := "+cpu +memory"
	if lists(filepath.Join(group, "cgroup.controllers"), "io") {
		controllers += " +io" // the service manager delegates io only where asked (Delegate=)
	}
	if err := os.WriteFile(filepath.Join(group, "cgroup.subtree_control"), []byte(controllers), 0); err != nil {
		return fmt.Errorf("runtime: enable %s controllers in %s: %w", controllers, group, err)
	}
	return nil
}

func lists(file, controller string) bool {
	data, err := os.ReadFile(file)
	return err == nil && slices.Contains(strings.Fields(string(data)), controller)
}

func isUnit(slice string) bool {
	return strings.HasSuffix(slice, ".service") && !strings.Contains(slice, "/")
}

// jobsGroup is the cgroup that holds the installed worker's jobs: a unit of
// its own beside the worker's, which nothing restarts.
//
// Jobs outlive the worker, so they can't live in its unit. Since version 258
// systemd starts a service's process in the unit's own cgroup, which the
// kernel refuses while the jobs' controllers are on there: the worker stays
// down. Later releases first turn those controllers off, and the jobs lose
// their limits. A holder keeps the unit alive while no job runs.
func jobsGroup(ctx context.Context, unit string) (string, error) {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, "systemctl", "--user", "show", "--property=ControlGroup", "--value", unit)
	cmd.WaitDelay = 100 * time.Millisecond
	out, err := cmd.Output()
	worker := strings.TrimSpace(string(out))
	if err != nil {
		if ctx.Err() != nil {
			err = ctx.Err()
		}
		var failure *exec.ExitError
		if errors.As(err, &failure) && len(failure.Stderr) > 0 {
			err = fmt.Errorf("%w: %s", err, strings.TrimSpace(string(failure.Stderr)))
		}
		return "", fmt.Errorf("could not read the cgroup for %s with systemctl --user: %w. Start the worker with its user service or use foreground settings with an empty slice", unit, err)
	}
	if worker == "" {
		return "", fmt.Errorf("systemd has no active cgroup for %s. Start the worker with its user service or use foreground settings with an empty slice", unit)
	}
	parent, jobs := filepath.Dir(worker), contract.JobsUnit(unit)
	group := filepath.Join(cgroupRoot, parent, jobs)
	// Jobs can outlive the holder too. Their group then serves as it is.
	if _, err := os.Stat(group); err == nil {
		return group, settleHolder(group)
	}
	cmd = exec.CommandContext(ctx, "systemd-run", "--user", "--quiet", "--collect", "--unit="+jobs, "--slice="+filepath.Base(parent),
		"--description=Mycelium jobs, which outlive their worker",
		"--property=Type=exec", // it is in its cgroup once this returns
		"--property=Delegate=memory cpu io", "--property=KillMode=process",
		"sleep", "infinity")
	cmd.WaitDelay = 100 * time.Millisecond
	if out, err := cmd.CombinedOutput(); err != nil {
		if ctx.Err() != nil {
			err = ctx.Err()
		}
		return "", fmt.Errorf("runtime: start %s: %w: %s", jobs, err, strings.TrimSpace(string(out)))
	}
	return group, settleHolder(group)
}

// settleHolder moves the holder out of the way of the jobs' controllers.
// systemd can do it (DelegateSubgroup=), but only from version 254 on.
func settleHolder(group string) error {
	pids, err := os.ReadFile(filepath.Join(group, "cgroup.procs"))
	if err == nil {
		err = moveInto(filepath.Join(group, contract.JobsHolder), strings.Fields(string(pids))...)
	}
	if err != nil {
		return fmt.Errorf("runtime: the holder of %s: %w", group, err)
	}
	return nil
}

// workerUnit is the cgroup of the worker's own unit when slice is the jobs
// unit beside it, else "".
func workerUnit(slice, self string) string {
	if unit := besideUnit(slice); unit != "" && within(unit, self) {
		return unit
	}
	return ""
}

// besideUnit is the other of the two cgroups that can hold an installed
// worker's jobs: its own unit and the jobs unit beside it. A release may start
// jobs in either, and the next one, older or newer, must still adopt them.
func besideUnit(group string) string {
	dir, unit := filepath.Split(group)
	if !strings.HasSuffix(unit, ".service") {
		return ""
	}
	if worker, ok := strings.CutSuffix(unit, contract.JobsUnit("")); ok {
		return dir + worker + ".service"
	}
	return dir + contract.JobsUnit(unit)
}

// preferWorker keeps the worker answering whatever its jobs ask for.
func preferWorker(slice, self string) {
	if unit := workerUnit(slice, self); unit != "" {
		// The units divide the processors evenly, so all the jobs together
		// leave the worker what it needs.
		if err := setQueueDiskWeight(unit, filepath.Base(unit)); err != nil {
			log.Printf("worker: set control I/O weight: %v", err)
		}
	}
	if self == filepath.Join(slice, workerLeaf) {
		if err := (&cgroupGroup{path: self}).write("cpu.weight", strconv.Itoa(mostWeight)); err != nil {
			log.Printf("worker: set its processor share: %v", err)
		}
		if err := setDiskWeight(self, contract.ControlDiskWeight); err != nil {
			log.Printf("worker: set control I/O weight: %v", err)
		}
	}
}

// PreferQueueIO applies the installed queue's weight even when its unit
// predates IOWeight. A standalone queue keeps the weight of its caller.
func PreferQueueIO(unit string) error {
	self, err := ownCgroup()
	if err != nil {
		return nil
	}
	return setQueueDiskWeight(self, unit)
}

func setQueueDiskWeight(self, unit string) error {
	if filepath.Base(self) != unit {
		return nil
	}
	path := filepath.Join(self, "io.weight")
	current, err := os.ReadFile(path)
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("runtime: read %s: %w", path, err)
	}
	if first, _, _ := strings.Cut(string(current), "\n"); first != "default 100" {
		return nil // the service manager set a weight
	}
	return setDiskWeight(self, contract.ControlDiskWeight)
}

func ownCgroup() (string, error) {
	data, err := os.ReadFile("/proc/self/cgroup")
	if err != nil {
		return "", err
	}
	for _, line := range strings.Split(string(data), "\n") {
		if rest, ok := strings.CutPrefix(line, "0::"); ok {
			return filepath.Join(cgroupRoot, rest), nil
		}
	}
	return "", fmt.Errorf("runtime: not on the cgroup v2 hierarchy")
}

// JobScope lists the visible launch cgroups, with the jobs unit first when
// one is configured. That entry is kept even while its directory is absent.
type JobScope struct {
	Groups      []string
	Unit        string
	UnitMissing bool
	Note        string
}

func JobCgroups(slice string) JobScope {
	unavailable := JobScope{Note: "cgroup v2 limits unavailable; using host readings"}
	if _, err := os.Stat(filepath.Join(cgroupRoot, "cgroup.controllers")); err != nil {
		return unavailable
	}
	group := filepath.Join(cgroupRoot, slice)
	var scope JobScope
	switch {
	case slice == "" || isUnit(slice):
		self, err := ownCgroup()
		if err != nil {
			return unavailable
		}
		group = self
		if isUnit(slice) {
			scope.Unit = contract.JobsUnit(slice)
			for part := self; part != cgroupRoot && within(cgroupRoot, part); part = filepath.Dir(part) {
				if filepath.Base(part) == slice {
					group = filepath.Join(filepath.Dir(part), scope.Unit)
					break
				}
			}
			if group == self {
				// Pre-install inventory has no jobs unit in its launch context yet.
				scope.Groups = []string{""}
				scope.UnitMissing = true
			}
		}
	case filepath.IsAbs(slice) && within(cgroupRoot, slice):
		group = filepath.Clean(slice)
	}
	if !within(cgroupRoot, group) {
		return unavailable
	}
	if strings.HasSuffix(group, contract.JobsUnit("")) {
		scope.Unit = filepath.Base(group)
	}
	for path := group; path != cgroupRoot; path = filepath.Dir(path) {
		_, err := os.Stat(path)
		if errors.Is(err, fs.ErrNotExist) {
			if path == group && scope.Unit != "" && !scope.UnitMissing {
				scope.Groups = append(scope.Groups, path)
				scope.UnitMissing = true
			}
			scope.Note = "jobs cgroup unavailable; using visible launch ancestors"
			continue
		}
		scope.Groups = append(scope.Groups, path)
	}
	if scope.UnitMissing {
		scope.Note = "jobs cgroup unavailable; using known limits and visible launch ancestors"
	}
	// With a private cgroup namespace, the mount root can itself be limited.
	scope.Groups = append(scope.Groups, cgroupRoot)
	return scope
}

// JobUnitLimits asks the user manager for the settings that apply when a
// missing jobs unit is started. It also accounts for the unit's drop-ins.
func JobUnitLimits(unit string) map[string]string {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	out, err := exec.CommandContext(ctx, "systemctl", "--user", "show",
		"--property=MemoryMax,CPUQuotaPerSecUSec,AllowedCPUs", "--", unit).Output()
	if err != nil {
		return nil
	}
	limits := make(map[string]string)
	for line := range strings.Lines(string(out)) {
		name, value, _ := strings.Cut(strings.TrimSpace(line), "=")
		switch name {
		case "MemoryMax":
			if value == "infinity" {
				value = "max"
			}
			limits["memory.max"] = value
		case "CPUQuotaPerSecUSec":
			if value == "infinity" {
				limits["cpu.max"] = "max 1000000"
			} else if duration, err := time.ParseDuration(strings.ReplaceAll(strings.Join(strings.Fields(value), ""), "min", "m")); err == nil {
				limits["cpu.max"] = strconv.FormatInt(duration.Microseconds(), 10) + " 1000000"
			}
		case "AllowedCPUs":
			limits["cpuset.cpus.effective"] = strings.Join(strings.Fields(value), ",")
		}
	}
	return limits
}

var unsafeName = regexp.MustCompile(`[^A-Za-z0-9._-]`)

// newCgroups makes launches take turns: the first may have to make the jobs
// unit again, and the others need it finished.
var newCgroups sync.Mutex

func (h linuxHost) newCgroup(p *plan) (*cgroupGroup, error) {
	newCgroups.Lock()
	defer newCgroups.Unlock()
	name := attemptCgroup(p.Ref)
	g := &cgroupGroup{path: filepath.Join(h.slice, name), probe: p.RAMProbe}
	err := os.Mkdir(g.path, 0o755)
	if errors.Is(err, fs.ErrExist) {
		// A worker that died while it launched this attempt left its group.
		// The kernel refuses to remove one that holds a process.
		os.Remove(filepath.Join(g.path, limitLeaf))
		os.Remove(g.path)
		err = os.Mkdir(g.path, 0o755)
	} else if unit, ok := strings.CutSuffix(h.slice, contract.JobsUnit("")); ok && errors.Is(err, fs.ErrNotExist) {
		// The holder was killed, and the group went with its last job.
		if _, err = setupSlice(context.Background(), filepath.Base(unit)+".service"); err == nil {
			err = os.Mkdir(g.path, 0o755)
		}
	}
	if err != nil {
		return nil, fmt.Errorf("runtime: attempt cgroup: %w", err)
	}
	if err := g.configure(p.MemoryLimit); err != nil {
		g.close()
		return nil, err
	}
	if p.RAMProbe {
		outer, outerErr := os.ReadFile(filepath.Join(g.attemptPath(), "memory.max"))
		inner, innerErr := os.ReadFile(filepath.Join(g.path, "memory.max"))
		if outerErr != nil || innerErr != nil || strings.TrimSpace(string(outer)) != strconv.FormatUint(p.MemoryLimit, 10) ||
			strings.TrimSpace(string(inner)) != "max" {
			g.close()
			return nil, errors.New("runtime: the trial RAM limit could not be confirmed")
		}
	}
	if err := setShare(g.attemptPath(), p.Share, p.Cores); err != nil {
		g.close()
		return nil, err
	}
	fd, err := os.Open(g.path)
	if err != nil {
		g.close()
		return nil, err
	}
	g.fd = fd
	return g, nil
}

// Linux selects the highest memory.oom.group between the victim and
// the OOM domain. Give each capped job two boundaries. An ancestor or
// global OOM selects the outer group (or higher). Only the job's own
// memory.max can select the inner group. Both contain just this attempt.
// A RAM probe bounds the outer group and shows the payload only the inner one.
const limitLeaf = "limit"

func (g *cgroupGroup) configure(limit uint64) error {
	if limit == 0 {
		return g.limit(0)
	}
	leaf := filepath.Join(g.path, limitLeaf)
	if err := os.Mkdir(leaf, 0o755); err != nil {
		return fmt.Errorf("runtime: attempt memory cgroup: %w", err)
	}
	g.path = leaf
	return g.limit(limit)
}

// restore gives a running attempt back the accounting and limits that
// something else took. Memory it was charged for meanwhile stays charged to
// the group around it.
func (g *cgroupGroup) restore(limit uint64) error {
	if _, err := os.Stat(g.path); errors.Is(err, fs.ErrNotExist) {
		return nil // it has ended
	}
	if err := enableControllers(filepath.Dir(g.attemptPath())); err != nil {
		return err
	}
	return g.limit(limit)
}

func (g *cgroupGroup) limit(limit uint64) error {
	target := g
	if outer := (&cgroupGroup{path: g.attemptPath()}); outer.path != g.path {
		if err := errors.Join(outer.write("memory.oom.group", "1"), outer.write("cgroup.subtree_control", "+memory")); err != nil {
			return err
		}
		if g.probe {
			target = outer
		}
	}
	if err := target.write("memory.oom.group", "1"); err != nil || limit == 0 {
		return err
	}
	if err := target.write("memory.max", strconv.FormatUint(limit, 10)); err != nil {
		return err
	}
	return target.write("memory.swap.max", "0")
}

// setShare gives a group, a sibling of the others here, its share of the
// processors and the disk.
func setShare(group string, share int, cores float64) error {
	return errors.Join((&cgroupGroup{path: group}).write("cpu.weight", strconv.Itoa(cpuWeight(share, cores))), setDiskWeight(group, max(1, share)))
}

// The file is absent where the I/O controller is unavailable.
func setDiskWeight(group string, weight int) error {
	path := filepath.Join(group, "io.weight")
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_TRUNC, 0)
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("runtime: open %s: %w", path, err)
	}
	_, err = f.WriteString("default " + strconv.Itoa(weight))
	return errors.Join(err, f.Close())
}

// RunBuildVolumeCommand puts the formatter and FUSE server in the build's
// I/O class before either can touch the backing image. The FUSE server
// stays there after it daemonizes. Helpers of the same share use one group
// for the lifetime of the delegated worker unit.
func (r *Runner) RunBuildVolumeCommand(cmd *exec.Cmd, share int) error {
	fd, err := r.configureBuildIO(cmd, share)
	if err != nil {
		return err
	}
	if fd != nil {
		defer fd.Close()
	}
	return cmd.Run()
}

func (r *Runner) configureBuildIO(cmd *exec.Cmd, share int) (*os.File, error) {
	if err := r.init(); err != nil {
		return nil, err
	}
	slice := r.host.(linuxHost).slice
	if slice == "" {
		return nil, nil
	}
	if !lists(filepath.Join(slice, "cgroup.subtree_control"), "io") {
		return nil, nil
	}
	share = max(1, share)
	group := filepath.Join(slice, "env-volume-io-"+strconv.Itoa(share))
	if err := os.MkdirAll(group, 0755); err != nil {
		return nil, err
	}
	if err := setShare(group, share, 1); err != nil {
		return nil, err
	}
	fd, err := os.Open(group)
	if err != nil {
		return nil, err
	}
	if cmd.SysProcAttr == nil {
		cmd.SysProcAttr = &syscall.SysProcAttr{}
	}
	cmd.SysProcAttr.UseCgroupFD = true
	cmd.SysProcAttr.CgroupFD = int(fd.Fd())
	return fd, nil
}

// SetShare also covers adopted trees that an older worker started.
func (p *process) SetShare(share int) error {
	if g, ok := p.g.(*cgroupGroup); ok {
		return setShare(g.attemptPath(), share, p.plan.Cores)
	}
	return nil
}

// hurry gives a job that was asked to leave the highest share: whatever its
// own rank, someone waits for its room.
func (g *cgroupGroup) hurry(cores float64) error {
	return setShare(g.attemptPath(), contract.Share("production", "urgent"), cores)
}

func attemptCgroup(ref contract.AttemptRef) string {
	return fmt.Sprintf("attempt-%s-%d", unsafeName.ReplaceAllString(ref.Job, "_"), ref.Attempt)
}

// PriorBootBuildExited verifies an operator's independent reboot evidence for
// a torn private journal. An installer can write its own working directory,
// so neither the plan nor file timestamps establish exit on their own.
func (r *Runner) PriorBootBuildExited(ctx context.Context, step string, grant time.Time) bool {
	var info unix.Sysinfo_t
	if !r.cfg.Installed || os.Geteuid() == 0 || r.checkManagedCgroup() != nil || unix.Sysinfo(&info) != nil || info.Uptime <= 0 {
		return false
	}
	// Non-isolated installers can share the worker UID. Only the host
	// administrator can publish this evidence in the root-owned run directory.
	const proof = "/run/myce-verified-installer-exit"
	var st unix.Stat_t
	if unix.Lstat(proof, &st) != nil || !operatorProof(st) {
		return false
	}
	raw, err := os.ReadFile(proof)
	if err != nil {
		return false
	}
	boot := time.Now().Add(-time.Duration(info.Uptime+1) * time.Second)
	return r.priorBuildExited(ctx, cgroupRoot, step, grant, boot, raw)
}

func operatorProof(st unix.Stat_t) bool {
	return st.Mode&unix.S_IFMT == unix.S_IFREG && st.Uid == 0 && st.Gid == uint32(os.Getegid()) &&
		st.Mode&0o777 == 0o640 && st.Nlink == 1
}

func (r *Runner) priorBuildExited(ctx context.Context, groupsRoot, step string, grant, boot time.Time, raw []byte) bool {
	var evidence struct {
		BootID string    `json:"boot_id"`
		Step   string    `json:"step"`
		Grant  time.Time `json:"granted"`
		Plan   string    `json:"plan_sha256"`
	}
	if json.Unmarshal(raw, &evidence) != nil || evidence.Step != step || !evidence.Grant.Equal(grant) {
		return false
	}
	id, err := os.ReadFile("/proc/sys/kernel/random/boot_id")
	if err != nil || evidence.BootID == "" || strings.TrimSpace(string(id)) != evidence.BootID {
		return false
	}
	root := filepath.Dir(step)
	if path, err := filepath.EvalSymlinks(root); err != nil || path != root || grant.IsZero() || !grant.Before(boot) {
		return false
	}
	for _, path := range []string{step, planPath(root)} {
		var st unix.Stat_t
		if unix.Lstat(path, &st) != nil || st.Mode&unix.S_IFMT != unix.S_IFREG ||
			st.Uid != uint32(os.Geteuid()) || st.Nlink != 1 || st.Mode&0o022 != 0 || path == step && st.Size != 0 {
			return false
		}
		changed := time.Unix(st.Ctim.Unix())
		if changed.Before(grant) || !changed.Before(boot) {
			return false
		}
	}
	data, err := os.ReadFile(planPath(root))
	var p plan
	if err != nil || fmt.Sprintf("%x", sha256.Sum256(data)) != evidence.Plan ||
		json.Unmarshal(data, &p) != nil || !p.KernelGroup || p.Dirs.Root != root ||
		p.Ref.Attempt != 0 || !strings.HasPrefix(p.Ref.Job, "env-") || unsafeName.MatchString(p.Ref.Job) {
		return false
	}
	work := p.Dirs.Work
	if p.Policy.IsolatedBuild {
		if work != filepath.Join(root, "work", "build") {
			return false
		}
	} else if work != root {
		// Extension setup journals at the cache or view root and runs
		// inside its extension cache. The attested plan binds both paths.
		if !within(root, work) || canonical(work) != work || len(p.Members) != 1 ||
			p.Members[0].Dir != work || !slices.Contains(p.Members[0].Env, contract.EnvExtensionCache+"="+work) {
			return false
		}
	}
	if err := r.OverlayViewsIdle(root); err != nil {
		return false
	}
	group := attemptCgroup(p.Ref)
	groups := map[string]bool{group: true}
	unknown, err := scanCgroups(ctx, groupsRoot, groups)
	return err == nil && !unknown && groups[group]
}

func (r *Runner) checkManagedCgroup() error {
	self, err := ownCgroup()
	if err != nil {
		return err
	}
	slice := WorkerSlice(r.cfg.Slice)
	if slice == "" || slice == cgroupRoot || !within(slice, self) && workerUnit(slice, self) == "" {
		return errors.New("proof of an earlier exit requires the managed cgroup worker")
	}
	var fs unix.Statfs_t
	if err := unix.Statfs(cgroupRoot, &fs); err != nil || fs.Type != unix.CGROUP2_SUPER_MAGIC {
		return errors.New("proof of an earlier exit requires the unified cgroup hierarchy")
	}
	return nil
}

func scanCgroups(ctx context.Context, root string, groups map[string]bool) (bool, error) {
	var unknown bool
	err := filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if err != nil {
			if path != root && errors.Is(err, fs.ErrNotExist) {
				return nil // a removed cgroup cannot be populated
			}
			return err
		}
		if !d.IsDir() {
			return nil
		}
		name := d.Name()
		setup := strings.HasPrefix(name, "attempt-env-") || strings.HasPrefix(name, "myce-attempt-") && strings.HasSuffix(name, ".scope")
		if !setup && !groups[name] {
			return nil
		}
		events, err := os.ReadFile(filepath.Join(path, "cgroup.events"))
		if err != nil {
			if _, statErr := os.Stat(path); errors.Is(err, fs.ErrNotExist) && errors.Is(statErr, fs.ErrNotExist) {
				return nil
			}
			return err
		}
		switch {
		case strings.Contains("\n"+string(events), "\npopulated 1\n"):
			delete(groups, name)
			unknown = unknown || setup
		case !strings.Contains("\n"+string(events), "\npopulated 0\n"):
			return errors.New("cgroup population is unknown")
		}
		return nil
	})
	return unknown, err
}

const mostWeight = 10000 // the kernel's limit

// cpuWeight is the share, for each core the work uses: one core where nothing
// says. All work that someone waits on counts the same here: a model that
// answers a person needs little, but at once. Production on every core of the
// host gets the most there is. The kernel takes whole numbers only, and at a
// smaller scale two ranks of work that uses part of a core would get the same.
func cpuWeight(share int, cores float64) int {
	top := contract.Share("production", "low")
	if share >= contract.Share("interactive", "low") {
		share = top
	}
	part := float64(max(1, share)) / float64(top) * cmp.Or(cores, 1) / float64(goruntime.NumCPU())
	return max(1, min(mostWeight, int(part*mostWeight+0.5)))
}

func (g *cgroupGroup) write(file, value string) error {
	if err := os.WriteFile(filepath.Join(g.path, file), []byte(value), 0); err != nil {
		return fmt.Errorf("runtime: %s: %w", file, err)
	}
	return nil
}

func (g *cgroupGroup) keyed(file string) (map[string]uint64, error) {
	return CgroupCounters(g.path, file)
}

// CgroupCounters reads the named counters in a cgroup v2 stat or events file.
func CgroupCounters(group, file string) (map[string]uint64, error) {
	f, err := os.Open(filepath.Join(group, file))
	if err != nil {
		return nil, err
	}
	defer f.Close()
	out := map[string]uint64{}
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		if k, v, ok := strings.Cut(sc.Text(), " "); ok {
			out[k], _ = strconv.ParseUint(v, 10, 64)
		}
	}
	return out, sc.Err()
}

func (g *cgroupGroup) id() string { return "cgroup:" + g.path }

func (g *cgroupGroup) started(int, string) {
	if g.fd != nil {
		g.fd.Close()
		g.fd = nil
	}
}

func (g *cgroupGroup) contained() bool { return true }

func (g *cgroupGroup) members() ([]int, error) {
	return g.pids("cgroup.procs")
}

func (g *cgroupGroup) pids(file string) ([]int, error) {
	data, err := os.ReadFile(filepath.Join(g.path, file))
	if os.IsNotExist(err) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var out []int
	for _, f := range strings.Fields(string(data)) {
		if pid, err := strconv.Atoi(f); err == nil {
			out = append(out, pid)
		}
	}
	return out, nil
}

// waitEvent waits until cgroup.events shows key at want. The kernel updates
// it asynchronously after a kill request.
func (g *cgroupGroup) waitEvent(key string, want uint64, stalled func() error) error {
	pause := time.Millisecond
	for {
		ev, err := g.keyed("cgroup.events")
		if os.IsNotExist(err) {
			return nil
		}
		if err != nil {
			return err
		}
		value, ok := ev[key]
		if !ok {
			return fmt.Errorf("runtime: cgroup.events has no %s counter", key)
		}
		if value == want {
			return nil
		}
		if stalled != nil {
			if err := stalled(); err != nil {
				return err
			}
		}
		time.Sleep(pause)
		pause = min(2*pause, 50*time.Millisecond)
	}
}

// background leaves the share as it is: it ranks the job among the worker's own,
// and the owner's programs run in other groups.
func (g *cgroupGroup) background(bool, float64) error { return nil }

func (g *cgroupGroup) kill() error {
	err := g.write("cgroup.kill", "1")
	if errors.Is(err, os.ErrNotExist) || errors.Is(err, syscall.ENODEV) {
		return nil // removed already, which the kernel allows only once it is empty
	}
	if err != nil {
		return err
	}
	return g.waitKilled(statFields)
}

// drainPatience is longer than a GPU driver takes to close a killed process's
// context, which it does in uninterruptible sleep.
const drainPatience = time.Second

// Once the kernel accepts SIGKILL, threads that stay in uninterruptible sleep
// for drainPatience prove a blocked drain. The watcher still needs the
// populated=0 event before it can close Done and release custody.
func (g *cgroupGroup) waitKilled(stat func(int) ([]string, error)) error {
	var previous map[int]string
	var since time.Time
	return g.waitEvent("populated", 0, func() error {
		threads, err := g.pids("cgroup.threads")
		if err != nil {
			return err
		}
		blocked := make(map[int]string, len(threads))
		for _, tid := range threads {
			fields, err := stat(tid)
			if err != nil || fields[0] != "D" {
				continue
			}
			blocked[tid] = fields[19]
		}
		if len(blocked) == 0 || len(blocked) != len(threads) {
			previous = nil
			return nil
		}
		if !maps.Equal(previous, blocked) {
			previous, since = blocked, time.Now()
		}
		if time.Since(since) >= drainPatience {
			return errDrainBlocked
		}
		return nil
	})
}

// The RAM footprint is the counting rule's anon + shmem + kernel, excluding
// page cache.
func (g *cgroupGroup) usage() (usage, error) {
	st, err := g.keyed("memory.stat")
	if err != nil {
		return usage{}, err
	}
	cpu, err := g.keyed("cpu.stat")
	if err != nil {
		return usage{}, err
	}
	// A memory-limit leaf has no I/O controller. The attempt group records
	// I/O for the whole subtree, including stalls.
	u := usage{ram: st["anon"] + st["shmem"] + st["kernel"], cpu: float64(cpu["usage_usec"]) / 1e6, disk: groupDisk(g.attemptPath()),
		// The time in which every task that could run waited for a processor.
		waited: groupPressure(g.path, "cpu", "full")}
	g.delays(&u)
	if _, ok := st["kernel"]; !ok {
		return u, fmt.Errorf("runtime: memory.stat has no kernel counter")
	}
	return u, nil
}

// delays adds up how long the tasks of a group waited for a processor. The
// kernel keeps that for each task and forgets it when the task ends, so those
// that ended count like the ones still there. It looks at them only when any
// has waited since the last time, and spends a hundredth of a core on it at
// most: with thousands of threads it leaves u without an answer until the next
// look is due.
func (g *cgroupGroup) delays(u *usage) {
	g.mu.Lock()
	defer g.mu.Unlock()
	pressed := groupPressure(g.path, "cpu", "some")
	if g.tasks != nil && pressed == g.pressed {
		u.runnable, u.pressed, u.cores = u.cpu+g.delayed, pressed, g.cores
		return
	}
	began := time.Now()
	if began.Before(g.due) {
		return
	}
	var may unix.CPUSet
	tids, _ := g.pids("cgroup.threads")
	now, ran, waited := make(map[int]taskTime, len(tids)), int64(0), int64(0)
	for _, tid := range tids {
		t, ok := readTaskTime(tid)
		if !ok {
			continue
		}
		last := g.tasks[tid]
		if t.ran < last.ran {
			last = taskTime{} // another task with its number
		}
		now[tid] = t
		var on unix.CPUSet
		if t.waited > last.waited && unix.SchedGetaffinity(tid, &on) == nil {
			for i := range on {
				may[i] |= on[i]
			}
		}
		ran, waited = ran+t.ran-last.ran, waited+t.waited-last.waited
	}
	if g.tasks != nil {
		all := float64(waited) / 1e9
		if ran > 0 {
			all = max(all, float64(waited)/float64(ran)*(u.cpu-g.tasksAt))
		}
		g.delayed += all
	}
	g.tasks, g.tasksAt, g.pressed, g.cores = now, u.cpu, pressed, may.Count()
	g.due = time.Now().Add(100 * time.Since(began))
	u.runnable, u.pressed, u.cores = u.cpu+g.delayed, pressed, g.cores
}

// HostDiskBytes counts every byte moved on the host's physical disks.
func HostDiskBytes() uint64 { return groupDisk(cgroupRoot).Bytes() }

// groupDisk reads a cgroup's I/O counters, nil when its slice was not
// delegated the controller.
func groupDisk(path string) *contract.DiskUse {
	data, err := os.ReadFile(filepath.Join(path, "io.stat"))
	if err != nil {
		return nil
	}
	use := diskUse(string(data), func(dev string) bool {
		_, err := os.Stat("/sys/dev/block/" + dev + "/device")
		return err == nil
	})
	use.StallSeconds = groupPressure(path, "io", "some").Seconds()
	return use
}

// groupPressure is how long some, or a full stop of all, of a cgroup's tasks
// waited for a resource; 0 where the kernel doesn't count that.
func groupPressure(path, resource, kind string) time.Duration {
	data, _ := os.ReadFile(filepath.Join(path, resource+".pressure"))
	for line := range strings.Lines(string(data)) {
		if total, ok := strings.CutPrefix(line, kind+" "); ok {
			_, total, _ = strings.Cut(total, "total=")
			usec, _ := strconv.ParseUint(strings.TrimSpace(total), 10, 64)
			return time.Duration(usec) * time.Microsecond
		}
	}
	return 0
}

// diskUse adds up physical disks. A write through a loop or mapped device
// appears again on the disk that backs it.
func diskUse(stat string, physical func(dev string) bool) *contract.DiskUse {
	use := &contract.DiskUse{}
	for line := range strings.Lines(stat) {
		f := strings.Fields(line)
		if len(f) < 2 || !physical(f[0]) {
			continue
		}
		for _, field := range f[1:] {
			k, v, _ := strings.Cut(field, "=")
			n, _ := strconv.ParseUint(v, 10, 64)
			switch k {
			case "rbytes":
				use.ReadBytes += n
			case "wbytes":
				use.WriteBytes += n
			case "rios":
				use.Reads += n
			case "wios":
				use.Writes += n
			}
		}
	}
	return use
}

// peak is memory.peak: every byte charged to the cgroup, page cache too, so
// at most the counting rule's own peak plus cache (Linux 5.19 and later).
func (g *cgroupGroup) peak() uint64 {
	data, err := os.ReadFile(filepath.Join(g.path, "memory.peak"))
	if err != nil {
		return 0
	}
	n, _ := strconv.ParseUint(strings.TrimSpace(string(data)), 10, 64)
	return n
}

func (g *cgroupGroup) oomKilled() (killed, atLimit bool) {
	ev, err := g.keyed("memory.events")
	if err != nil {
		return false, false
	}
	groups, counted := ev["oom_group_kill"]
	victim := ev["oom_kill"] > 0
	// A nested limit with a group counter distinguishes a host victim
	// even after a failed local allocation. Older kernels and single-level
	// custody record only local OOMs and victims as evidence of a cap hit.
	local := ev["oom"] > 0
	if g.probe {
		// The outer group reports the allocation failure. The leaf reports
		// the victim, which can also be killed by a host-wide shortage.
		outer, _ := (&cgroupGroup{path: g.attemptPath()}).keyed("memory.events.local")
		local = outer["oom"] > 0
	} else if counted && g.attemptPath() != g.path {
		local = groups > 0
	}
	return victim || groups > 0, victim && local
}

// Custody records the leaf. Uncapped and pre-upgrade attempts have one level.
func (g *cgroupGroup) attemptPath() string {
	if filepath.Base(g.path) == limitLeaf {
		return filepath.Dir(g.path)
	}
	return g.path
}

func (g *cgroupGroup) close() {
	g.started(0, "")
	if g.probe {
		var dirs []string
		_ = filepath.WalkDir(g.path, func(path string, entry fs.DirEntry, err error) error {
			if err == nil && entry.IsDir() && path != g.path {
				dirs = append(dirs, path)
			}
			return nil
		})
		for _, path := range slices.Backward(dirs) {
			_ = os.Remove(path)
		}
	}
	os.Remove(g.path)
	if outer := g.attemptPath(); outer != g.path {
		os.Remove(outer)
	}
}

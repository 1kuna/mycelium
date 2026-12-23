package runtime

import (
	"bufio"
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
	"slices"
	"strconv"
	"strings"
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
	path   string
	fd     *os.File // held until the supervisor is placed (CLONE_INTO_CGROUP)
	weight int
}

// setupSlice prepares the delegated slice: the worker moves itself into a
// leaf when it lives in the slice (cgroup v2 forbids processes beside
// enabled controllers), then enables the controllers attempts use.
func setupSlice(slice string) (string, error) {
	if strings.HasSuffix(slice, ".service") && !strings.Contains(slice, "/") {
		// The installed worker's own unit: systemd delegates its cgroup and
		// runs the worker in the "worker" subgroup (DelegateSubgroup).
		out, err := exec.Command("systemctl", "--user", "show", "--property=ControlGroup", "--value", slice).Output()
		group := strings.TrimSpace(string(out))
		if err != nil || group == "" {
			return "", fmt.Errorf("runtime: the cgroup of %s is unknown: %v", slice, err)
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
	if self == slice {
		self = filepath.Join(slice, workerLeaf)
		if err := os.MkdirAll(self, 0o755); err != nil {
			return "", err
		}
		if err := os.WriteFile(filepath.Join(self, "cgroup.procs"), []byte(strconv.Itoa(os.Getpid())), 0); err != nil {
			return "", fmt.Errorf("runtime: move worker into its leaf: %w", err)
		}
	}
	if err := enableControllers(slice); err != nil {
		return "", err
	}
	setWorkerDiskWeight(slice, self)
	return slice, nil
}

func enableControllers(group string) error {
	controllers := "+cpu +memory"
	if available, err := os.ReadFile(filepath.Join(group, "cgroup.controllers")); err == nil && slices.Contains(strings.Fields(string(available)), "io") {
		controllers += " +io" // the service manager delegates io only where asked (Delegate=)
	}
	if err := os.WriteFile(filepath.Join(group, "cgroup.subtree_control"), []byte(controllers), 0); err != nil {
		return fmt.Errorf("runtime: enable %s controllers in %s: %w", controllers, group, err)
	}
	return nil
}

func setWorkerDiskWeight(slice, self string) {
	if self == filepath.Join(slice, workerLeaf) {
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

var unsafeName = regexp.MustCompile(`[^A-Za-z0-9._-]`)

func (h linuxHost) newCgroup(p *plan) (*cgroupGroup, error) {
	g := &cgroupGroup{path: filepath.Join(h.slice, attemptCgroup(p.Ref)), weight: cpuWeight(p.Cores)}
	if p.Container.ID != "" {
		container := filepath.Join(h.slice, containerCgroup(p.Container))
		if err := os.Mkdir(container, 0o755); err != nil && !errors.Is(err, fs.ErrExist) {
			return nil, fmt.Errorf("runtime: attempt cgroup: %w", err)
		}
		if err := enableControllers(container); err != nil {
			return nil, err
		}
		step := commandStep
		if p.Ref != p.Container.Ref {
			step = stepPrefix + unsafeName.ReplaceAllString(p.Ref.Job, "_")
		}
		g.path = filepath.Join(container, step)
	}
	if err := os.Mkdir(g.path, 0o755); err != nil {
		return nil, fmt.Errorf("runtime: attempt cgroup: %w", err)
	}
	weight := g.weight
	if p.Background {
		weight = 1
	}
	if err := g.configure(weight, p.MemoryLimit); err != nil {
		g.close()
		return nil, err
	}
	if err := g.setDiskWeight(max(1, p.DiskWeight)); err != nil {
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
const limitLeaf = "limit"

// stepPrefix names the cgroup of one step inside its attempt's cgroup.
// commandStep is the attempt's command; every other step is setup.
const (
	stepPrefix  = "step-"
	commandStep = stepPrefix + "run"
)

func (g *cgroupGroup) configure(weight int, limit uint64) error {
	if err := g.setCPUWeight(weight); err != nil {
		return err
	}
	if err := g.write("memory.oom.group", "1"); err != nil || limit == 0 {
		return err
	}
	if err := g.write("cgroup.subtree_control", "+memory"); err != nil {
		return err
	}
	leaf := filepath.Join(g.path, limitLeaf)
	if err := os.Mkdir(leaf, 0o755); err != nil {
		return fmt.Errorf("runtime: attempt memory cgroup: %w", err)
	}
	g.path = leaf
	if err := g.write("memory.oom.group", "1"); err != nil {
		return err
	}
	if err := g.write("memory.max", strconv.FormatUint(limit, 10)); err != nil {
		return err
	}
	return g.write("memory.swap.max", "0")
}

// Set the share on the attempt's outer group, a sibling of other attempts.
// The file is absent where the I/O controller is unavailable.
func (g *cgroupGroup) setDiskWeight(weight int) error {
	return setDiskWeight(g.attemptPath(), weight)
}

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
// stays there after it daemonizes. Helpers of the same weight share a group
// for the lifetime of the delegated worker unit.
func (r *Runner) RunBuildVolumeCommand(cmd *exec.Cmd, weight int) error {
	fd, err := r.configureBuildIO(cmd, weight)
	if err != nil {
		return err
	}
	if fd != nil {
		defer fd.Close()
	}
	return cmd.Run()
}

func (r *Runner) configureBuildIO(cmd *exec.Cmd, weight int) (*os.File, error) {
	if err := r.init(); err != nil {
		return nil, err
	}
	slice := r.host.(linuxHost).slice
	if slice == "" {
		return nil, nil
	}
	if _, err := os.Stat(filepath.Join(slice, workerLeaf, "io.weight")); errors.Is(err, fs.ErrNotExist) {
		return nil, nil
	} else if err != nil {
		return nil, err
	}
	weight = max(1, weight)
	group := filepath.Join(slice, "env-volume-io-"+strconv.Itoa(weight))
	if err := os.MkdirAll(group, 0755); err != nil {
		return nil, err
	}
	if err := setDiskWeight(group, weight); err != nil {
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

// SetDiskWeight also covers adopted trees created before io was delegated.
func (p *process) SetDiskWeight(weight int) error {
	if g, ok := p.g.(*cgroupGroup); ok {
		return g.setDiskWeight(weight)
	}
	return nil
}

func attemptCgroup(ref contract.AttemptRef) string {
	return fmt.Sprintf("attempt-%s-%d", unsafeName.ReplaceAllString(ref.Job, "_"), ref.Attempt)
}

// containerMark separates a container's ID from its attempt's name, which
// cannot contain it.
const containerMark = "+"

func containerCgroup(c contract.Container) string {
	return attemptCgroup(c.Ref) + containerMark + c.ID
}

// VerifyLegacyReleases corroborates an operator's evidence of historical
// containment. The provisioned worker's old, settled references are never
// sent as starts again. An unidentified preparation tree could belong to
// any of them, so it prevents a proof until its exit.
func (r *Runner) VerifyLegacyReleases(ctx context.Context, releases []contract.LegacyRelease) ([]contract.LegacyRelease, error) {
	if err := r.checkManagedCgroup(); err != nil {
		return nil, err
	}
	return legacyReleasesWithoutTrees(ctx, cgroupRoot, releases)
}

// LegacyQualificationExited accounts for an old, unjournaled check before
// its attempt can be replayed or released.
func (r *Runner) LegacyQualificationExited(ctx context.Context, root string) bool {
	ref, _, err := legacyQualificationPlan(root)
	if errors.Is(err, fs.ErrNotExist) {
		return true // Start writes the plan before creating the supervisor
	}
	if err != nil || r.checkManagedCgroup() != nil {
		return false
	}
	group := attemptCgroup(ref)
	groups := map[string]bool{group: true}
	_, err = scanLegacyCgroups(ctx, cgroupRoot, groups)
	return err == nil && groups[group]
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
	unknown, err := scanLegacyCgroups(ctx, groupsRoot, groups)
	return err == nil && !unknown && groups[group]
}

func (r *Runner) checkManagedCgroup() error {
	self, err := ownCgroup()
	if err != nil {
		return err
	}
	if r.cfg.Slice == "" || r.cfg.Slice == cgroupRoot || !within(r.cfg.Slice, self) {
		return errors.New("legacy custody requires the managed cgroup worker")
	}
	var fs unix.Statfs_t
	if err := unix.Statfs(cgroupRoot, &fs); err != nil || fs.Type != unix.CGROUP2_SUPER_MAGIC {
		return errors.New("legacy custody requires the unified cgroup hierarchy")
	}
	return nil
}

func legacyReleasesWithoutTrees(ctx context.Context, root string, releases []contract.LegacyRelease) ([]contract.LegacyRelease, error) {
	groups := make(map[string]bool, len(releases))
	for _, release := range releases {
		groups[attemptCgroup(release.Ref)] = true
	}
	unknown, err := scanLegacyCgroups(ctx, root, groups)
	if err != nil || unknown {
		return nil, err
	}
	var verified []contract.LegacyRelease
	for _, release := range releases {
		if groups[attemptCgroup(release.Ref)] {
			verified = append(verified, release)
		}
	}
	return verified, nil
}

func scanLegacyCgroups(ctx context.Context, root string, groups map[string]bool) (bool, error) {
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
		name, _, _ := strings.Cut(d.Name(), containerMark)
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
			return errors.New("legacy release: cgroup population is unknown")
		}
		return nil
	})
	return unknown, err
}

// cpuWeight is proportional to the attempt's measured cores; the cgroup
// default of 100 is one core.
func cpuWeight(cores float64) int {
	return max(1, min(10000, int(cores*100+0.5)))
}

func (g *cgroupGroup) write(file, value string) error {
	if err := os.WriteFile(filepath.Join(g.path, file), []byte(value), 0); err != nil {
		return fmt.Errorf("runtime: %s: %w", file, err)
	}
	return nil
}

func (g *cgroupGroup) keyed(file string) (map[string]uint64, error) {
	f, err := os.Open(filepath.Join(g.path, file))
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
	if cgroupGone(err) {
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
// it asynchronously after freeze and kill requests.
func (g *cgroupGroup) waitEvent(key string, want uint64, stalled func() error) error {
	pause := time.Millisecond
	for {
		ev, err := g.keyed("cgroup.events")
		if cgroupGone(err) {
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

func (g *cgroupGroup) freeze() error {
	if err := g.write("cgroup.freeze", "1"); err != nil {
		return err
	}
	return g.waitEvent("frozen", 1, nil)
}

func (g *cgroupGroup) thaw(background bool) error {
	weight := g.weight
	if background {
		weight = 1
	}
	if err := g.setCPUWeight(weight); err != nil {
		return err
	}
	return g.write("cgroup.freeze", "0")
}

func (g *cgroupGroup) kill() error {
	err := g.write("cgroup.kill", "1")
	if err == nil {
		err = g.waitKilled(statFields)
	}
	if cgroupGone(err) {
		return nil
	}
	return err
}

// cgroupGone reports that a group was removed, before or after its file was
// opened. Only an empty group can be. A step's watcher and EmptyContainer
// both remove groups, so either can find one already gone.
func cgroupGone(err error) bool {
	return errors.Is(err, fs.ErrNotExist) || errors.Is(err, unix.ENODEV)
}

// Once the kernel accepts SIGKILL, the same uninterruptible threads in
// consecutive censuses prove a blocked drain. The watcher still needs the
// populated=0 event before it can close Done and release custody.
func (g *cgroupGroup) waitKilled(stat func(int) ([]string, error)) error {
	var previous map[int]string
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
		if maps.Equal(previous, blocked) {
			return errDrainBlocked
		}
		previous = blocked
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
	u := usage{ram: st["anon"] + st["shmem"] + st["kernel"], cpu: float64(cpu["usage_usec"]) / 1e6, disk: groupDisk(g.path)}
	if _, ok := st["kernel"]; !ok {
		return u, fmt.Errorf("runtime: memory.stat has no kernel counter")
	}
	return u, nil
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
	pressure, _ := os.ReadFile(filepath.Join(path, "io.pressure"))
	if some, _, ok := strings.Cut(string(pressure), "\n"); ok {
		if _, total, ok := strings.Cut(some, "total="); ok {
			usec, _ := strconv.ParseUint(total, 10, 64)
			use.StallSeconds = float64(usec) / 1e6
		}
	}
	return use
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
	if counted && g.stepPath() != g.path {
		local = groups > 0
	}
	return victim || groups > 0, victim && local
}

// Custody records the leaf: a step, or the limit inside a capped one.
func (g *cgroupGroup) stepPath() string {
	if filepath.Base(g.path) == limitLeaf {
		return filepath.Dir(g.path)
	}
	return g.path
}

// attemptPath is the group whose siblings are other attempts, so the one
// that carries this attempt's share. Shared builds and attempts started
// before containers have no level above the step.
func (g *cgroupGroup) attemptPath() string {
	step := g.stepPath()
	if strings.HasPrefix(filepath.Base(step), stepPrefix) {
		return filepath.Dir(step)
	}
	return step
}

func (g *cgroupGroup) setCPUWeight(weight int) error {
	return os.WriteFile(filepath.Join(g.attemptPath(), "cpu.weight"), []byte(strconv.Itoa(weight)), 0)
}

// EmptyContainer waits until the kernel reports the attempt's cgroup empty
// and removes it. With kill it ends everything there first; without, it asks
// everything to exit and kills only setup that holds no XPU.
func (r *Runner) EmptyContainer(ctx context.Context, c contract.Container, kill bool) error {
	if err := r.init(); err != nil {
		return err
	}
	var card *cardWait
	if !kill {
		card = cardWaitOf(c)
	}
	if slice := r.host.(linuxHost).slice; slice != "" {
		path := filepath.Join(slice, containerCgroup(c))
		if err := emptyCgroup(ctx, path, kill, card); err != nil {
			return custodyError(err)
		}
	}
	err := awaitLease(ctx, c.Root, nil)
	if err == nil {
		cardWaits.Delete(c.ID)
	}
	return err
}

func emptyCgroup(ctx context.Context, path string, kill bool, card *cardWait) error {
	g := &cgroupGroup{path: path}
	stalled := ctx.Err
	if !kill {
		stalled = func() error { return stopAroundXPU(ctx, path, card) }
	} else {
		if err := g.write("cgroup.kill", "1"); cgroupGone(err) {
			return nil
		} else if err != nil {
			return err
		}
	}
	if err := g.waitEvent("populated", 0, stalled); err != nil {
		return err
	}
	// Only directories can be removed from a cgroup, deepest first.
	var groups []string
	err := filepath.WalkDir(path, func(path string, d fs.DirEntry, err error) error {
		if errors.Is(err, fs.ErrNotExist) {
			return nil
		}
		if err == nil && d.IsDir() {
			groups = append(groups, path)
		}
		return err
	})
	if err != nil {
		return err
	}
	for _, group := range slices.Backward(groups) {
		xpuStops.Delete(group)
		if err := os.Remove(group); err != nil && !errors.Is(err, fs.ErrNotExist) {
			return err
		}
	}
	return nil
}

func (g *cgroupGroup) close() {
	g.started(0, "")
	os.Remove(g.path)
	if outer := g.stepPath(); outer != g.path {
		os.Remove(outer)
	}
}

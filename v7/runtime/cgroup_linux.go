package runtime

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"syscall"
	"time"

	"golang.org/x/sys/unix"

	"mycelium/v7/contract"
)

const cgroupRoot = "/sys/fs/cgroup"

// cgroupGroup is one attempt's cgroup under the worker slice: memory cap,
// CPU weight, freeze and exact kill by the kernel.
type cgroupGroup struct {
	parent   *os.Root // outer attempt, owns cpu.weight
	path     string
	fd       *os.File // held until the supervisor is placed (CLONE_INTO_CGROUP)
	weight   int
	root     *os.Root // pinned across every control operation, including concurrent close
	identity string
	legacy   *contract.Custody
	verified atomic.Bool // verified the legacy supervisor in this pinned leaf
	absent   bool
	receipt  string // written before removing the empty leaf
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
		leaf := filepath.Join(slice, "worker")
		if err := os.MkdirAll(leaf, 0o755); err != nil {
			return "", err
		}
		if err := os.WriteFile(filepath.Join(leaf, "cgroup.procs"), []byte(strconv.Itoa(os.Getpid())), 0); err != nil {
			return "", fmt.Errorf("runtime: move worker into its leaf: %w", err)
		}
	}
	if err := os.WriteFile(filepath.Join(slice, "cgroup.subtree_control"), []byte("+cpu +memory"), 0); err != nil {
		return "", fmt.Errorf("runtime: enable cpu and memory controllers in %s: %w", slice, err)
	}
	return slice, nil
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

func newCgroup(slice string, p *plan) (*cgroupGroup, error) {
	name := attemptCgroup(p.Ref)
	g := &cgroupGroup{path: filepath.Join(slice, name), weight: cpuWeight(p.Cores)}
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
	if err := g.pin(); err != nil {
		g.close()
		return nil, err
	}
	fd, err := g.root.Open(".")
	if err != nil {
		g.close()
		return nil, err
	}
	g.fd = fd
	p.Cgroup = g.id()
	g.receipt = cgroupReceipt(p.Dirs.Root)
	return g, nil
}

// Linux selects the highest memory.oom.group between the victim and
// the OOM domain. Give each capped job two boundaries. An ancestor or
// global OOM selects the outer group (or higher). Only the job's own
// memory.max can select the inner group. Both contain just this attempt.
const limitLeaf = "limit"

func (g *cgroupGroup) configure(weight int, limit uint64) error {
	// Setup runs before CLONE_INTO_CGROUP. Runtime controls always
	// require the pinned root.
	write := func(file, value string) error {
		return os.WriteFile(filepath.Join(g.path, file), []byte(value), 0)
	}
	if err := write("cpu.weight", strconv.Itoa(weight)); err != nil {
		return err
	}
	if err := write("memory.oom.group", "1"); err != nil || limit == 0 {
		return err
	}
	if err := write("cgroup.subtree_control", "+memory"); err != nil {
		return err
	}
	leaf := filepath.Join(g.path, limitLeaf)
	if err := os.Mkdir(leaf, 0o755); err != nil {
		return fmt.Errorf("runtime: attempt memory cgroup: %w", err)
	}
	g.path = leaf
	if err := write("memory.oom.group", "1"); err != nil {
		return err
	}
	if err := write("memory.max", strconv.FormatUint(limit, 10)); err != nil {
		return err
	}
	return write("memory.swap.max", "0")
}

// Pin the leaf before inspecting its identity. Keep all subsequent
// membership reads and signal writes relative to this directory.
func (g *cgroupGroup) pin() error {
	boot, err := bootID()
	if err != nil {
		return err
	}
	parent, err := os.OpenRoot(g.attemptPath())
	if err != nil {
		return err
	}
	root := parent
	if g.attemptPath() != g.path {
		root, err = parent.OpenRoot(limitLeaf)
		if err != nil {
			parent.Close()
			return err
		}
	}
	info, err := root.Stat(".")
	if err != nil {
		root.Close()
		if root != parent {
			parent.Close()
		}
		return err
	}
	g.root, g.parent = root, parent
	g.identity = boot + "." + strconv.FormatUint(info.Sys().(*syscall.Stat_t).Ino, 10)
	return nil
}

func cgroupReceipt(root string) string {
	if root == "" {
		return ""
	}
	return filepath.Join(root, ".myce-empty-cgroup")
}

func (h linuxHost) openCgroup(c contract.Custody, p *plan) (*cgroupGroup, error) {
	id, path, versioned := strings.Cut(strings.TrimPrefix(c.Group, "cgroup:"), ":")
	if !versioned {
		path, id = id, ""
		if p.Cgroup != "" {
			return nil, errors.New("missing recorded cgroup identity")
		}
	}
	g := &cgroupGroup{path: path, weight: cpuWeight(p.Cores), identity: id}
	if h.slice == "" || g.attemptPath() != filepath.Join(h.slice, attemptCgroup(c.Ref)) || filepath.Clean(path) != path {
		return nil, errors.New("cgroup does not belong to this attempt")
	}
	g.receipt = cgroupReceipt(c.Dirs.Root)
	if versioned {
		if c.Group != p.Cgroup {
			return nil, errors.New("cgroup identity differs from the launch plan")
		}
		boot, err := bootID()
		if err != nil {
			return nil, err
		}
		recorded, _, ok := strings.Cut(id, ".")
		if !ok || len(recorded) != len(boot) {
			return nil, errors.New("invalid cgroup boot identity")
		}
		if recorded != boot {
			g.absent = true
			return g, nil
		}
	}
	if receipt, _ := os.ReadFile(g.receipt); string(receipt) == c.Group {
		g.absent = true
		return g, nil
	}
	if err := g.pin(); err != nil {
		if !os.IsNotExist(err) {
			return nil, err
		}
		if !versioned {
			return nil, errLegacyOwnership
		}
		return nil, errMissingLeaf
	}
	if !versioned {
		g.legacy = &c
		g.identity = ""
		return g, nil
	}
	if g.identity != id {
		g.releaseHandle()
		return nil, errMissingLeaf
	}
	return g, nil
}

func (g *cgroupGroup) releaseHandle() {
	if g.parent != nil && g.parent != g.root {
		g.parent.Close()
	}
	if g.root != nil {
		g.root.Close()
	}
}

func attemptCgroup(ref contract.AttemptRef) string {
	return fmt.Sprintf("attempt-%s-%d", unsafeName.ReplaceAllString(ref.Job, "_"), ref.Attempt)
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
	if g.absent {
		return nil
	}
	if !g.authorized() {
		return errLegacyOwnership
	}
	if g.root == nil {
		return errors.New("missing pinned cgroup")
	}
	return g.root.WriteFile(file, []byte(value), 0)
}

func (g *cgroupGroup) keyed(file string) (map[string]uint64, error) {
	if g.absent || g.root == nil {
		return nil, os.ErrNotExist
	}
	f, err := g.root.Open(file)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	out := map[string]uint64{}
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		if k, v, ok := strings.Cut(sc.Text(), " "); ok {
			n, err := strconv.ParseUint(v, 10, 64)
			if err != nil {
				return nil, err
			}
			out[k] = n
		}
	}
	return out, sc.Err()
}

func (g *cgroupGroup) id() string {
	if g.identity == "" {
		return "cgroup:" + g.path
	}
	return "cgroup:" + g.identity + ":" + g.path
}

func (g *cgroupGroup) started(int, string) {
	if g.fd != nil {
		g.fd.Close()
		g.fd = nil
	}
}

func (g *cgroupGroup) contained() bool { return true }

func (g *cgroupGroup) members() ([]int, error) {
	if g.absent {
		return nil, nil
	}
	if !g.authorized() {
		if empty, err := g.empty(); err != nil || !empty {
			return nil, errors.Join(errLegacyOwnership, err)
		}
		return nil, nil
	}
	return g.readMembers()
}

// The previous worker can exec before its supervisor reserves the exit
// file. Retry the proof on demand. Once verified, the open directory
// remains authoritative even if the supervisor subsequently exits.
func (g *cgroupGroup) authorized() bool {
	c := g.legacy
	if c == nil || g.verified.Load() {
		return true
	}
	fd, err := pinLegacySupervisor(c.Dirs.Root, c.Leader, c.Birth)
	if err != nil {
		return false
	}
	defer unix.Close(fd)
	members, err := g.readMembers()
	if err != nil || !slices.Contains(members, c.Leader) {
		return false
	}
	live, err := running(fd)
	if err != nil || !live {
		return false
	}
	g.verified.Store(true)
	return true
}

func (g *cgroupGroup) readMembers() ([]int, error) {
	data, err := g.root.ReadFile("cgroup.procs")
	if err != nil {
		return nil, err
	}
	var out []int
	for _, f := range strings.Fields(string(data)) {
		pid, err := strconv.Atoi(f)
		if err != nil || pid <= 0 {
			return nil, errors.New("invalid cgroup member")
		}
		out = append(out, pid)
	}
	if len(out) == 0 {
		empty, err := g.empty()
		if err != nil {
			return nil, err
		}
		if !empty {
			return nil, errors.New("populated cgroup with no visible members")
		}
	}
	return out, nil
}

func (g *cgroupGroup) empty() (bool, error) {
	ev, err := g.keyed("cgroup.events")
	if err != nil {
		return false, err
	}
	populated, ok := ev["populated"]
	return ok && populated == 0, nil
}

// waitEvent waits until cgroup.events shows key at want. The kernel updates
// it asynchronously after freeze and kill requests.
func (g *cgroupGroup) waitEvent(key string, want uint64) error {
	pause := time.Millisecond
	deadline := time.Now().Add(2 * time.Second)
	for {
		ev, err := g.keyed("cgroup.events")
		if err != nil {
			return err
		}
		if value, ok := ev[key]; ok && value == want {
			return nil
		}
		if time.Now().After(deadline) {
			return context.DeadlineExceeded
		}
		time.Sleep(pause)
		pause = min(2*pause, 50*time.Millisecond)
	}
}

func (g *cgroupGroup) freeze() error {
	if err := g.write("cgroup.freeze", "1"); err != nil {
		return err
	}
	return g.waitEvent("frozen", 1)
}

func (g *cgroupGroup) thaw(background bool) error {
	if g.absent {
		return nil
	}
	if !g.authorized() {
		return errLegacyOwnership
	}
	weight := g.weight
	if background {
		weight = 1
	}
	if err := g.parent.WriteFile("cpu.weight", []byte(strconv.Itoa(weight)), 0); err != nil {
		return err
	}
	return g.write("cgroup.freeze", "0")
}

func (g *cgroupGroup) kill() error {
	if g.absent {
		return nil
	}
	if err := g.write("cgroup.kill", "1"); err != nil {
		// The request may have reached the kernel or the last process
		// may have exited independently while controls were unavailable.
		if empty, _ := g.empty(); empty {
			return nil
		}
		return err
	}
	return g.waitEvent("populated", 0)
}

// memory is the counting rule's anon + shmem + kernel, excluding page cache.
func (g *cgroupGroup) memory() (uint64, float64, error) {
	st, err := g.keyed("memory.stat")
	if err != nil {
		return 0, 0, err
	}
	cpu, err := g.keyed("cpu.stat")
	if err != nil {
		return 0, 0, err
	}
	used := st["anon"] + st["shmem"] + st["kernel"]
	seconds := float64(cpu["usage_usec"]) / 1e6
	if _, ok := st["kernel"]; !ok {
		return used, seconds, fmt.Errorf("runtime: memory.stat has no kernel counter")
	}
	return used, seconds, nil
}

// peak is memory.peak: every byte charged to the cgroup, page cache too, so
// at most the counting rule's own peak plus cache (Linux 5.19 and later).
func (g *cgroupGroup) peak() uint64 {
	if g.root == nil {
		return 0
	}
	data, err := g.root.ReadFile("memory.peak")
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
	if counted && g.attemptPath() != g.path {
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
	if g.absent {
		return
	}
	if g.root != nil {
		defer g.releaseHandle()
		if !g.authorized() {
			return
		}
		pinned, err := g.root.Stat(".")
		current, statErr := os.Stat(g.path)
		if err != nil || statErr != nil || !os.SameFile(pinned, current) {
			return
		}
		// A restart can race removal and journaling the result. Leave the
		// empty leaf available as evidence if the receipt cannot be saved.
		if g.receipt != "" {
			empty, err := g.empty()
			if err != nil || !empty || writeFileAtomic(g.receipt, []byte(g.id())) != nil {
				return
			}
		}
	}
	os.Remove(g.path)
	if outer := g.attemptPath(); outer != g.path {
		os.Remove(outer)
	}
}

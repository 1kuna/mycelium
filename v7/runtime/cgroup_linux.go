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
	"time"

	"golang.org/x/sys/unix"

	"mycelium/v7/contract"
)

const cgroupRoot = "/sys/fs/cgroup"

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

// On a bandwidth-limited worker, reserve one share for running jobs.
// Installers occupy setup permits. The worker stages inputs for the other
// permits in a single leaf. Leave uncapped devices and IOPS policies alone.
func bandwidth(slice string) ([]byte, error) {
	data, err := os.ReadFile(filepath.Join(slice, "io.max"))
	if errors.Is(err, fs.ErrNotExist) {
		return nil, nil
	}
	return data, err
}

func rates(data []byte, shares uint64) ([]string, error) {
	var limits []string
	for _, line := range strings.Split(string(data), "\n") {
		fields := strings.Fields(line)
		if len(fields) == 0 {
			continue
		}
		limit := fields[:1]
		for _, field := range fields[1:] {
			key, value, _ := strings.Cut(field, "=")
			if (key != "rbps" && key != "wbps") || value == "max" {
				continue
			}
			rate, err := strconv.ParseUint(value, 10, 64)
			if err != nil {
				return nil, err
			}
			limit = append(limit, key+"="+strconv.FormatUint(max(1, rate/shares), 10))
		}
		if len(limit) > 1 {
			limits = append(limits, strings.Join(limit, " "))
		}
	}
	slices.Sort(limits)
	return limits, nil
}

func setupBandwidth(slice string, budget []byte, permits int) ([]string, error) {
	if permits < 0 {
		return nil, fmt.Errorf("invalid setup permits %d", permits)
	}
	limits, err := rates(budget, uint64(contract.SetupLimit(permits))+1)
	if err != nil || len(limits) == 0 {
		return nil, err
	}
	if err := os.WriteFile(filepath.Join(slice, "cgroup.subtree_control"), []byte("+io"), 0); err != nil {
		return nil, err
	}
	self, err := ownCgroup()
	if err != nil {
		return nil, err
	}
	if self == filepath.Join(slice, "worker") {
		worker := cgroupGroup{path: self}
		if err := worker.limitBandwidth(limits); err != nil {
			return nil, err
		}
	}
	return limits, nil
}

// SetupBlocked verifies the installed controls before new bulk work. An
// existing tree keeps its cgroup and can still save, exit and clean up.
func (r *Runner) SetupBlocked() bool {
	if r.cfg.Slice == "" {
		return false
	}
	if r.init() != nil {
		return true
	}
	return r.host.(linuxHost).setupBlocked()
}

func (h linuxHost) setupBlocked() bool {
	if len(h.setupIO) == 0 {
		return false
	}
	self, err := ownCgroup()
	if err != nil || self != filepath.Join(h.slice, "worker") {
		return true
	}
	return !h.setupIntact(self)
}

func (h linuxHost) setupIntact(leaf string) bool {
	parent, err := bandwidth(h.slice)
	if err != nil || !slices.Equal(parent, h.budget) {
		return false
	}
	data, err := bandwidth(leaf)
	if err != nil {
		return false
	}
	actual, err := rates(data, 1)
	if err != nil || !slices.Equal(actual, h.setupIO) {
		return false
	}
	for path, before := range h.roots {
		now, err := os.Stat(path)
		if err != nil || !os.SameFile(before, now) {
			return false
		}
	}
	return true
}

func (g *cgroupGroup) limitBandwidth(limits []string) error {
	for _, limit := range limits {
		if err := g.write("io.max", limit); err != nil {
			return err
		}
	}
	return nil
}

func (h linuxHost) newCgroup(p *plan) (*cgroupGroup, error) {
	name := attemptCgroup(p.Ref)
	g := &cgroupGroup{path: filepath.Join(h.slice, name), weight: cpuWeight(p.Cores)}
	if err := os.Mkdir(g.path, 0o755); err != nil {
		return nil, fmt.Errorf("runtime: attempt cgroup: %w", err)
	}
	// Limit the outer group before configure descends into the memory leaf.
	if strings.HasPrefix(name, "attempt-env-") {
		if err := g.limitBandwidth(h.setupIO); err != nil {
			g.close()
			return nil, err
		}
	}
	weight := g.weight
	if p.Background {
		weight = 1
	}
	if err := g.configure(weight, p.MemoryLimit); err != nil {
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

func (g *cgroupGroup) configure(weight int, limit uint64) error {
	if err := g.write("cpu.weight", strconv.Itoa(weight)); err != nil {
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
	data, err := os.ReadFile(filepath.Join(g.path, "cgroup.procs"))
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
// it asynchronously after freeze and kill requests.
func (g *cgroupGroup) waitEvent(key string, want uint64) error {
	pause := time.Millisecond
	for {
		ev, err := g.keyed("cgroup.events")
		if os.IsNotExist(err) {
			return nil
		}
		if err != nil {
			return err
		}
		if ev[key] == want {
			return nil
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
	weight := g.weight
	if background {
		weight = 1
	}
	if err := os.WriteFile(filepath.Join(g.attemptPath(), "cpu.weight"), []byte(strconv.Itoa(weight)), 0); err != nil {
		return err
	}
	return g.write("cgroup.freeze", "0")
}

func (g *cgroupGroup) kill() error {
	if _, err := os.Stat(g.path); os.IsNotExist(err) {
		return nil
	}
	if err := g.write("cgroup.kill", "1"); err != nil {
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
	os.Remove(g.path)
	if outer := g.attemptPath(); outer != g.path {
		os.Remove(outer)
	}
}

package runtime

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"

	"golang.org/x/sys/unix"
)

// xpuMajors are the device numbers of /dev/dri and /dev/accel.
var xpuMajors = []uint32{226, 261}

// cgroupTree is a cgroup with everything below it.
type cgroupTree struct{ *cgroupGroup }

func (g cgroupTree) members() ([]int, error) {
	var all []int
	err := filepath.WalkDir(g.path, func(path string, d fs.DirEntry, err error) error {
		if cgroupGone(err) {
			return nil
		}
		if err != nil || !d.IsDir() {
			return err
		}
		pids, err := (&cgroupGroup{path: path}).pids("cgroup.procs")
		all = append(all, pids...)
		return err
	})
	return all, err
}

// xpuStop is the state of ending one step of an XPU attempt. The step's own
// watcher, a cancel and EmptyContainer can all be ending it, and a thaw by
// one must not come between another's check and kill.
type xpuStop struct {
	mu    sync.Mutex
	asked map[int]string // processes already sent SIGTERM
}

var xpuStops sync.Map // step cgroup to *xpuStop

func xpuStopOf(step string) *xpuStop {
	s, _ := xpuStops.LoadOrStore(step, &xpuStop{asked: map[int]string{}})
	return s.(*xpuStop)
}

// endAroundXPU ends one tree of an XPU attempt and returns once it is empty.
// Without a cgroup nothing can hold a process still for the check, so
// everything is only asked to exit.
func endAroundXPU(g group, command bool, card *cardWait) error {
	cg, ok := g.(*cgroupGroup)
	if !ok {
		return waitForDeviceExit(g, card)
	}
	step := cgroupTree{&cgroupGroup{path: cg.stepPath()}}
	err := step.waitEvent("populated", 0, func() error { return stopStep(context.Background(), step, command, card) })
	if err == nil {
		xpuStops.Delete(step.path)
	}
	return err
}

// stopStep is one round of ending a step. Everything in it is asked to exit.
// Setup that holds no card is then killed. The command keeps as long as it
// needs to save.
func stopStep(ctx context.Context, step cgroupTree, command bool, card *cardWait) error {
	s := xpuStopOf(step.path)
	if !s.mu.TryLock() {
		return nil // another caller is in a round
	}
	defer s.mu.Unlock()
	if _, err := askToExit(step, s.asked); err != nil {
		return err
	}
	if pids, err := step.members(); err == nil {
		card.name(pids)
	}
	if command {
		return nil
	}
	if err := killWithoutXPU(ctx, step); err != nil && !cgroupGone(err) && ctx.Err() == nil {
		return err
	}
	return nil
}

// stopAroundXPU is one round of ending every step in an XPU attempt's
// container. A finished ctx sends nothing.
func stopAroundXPU(ctx context.Context, container string, card *cardWait) error {
	steps, err := filepath.Glob(filepath.Join(container, stepPrefix+"*"))
	if err != nil {
		return err
	}
	for _, step := range steps {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := stopStep(ctx, cgroupTree{&cgroupGroup{path: step}}, filepath.Base(step) == commandStep, card); err != nil {
			return err
		}
	}
	return ctx.Err()
}

// killWithoutXPU kills a step once it is frozen without a card: a frozen
// process can't open one between the check and the kill. A step that holds
// one, or can't be read, is left running.
func killWithoutXPU(ctx context.Context, g cgroupTree) error {
	thaw := func() error { return g.write("cgroup.freeze", "0") }
	if held, err := g.holdsXPU(); held || err != nil {
		return thaw() // a worker that died in here can have left it frozen
	}
	if err := g.write("cgroup.freeze", "1"); err != nil {
		return err
	}
	if err := g.waitEvent("frozen", 1, ctx.Err); err != nil {
		return errors.Join(err, thaw())
	}
	if held, err := g.holdsXPU(); held || err != nil {
		return thaw()
	}
	return g.write("cgroup.kill", "1")
}

func (g cgroupTree) holdsXPU() (bool, error) {
	pids, err := g.members()
	if err != nil {
		return false, err
	}
	pid, _, err := cardHolder(pids)
	return pid != 0, err
}

// cardHolder is the first of pids that holds a card, with its name, or 0.
func cardHolder(pids []int) (int, string, error) {
	for _, pid := range pids {
		proc := filepath.Join("/proc", strconv.Itoa(pid))
		held, err := holdsXPU(proc)
		if err != nil {
			return 0, "", err
		}
		if held {
			comm, _ := os.ReadFile(filepath.Join(proc, "comm"))
			return pid, strings.TrimSpace(string(comm)), nil
		}
	}
	return 0, "", nil
}

// holdsXPU reports whether a process has a card open or mapped. Threads can
// have descriptors of their own.
func holdsXPU(proc string) (bool, error) {
	gone := func(err error) bool { return errors.Is(err, fs.ErrNotExist) || errors.Is(err, syscall.ESRCH) }
	maps, err := os.ReadFile(filepath.Join(proc, "maps"))
	if err != nil && !gone(err) {
		return false, err
	}
	for _, mapped := range []string{"/dev/dri/", "/dev/accel/", "anon_inode:i915.gem", "/dmabuf:"} {
		if strings.Contains(string(maps), mapped) {
			return true, nil
		}
	}
	tasks, err := os.ReadDir(filepath.Join(proc, "task"))
	if err != nil && !gone(err) {
		return false, err
	}
	for _, task := range tasks {
		dir := filepath.Join(proc, "task", task.Name(), "fd")
		fds, err := os.ReadDir(dir)
		if err != nil && !gone(err) {
			return false, err
		}
		for _, fd := range fds {
			var st unix.Statx_t
			// Don't ask a file server about files the step has open there.
			err := unix.Statx(unix.AT_FDCWD, filepath.Join(dir, fd.Name()), unix.AT_STATX_DONT_SYNC, unix.STATX_TYPE, &st)
			if err != nil && !gone(err) {
				return false, fmt.Errorf("runtime: open file of %s: %w", proc, err)
			}
			if err == nil && st.Mode&unix.S_IFMT == unix.S_IFCHR && slices.Contains(xpuMajors, st.Rdev_major) {
				return true, nil
			}
		}
	}
	return false, nil
}

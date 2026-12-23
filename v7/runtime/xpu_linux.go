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
	"syscall"

	"golang.org/x/sys/unix"

	"mycelium/v7/contract"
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

// stopAroundXPU is one round of ending an XPU attempt. SIGKILL during XPU
// work can wedge the card, so everything is asked to exit, and only a setup
// step that holds no card is killed. The command keeps as long as it needs to
// save. A finished ctx sends nothing.
func stopAroundXPU(ctx context.Context, g *cgroupGroup, asked map[int]string) error {
	if err := ctx.Err(); err != nil {
		if len(asked) == 0 {
			return err
		}
		return &contract.CauseError{Err: err, Cause: contract.Cause{Operation: "cleanup", Class: "host", Code: "custody_unresolved",
			Reason: "a process of an XPU job has not exited after SIGTERM. It may hold the card, so it is not killed"}}
	}
	if _, err := askToExit(cgroupTree{g}, asked); err != nil {
		return err
	}
	steps, err := filepath.Glob(filepath.Join(g.path, stepPrefix+"*"))
	if err != nil {
		return err
	}
	for _, step := range steps {
		if filepath.Base(step) == commandStep {
			continue
		}
		if err := killWithoutXPU(ctx, cgroupTree{&cgroupGroup{path: step}}); err != nil && !cgroupGone(err) && ctx.Err() == nil {
			return err
		}
	}
	return nil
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
	for _, pid := range pids {
		if held, err := holdsXPU(filepath.Join("/proc", strconv.Itoa(pid))); held || err != nil {
			return held, err
		}
	}
	return false, nil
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

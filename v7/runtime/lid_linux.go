package runtime

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
)

// lidName is the group of the work whose size nobody knows. Together it stays
// under one memory limit, so that however it grows, only it can run out. The
// kernel then ends the largest job in there, and that job alone: each has its
// own group kill boundary, and the lid has none.
const lidName = "unsized"

// lidShares guards the sums of shares: jobs start and end side by side.
var lidShares sync.Mutex

// newLid makes the group, and leaves an earlier limit as it is.
func newLid(slice string) (string, error) {
	g := &cgroupGroup{path: filepath.Join(slice, lidName)}
	if err := os.Mkdir(g.path, 0o755); err != nil && !errors.Is(err, fs.ErrExist) {
		return "", fmt.Errorf("runtime: group of unsized work: %w", err)
	}
	controllers := "+cpu +memory"
	if data, err := os.ReadFile(filepath.Join(g.path, "cgroup.controllers")); err == nil && strings.Contains(" "+strings.TrimSpace(string(data))+" ", " io ") {
		controllers += " +io"
	}
	if err := g.write("cgroup.subtree_control", controllers); err != nil {
		return "", err
	}
	return g.path, g.write("memory.swap.max", "0") // it would only move the trouble to the disk
}

// HasLid says whether unsized work can have a limit here.
func (r *Runner) HasLid() bool { return r.init() == nil && r.host.(linuxHost).slice != "" }

// SetLid limits the memory of all unsized work together. The kernel makes room
// at once if it holds more, first from its file cache.
func (r *Runner) SetLid(bytes uint64) error {
	if err := r.init(); err != nil {
		return err
	}
	slice := r.host.(linuxHost).slice
	if slice == "" {
		return errors.ErrUnsupported
	}
	g := &cgroupGroup{path: filepath.Join(slice, lidName)}
	limit := strconv.FormatUint(bytes, 10)
	err := g.write("memory.max", limit)
	if errors.Is(err, fs.ErrNotExist) {
		if _, err = newLid(slice); err == nil {
			err = g.write("memory.max", limit)
		}
	}
	return err
}

// underLid says whether the attempt group at path is in there.
func underLid(path string) bool { return filepath.Base(filepath.Dir(path)) == lidName }

// shareLid gives the lid what its jobs would get as neighbours of the others:
// the sum of their shares.
func shareLid(lid string) error {
	lidShares.Lock()
	defer lidShares.Unlock()
	entries, err := os.ReadDir(lid)
	if err != nil {
		return err
	}
	cpu, disk := 0, 0
	for _, e := range entries {
		if !e.IsDir() {
			continue
		}
		n := func(file string) int {
			data, _ := os.ReadFile(filepath.Join(lid, e.Name(), file))
			first, _, _ := strings.Cut(strings.TrimPrefix(string(data), "default "), "\n")
			v, _ := strconv.Atoi(strings.TrimSpace(first))
			return v
		}
		cpu, disk = cpu+n("cpu.weight"), disk+n("io.weight")
	}
	return errors.Join((&cgroupGroup{path: lid}).write("cpu.weight", strconv.Itoa(max(1, min(mostWeight, cpu)))), setDiskWeight(lid, max(1, min(mostWeight, disk))))
}

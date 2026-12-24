package runtime

import (
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"syscall"
	"testing"
	"time"

	"golang.org/x/sys/unix"

	"mycelium/v7/contract"
)

func TestFreeableCacheLeavesRunningMappedAndUnwrittenPages(t *testing.T) {
	stat := map[string]uint64{"anon": 900, "file": 1160, "shmem": 60, "file_mapped": 300, "file_dirty": 20, "file_writeback": 30, "inactive_file": 700, "active_file": 400}
	job := map[string]uint64{"inactive_file": 300, "active_file": 100, "file_mapped": 200}
	if got := freeable(stat, []map[string]uint64{job}); got != 482 {
		t.Fatalf("%d bytes, want seven eighths of 550: 700 no running group is charged for, less 150 mapped or unwritten", got)
	}
}

// cached is a program in a group of its own below parent, holding a file of mb
// MiB in cache. It maps the file, or only read it.
type cached struct {
	t      *testing.T
	group  string
	cmd    *exec.Cmd
	remove func()
}

func startCached(t *testing.T, group string, mb int, mapped bool) *cached {
	t.Helper()
	dir, err := os.Open(group)
	if err != nil {
		t.Fatal(err)
	}
	defer dir.Close()
	const hold = `import mmap,os,sys
with open(sys.argv[1],"wb") as f:
    for _ in range(int(sys.argv[2])): f.write(os.urandom(1<<20))
    f.flush(); os.fsync(f.fileno())
if sys.argv[3]=="true":
    f=open(sys.argv[1],"rb"); m=mmap.mmap(f.fileno(),0,prot=mmap.PROT_READ)
    for i in range(0,len(m),4096): m[i]
print("ready",flush=True); sys.stdin.read()`
	cmd := exec.Command("python3", "-c", hold, filepath.Join(diskDir(t), "file"), strconv.Itoa(mb), strconv.FormatBool(mapped))
	cmd.SysProcAttr = &syscall.SysProcAttr{UseCgroupFD: true, CgroupFD: int(dir.Fd())}
	in, _ := cmd.StdinPipe()
	out, _ := cmd.StdoutPipe()
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	if _, err := out.Read(make([]byte, 1)); err != nil {
		t.Fatal(err)
	}
	c := &cached{t, group, cmd, func() { os.Remove(group) }}
	t.Cleanup(func() { in.Close(); c.end() })
	return c
}

// diskDir is a folder whose files the kernel can drop from RAM: a tmpfs keeps
// them there.
func diskDir(t *testing.T) string {
	t.Helper()
	for _, parent := range []string{os.TempDir(), "/var/tmp"} {
		var fs unix.Statfs_t
		if unix.Statfs(parent, &fs) == nil && fs.Type != unix.TMPFS_MAGIC {
			dir, err := os.MkdirTemp(parent, "cache-")
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { os.RemoveAll(dir) })
			return dir
		}
	}
	t.Skip("needs a folder on disk")
	return ""
}

func (c *cached) end() {
	c.cmd.Process.Kill()
	c.cmd.Wait()
	for range 200 {
		c.remove()
		if _, err := os.Stat(c.group); err != nil {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func (c *cached) holds(name string) uint64 {
	c.t.Helper()
	stat, err := (&cgroupGroup{path: c.group}).keyed("memory.stat")
	if err != nil {
		c.t.Fatal(err)
	}
	return stat[name] >> 20
}

// A free takes what an ended job left and nothing a running one has, even when
// it is asked for more than there is.
func TestFreeCacheLeavesRunningJobsAlone(t *testing.T) {
	slice := testSlice()
	if slice == "" {
		t.Skip("needs a delegated cgroup v2 slice: run under systemd-run --user --scope -p Delegate=yes with RUNTIME_TEST_SLICE=self")
	}
	r := &Runner{cfg: Config{Slice: slice}}
	if err := r.init(); err != nil {
		t.Fatal(err)
	}
	r.cfg.Slice = r.host.(linuxHost).slice
	job := func(name string, mb int, mapped bool) *cached {
		g, err := r.host.(linuxHost).newCgroup(&plan{Ref: contract.AttemptRef{Job: name, Attempt: 1}})
		if err != nil {
			t.Fatal(err)
		}
		g.fd.Close()
		c := startCached(t, g.path, mb, mapped)
		c.remove = g.close
		return c
	}
	maps, reads := job("maps", 150, true), job("reads", 100, false)
	job("ended", 150, false).end()
	if mb := leftBehind(r.cfg.Slice) >> 20; mb < 125 || mb > 175 {
		t.Errorf("%d MiB count as freeable, want most of the ended job's 150 and a little from before the test", mb)
	}
	check := func(when string) {
		t.Helper()
		if m, c := maps.holds("file_mapped"), reads.holds("inactive_file")+reads.holds("active_file"); m < 149 || c < 99 {
			t.Errorf("%s: running jobs keep %d of 150 MiB mapped and %d of 100 MiB read", when, m, c)
		}
	}
	if err := r.FreeCache(t.Context(), 100<<20); err != nil {
		t.Error(err)
	}
	check("after 100 MiB")
	if err := r.FreeCache(t.Context(), 1<<30); err == nil {
		t.Error("1 GiB was not there to free")
	}
	check("after asking for more than there is")
	if left := leftBehind(r.cfg.Slice); left > 40<<20 {
		t.Errorf("%d MiB of the ended job's cache is left", left>>20)
	}
	// systemd does this to the unit when it restarts a worker that died: what
	// running jobs hold is charged to the unit, as if they had left it behind.
	unit := &cgroupGroup{path: r.cfg.Slice}
	if err := errors.Join(unit.write("cgroup.subtree_control", "-memory"), unit.write("cgroup.subtree_control", "+memory")); err != nil {
		t.Fatal(err)
	}
	if n := leftBehind(r.cfg.Slice); n != 0 {
		t.Errorf("after a restart, %d MiB of running jobs' cache counts as left behind", n>>20)
	}
}

// A group with a running program the kernel would not protect is left alone
// and counts for nothing.
func TestUnprotectedNeighbourKeepsItsGroupOut(t *testing.T) {
	slice := testSlice()
	if slice == "" {
		t.Skip("needs a delegated cgroup v2 slice: run under systemd-run --user --scope -p Delegate=yes with RUNTIME_TEST_SLICE=self")
	}
	r := &Runner{cfg: Config{Slice: slice}}
	if err := r.init(); err != nil {
		t.Fatal(err)
	}
	around := filepath.Join(r.host.(linuxHost).slice, "around")
	if err := os.Mkdir(around, 0o755); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.Remove(around) })
	if err := (&cgroupGroup{path: around}).write("cgroup.subtree_control", "+memory"); err != nil {
		t.Fatal(err)
	}
	child := func(name string, mapped bool) *cached {
		if err := os.Mkdir(filepath.Join(around, name), 0o755); err != nil {
			t.Fatal(err)
		}
		return startCached(t, filepath.Join(around, name), 60, mapped)
	}
	neighbour := child("neighbour", true)
	child("ended", false).end()
	if n := leftBehind(around); n != 0 {
		t.Errorf("%d MiB count as freeable beside a program without protection", n>>20)
	}
	protect(neighbour.group)
	if n := leftBehind(around) >> 20; n < 45 || n > 60 {
		t.Errorf("%d MiB count as freeable once it is protected, want most of 60", n)
	}
	if m := neighbour.holds("file_mapped"); m < 59 {
		t.Errorf("the neighbour keeps %d of 60 MiB", m)
	}
}

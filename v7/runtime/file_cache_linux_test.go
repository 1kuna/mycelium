package runtime

import (
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"
)

func TestFreeableCacheLeavesMappedAndUnwrittenPages(t *testing.T) {
	group := t.TempDir()
	stat := "anon 900\nfile 760\nshmem 60\nfile_mapped 100\nfile_dirty 20\nfile_writeback 30\ninactive_file 400\nactive_file 300\n"
	if err := os.WriteFile(filepath.Join(group, "memory.stat"), []byte(stat), 0o600); err != nil {
		t.Fatal(err)
	}
	if got := freeableCache(group); got != 550 {
		t.Fatalf("%d bytes, want the 700 of file cache less 150 mapped or unwritten", got)
	}
}

// Freeing cache beside a running job takes only what others left behind, up
// to what was asked, and a shield an earlier worker left is lifted.
func TestFreeCacheLeavesRunningJobsAlone(t *testing.T) {
	const mib = 1 << 20
	slice := testSlice()
	if slice == "" {
		t.Skip("needs a delegated cgroup v2 slice: run under systemd-run --user --scope -p Delegate=yes with RUNTIME_TEST_SLICE=self")
	}
	r := &Runner{cfg: Config{Slice: slice}}
	if err := r.init(); err != nil {
		t.Fatal(err)
	}
	slice = r.host.(linuxHost).slice
	leaf := workerGroup(slice)
	if leaf == "" || len(cacheGroups(cgroupRoot, slice, leaf)) < 2 {
		t.Skip("this kernel or slice can't free cache outside the worker's group")
	}
	fill := func(name string, mb int) (string, *exec.Cmd) {
		group := filepath.Join(slice, name)
		if err := os.Mkdir(group, 0o755); err != nil {
			t.Fatal(err)
		}
		dir, err := os.Open(group)
		if err != nil {
			t.Fatal(err)
		}
		defer dir.Close()
		file := filepath.Join(t.TempDir(), name)
		cmd := exec.Command("sh", "-c", `dd if=/dev/zero of="$1" bs=1M count="$2" conv=fsync 2>/dev/null; echo; exec cat`, "sh", file, strconv.Itoa(mb))
		cmd.SysProcAttr = &syscall.SysProcAttr{UseCgroupFD: true, CgroupFD: int(dir.Fd())}
		in, _ := cmd.StdinPipe()
		out, _ := cmd.StdoutPipe()
		if err := cmd.Start(); err != nil {
			t.Fatal(err)
		}
		if _, err := out.Read(make([]byte, 1)); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { in.Close(); cmd.Wait(); os.Remove(group) })
		return group, cmd
	}
	job, _ := fill("attempt-running-1", 200)
	ended, cmd := fill("attempt-ended-1", 300)
	cmd.Process.Kill()
	cmd.Wait()
	for i := 0; os.Remove(ended) != nil; i++ {
		if i > 100 {
			t.Fatal("the ended group stays")
		}
		time.Sleep(10 * time.Millisecond)
	}
	all := cacheGroup{path: slice}
	before, kept := all.freeable(), freeableCache(job)
	if err := setLow(job, strconv.FormatUint(shielded, 10)); err != nil {
		t.Fatal(err)
	}
	clearShields(slice)
	group := cacheGroup{slice, []string{job, leaf}}
	freed, err := group.free(t.Context(), 150*mib)
	if err != nil || freed != 150*mib {
		t.Fatalf("freed %d MiB: %v", freed/mib, err)
	}
	if now := freeableCache(job); now+mib < kept {
		t.Errorf("the running job lost %d MiB of its cache", (kept-now)/mib)
	}
	if took := before - all.freeable(); took < 140*mib || took > 200*mib {
		t.Errorf("asked for 150 MiB, %d MiB went", took/mib)
	}
	if low, _ := os.ReadFile(filepath.Join(job, "memory.low")); strings.TrimSpace(string(low)) != "0" {
		t.Errorf("the job is left shielded: %s", low)
	}
}

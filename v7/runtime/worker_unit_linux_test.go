package runtime

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"mycelium/v7/contract"
)

const testUnit = "myce-restart-test.service"

func init() { serviceRole = serveAsWorker }

// serveAsWorker is the process of testUnit: it starts the jobs it finds no
// custody for, adopts the others, and records how each one ends.
func serveAsWorker() {
	dir := os.Getenv("RUNTIME_TEST_DIR")
	check := func(err error) {
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
	}
	r := New(Config{Slice: WorkerSlice(testUnit)})
	specs, err := filepath.Glob(filepath.Join(dir, "*.spec"))
	check(err)
	for _, path := range specs {
		job := strings.TrimSuffix(path, ".spec")
		var p contract.Process
		if data, err := os.ReadFile(job + ".custody"); err == nil {
			var c contract.Custody
			check(json.Unmarshal(data, &c))
			p, err = r.Adopt(context.Background(), c, nil, 0)
			check(err)
		} else {
			var s contract.ProcessSpec
			data, err := os.ReadFile(path)
			check(err)
			check(json.Unmarshal(data, &s))
			p, err = r.Start(context.Background(), s)
			check(err)
			data, _ = json.Marshal(p.Custody())
			check(os.WriteFile(job+".custody", data, 0o600))
		}
		go func() {
			data, _ := json.Marshal(<-p.Done())
			os.WriteFile(job+".next", data, 0o600)
			os.Rename(job+".next", job+".exit")
		}()
	}
	check(os.WriteFile(filepath.Join(dir, "up"), []byte(strconv.Itoa(os.Getpid())), 0o600))
	time.Sleep(time.Hour) // an empty select ends the process once no job is left
}

// systemd restarts a worker beside its running jobs. They keep their limits,
// processes and accounting, and the worker is back at once. systemd 258 and
// later could not start it, or took the limits, while jobs were in its unit.
func TestWorkerRestartLeavesItsJobsAlone(t *testing.T) {
	if os.Getenv("RUNTIME_TEST_SYSTEMD") == "" {
		t.Skip("needs a systemd user manager: set RUNTIME_TEST_SYSTEMD=1")
	}
	const limit = 200 << 20
	dir := t.TempDir()
	systemctl := func(args ...string) {
		t.Helper()
		if out, err := exec.Command("systemctl", append([]string{"--user"}, args...)...).CombinedOutput(); err != nil {
			t.Fatalf("systemctl %v: %v\n%s", args, err, out)
		}
	}
	jobs := []string{filepath.Join(dir, "a"), filepath.Join(dir, "b")}
	for _, job := range jobs {
		s := spec(t, `exec perl -e '$x = "a" x (40<<20); open F, ">ready"; close F; sleep 1 until -e "grow"; $x .= "a" x (16<<20) for 1..40; sleep 60'`)
		s.MemoryLimit = limit
		data, _ := json.Marshal(s)
		if err := os.WriteFile(job+".spec", data, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	self, _ := os.Executable()
	config, _ := os.UserConfigDir()
	unit := filepath.Join(config, "systemd/user", testUnit)
	if err := os.MkdirAll(filepath.Dir(unit), 0o755); err != nil {
		t.Fatal(err)
	}
	// What install writes for a worker.
	if err := os.WriteFile(unit, fmt.Appendf(nil, `[Unit]
StartLimitIntervalSec=0
[Service]
ExecStart=%q
Environment=RUNTIME_TEST_ROLE=service "RUNTIME_TEST_DIR=%s" "MYCE_TEST_SCRATCH=%s"
Restart=on-failure
RestartSec=1
Delegate=memory cpu io
DelegateSubgroup=worker
KillMode=process
`, self, dir, os.Getenv(testScratchEnv)), 0o600); err != nil {
		t.Fatal(err)
	}
	groups := map[string]string{}
	t.Cleanup(func() {
		exec.Command("systemctl", "--user", "stop", testUnit).Run()
		for _, group := range groups {
			(&cgroupGroup{path: group}).kill()
		}
		exec.Command("systemctl", "--user", "stop", contract.JobsUnit(testUnit)).Run()
		os.Remove(unit)
		exec.Command("systemctl", "--user", "daemon-reload").Run()
	})
	up := func(not int) (pid int) {
		t.Helper()
		began := time.Now()
		waitFor(t, "worker up", func() bool {
			data, _ := os.ReadFile(filepath.Join(dir, "up"))
			pid, _ = strconv.Atoi(string(data))
			return pid != 0 && pid != not
		})
		if took := time.Since(began); not != 0 && took > 5*time.Second {
			t.Errorf("the worker was back after %v", took)
		}
		return pid
	}
	systemctl("daemon-reload")
	systemctl("start", testUnit)
	worker := up(0)
	pids := map[string][]int{}
	for _, job := range jobs {
		var c contract.Custody
		var s contract.ProcessSpec
		data, _ := os.ReadFile(job + ".custody")
		json.Unmarshal(data, &c)
		data, _ = os.ReadFile(job + ".spec")
		json.Unmarshal(data, &s)
		waitFor(t, "job running", func() bool { _, err := os.Stat(filepath.Join(s.Dirs.Work, "ready")); return err == nil })
		groups[job] = strings.TrimPrefix(c.Group, "cgroup:")
		pids[job], _ = (&cgroupGroup{path: groups[job]}).members()
	}
	same := func(after string) {
		t.Helper()
		for _, job := range jobs {
			g := &cgroupGroup{path: groups[job]}
			got, _ := os.ReadFile(filepath.Join(g.path, "memory.max"))
			swap, _ := os.ReadFile(filepath.Join(g.path, "memory.swap.max"))
			if strings.TrimSpace(string(got)) != strconv.Itoa(limit) || strings.TrimSpace(string(swap)) != "0" {
				t.Errorf("after %s: limit %q, swap %q", after, got, swap)
			}
			if now, err := g.members(); err != nil || len(now) == 0 || !slices.Equal(now, pids[job]) {
				t.Errorf("after %s: processes %v, want %v (%v)", after, now, pids[job], err)
			}
			charged, _ := os.ReadFile(filepath.Join(g.path, "memory.current"))
			if used, _ := strconv.Atoi(strings.TrimSpace(string(charged))); used < 40<<20 {
				t.Errorf("after %s: charged for %q bytes, holds over 40 MiB", after, charged)
			}
		}
	}
	same("its start")
	crash := func() {
		t.Helper()
		if err := syscall.Kill(worker, syscall.SIGKILL); err != nil {
			t.Fatal(err)
		}
		worker = up(worker)
	}
	crash()
	same("a crash")
	systemctl("restart", testUnit)
	worker = up(worker)
	same("a restart")
	systemctl("daemon-reload")
	systemctl("daemon-reexec")
	crash()
	same("systemd read its units again")
	for _, job := range jobs {
		if err := (&cgroupGroup{path: groups[job]}).write("memory.max", "max"); err != nil {
			t.Fatal(err)
		}
	}
	crash()
	same("something else removed the limits")

	var s contract.ProcessSpec
	data, _ := os.ReadFile(jobs[0] + ".spec")
	json.Unmarshal(data, &s)
	if err := os.WriteFile(filepath.Join(s.Dirs.Work, "grow"), nil, 0o600); err != nil {
		t.Fatal(err)
	}
	var exit contract.Exit
	waitFor(t, "the growing job's end", func() bool {
		data, err := os.ReadFile(jobs[0] + ".exit")
		return err == nil && json.Unmarshal(data, &exit) == nil
	})
	if !exit.OOM || !exit.MemoryLimitHit {
		t.Errorf("the job that grew past its limit ended with %+v", exit)
	}
	if _, err := os.Stat(jobs[1] + ".exit"); !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("the other job ended too: %v", err)
	}

	// Launches that find the jobs unit gone share the one that is made again.
	h := linuxHost{slice: filepath.Dir((&cgroupGroup{path: groups[jobs[1]]}).attemptPath())}
	for round := range 5 {
		if round == 0 {
			(&cgroupGroup{path: groups[jobs[1]]}).kill()
			waitFor(t, "the other job's end", func() bool { _, err := os.Stat(jobs[1] + ".exit"); return err == nil })
		}
		systemctl("stop", contract.JobsUnit(testUnit))
		waitFor(t, "no jobs unit", func() bool { _, err := os.Stat(h.slice); return errors.Is(err, fs.ErrNotExist) })
		var launches sync.WaitGroup
		for n := range 4 {
			launches.Go(func() {
				g, err := h.newCgroup(&plan{Ref: contract.AttemptRef{Job: fmt.Sprint("again-", n), Attempt: round}, MemoryLimit: limit, Share: 1})
				if err != nil {
					t.Errorf("launch %d: %v", n, err)
					return
				}
				g.close()
			})
		}
		launches.Wait()
	}
}

// A job from before the jobs unit is adopted where it is, with the limits
// that systemd took from it. A group of neither unit is not.
func TestAdoptedJobGetsItsLimitsBack(t *testing.T) {
	app := t.TempDir()
	old := filepath.Join(app, "myce-worker.service")
	h := linuxHost{probePidfd: func() error { return nil }, slice: filepath.Join(app, "myce-worker-jobs.service")}
	if got := workerUnit(h.slice, filepath.Join(old, workerLeaf)); got != old {
		t.Fatalf("worker unit %q, want %q", got, old)
	}
	for _, self := range []string{filepath.Join(app, "myce-queue.service"), filepath.Join(h.slice, "attempt-a-1"), app} {
		if got := workerUnit(h.slice, self); got != "" {
			t.Fatalf("%s counts as in the worker's unit %q", self, got)
		}
	}
	outer := filepath.Join(old, "attempt-a-1")
	leaf := filepath.Join(outer, limitLeaf)
	if err := os.MkdirAll(leaf, 0o755); err != nil {
		t.Fatal(err)
	}
	files := map[string]string{
		filepath.Join(old, "cgroup.subtree_control"):   "+cpu +memory",
		filepath.Join(outer, "cgroup.subtree_control"): "+memory",
		filepath.Join(outer, "memory.oom.group"):       "1",
		filepath.Join(leaf, "memory.oom.group"):        "1",
		filepath.Join(leaf, "memory.max"):              "314572800",
		filepath.Join(leaf, "memory.swap.max"):         "0",
	}
	for path := range files {
		if err := os.WriteFile(path, nil, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	g, err := h.openGroup(contract.Custody{Group: "cgroup:" + leaf}, &plan{})
	if err != nil {
		t.Fatal(err)
	}
	for path := range files {
		if got, _ := os.ReadFile(path); len(got) != 0 {
			t.Errorf("a look at the job wrote %q to %s", got, path)
		}
	}
	if err := g.(*cgroupGroup).restore(300 << 20); err != nil {
		t.Fatal(err)
	}
	for path, want := range files {
		if got, err := os.ReadFile(path); err != nil || string(got) != want {
			t.Errorf("%s = %q, %v; want %q", path, got, err, want)
		}
	}
	for _, group := range []string{old, h.slice, filepath.Join(app, "myce-queue.service")} {
		if _, err := h.openGroup(contract.Custody{Group: "cgroup:" + group}, &plan{}); err == nil {
			t.Errorf("adopted %s", group)
		}
	}
}

// The worker died after it made an attempt's group and before it recorded the
// job. The next one launches the same attempt there, unless something runs in it.
func TestLaunchTakesOverAnEmptyGroup(t *testing.T) {
	slice := testSlice()
	if slice == "" {
		t.Skip("needs a delegated cgroup v2 slice")
	}
	r := &Runner{cfg: Config{Slice: slice}}
	if err := r.init(); err != nil {
		t.Fatal(err)
	}
	h := r.host.(linuxHost)
	p := &plan{Ref: contract.AttemptRef{Job: "left-behind", Attempt: 1}, MemoryLimit: 64 << 20, Share: 1}
	left, err := h.newCgroup(p)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(left.close)
	if _, err := h.newCgroup(p); err != nil {
		t.Fatalf("over an empty group: %v", err)
	}
	job := exec.Command("sleep", "60")
	if err := job.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() { job.Process.Kill(); job.Wait() }()
	if err := moveInto(left.path, strconv.Itoa(job.Process.Pid)); err != nil {
		t.Fatal(err)
	}
	if _, err := h.newCgroup(p); !errors.Is(err, fs.ErrExist) {
		t.Fatalf("over a running job: %v", err)
	}
	if pids, _ := left.members(); !slices.Equal(pids, []int{job.Process.Pid}) {
		t.Fatalf("the running job's group holds %v", pids)
	}
}

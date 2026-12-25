package worker

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"golang.org/x/sys/unix"

	"mycelium/v7/contract"
	run "mycelium/v7/runtime"
)

// The jobs in the box are this test program.
func init() {
	if len(os.Args) < 3 || os.Args[1] != "memory-box-job" {
		return
	}
	n := make([]int, len(os.Args)-3)
	for i, a := range os.Args[3:] {
		n[i], _ = strconv.Atoi(a)
	}
	take := func(mib int) []byte {
		b, err := unix.Mmap(-1, 0, mib<<20, unix.PROT_READ|unix.PROT_WRITE, unix.MAP_ANON|unix.MAP_PRIVATE)
		if err != nil {
			os.Exit(3)
		}
		for i := 0; i < len(b); i += 4096 {
			b[i] = 1
		}
		return b
	}
	began := time.Now()
	switch os.Args[2] {
	case "deaf": // MiB: ignores being asked to stop
		signal.Ignore(unix.SIGTERM)
		take(n[0])
		time.Sleep(boxTime)
	case "hold": // MiB from the start, MiB more after some seconds: prints its longest pause
		more := n[1]
		held, last, pause := [][]byte{take(n[0])}, time.Now(), time.Duration(0)
		for time.Since(began) < boxTime {
			if n[1] > 0 && time.Since(began) > time.Duration(n[2])*time.Second {
				held, n[1] = append(held, take(n[1])), 0
				last = time.Now() // taking it is not a pause
			}
			for _, b := range held {
				for i := 0; i < len(b); i += 4096 {
					b[i]++
				}
			}
			pause, last = max(pause, time.Since(last)), time.Now()
			time.Sleep(10 * time.Millisecond)
		}
		fmt.Printf("%d+%d MiB paused %d ms at most\n", n[0], more, pause.Milliseconds())
	case "grow": // MiB per s or 0 for flat out, processes, threads, MiB at most in each
		time.Sleep(boxLead)
		for range n[1] - 1 {
			if exec.Command(os.Args[0], "memory-box-job", "grow", "0", "1", os.Args[5], os.Args[6]).Start() != nil {
				os.Exit(3)
			}
		}
		for range n[2] {
			go func() {
				for got := 0; got < n[3]; got += 8 {
					take(8)
					if n[0] > 0 {
						time.Sleep(time.Duration(8*n[2]) * time.Second / time.Duration(n[0]))
					}
				}
			}()
		}
		time.Sleep(boxTime)
	case "files": // a folder to fill, MiB in each file, files
		time.Sleep(boxLead)
		folder, mib := "/dev/shm", make([]byte, 1<<20)
		if n[0] == 0 {
			folder = os.TempDir()
		}
		for i := range n[2] {
			f, err := os.Create(filepath.Join(folder, fmt.Sprintf("memory-box-%d", i)))
			for range n[1] {
				if err == nil {
					_, err = f.Write(mib)
				}
			}
			if f.Close(); err != nil {
				os.Exit(3)
			}
		}
	}
	os.Exit(0)
}

const boxTime, boxLead = 16 * time.Second, 4 * time.Second

// boxProber reads the container as the machine: its limit is the RAM there is.
type boxProber struct {
	fakeProber
	warns bool // the OS reports trouble at the reserve
}

func (p *boxProber) Inventory(context.Context) (contract.Inventory, error) {
	return contract.Inventory{Kind: contract.MachineKind{OS: "linux", Platforms: []string{"cpu"}}, LogicalCPUs: 4, RAMBytes: boxRead("memory.max", "")}, nil
}

func boxRead(file, key string) uint64 {
	data, _ := os.ReadFile("/sys/fs/cgroup/" + file)
	for l := range strings.Lines(string(data)) {
		k, v, pair := strings.Cut(strings.TrimSpace(l), " ")
		if !pair {
			v = k
		}
		if k == key || !pair {
			n, _ := strconv.ParseUint(v, 10, 64)
			return n
		}
	}
	return 0
}

func (p *boxProber) Memory(_ context.Context, procs []contract.Process) (contract.Sample, error) {
	most := boxRead("memory.max", "")
	used := boxRead("memory.current", "") // memory.stat may be two seconds old
	used -= min(used, boxRead("memory.stat", "file")-boxRead("memory.stat", "shmem"))
	s := contract.Sample{At: time.Now(), FreeCPUs: 4, Pools: []contract.Pool{{Name: "ram", CapacityBytes: most, FreeBytes: most - min(most, used), ReserveBytes: 256 << 20}}}
	s.Pools[0].OSWarning = p.warns && s.Pools[0].AtReserve()
	for _, proc := range procs {
		r, err := proc.Reading()
		if err != nil {
			r.Ref, r.Incomplete = proc.Ref(), true
		}
		s.Attempts = append(s.Attempts, r)
	}
	return s, nil
}

func (p *boxProber) Sample(ctx context.Context, procs []contract.Process, memory func(contract.Sample)) (contract.Sample, error) {
	s, err := p.Memory(ctx, procs)
	memory(s)
	return s, err
}

// box is a worker whose machine is the container.
type box struct {
	*harness
	t     *testing.T
	w     *worker
	exe   string
	names []string
	kills uint64
	stop  func()
}

func boxOnly(t *testing.T) {
	if os.Getenv("MYCE_TEST_MEMORY_BOX") != "1" {
		t.Skip("set MYCE_TEST_MEMORY_BOX=1 in a container with 3.5 GiB")
	}
}

func newBox(t *testing.T, p *boxProber) *box {
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	b := &box{harness: makeHarness(t), t: t, exe: exe, kills: boxRead("memory.events", "oom_kill")}
	cfg := b.config()
	cfg.Runner, cfg.Prober, cfg.Clock = run.New(run.Config{Slice: "/sys/fs/cgroup/worker"}), p, contract.SystemClock{}
	if b.w, err = newWorker(cfg); err != nil {
		t.Fatal(err)
	}
	ctx, stop := context.WithCancel(t.Context())
	ended := make(chan error, 1)
	go func() { ended <- b.w.run(ctx) }()
	b.stop = func() { stop(); <-ended }
	return b
}

func (b *box) add(name, class string, mib uint64, args ...any) *attempt {
	ref := contract.AttemptRef{Job: name, Attempt: 1}
	d := start(ref, func(l *contract.Launch) {
		l.Class, l.Cores, l.Expected["ram"] = class, 1, mib<<20
		l.Command = []string{b.exe, "memory-box-job"}
		for _, a := range args {
			l.Command = append(l.Command, fmt.Sprint(a))
		}
		if l.OOMScoreAdj = 1000; class == "production" { // as the queue sends them
			l.OOMScoreAdj = 500
		}
	})
	for b.names = append(b.names, name); ; time.Sleep(50 * time.Millisecond) {
		b.w.mu.Lock()
		a := b.w.attempts[ref]
		on := a != nil && a.phase == contract.PhaseRunning
		refused := a != nil && (a.phase == contract.PhaseRefused || a.phase == contract.PhaseReleased)
		b.w.mu.Unlock()
		if on {
			return a
		}
		if refused { // the queue grants it again as a new attempt
			ref.Attempt++
			d.Ref, d.Launch.Ref = ref, ref
		}
		if a == nil || refused {
			b.api.push(contract.CheckinReply{Period: time.Second, Directives: []contract.Directive{d}})
			b.w.poke()
		}
	}
}

// lost waits until every job ended or the time is up, and says who failed.
func (b *box) lost(most time.Duration) map[string]string {
	lost := map[string]string{}
	for done, late := 0, time.Now().Add(most); done < len(b.names) && time.Now().Before(late); time.Sleep(50 * time.Millisecond) {
		b.api.mu.Lock()
		done = len(b.api.results)
		for _, r := range b.api.results {
			if r.Outcome != contract.OutcomeAccepted {
				lost[r.Ref.Job] = fmt.Sprintf("%s at %d MiB, last read at %d", r.Outcome, r.Peaks["ram"].Bytes>>20, r.PeakSamples["ram"]>>20)
			}
		}
		b.api.mu.Unlock()
	}
	return lost
}

// Real jobs fill a machine that is a container, under the worker's rule and
// the kernel's. Production and the live model must outlast the ones that grow.
// The known job ends a little over its size, so the worker may stop it with
// them. Opt-in, since it fills its machine:
//
//	CGO_ENABLED=0 GOOS=linux go test -c -o /tmp/box/worker.test ./v7/worker
//	printf 'FROM debian:stable-slim\nRUN apt-get update && apt-get install -y bubblewrap\n' | docker build -t memory-box -
//	docker run --rm --privileged --cgroupns private --cpuset-cpus 0-3 -m 3584m --memory-swap 3584m --shm-size 4g \
//	  -v /tmp/box:/box:ro -e MYCE_TEST_MEMORY_BOX=1 memory-box sh -c '
//	    cd /sys/fs/cgroup && mkdir init worker && for p in $(cat cgroup.procs); do echo $p > init/cgroup.procs; done
//	    echo "+cpu +memory +io +pids" > cgroup.subtree_control && echo $$ > worker/cgroup.procs
//	    cd /tmp && exec /box/worker.test -test.run "^TestMemoryBox" -test.v'
func TestMemoryBox(t *testing.T) {
	boxOnly(t)
	type grower struct {
		n    int
		size uint64 // MiB
		args []any
	}
	for _, c := range []struct {
		name  string
		grows grower
		late  string // who takes 700 MiB of its grant at once while they grow
		lost  string // who may go besides them
	}{
		{"three grow at 200 MiB per s", grower{3, 200, []any{"grow", 200, 1, 1, 4096}}, "", "known"},
		{"one of 8 processes", grower{1, 200, []any{"grow", 0, 8, 1, 4096}}, "", "known"},
		{"three of 4 threads", grower{3, 200, []any{"grow", 0, 1, 4, 4096}}, "", "model known small"}, // the kernel may be first, and to it all but production are alike (#4004)
		{"production takes its room", grower{2, 200, []any{"grow", 400, 1, 1, 720}}, "production", "known"},
		{"a job of known size takes its room", grower{2, 200, []any{"grow", 400, 1, 1, 720}}, "known", ""},
		{"one grows at 200 MiB per s", grower{1, 200, []any{"grow", 200, 1, 1, 4096}}, "", "known"},
		{"files on disk", grower{1, 300, []any{"files", 0, 800, 8}}, "", "none"},
		{"files in /dev/shm", grower{1, 200, []any{"files", 1, 4000, 1}}, "", ""}, // they go with their job
	} {
		t.Run(strings.ReplaceAll(c.name, "/", ""), func(t *testing.T) {
			b := newBox(t, &boxProber{})
			var growers []string
			hold := func(name, class string, mib uint64, first, more int) {
				if at := 5; name == c.late {
					b.add(name, class, 900, "hold", 100, 700, at)
				} else {
					b.add(name, class, mib, "hold", first, more, at)
				}
			}
			hold("model", "interactive", 850, 800, 0)
			hold("production", "production", 950, 800, 100)
			hold("known", "experiment", 600, 500, 120) // over its size in the end
			hold("small", "experiment", 200, 100, 0)
			for i := range c.grows.n {
				growers = append(growers, fmt.Sprint("grows", i+1))
				b.add(growers[i], "experiment", c.grows.size, c.grows.args...)
			}
			lost := b.lost(boxTime + 10*time.Second)
			b.stop()
			b.api.mu.Lock()
			t.Logf("lost %v, the kernel killed %d processes; %s", lost, boxRead("memory.events", "oom_kill")-b.kills, strings.ReplaceAll(strings.Join(b.api.logs, ""), "\n", "; "))
			b.api.mu.Unlock()
			for name, how := range lost {
				if may := strings.Fields(c.lost); !slices.Contains(may, name) && (!slices.Contains(growers, name) || slices.Contains(may, "none")) {
					t.Errorf("lost %s: %s", name, how)
				}
			}
			if len(lost) == 0 && c.lost != "none" {
				t.Error("nobody was stopped, so the machine never filled")
			}
			disk, _ := filepath.Glob(filepath.Join(os.TempDir(), "memory-box-*"))
			for _, f := range disk {
				os.Remove(f)
			}
		})
	}
}

// Another program takes more than is left, and every job is inside its grant.
// Of six equal jobs only as many go as make up for it, however often the worker
// looks while they do. Nothing but the fall itself tells of a fast one: the OS
// reports trouble once all tasks stall, and by then the kernel has chosen.
func TestMemoryBoxAnotherProgram(t *testing.T) {
	boxOnly(t)
	for _, c := range []struct {
		name  string
		warns bool
		more  int // MiB past what is free above the reserve
		takes func(mib int) []any
		lost  int
	}{
		{"a little at once", true, 60, func(mib int) []any { return []any{"hold", mib, 0, 0} }, 1},
		{"all there is in seconds", false, 500, func(mib int) []any { return []any{"grow", 400, 1, 1, mib} }, 2},
	} {
		t.Run(c.name, func(t *testing.T) {
			p := &boxProber{warns: c.warns}
			b := newBox(t, p)
			b.add("production", "production", 900, "hold", 800, 0, 0)
			for i := range 6 {
				b.add(fmt.Sprint("job", i+1), "experiment", 330, "hold", 300, 0, 0)
			}
			time.Sleep(time.Second)
			s, _ := p.Memory(t.Context(), nil)
			args := []string{"memory-box-job"}
			for _, a := range c.takes(int((s.Pools[0].FreeBytes-s.Pools[0].ReserveBytes)>>20) + c.more) {
				args = append(args, fmt.Sprint(a))
			}
			other := exec.Command(b.exe, args...)
			if err := other.Start(); err != nil {
				t.Fatal(err)
			}
			lost := b.lost(boxTime + 5*time.Second)
			other.Wait()
			b.stop()
			if kills := boxRead("memory.events", "oom_kill") - b.kills; len(lost) != c.lost || lost["production"] != "" || kills > 0 {
				t.Errorf("lost %v, the kernel killed %d; want %d jobs gone by the worker's stop", lost, kills, c.lost)
			}
		})
	}
}

// An Intel job is asked to leave, never killed, and this one stays. The worker
// still has to stop the one that grows before the kernel picks for itself.
func TestMemoryBoxOneWontLeave(t *testing.T) {
	boxOnly(t)
	b := newBox(t, &boxProber{warns: true})
	b.add("production", "production", 900, "hold", 800, 0, 0)
	stays := b.add("stays", "experiment", 400, "deaf", 900)
	b.w.mu.Lock()
	stays.xpu, stays.priority = true, "low" // so it is asked first
	b.w.mu.Unlock()
	b.add("grows", "experiment", 300, "grow", 200, 1, 1, 4096)
	lost := b.lost(boxTime + 5*time.Second)
	b.stop()
	if kills := boxRead("memory.events", "oom_kill") - b.kills; lost["grows"] == "" || lost["production"] != "" || kills > 0 {
		t.Errorf("lost %v, the kernel killed %d; want the one that grows gone by the worker's stop", lost, kills)
	}
}

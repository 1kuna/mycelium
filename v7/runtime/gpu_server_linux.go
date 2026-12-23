package runtime

import (
	"context"
	"errors"
	"fmt"
	"log"
	"maps"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"mycelium/v7/contract"
)

// Where a GPU has no memory of its own, each new CUDA context needs one free
// 2 MiB block of RAM. The driver asks for the context's main buffer in one
// piece and fails without it, however much is free in smaller pieces (#3812).
// NVIDIA's MPS server opens a context ahead of its clients, which then need
// none. So the worker keeps one server ready, gives it to the next GPU job and
// starts another. A server that finds no block costs no job a try. No two jobs
// share one, because a GPU fault ends every client of its server.
type gpuServers struct {
	mu     sync.Mutex
	kept   bool // this host runs them, as far as anyone knows
	spare  *gpuServer
	trying bool
	failed bool          // the last try
	turned chan struct{} // closed at the next change to any of these
}

func (g *gpuServers) changed() <-chan struct{} {
	if g.turned == nil {
		g.turned = make(chan struct{})
	}
	return g.turned
}

func (g *gpuServers) set(change func()) {
	g.mu.Lock()
	defer g.mu.Unlock()
	change()
	if g.turned != nil {
		close(g.turned)
		g.turned = nil
	}
}

// gpuServer is one MPS control daemon and its server. Its own cgroup holds
// them until a job's does.
type gpuServer struct {
	dir   string // where its clients connect, and its logs
	group *cgroupGroup
}

const (
	gpuServerGroup     = "gpu-server-"
	gpuServerCommand   = "nvidia-cuda-mps-control"
	gpuServerProcesses = "processes"      // in its folder, once a job has it
	gpuServerStart     = 30 * time.Second // it takes under a second, or five beside seven others
)

var errNoGPUBlock = errors.New("the GPU driver found no piece of RAM large enough for a context")

// KeepGPUServer keeps one server ready until ctx ends or this host turns out
// not to run them, and calls changed whenever GPUServerMissing may differ.
func (r *Runner) KeepGPUServer(ctx context.Context, changed func()) {
	if err := r.init(); err != nil {
		return
	}
	slice := r.host.(linuxHost).slice
	tool, err := exec.LookPath(gpuServerCommand)
	if slice == "" || err != nil {
		return
	}
	root := filepath.Join(r.cfg.StateRoot, "gpu") // short: a socket path holds 107 bytes
	endLeftGPUServers(slice, root)
	g := &r.gpu
	g.set(func() { g.kept, g.trying = true, true })
	defer func() {
		var s *gpuServer
		g.set(func() { s, g.spare, g.kept, g.trying = g.spare, nil, false, false })
		s.end()
	}()
	worked, told := false, false
	for wait := time.Second; ; {
		began := time.Now()
		s, err := startGPUServer(ctx, tool, slice, root)
		if ctx.Err() != nil {
			s.end()
			return
		}
		if err != nil && !worked && !errors.Is(err, errNoGPUBlock) && !errors.Is(err, context.DeadlineExceeded) {
			log.Printf("worker: this host can't keep a GPU server, so GPU jobs start without one: %v", err)
			return
		}
		var extra *gpuServer
		g.set(func() {
			g.trying, g.failed = false, err != nil
			if g.spare != nil {
				extra = s // a launch gave its own back
			} else {
				g.spare = s
			}
		})
		extra.end()
		if missing := r.GPUServerMissing(); missing != told {
			told = missing
			changed()
		}
		if err != nil {
			log.Printf("worker: no GPU server for the next job after %s, trying again in %s: %v", time.Since(began).Round(time.Millisecond), wait, err)
			select {
			case <-ctx.Done():
				return
			case <-time.After(wait): // each try makes the kernel look for a block
			}
			wait = min(2*wait, 10*time.Second)
		} else {
			worked, wait = true, time.Second
		}
		if !g.await(ctx, func() bool { return g.spare == nil }) {
			return
		}
		g.set(func() { g.trying = true })
	}
}

// await waits until ready holds, or returns false when ctx ends first.
func (g *gpuServers) await(ctx context.Context, ready func() bool) bool {
	for {
		g.mu.Lock()
		ok, turned := ready(), g.changed()
		g.mu.Unlock()
		if ok {
			return true
		}
		select {
		case <-ctx.Done():
			return false
		case <-turned:
		}
	}
}

// GPUServerMissing says whether a GPU job would find no server to start on. It
// waits for one that is starting, unless the last try failed.
func (r *Runner) GPUServerMissing() bool {
	r.gpu.mu.Lock()
	defer r.gpu.mu.Unlock()
	return r.gpu.kept && r.gpu.failed && r.gpu.spare == nil
}

// takeGPUServer hands over the server kept ready, waiting for one that is
// starting now. It returns nil on a host that keeps none.
func (r *Runner) takeGPUServer(ctx context.Context) (*gpuServer, error) {
	g := &r.gpu
	for {
		if !g.await(ctx, func() bool { return !g.kept || g.spare != nil || !g.trying }) {
			return nil, context.Cause(ctx)
		}
		var s *gpuServer
		var kept, trying bool
		g.set(func() {
			s, g.spare = g.spare, nil
			g.trying = g.trying || s != nil // the next one starts at once
			kept, trying = g.kept, g.trying
		})
		switch {
		case s != nil && s.alive():
			return s, nil
		case s != nil:
			s.end()
		case !kept:
			return nil, nil
		case !trying:
			return nil, contract.ErrNoGPUServer
		}
	}
}

// giveBackGPUServer keeps a server that its job never used.
func (r *Runner) giveBackGPUServer(s *gpuServer) {
	g := &r.gpu
	g.set(func() {
		if g.kept && g.spare == nil {
			g.spare, s = s, nil
		}
	})
	s.end()
}

func startGPUServer(ctx context.Context, tool, slice, root string) (_ *gpuServer, err error) {
	if err := os.MkdirAll(root, 0o700); err != nil {
		return nil, err
	}
	dir, err := os.MkdirTemp(root, "")
	if err != nil {
		return nil, err
	}
	s := &gpuServer{dir: dir, group: &cgroupGroup{path: filepath.Join(slice, gpuServerGroup+filepath.Base(dir))}}
	defer func() {
		if err != nil {
			s.end()
		}
	}()
	if err := os.Mkdir(s.group.path, 0o755); err != nil {
		return nil, err
	}
	fd, err := os.Open(s.group.path)
	if err != nil {
		return nil, err
	}
	defer fd.Close()
	ctx, cancel := context.WithTimeout(ctx, gpuServerStart)
	defer cancel()
	control := func(args ...string) *exec.Cmd {
		cmd := exec.CommandContext(ctx, tool, args...)
		cmd.Env = []string{"PATH=" + os.Getenv("PATH"), "CUDA_MPS_PIPE_DIRECTORY=" + dir, "CUDA_MPS_LOG_DIRECTORY=" + dir}
		cmd.Dir = "/"
		return cmd
	}
	daemon := control("-d")
	daemon.SysProcAttr = &syscall.SysProcAttr{UseCgroupFD: true, CgroupFD: int(fd.Fd())}
	said, err := os.Create(filepath.Join(dir, "daemon.log")) // the daemon would hold a pipe open
	if err != nil {
		return nil, err
	}
	defer said.Close()
	daemon.Stdout, daemon.Stderr = said, said
	if err := daemon.Run(); err != nil {
		text, _ := os.ReadFile(said.Name())
		return nil, fmt.Errorf("start %s: %w: %.500s", gpuServerCommand, err, text)
	}
	ask := control()
	ask.Stdin = strings.NewReader("start_server -uid " + strconv.Itoa(os.Getuid()) + "\n")
	if err := ask.Run(); err != nil {
		return nil, fmt.Errorf("ask for a server: %w", err)
	}
	// Only its log says when it has its context. The daemon already lists a
	// server that is still opening one.
	for {
		text, _ := os.ReadFile(filepath.Join(dir, "server.log"))
		switch log := string(text); {
		case strings.Contains(log, "Server has started"):
			return s, nil
		case strings.Contains(log, "Failed to start : out of memory"):
			return nil, errNoGPUBlock
		case strings.Contains(log, "Failed to start"):
			return nil, fmt.Errorf("no server started: %.500s", log)
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(20 * time.Millisecond):
		}
	}
}

// endLeftGPUServers ends servers an earlier worker kept ready. One that a job
// uses is in the job's own cgroup.
func endLeftGPUServers(slice, root string) {
	left, _ := filepath.Glob(filepath.Join(slice, gpuServerGroup+"*"))
	for _, group := range left {
		(&gpuServer{dir: filepath.Join(root, strings.TrimPrefix(filepath.Base(group), gpuServerGroup)), group: &cgroupGroup{path: group}}).end()
	}
}

func (s *gpuServer) alive() bool {
	pids, err := s.group.members()
	return err == nil && len(pids) >= 2 // the daemon and its server
}

// serve points a job at the server.
func (s *gpuServer) serve(spec *contract.ProcessSpec) {
	if s == nil {
		return
	}
	spec.Env = maps.Clone(spec.Env)
	if spec.Env == nil {
		spec.Env = map[string]string{}
	}
	spec.Env["CUDA_MPS_PIPE_DIRECTORY"], spec.Env["CUDA_MPS_LOG_DIRECTORY"] = s.dir, s.dir
}

// grant lets the job reach the server from its sandbox, and has the end of
// the job's tree remove the folder.
func (s *gpuServer) grant(p *plan) {
	if s != nil {
		p.GPUServer, p.Policy.Write = s.dir, append(p.Policy.Write, s.dir)
	}
}

// join moves the server into the job's cgroup. From then on it is part of the
// job's tree: paused, measured and killed with it, and adopted with it by the
// next worker.
func (s *gpuServer) join(g group) error {
	if s == nil {
		return nil
	}
	job, ok := g.(*cgroupGroup)
	if !ok {
		return errors.New("runtime: a GPU server needs its job in a cgroup")
	}
	pids, err := s.group.members()
	var births strings.Builder
	for _, pid := range pids {
		birth, berr := birthOf(pid)
		fmt.Fprintln(&births, pid, birth)
		err = errors.Join(err, berr)
	}
	// On disk, so a worker that adopts the job can watch them too.
	err = errors.Join(err, os.WriteFile(filepath.Join(s.dir, gpuServerProcesses), []byte(births.String()), 0o600))
	for _, pid := range pids {
		err = errors.Join(err, job.write("cgroup.procs", strconv.Itoa(pid)))
	}
	if err != nil {
		return err
	}
	return os.Remove(s.group.path) // refused while anything is left in it
}

// lostGPUServer says whether any process of the server in dir has ended.
func lostGPUServer(dir string) bool {
	data, err := os.ReadFile(filepath.Join(dir, gpuServerProcesses))
	if err != nil {
		return false
	}
	for line := range strings.Lines(string(data)) {
		var pid int
		var birth string
		if _, err := fmt.Sscan(line, &pid, &birth); err != nil {
			continue
		}
		if live, err := sameProcess(pid, birth); err == nil && !live {
			return true
		}
	}
	return false
}

// end kills the server. Asking it to quit takes ten seconds, and nothing
// uses it.
func (s *gpuServer) end() {
	if s == nil {
		return
	}
	err := s.group.kill()
	for ; errors.Is(err, errDrainBlocked); err = s.group.kill() {
		time.Sleep(capPeriod) // the driver is still taking its context down
	}
	if err != nil {
		log.Printf("worker: end the GPU server in %s: %v", s.group.path, err)
	}
	s.group.close()
	os.RemoveAll(s.dir)
}

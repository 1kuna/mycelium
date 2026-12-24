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
	kept   bool // someone is keeping one ready
	spare  *gpuServer
	trying bool
	failed error         // the last try; only errNoGPUBlock holds jobs, which could not start alone either
	since  time.Time     // the first of the tries in a row that found no block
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
	gpuServerRetry     = 5 * time.Minute  // the longest wait between tries at anything but a block of RAM
)

var errNoGPUBlock = errors.New("the GPU driver found no piece of RAM large enough for a context")

// KeepGPUServer keeps one server ready until ctx ends, and calls changed
// whenever GPUServerMissing may differ. While MPS doesn't work here, for any
// reason but a missing block of RAM, jobs start without a server.
func (r *Runner) KeepGPUServer(ctx context.Context, changed func()) {
	if err := r.init(); err != nil {
		return
	}
	slice := r.host.(linuxHost).slice
	tool, err := exec.LookPath(gpuServerCommand)
	if slice == "" || err != nil {
		return
	}
	g := &r.gpu
	g.set(func() { g.kept, g.trying = true, true })
	defer func() {
		var s *gpuServer
		g.set(func() { s, g.spare, g.kept, g.trying = g.spare, nil, false, false })
		s.end()
	}()
	root := filepath.Join(r.cfg.StateRoot, "gpu") // short: a socket path holds 107 bytes
	endLeftGPUServers(slice, root)
	if old := r.host.(linuxHost).workerUnit; old != "" {
		endLeftGPUServers(old, root)
	}
	missing, told := false, ""
	settle := func(s *gpuServer, err error) {
		var extra *gpuServer
		g.set(func() {
			g.trying, g.failed = false, err
			if !errors.Is(err, errNoGPUBlock) {
				g.since = time.Time{}
			} else if g.since.IsZero() {
				g.since = time.Now()
			}
			if g.spare != nil {
				extra = s // a launch gave its own back
			} else {
				g.spare = s
			}
		})
		extra.end()
		if now := !r.GPUServerMissing().IsZero(); now != missing {
			missing = now
			changed()
		}
		if err == nil {
			told = ""
		} else if err.Error() != told {
			told = err.Error()
			effect := "so GPU jobs start without one"
			if errors.Is(err, errNoGPUBlock) {
				effect = "so new GPU jobs wait"
			}
			log.Printf("worker: no GPU server for the next job, %s; trying again: %v", effect, err)
		}
	}
	for wait := time.Second; ; {
		var s *gpuServer
		var err error
		tried := make(chan struct{})
		go func() { defer close(tried); s, err = startGPUServer(ctx, tool, slice, root) }()
		select {
		case <-tried:
		case <-time.After(gpuServerStart + 2*drainPatience):
			// The driver holds on to the control program, which nothing can
			// end. Jobs don't wait with it, nor does a worker that stops.
			settle(nil, fmt.Errorf("%s does not end", gpuServerCommand))
			select {
			case <-tried:
			case <-ctx.Done():
				return
			}
		}
		if ctx.Err() != nil {
			s.end()
			return
		}
		settle(s, err)
		if err != nil {
			most := gpuServerRetry
			if errors.Is(err, errNoGPUBlock) {
				most = 10 * time.Second
			}
			wait = min(wait, most)
			select {
			case <-ctx.Done():
				return
			case <-time.After(wait): // each try makes the kernel look for a block
			}
			wait *= 2
		} else {
			wait = time.Second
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

// GPUServerMissing is since when a GPU job would find no server to start on,
// zero while it would. It waits for one that is starting, unless the last try
// found no block of RAM.
func (r *Runner) GPUServerMissing() time.Time {
	r.gpu.mu.Lock()
	defer r.gpu.mu.Unlock()
	if r.gpu.kept && r.gpu.spare == nil {
		return r.gpu.since
	}
	return time.Time{}
}

// takeGPUServer hands over the server kept ready, waiting for one that is
// starting now. It returns nil where none is kept or MPS doesn't work.
func (r *Runner) takeGPUServer(ctx context.Context) (*gpuServer, error) {
	g := &r.gpu
	broken := func() bool { return !g.kept || g.failed != nil && !errors.Is(g.failed, errNoGPUBlock) }
	for died := 0; died < 2; {
		if !g.await(ctx, func() bool { return g.spare != nil || !g.trying || broken() }) {
			return nil, context.Cause(ctx)
		}
		var s *gpuServer
		var without, trying bool
		g.set(func() {
			s, g.spare = g.spare, nil
			if s != nil { // the next one starts at once
				g.trying, g.since = true, time.Time{}
			}
			without, trying = broken(), g.trying
		})
		switch {
		case s != nil && s.alive():
			return s, nil
		case s != nil:
			s.end()
			died++
		case without:
			return nil, nil
		case !trying: // otherwise another launch was faster
			return nil, contract.ErrNoGPUServer
		}
	}
	return nil, nil // servers here don't last
}

// giveBackGPUServer keeps a server that its job never used.
func (r *Runner) giveBackGPUServer(s *gpuServer) {
	g := &r.gpu
	g.set(func() {
		if g.kept && g.spare == nil {
			g.spare, s = s, nil
			g.failed, g.since = nil, time.Time{}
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
	// A server may write why it can't start at any moment up to its end, so
	// only what its log says after a failure tells whether jobs must wait.
	report := func() string {
		text, _ := os.ReadFile(filepath.Join(dir, "server.log"))
		return string(text)
	}
	const refused = "Failed to start"
	defer func() {
		if err != nil {
			if strings.Contains(report(), refused+" : out of memory") {
				err = errNoGPUBlock
			}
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
	// The daemon lists a server that is still opening its context. Its status
	// says when it can serve.
	query := func(command string) string {
		ask := control()
		ask.Stdin = strings.NewReader(command + "\n")
		out, _ := ask.Output()
		return strings.TrimSpace(string(out))
	}
	var pid string
	for {
		switch listed := query("get_server_list"); {
		case listed != "" && strings.EqualFold(query("get_server_status "+listed), "ACTIVE"):
			return s, nil
		case ctx.Err() != nil:
			return nil, fmt.Errorf("its server was not ready after %s: %.500s", gpuServerStart, report())
		case listed == "" && pid != "" || strings.Contains(report(), refused):
			return nil, fmt.Errorf("its server ended: %.500s", report())
		default:
			pid = listed
		}
		select {
		case <-ctx.Done():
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
// uses it. One the driver holds on to is dead already: nobody waits for it,
// and the next worker clears it if this one stops first.
func (s *gpuServer) end() {
	if s == nil {
		return
	}
	ended := make(chan struct{})
	go func() {
		defer close(ended)
		err := s.group.kill()
		for errors.Is(err, errDrainBlocked) {
			time.Sleep(capPeriod)
			err = s.group.kill()
		}
		if err != nil {
			log.Printf("worker: end the GPU server in %s: %v", s.group.path, err)
		}
		s.group.close()
		os.RemoveAll(s.dir)
	}()
	select {
	case <-ended:
	case <-time.After(drainPatience):
	}
}

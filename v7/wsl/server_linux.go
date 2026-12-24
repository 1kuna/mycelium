package wsl

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/rpc"
	"net/rpc/jsonrpc"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/env"
	"mycelium/v7/runtime"
)

type Server struct {
	tools     env.ToolProbe
	runner    contract.Runner
	mu        sync.Mutex
	decisions map[string]*decision
	processes map[string]contract.Process
	gpu       atomic.Pointer[Guest]
}

type decision struct {
	once       sync.Once
	commit     chan Confirm
	done       chan struct{}
	supervisor contract.Process // readable during Begin, never a control target
	proc       contract.Process
	err        error
	custody    contract.Custody
	failed     *contract.Exit // the guest could not release a possibly journaled supervisor
}

const socket = "/run/mycelium/bridge.sock"

func Serve() error {
	data, err := os.ReadFile("/proc/self/cgroup")
	if err != nil {
		return err
	}
	group, ok := strings.CutPrefix(strings.TrimSpace(string(data)), "0::")
	if !ok || !strings.HasSuffix(group, "/mycelium-bridge.service") {
		return errors.New("WSL runtime requires a delegated mycelium-bridge systemd service")
	}
	if len(runtime.Sandboxes()) == 0 {
		return errors.New("WSL runtime requires Linux confinement")
	}
	b := &Server{runner: runtime.New(runtime.Config{StateRoot: Mount, Slice: runtime.WorkerSlice(group)}),
		decisions: map[string]*decision{}, processes: map[string]contract.Process{}}
	s := rpc.NewServer()
	if err := s.RegisterName("Guest", b); err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Dir(socket), 0o700); err != nil {
		return err
	}
	if err := os.Remove(socket); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	listener, err := net.Listen("unix", socket)
	if err != nil {
		return err
	}
	defer listener.Close()
	if err := os.Chmod(socket, 0o600); err != nil {
		return err
	}
	for {
		c, err := listener.Accept()
		if err != nil {
			return err
		}
		go s.ServeCodec(jsonrpc.NewServerCodec(c))
	}
}

// Connect gives wsl.exe a byte stream without making the control socket
// available to a Windows or Linux network interface.
func Connect(in io.Reader, out io.Writer) error {
	c, err := net.DialUnix("unix", nil, &net.UnixAddr{Name: socket, Net: "unix"})
	if err != nil {
		return err
	}
	defer c.Close()
	go func() {
		_, _ = io.Copy(c, in)
		_ = c.Close()
	}()
	_, err = io.Copy(out, c)
	return err
}

func childOfMount(root string) bool {
	return filepath.IsAbs(root) && strings.HasPrefix(filepath.Clean(root), Mount+"/")
}

func (b *Server) Begin(req Begin, reply *Prepared) error {
	s := req.Spec
	for _, dir := range []string{s.Dirs.Root, s.Dirs.Work, s.Dirs.Tmp, s.Dirs.Checkpoint, s.Dirs.Scratch} {
		if dir != "" && !childOfMount(dir) {
			return errors.New("attempt paths must be inside the Mycelium mount")
		}
	}
	switch s.Isolation {
	case "", "sandboxed", "ci":
		s.Isolation = "sandboxed"
	default:
		return errors.New("WSL jobs require Linux confinement")
	}
	// The bridge does not inherit Windows PATH or job credentials.
	s.Env = linuxEnv(s)
	d := &decision{commit: make(chan Confirm, 1), done: make(chan struct{})}
	b.mu.Lock()
	if _, exists := b.decisions[req.ID]; exists || b.processes[req.ID] != nil {
		b.mu.Unlock()
		return errors.New("duplicate WSL launch identity")
	}
	b.decisions[req.ID] = d
	b.mu.Unlock()
	ready := make(chan contract.Custody, 1)
	retainFailure := false
	var before *time.Duration // written by Record, then read by the release after it
	s.StartBefore = func() *time.Duration { return before }
	s.Observe = func(p contract.Process) {
		b.mu.Lock()
		d.supervisor = p
		b.mu.Unlock()
	}
	s.Record = func(c contract.Custody) error {
		b.mu.Lock()
		d.custody = c
		b.mu.Unlock()
		ready <- c
		// Whether Windows journaled custody is unknown until Confirm.
		// The owner deadline is available even if that call never arrives.
		expires := time.Now().Add(45 * time.Second)
		if req.StartBy != nil && req.StartBy.Before(expires) {
			expires = *req.StartBy
		}
		timer := time.NewTimer(time.Until(expires))
		defer timer.Stop()
		select {
		case answer := <-d.commit:
			if answer.Refused != nil {
				return &contract.CauseError{Cause: *answer.Refused}
			}
			if answer.Commit {
				retainFailure, before = true, answer.Before
				for _, deadline := range []*time.Time{req.StartBy, answer.StartBy} {
					if deadline != nil && !time.Now().Before(*deadline) {
						return guestStartDeadline()
					}
				}
				return nil
			}
		case <-timer.C:
			retainFailure = true
			if req.StartBy != nil && !expires.Before(*req.StartBy) {
				return guestStartDeadline()
			}
			return &contract.CauseError{Cause: contract.Cause{
				Operation: "launch", Class: "host", Code: "launch_unavailable",
				Reason: "the Windows worker did not confirm the guest launch",
			}}
		}
		return errors.New("the Windows worker did not commit guest custody")
	}
	go func() {
		p, err := b.runner.Start(context.Background(), s)
		// Preserve the public finding for a new peer and keep any private
		// wrapper text out of the RPC error sent to an older one.
		cause := launchCause(err)
		if cause != nil {
			err = &contract.CauseError{Cause: *cause}
		}
		b.mu.Lock()
		if p != nil {
			b.processes[req.ID] = p
		}
		d.supervisor = nil
		d.proc, d.err = p, err
		if retainFailure && p == nil && err != nil {
			// Windows may have journaled the supervisor even if Confirm never
			// arrived. Keep the exact exit available for Wait and Adopt.
			if cause == nil {
				cause = &contract.Cause{Operation: "launch", Class: "host", Code: "launch_failed"}
			}
			d.failed = &contract.Exit{Code: 125, Cause: cause, At: time.Now()}
		} else {
			delete(b.decisions, req.ID)
		}
		b.mu.Unlock()
		close(d.done)
	}()
	select {
	case c := <-ready:
		now := contract.SinceBoot(contract.SystemClock{})
		reply.Custody, reply.Now = c, &now
		return nil
	case <-d.done:
		if refusal, ok := d.err.(*contract.CauseError); ok && req.ReportCause {
			reply.Refused = &refusal.Cause
			return nil
		}
		return d.err
	}
}

func guestStartDeadline() error {
	return &contract.CauseError{Cause: contract.Cause{
		Operation: "start", Class: "job", Code: "start_deadline_exceeded",
	}}
}

func linuxEnv(s contract.ProcessSpec) map[string]string {
	env := s.Env
	if env == nil {
		env = map[string]string{}
	}
	for k := range env {
		switch strings.ToUpper(k) {
		case contract.EnvToken, contract.EnvQueue, contract.EnvJoin:
			delete(env, k)
		}
	}
	env["PATH"] = "/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin:/usr/lib/wsl/lib"
	env["HOME"] = s.Dirs.Tmp
	env["TMPDIR"] = s.Dirs.Tmp
	if len(s.Devices) > 0 {
		env["LD_LIBRARY_PATH"] = "/usr/lib/wsl/lib"
	}
	return env
}

func (b *Server) Confirm(req Confirm, done *bool) error {
	b.mu.Lock()
	d := b.decisions[req.ID]
	running := b.processes[req.ID] != nil
	b.mu.Unlock()
	if d == nil {
		if running && req.Commit {
			*done = true
			return nil
		}
		return errors.New("Windows custody decision expired")
	}
	d.once.Do(func() { d.commit <- req })
	<-d.done
	*done = d.proc != nil
	return d.err
}

func (b *Server) Adopt(req Resume, _ *bool) error {
	if !childOfMount(req.Custody.Dirs.Root) {
		return errors.New("the saved attempt is outside the Mycelium mount")
	}
	// A restarted worker chooses a new RPC identity. Its durable custody
	// still names the exact supervisor, even if release failed and there
	// is no process left for the runtime to adopt.
	b.mu.Lock()
	for id, d := range b.decisions {
		if d.custody != req.Custody {
			continue
		}
		b.mu.Unlock()
		<-d.done // a restart can race the original Confirm
		b.mu.Lock()
		if d.failed != nil {
			if b.decisions[id] != d || b.processes[req.ID] != nil || req.ID != id && b.decisions[req.ID] != nil {
				b.mu.Unlock()
				return errors.New("WSL launch identity changed during adoption")
			}
			delete(b.decisions, id)
			b.decisions[req.ID] = d
			b.mu.Unlock()
			return nil
		}
		break
	}
	b.mu.Unlock()
	p, err := b.runner.Adopt(context.Background(), req.Custody, nil, 0)
	if err != nil {
		return err
	}
	b.mu.Lock()
	b.processes[req.ID] = p
	b.mu.Unlock()
	return nil
}

func (b *Server) Exited(c contract.Custody, exited *bool) error {
	if !childOfMount(c.Dirs.Root) {
		return errors.New("the saved attempt is outside the Mycelium mount")
	}
	*exited = b.runner.(interface{ Exited(contract.Custody) bool }).Exited(c)
	return nil
}

func (b *Server) process(id string) (contract.Process, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	p := b.processes[id]
	if p == nil {
		return nil, errors.New("unknown WSL process")
	}
	return p, nil
}

func (b *Server) Wait(id string, exit *contract.Exit) error {
	b.mu.Lock()
	d := b.decisions[id]
	b.mu.Unlock()
	if d != nil {
		<-d.done
		if d.failed != nil {
			*exit = *d.failed
			return nil
		}
	}
	p, err := b.process(id)
	if err != nil {
		return err
	}
	*exit = <-p.Done()
	return nil
}

func (b *Server) Forget(id string, _ *bool) error {
	b.mu.Lock()
	if p := b.processes[id]; p != nil {
		custody := p.Custody()
		for name, other := range b.processes {
			if other.Custody() == custody {
				delete(b.processes, name)
			}
		}
	}
	if d := b.decisions[id]; d != nil && d.failed != nil {
		delete(b.decisions, id)
	}
	b.mu.Unlock()
	return nil
}

func (b *Server) Reading(id string, out *Reading) error {
	b.mu.Lock()
	p := b.processes[id]
	if d := b.decisions[id]; d != nil {
		p = d.supervisor
	}
	b.mu.Unlock()
	if p == nil {
		return errors.New("unknown WSL process")
	}
	attempt, err := p.Reading()
	out.Attempt = attempt
	out.Started, _ = p.Started()
	if tree, ok := p.(interface{ LiveTree() bool }); ok {
		out.LiveTree = tree.LiveTree()
	}
	return err
}

func (b *Server) Control(c Control, _ *bool) error {
	p, err := b.process(c.ID)
	if err != nil {
		return err
	}
	switch c.Action {
	case "terminate":
		return p.Terminate()
	case "kill":
		return p.Kill()
	case "freeze":
		return p.Freeze()
	case "thaw":
		return p.Thaw(c.Background)
	case "background":
		return p.Background(c.Background, 0)
	}
	return errors.New("unknown guest process control")
}

func (b *Server) ToolVersions(req env.ToolCheck, available *map[string]string) error {
	*available = b.tools.Versions(context.Background(), req)
	return nil
}

// Older Windows workers only ask about presence during a rolling upgrade.
func (b *Server) Tools(names []string, available *[]string) error {
	for _, name := range names {
		if name != filepath.Base(name) {
			continue
		}
		if _, err := exec.LookPath(name); err == nil {
			*available = append(*available, name)
		}
	}
	return nil
}

func (b *Server) Ping(_ bool, ready *bool) error {
	*ready = true
	return nil
}

func (b *Server) Sample(gpu bool, out *Guest) error {
	f, err := os.Open("/proc/meminfo")
	if err != nil {
		return err
	}
	defer f.Close()
	m := map[string]uint64{}
	scan := bufio.NewScanner(f)
	for scan.Scan() {
		fields := strings.Fields(scan.Text())
		if len(fields) >= 2 {
			if kb, err := strconv.ParseUint(fields[1], 10, 64); err == nil {
				m[fields[0]] = kb << 10
			}
		}
	}
	if err := scan.Err(); err != nil {
		return err
	}
	if m["MemTotal:"] == 0 {
		return errors.New("no WSL memory reading")
	}
	out.Memory = contract.Pool{Name: RAMPool, CapacityBytes: m["MemTotal:"], FreeBytes: m["MemAvailable:"]}
	out.Sandbox = runtime.Sandboxes()
	if gpu {
		out.Device, out.VRAM = cuda()
		b.gpu.Store(&Guest{Device: out.Device, VRAM: out.VRAM})
	} else if last := b.gpu.Load(); last != nil {
		out.Device, out.VRAM = last.Device, last.VRAM
	}
	return nil
}

func cuda() (*contract.Device, contract.Pool) {
	var pool contract.Pool
	if info, err := os.Stat("/dev/dxg"); err != nil || info.Mode()&os.ModeDevice == 0 {
		return nil, pool
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	smi := exec.CommandContext(ctx, "/usr/lib/wsl/lib/nvidia-smi", "--query-gpu=uuid,driver_version,memory.total,memory.free", "--format=csv,noheader,nounits")
	smi.Env = []string{"LD_LIBRARY_PATH=/usr/lib/wsl/lib"}
	out, err := smi.Output()
	if err != nil {
		return nil, pool
	}
	for _, line := range strings.Split(strings.TrimSpace(string(out)), "\n") {
		cols := strings.Split(line, ",")
		if len(cols) != 4 {
			continue
		}
		id := strings.TrimSpace(cols[0])
		total, e1 := strconv.ParseUint(strings.TrimSpace(cols[2]), 10, 64)
		free, e2 := strconv.ParseUint(strings.TrimSpace(cols[3]), 10, 64)
		if !strings.HasPrefix(id, "GPU-") || e1 != nil || e2 != nil || total == 0 || free > total {
			continue
		}
		pool = contract.Pool{Name: "cuda:" + id, CapacityBytes: total << 20, FreeBytes: free << 20}
		return &contract.Device{ID: pool.Name, Platform: "cuda", Identity: id, Selector: id,
			Fingerprint: fmt.Sprintf("%s:%s", id, strings.TrimSpace(cols[1])), MemoryBytes: pool.CapacityBytes, Guest: true}, pool
	}
	return nil, pool
}

//go:build !windows

package follow

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log"
	"maps"
	"math"
	"net"
	"net/http"
	"os"
	"path/filepath"
	goruntime "runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"mycelium/v7/body"
	"mycelium/v7/contract"
	"mycelium/v7/env"
	"mycelium/v7/procenv"
	"mycelium/v7/runtime"
)

// Lane is what makes a worker offer another system beside its own.
type Lane struct {
	// Base is the lane for this machine's own processor, set when Arch is
	// another one: guests start from what that donor has and translate.
	Base    *Lane
	Machine string
	Arch    string
	State   string // what guests start from
	Cache   string // the donor's files
	Exe     string
	Call    func(ctx context.Context, method, path string, in, out any) error

	mu      sync.Mutex
	donor   *Donor
	boot    *Donor // has the guests' program and kernel
	about   about
	intel   string          // the last kernel found able to translate
	held    map[string]loan // environments held for jobs here, by key; in heldName too
	signals chan contract.HostSignal
}

// loan is an environment that its machine keeps for jobs here. It is written
// down, because that machine would keep it for ever if a worker that stopped
// left it unsaid.
type loan struct {
	Donor contract.Body `json:"donor"`
	Dir   string        `json:"dir"`
	Times int           `json:"times"` // it was borrowed and not yet given back
}

func (l *Lane) loans() string { return filepath.Join(l.State, "held-"+l.Arch+".json") }

// holds shows change what is held, and writes it down if that says it changed it.
func (l *Lane) holds(change func(held map[string]loan) bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.held == nil {
		l.held = map[string]loan{}
	}
	if !change(l.held) {
		return
	}
	b, err := json.Marshal(l.held)
	at := l.loans()
	if err = errors.Join(err, os.MkdirAll(l.State, 0o700), os.WriteFile(at+".new", b, 0o600), os.Rename(at+".new", at)); err != nil {
		log.Printf("follow: what is borrowed could not be written down: %v", err)
	}
}

// giveBack returns what the last worker here had borrowed. A job of its that
// still runs has its environment here whole.
func (l *Lane) giveBack(ctx context.Context) {
	var old map[string]loan
	b, err := os.ReadFile(l.loans())
	if err != nil || json.Unmarshal(b, &old) != nil {
		return
	}
	for k, from := range old {
		for range from.Times {
			_ = Open(from.Donor).call(ctx, routeRelease, []string{k}, nil)
		}
	}
}

// Start looks for a donor and keeps looking until ctx ends.
func (l *Lane) Start(ctx context.Context) {
	short, cancel := context.WithTimeout(ctx, 10*time.Second)
	l.giveBack(short)
	cancel()
	l.holds(func(map[string]loan) bool { return true })
	l.look(ctx)
	go func() {
		for {
			select {
			case <-ctx.Done():
				return
			case <-time.After(2 * contract.BodyPeriod):
			}
			if l.look(ctx) {
				l.tell()
			}
		}
	}()
}

// news tells the worker that what this machine can do has changed.
func (l *Lane) news() chan contract.HostSignal {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.signals == nil {
		l.signals = make(chan contract.HostSignal, 1)
	}
	return l.signals
}

func (l *Lane) tell() {
	select {
	case l.news() <- contract.SignalInventory:
	default:
	}
}

// look reports whether the donor is another one now, or none.
func (l *Lane) look(ctx context.Context) bool {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	var b contract.Body
	err := l.Call(ctx, http.MethodPost, "/api/workers/donor", contract.DonorAsk{Machine: l.Machine, OS: "linux", Arch: l.Arch}, &b)
	var d, boot *Donor
	var a about
	if err == nil {
		l.mu.Lock()
		if l.donor != nil && l.donor.Body == b {
			d = l.donor
		}
		l.mu.Unlock()
		if d == nil {
			d = Open(b)
		}
		if a, err = d.about(ctx, env.ToolCheck{}); err == nil {
			if boot = d; l.Base == nil {
				err = l.bring(d, a)
			} else {
				var own about
				boot, own = l.Base.starts()
				a.Program, a.Kernel = own.Program, own.Kernel
				err = l.translates(boot, own.Kernel)
			}
		}
		if err != nil {
			d = nil
		}
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	changed := (d == nil) != (l.donor == nil) || d != nil && d.Body.Machine != l.donor.Body.Machine
	l.donor, l.boot, l.about = d, boot, a
	return changed
}

// bring makes sure guests here start from the donor's kernel, and have what
// it has to freeze a job with.
func (l *Lane) bring(d *Donor, a about) error {
	if a.Kernel == "" {
		return errors.New("it has no guest kernel")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	if err := os.MkdirAll(l.State, 0o700); err != nil {
		return err
	}
	for _, w := range [][3]string{{body.Kernel, routeKernel, a.Kernel}, {body.Freezer, routeFreezer, a.Freezer}} {
		var f file
		at := filepath.Join(l.State, w[0])
		if f.read(at); f.sha == w[2] {
			continue
		}
		if err := d.bring(ctx, w[1], w[2], at); err != nil {
			return err
		}
	}
	return nil
}

// Own makes this machine its own donor: a job that began in a guest elsewhere
// with this machine's files can carry on in one here.
func (l *Lane) Own(ctx context.Context, b contract.Body) error {
	if d, _ := l.now(); d != nil {
		return nil
	}
	b.URL = net.JoinHostPort("127.0.0.1", strconv.Itoa(b.Port))
	d := Open(b)
	a, err := d.about(ctx, env.ToolCheck{})
	if err == nil {
		l.mu.Lock()
		l.donor, l.boot, l.about = d, d, a
		l.mu.Unlock()
		l.tell()
	}
	return err
}

// translates reports why guests here can't run the other processor's programs.
func (l *Lane) translates(boot *Donor, kernel string) error {
	if boot == nil {
		return errors.New("nothing for a guest to start from")
	}
	if !body.Intel() {
		return errors.New("this machine has no translator")
	}
	if l.intel == kernel {
		return nil
	}
	b, err := os.ReadFile(filepath.Join(l.State, body.Kernel))
	if err == nil && !bytes.Contains(b, []byte("binfmt_misc")) {
		err = errors.New("its guest kernel can't hand programs to a translator")
	}
	if err == nil {
		l.intel = kernel
	}
	return err
}

// starts is what guests here start from.
func (l *Lane) starts() (*Donor, about) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.boot, l.about
}

func (l *Lane) now() (*Donor, about) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.donor, l.about
}

// Lanes are the systems a machine offers beside its own.
type Lanes []*Lane

// of finds the lane for a target, nil when that is this machine itself.
func (ls Lanes) of(t contract.ExecutionTarget) *Lane {
	for _, l := range ls {
		if t.OS == "linux" && (t.Arch == "" || t.Arch == l.Arch) {
			return l
		}
	}
	return nil
}

// --- what this machine can do ---

// Prober adds the lane to the machine's inventory.
type Prober struct {
	contract.Prober
	Lanes  Lanes
	Lent   *Lent
	native env.ToolProbe
	once   sync.Once
	out    chan contract.HostSignal
}

// Lent is how many cores this machine's guests use for other machines'
// commands. They go as soon as a job needs them, so they count as free.
type Lent struct{ cores atomic.Uint64 }

func (l *Lent) Set(cores float64) { l.cores.Store(math.Float64bits(cores)) }

func (p *Prober) Sample(ctx context.Context, attempts []contract.Process, memory func(contract.Sample)) (contract.Sample, error) {
	s, err := p.Prober.Sample(ctx, attempts, memory)
	if p.Lent != nil {
		s.FreeCPUs = min(s.FreeCPUs+math.Float64frombits(p.Lent.cores.Load()), float64(goruntime.NumCPU()))
	}
	return s, err
}

func (p *Prober) Signals() <-chan contract.HostSignal {
	p.once.Do(func() { p.out = p.Lanes.with(p.Prober.Signals()) })
	return p.out
}

// with adds the lanes' news to what a machine reports of itself.
func (ls Lanes) with(own <-chan contract.HostSignal) chan contract.HostSignal {
	out := make(chan contract.HostSignal)
	all := []<-chan contract.HostSignal{own}
	for _, l := range ls {
		all = append(all, l.news())
	}
	for _, c := range all {
		go func() {
			for s := range c {
				out <- s
			}
		}()
	}
	return out
}

// Waker is a Linux machine's prober. It has no other system to offer beside
// its own, but a job frozen elsewhere can be woken here.
type Waker struct {
	contract.Prober
	Lane *Lane
	once sync.Once
	out  chan contract.HostSignal
}

func (p *Waker) Signals() <-chan contract.HostSignal {
	p.once.Do(func() { p.out = Lanes{p.Lane}.with(p.Prober.Signals()) })
	return p.out
}

func (p *Waker) Inventory(ctx context.Context) (contract.Inventory, error) {
	inv, err := p.Prober.Inventory(ctx)
	if d, _ := p.Lane.now(); err == nil && d != nil {
		inv.Sandbox = append(slices.Clone(inv.Sandbox), contract.SandboxGuest)
	}
	return inv, err
}

func (p *Prober) Inventory(ctx context.Context) (contract.Inventory, error) {
	inv, err := p.Prober.Inventory(ctx)
	if err != nil {
		return inv, err
	}
	inv.Lanes = []contract.ExecutionLane{{Kind: inv.Kind, Tools: inv.Tools, ToolsAsked: inv.ToolsAsked, ToolVersions: inv.ToolVersions, Sandbox: inv.Sandbox}}
	for _, l := range p.Lanes {
		if d, _ := l.now(); d != nil {
			inv.Lanes = append(inv.Lanes, contract.ExecutionLane{From: d.Body.Machine, Sandbox: []string{contract.SandboxGuest},
				Kind: contract.MachineKind{OS: "linux", Arch: l.Arch, Platforms: []string{"cpu"}, MemoryLayout: "discrete"}})
		}
	}
	return inv, nil
}

func (p *Prober) LaneTools(ctx context.Context, q env.ToolCheck) map[string]map[string]string {
	inv, err := p.Prober.Inventory(ctx)
	out := map[string]map[string]string{}
	if err == nil {
		out[inv.Kind.OS+"/"+inv.Kind.Arch] = p.native.Versions(ctx, q)
	}
	var wg sync.WaitGroup
	var mu sync.Mutex
	for _, l := range p.Lanes {
		d, _ := l.now()
		if d == nil {
			continue
		}
		wg.Go(func() {
			a, err := d.about(ctx, q)
			if err != nil {
				return
			}
			if a.Tools == nil {
				a.Tools = map[string]string{}
			}
			mu.Lock()
			defer mu.Unlock()
			out["linux/"+l.Arch] = a.Tools
		})
	}
	wg.Wait()
	return out
}

// --- environments ---

// Environments asks the donor for those of the lane.
type Environments struct {
	*env.Cache
	Lanes Lanes
}

func (e *Environments) Prepare(ctx context.Context, r contract.EnvRequest) (contract.Activation, error) {
	l := e.Lanes.of(r.Target)
	if l == nil && r.Recipe.Target != nil {
		l = e.Lanes.of(*r.Recipe.Target)
	}
	if l == nil {
		return e.Cache.Prepare(ctx, r)
	}
	if r.Extension != nil || len(r.SidecarRecipes) != 0 {
		return contract.Activation{}, cause("needs_unsupported", "extensions and sidecars can't follow a job yet")
	}
	d, _ := l.now()
	if d == nil {
		return contract.Activation{}, cause("donor_lost", "no attached machine has the tools of this system now")
	}
	if r.BuildPhase != nil {
		r.BuildPhase("donor")
	}
	began := time.Now()
	var p prepared
	if err := d.call(ctx, routePrepare, prepareAsk{r.Recipe, r.Target, r.Isolation, r.CacheOnly}, &p); err != nil {
		return contract.Activation{}, cause("donor_lost", "the machine with this environment stopped answering: "+err.Error())
	}
	if r.Logs != nil {
		_, _ = io.WriteString(r.Logs, p.Log)
	}
	if p.Err != "" {
		if p.Cause != nil {
			return contract.Activation{}, &contract.CauseError{Cause: *p.Cause}
		}
		return contract.Activation{}, errors.New(p.Err)
	}
	l.holds(func(held map[string]loan) bool {
		held[p.Key] = loan{d.Body, p.Dir, held[p.Key].Times + 1}
		return true
	})
	return contract.Activation{Key: p.Key, Dir: p.Dir, Lent: true, Env: p.Env, Build: time.Since(began)}, nil
}

func (e *Environments) Release(keys ...string) {
	var own []string
	for _, k := range keys {
		var from loan
		for _, l := range e.Lanes {
			l.holds(func(held map[string]loan) bool {
				b, ok := held[k]
				if !ok || from.Times != 0 {
					return false
				}
				from = b
				if b.Times--; b.Times > 0 {
					held[k] = b
				} else {
					delete(held, k)
				}
				return true
			})
		}
		if from.Times == 0 {
			own = append(own, k)
			continue
		}
		go func() { _ = Open(from.Donor).call(context.Background(), routeRelease, []string{k}, nil) }()
	}
	e.Cache.Release(own...)
}

// --- running ---

// Runner runs the lane's jobs, each as one local process that keeps a guest.
type Runner struct {
	*runtime.Runner
	Lanes Lanes
}

// beside is a file of an attempt that its job can't see and that goes with it.
func beside(d contract.AttemptDirs, what string) string { return filepath.Join(d.Root, "follow."+what) }

func (r *Runner) Start(ctx context.Context, s contract.ProcessSpec) (contract.Process, error) {
	if s.Typed != nil {
		return r.typed(ctx, s)
	}
	thaw := ""
	if s.Save != "" {
		var err error
		if thaw, _, err = savedProgram(s.Save); err != nil {
			return nil, err
		}
	}
	native := goruntime.GOOS == "linux"
	l := r.Lanes.of(s.Target)
	if l == nil || native && thaw == "" {
		return r.Runner.Start(ctx, s)
	}
	if len(s.Sidecars) != 0 || len(s.Devices) != 0 {
		return nil, cause("needs_unsupported", "a job in the guest can't have a GPU or sidecars yet")
	}
	d, a := l.now()
	if d == nil {
		return nil, cause("donor_lost", "no attached machine has the tools of this system now")
	}
	boot, _ := l.starts()
	// The planner counts the cores its kind uses on average. Like any other job
	// here it may use more for a while.
	p := Plan{Donor: d.Body, About: a, Dir: l.State, Cache: l.Cache, Command: s.Command, Workdir: s.Workdir,
		Env: translate(s.Env, a.Base, s.Dirs), CPUs: goruntime.NumCPU(), Limit: s.MemoryLimit, Network: s.Network, Intel: l.Base != nil}
	if p.Intel && p.Env["OPENBLAS_CORETYPE"] == "" {
		// The translator computes what an Intel processor does, to the last
		// bit, but calls itself another make. NumPy's and SciPy's library then
		// takes its oldest routines, whose rounding differs.
		p.Env["OPENBLAS_CORETYPE"] = "Haswell"
	}
	p.Kind = strings.Join(append([]string{s.Env[contract.EnvEnvironmentDir]}, names(s.Command)...), " ")
	p.Collect, p.Notes, p.Disk = s.Collects, p.Env[contract.EnvProgressFile], beside(s.Dirs, "disk")
	if a.Freezer != "" && !s.Network && !p.Intel {
		// Where it is woken it would have another address, or none, and a
		// translator stays with its machine.
		p.Save = s.Save
	}
	if !native {
		p.Known = beside(s.Dirs, "known")
	}
	l.holds(func(held map[string]loan) bool {
		for _, b := range held {
			if b.Dir != "" && slices.Contains(s.ReadRoots, b.Dir) {
				p.Roots = append(p.Roots, b.Dir)
			}
		}
		return false
	})
	for _, o := range []string{s.Dirs.Work, s.Dirs.Tmp, s.Dirs.Scratch, s.Dirs.Checkpoint} {
		if o == "" {
			continue
		}
		if o == s.Dirs.Checkpoint && s.Env[contract.EnvCheckpointProt] != "" { // outlives the guest, so it can't be inside
			p.Shares = append(p.Shares, body.Share{Path: o})
			continue
		}
		p.Folders = append(p.Folders, folder{Path: o, Seen: o, Own: true})
	}
	for _, in := range s.InputPaths {
		if st, err := os.Stat(in); err == nil && !st.IsDir() {
			in = filepath.Dir(in) // only folders can be shared
		}
		if !slices.ContainsFunc(p.Folders, func(f folder) bool { return body.Under(in, f.Path) }) {
			p.Folders = append(p.Folders, folder{Path: in, Seen: in})
		}
	}
	// Everything it needs is here before the job counts as begun.
	if err := fetchAll(ctx, d, boot, a, p); err != nil {
		var known *contract.CauseError
		if errors.As(err, &known) {
			return nil, err
		}
		return nil, cause("donor_lost", "fetching what the job needs: "+err.Error())
	}
	return r.keep(ctx, s, p, l.Exe)
}

// typed runs a command that also runs where it was typed.
func (r *Runner) typed(ctx context.Context, s contract.ProcessSpec) (contract.Process, error) {
	l := r.Lanes.of(s.Target)
	if l == nil {
		l = r.Lanes[0]
	}
	b, err := l.typedPlan(ctx, s.Typed)
	if err != nil {
		return nil, err
	}
	p := Plan{Donor: b, Typed: s.Typed.Machine, Machine: l.Machine}
	d := Open(b)
	c, err := d.wants(ctx)
	if err != nil {
		return nil, err
	}
	boot, a := l.starts()
	if boot == nil {
		return nil, cause("donor_lost", "no attached machine has what a guest starts from now")
	}
	a.UID, a.GID, a.Groups, a.Uname = c.UID, c.GID, c.Groups, c.Uname
	p.About, p.Dir, p.Cache, p.CPUs, p.Limit, p.Network, p.Intel = a, l.State, l.Cache, goruntime.NumCPU(), s.MemoryLimit, false, l.Base != nil
	p.Near, p.Kind, p.Disk = c.Cwd, kindOf(c), beside(s.Dirs, "disk")
	if goruntime.GOOS != "linux" {
		p.Known = beside(s.Dirs, "known")
	}
	began := time.Now()
	defer func() {
		log.Printf("follow: ready for a typed command after %v", time.Since(began).Round(time.Millisecond))
	}()
	if err := fetchAll(ctx, d, boot, a, p); err != nil {
		return nil, cause("donor_lost", "fetching what the command needs: "+err.Error())
	}
	return r.keep(ctx, s, p, l.Exe)
}

// keep starts the process that stands for the job.
func (r *Runner) keep(ctx context.Context, s contract.ProcessSpec, p Plan, exe string) (contract.Process, error) {
	native := goruntime.GOOS == "linux"
	b, err := p.encode()
	if err != nil {
		return nil, err
	}
	plan := beside(s.Dirs, "plan")
	if err := os.WriteFile(plan, b, 0o600); err != nil {
		return nil, err
	}
	// It is there from the start: it is how the next worker knows this process.
	if err := os.WriteFile(beside(s.Dirs, "use"), []byte("{}"), 0o600); err != nil {
		return nil, err
	}
	// The guest is the confinement; the process around it is this program.
	s.Target = contract.ExecutionTarget{OS: goruntime.GOOS, Arch: goruntime.GOARCH, Platform: "cpu"}
	s.Command = []string{exe, Command, plan, beside(s.Dirs, "use")}
	s.Isolation, s.Network, s.PlainPayload, s.MemoryLimit, s.Typed = "unsandboxed", true, false, 0, nil
	s.Env = map[string]string{"PATH": "/usr/bin:/bin", "HOME": s.Dirs.Tmp, "TMPDIR": s.Dirs.Tmp}
	if native {
		s.Env["TMPDIR"] = "/tmp" // a socket's name has to be short
	}
	s.Workdir, s.ReadOnly, s.EnvOverlay, s.SidecarOverlays, s.ImageCopies = s.Dirs.Root, nil, nil, nil, nil
	proc, err := r.Runner.Start(ctx, s)
	if err != nil {
		_ = os.Remove(plan)
		return proc, err
	}
	return follow(proc, beside(s.Dirs, "use")), nil
}

func (r *Runner) Adopt(ctx context.Context, c contract.Custody, logs io.Writer, from int64) (contract.Process, error) {
	p, err := r.Runner.Adopt(ctx, c, logs, from)
	if err != nil {
		return p, err
	}
	if _, serr := os.Stat(beside(c.Dirs, "use")); serr != nil {
		return p, nil
	}
	return follow(p, beside(c.Dirs, "use")), nil
}

// names picks what tells kinds of jobs apart: the program and its script.
func names(command []string) (out []string) {
	for _, c := range command[:min(len(command), 3)] {
		out = append(out, filepath.Base(c))
	}
	return
}

// translate turns an environment made for this machine into one for the
// donor's: what the job or its environment set stays.
func translate(job, base map[string]string, d contract.AttemptDirs) map[string]string {
	out := maps.Clone(job)
	for k, v := range procenv.Base(os.Environ()) {
		if job[k] == v {
			delete(out, k)
		}
	}
	for k, v := range base {
		if _, set := out[k]; !set {
			out[k] = v
		}
	}
	if job["HOME"] == os.Getenv("HOME") {
		out["HOME"] = d.Tmp
	}
	if job["TMPDIR"] != "" {
		out["TMPDIR"] = job["TMPDIR"]
	}
	// The attempt's own folder stays outside; the worker looks here too.
	out[contract.EnvProgressFile] = filepath.Join(d.Tmp, procenv.ProgressName)
	return out
}

// use is what the process around a guest says about it.
type use struct {
	RAM   uint64 // most of this machine's memory the guest has touched
	CPU   float64
	OOM   bool
	Moves bool // it can be put away whole and carry on elsewhere
	Late  late // what it had to wait for
	Cause *contract.Cause
}

// Beside the use file: the worker wants the guest to stand still, and it does,
// or to give way to the owner's programs.
const (
	pauseWanted = ".pause"
	pausedNow   = ".paused"
	yieldWanted = ".yield"
)

type followed struct {
	contract.Process
	file string
	done chan contract.Exit
}

func follow(p contract.Process, file string) contract.Process {
	f := &followed{p, file, make(chan contract.Exit, 1)}
	go func() {
		e, ok := <-p.Done()
		if ok {
			u := f.read()
			if u.Late != (late{}) {
				log.Printf("follow: a job waited for %d folders and %d files, %d bytes", u.Late.Folders, u.Late.Files, u.Late.Bytes)
			}
			if u.Cause != nil && e.Cause == nil {
				e.Cause = u.Cause
			}
			if u.OOM {
				e.OOM, e.RAMPeak = true, max(e.RAMPeak, u.RAM)
			}
			f.done <- e
		}
		close(f.done)
	}()
	return f
}

func (f *followed) read() (u use) {
	b, _ := os.ReadFile(f.file)
	_ = json.Unmarshal(b, &u)
	return
}

func (f *followed) Done() <-chan contract.Exit { return f.done }

// Moves reports whether the job can be put away whole.
func (f *followed) Moves() bool { return f.read().Moves }

// Freeze on a Mac holds the guest, whose processors belong to a process of
// the system's and not to the job's tree.
func (f *followed) Freeze() error {
	if goruntime.GOOS != "darwin" {
		return f.Process.Freeze()
	}
	if err := os.WriteFile(f.file+pauseWanted, nil, 0o600); err != nil {
		return err
	}
	return f.held(true)
}

func (f *followed) Thaw(background bool) error {
	if goruntime.GOOS != "darwin" {
		return f.Process.Thaw(background)
	}
	err := os.Remove(f.file + pauseWanted)
	if err == nil {
		err = f.held(false)
	} else if errors.Is(err, os.ErrNotExist) {
		err = nil
	}
	if background {
		err = errors.Join(err, os.WriteFile(f.file+yieldWanted, nil, 0o600))
	} else if low := os.Remove(f.file + yieldWanted); !errors.Is(low, os.ErrNotExist) {
		err = errors.Join(err, low)
	}
	return errors.Join(err, f.Process.Thaw(background))
}

func (f *followed) held(want bool) error {
	for range 100 { // two seconds: the guest looks ten times in one
		if _, err := os.Stat(f.file + pausedNow); (err == nil) == want {
			return nil
		}
		time.Sleep(20 * time.Millisecond)
	}
	return errors.New("the guest does not answer")
}

func (f *followed) LiveTree() bool {
	p, ok := f.Process.(interface{ LiveTree() bool })
	return ok && p.LiveTree()
}

// Reading adds the guest, whose memory and processor time the system books
// to a helper of its own rather than to the job's process.
func (f *followed) Reading() (contract.AttemptReading, error) {
	r, err := f.Process.Reading()
	u := f.read()
	r.CPUSeconds += u.CPU
	r.Footprint, r.HighWater = maps.Clone(r.Footprint), maps.Clone(r.HighWater)
	if r.Footprint != nil {
		r.Footprint["ram"] += u.RAM
	}
	if r.HighWater != nil {
		r.HighWater["ram"] += u.RAM
	}
	return r, err
}

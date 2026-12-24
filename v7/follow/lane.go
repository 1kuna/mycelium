//go:build !windows

package follow

import (
	"cmp"
	"context"
	"crypto/rand"
	"encoding/gob"
	"encoding/json"
	"errors"
	"io"
	"log"
	"maps"
	"net"
	"net/http"
	"os"
	"path/filepath"
	goruntime "runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"mycelium/v7/body"
	"mycelium/v7/contract"
	"mycelium/v7/env"
	"mycelium/v7/procenv"
	"mycelium/v7/runtime"
)

// Lane is what makes a worker offer another system beside its own.
type Lane struct {
	Machine string
	Arch    string
	State   string // what guests start from
	Cache   string // the donor's files
	Exe     string
	Moves   bool // NodeConfig.MovesJobs
	Call    func(ctx context.Context, method, path string, in, out any) error

	mu      sync.Mutex
	donor   *Donor
	about   about
	why     string          // why there is no donor
	held    map[string]held // environments held for jobs here, by key
	signals chan contract.HostSignal
	can     []string // what programs in guests here find the processor can do
	canOf   string   // the kernel and program that said so
}

// held is an environment that its machine keeps for jobs here. A return that
// is lost, or a Mac that is, holds nothing up for long.
type held struct {
	Donor contract.Body
	Dir   string
	Names []string // one for each time it was borrowed and not yet given back
}

// holds shows f what is held, which it may change.
func (l *Lane) holds(f func(map[string]held)) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.held == nil {
		l.held = map[string]held{}
	}
	f(l.held)
}

// renew tells every machine that lent something that it is still in use.
func (l *Lane) renew(ctx context.Context) {
	loans := map[contract.Body][]Loan{}
	l.holds(func(all map[string]held) {
		for k, h := range all {
			for _, n := range h.Names {
				loans[h.Donor] = append(loans[h.Donor], Loan{n, k})
			}
		}
	})
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	for d, n := range loans {
		_ = Open(d).renew(ctx, n) // the next one is soon
	}
}

// Start looks for a donor and keeps looking until ctx ends.
func (l *Lane) Start(ctx context.Context) {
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
			l.renew(ctx)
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
	err := l.Call(ctx, http.MethodPost, contract.RouteDonor[len("POST "):], contract.DonorAsk{Machine: l.Machine, OS: "linux", Arch: l.Arch}, &b)
	var d *Donor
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
			err = l.bring(d, a)
		}
		if err == nil {
			err = l.measure(d, a)
		}
		if err != nil {
			d = nil
		}
	}
	why := ""
	if err != nil {
		why = "no Linux jobs here now: " + err.Error()
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if why != l.why {
		log.Printf("worker: %s", cmp.Or(why, "Linux jobs can run here again"))
	}
	l.why = why
	changed := (d == nil) != (l.donor == nil) || d != nil && d.Body.Machine != l.donor.Body.Machine
	l.donor, l.about = d, a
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

// measure asks a guest what this processor can do. Only a machine with all that
// a program may have found where it ran can wake that program.
func (l *Lane) measure(d *Donor, a about) error {
	of := a.Kernel + a.Program
	l.mu.Lock()
	known := l.canOf == of
	l.mu.Unlock()
	if !l.Moves || a.Freezer == "" || known {
		return nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	done, err := turn(ctx, l.State)
	if err != nil {
		return err
	}
	defer done()
	if err := guestProgram(ctx, d, l.State, a.Program); err != nil {
		return err
	}
	program, err := os.ReadFile(programPath(l.State, a.Program))
	if err != nil {
		return err
	}
	g, err := body.Boot(l.State, program, body.Machine{CPUs: 1, Memory: 1 << 29})
	if err != nil {
		return err
	}
	defer g.Close()
	c, err := dial(g, hello{Look: true})
	if err != nil {
		return err
	}
	defer c.Close()
	defer context.AfterFunc(ctx, func() { c.Close() })()
	var m said
	if err := gob.NewDecoder(c).Decode(&m); err != nil || m.Can == nil {
		return errors.Join(errors.New("a guest can't say what this processor can do"), err)
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	l.can, l.canOf = m.Can, of
	return nil
}

// Own makes this machine its own donor, so that its jobs can run in guests
// that see its files, and those of its jobs that left can come back.
func (l *Lane) Own(ctx context.Context, b contract.Body) error {
	if d, _ := l.now(); d != nil {
		return nil
	}
	b.URL = net.JoinHostPort("127.0.0.1", strconv.Itoa(b.Port))
	d := Open(b)
	a, err := d.about(ctx, env.ToolCheck{})
	if err == nil {
		err = l.measure(d, a)
	}
	if err == nil {
		l.mu.Lock()
		l.donor, l.about = d, a
		l.mu.Unlock()
		l.tell()
	}
	return err
}

func (l *Lane) now() (*Donor, about) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.donor, l.about
}

// features is what programs in guests here find that others may lack.
func (l *Lane) features() []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.donor == nil {
		return l.can
	}
	return append(slices.Clone(l.can), filesOf(l.donor.Body))
}

// filesOf names a donor's files among those features: a program that was put
// away has them open, so it only goes on where they come from the same machine.
func filesOf(donor contract.Body) string { return "the files of " + donor.Machine }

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

// guestRAM is what guests were seen to use beside their jobs: the kernel, this
// program, and the files in memory that body.lean leaves them.
const guestRAM = 512 << 20

// Prober adds the lanes to the machine's inventory.
type Prober struct {
	contract.Prober
	Lanes  Lanes
	native env.ToolProbe
	once   sync.Once
	out    chan contract.HostSignal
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

// Lacks is the prober of a machine whose guests can't do all they should.
type Lacks struct {
	contract.Prober
	Why string
}

func (p *Lacks) Inventory(ctx context.Context) (contract.Inventory, error) {
	inv, err := p.Prober.Inventory(ctx)
	inv.GuestKernel = p.Why
	return inv, err
}

// Mover is the prober of a Linux machine whose jobs can move: it offers a guest
// for them beside what it does itself.
type Mover struct {
	contract.Prober
	Lane *Lane
	once sync.Once
	out  chan contract.HostSignal
}

func (p *Mover) Signals() <-chan contract.HostSignal {
	p.once.Do(func() { p.out = Lanes{p.Lane}.with(p.Prober.Signals()) })
	return p.out
}

func (p *Mover) Inventory(ctx context.Context) (contract.Inventory, error) {
	inv, err := p.Prober.Inventory(ctx)
	if d, _ := p.Lane.now(); err == nil && d != nil {
		inv.Sandbox = append(slices.Clone(inv.Sandbox), contract.SandboxMoves)
		inv.Features = p.Lane.features()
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
		if d, a := l.now(); d != nil {
			sandbox := []string{contract.SandboxGuest}
			if l.Moves && a.Freezer != "" {
				sandbox = append(sandbox, contract.SandboxMoves)
			}
			inv.Lanes = append(inv.Lanes, contract.ExecutionLane{From: d.Body.Machine, GuestRAM: guestRAM, Sandbox: sandbox, Features: l.features(),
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
	if goruntime.GOOS == "linux" && !r.Lent {
		return e.Cache.Prepare(ctx, r) // for a job that runs on this machine itself
	}
	l := e.Lanes.of(r.Target)
	if l == nil && r.Recipe.Target != nil {
		l = e.Lanes.of(*r.Recipe.Target)
	}
	if l == nil {
		return e.Cache.Prepare(ctx, r)
	}
	if r.Extension != nil || len(r.SidecarRecipes) != 0 {
		return contract.Activation{}, cause(contract.CauseGuestUnsuited, "it has an extension or a sidecar")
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
	l.holds(func(all map[string]held) {
		all[p.Key] = held{d.Body, p.Dir, append(all[p.Key].Names, p.Loan)}
	})
	return contract.Activation{Key: p.Key, Dir: p.Dir, Lent: true, Env: p.Env, Build: time.Since(began)}, nil
}

func (e *Environments) Release(keys ...string) {
	var own []string
	for _, k := range keys {
		var from held
		var name string
		for _, l := range e.Lanes {
			l.holds(func(all map[string]held) {
				b, ok := all[k]
				if !ok || name != "" {
					return
				}
				from, name = b, b.Names[0]
				if b.Names = b.Names[1:]; len(b.Names) > 0 {
					all[k] = b
				} else {
					delete(all, k)
				}
			})
		}
		if name == "" {
			own = append(own, k)
			continue
		}
		go giveBack(Open(from.Donor), []Loan{{Name: name}})
	}
	e.Cache.Release(own...)
}

// --- running ---

// Runner runs the lane's jobs, each as one local process that keeps a guest.
type Runner struct {
	*runtime.Runner
	Lanes  Lanes
	Copies bool // NodeConfig.CopiesJobs
}

// beside is a file of an attempt that its job can't see and that goes with it.
func beside(d contract.AttemptDirs, what string) string { return filepath.Join(d.Root, "follow."+what) }

func (r *Runner) Start(ctx context.Context, s contract.ProcessSpec) (contract.Process, error) {
	l := r.Lanes.of(s.Target)
	native := goruntime.GOOS == "linux"
	if l == nil || native && (s.Save == "" || s.Isolation == "unsandboxed" || s.Network || len(s.Sidecars)+len(s.Devices)+len(s.ImageCopies) != 0 || s.EnvOverlay != nil) {
		return r.Runner.Start(ctx, s)
	}
	if len(s.Sidecars) != 0 || len(s.Devices) != 0 {
		return nil, cause(contract.CauseGuestUnsuited, "it has a GPU or a sidecar")
	}
	d, a := l.now()
	if d == nil {
		return nil, cause("donor_lost", "no attached machine has the tools of this system now")
	}
	// The planner counts the cores its kind uses on average. Like any other job
	// here it may use more for a while.
	p := Plan{Donor: d.Body, About: a, Dir: l.State, Cache: l.Cache, Command: s.Command, Workdir: s.Workdir,
		Env: translate(s.Env, a.Base, s.Dirs), CPUs: goruntime.NumCPU(), Limit: s.MemoryLimit, Network: s.Network}
	p.Kind = strings.Join(append([]string{s.Env[contract.EnvEnvironmentDir]}, names(s.Command)...), " ")
	p.Collect, p.Notes, p.Disk = s.Collects, p.Env[contract.EnvProgressFile], beside(s.Dirs, "disk")
	if !native {
		p.Known = beside(s.Dirs, "known")
	}
	if a.Freezer != "" && !s.Network { // where it is woken it would have another address, or none
		p.Save, p.Copies, p.LogAt = s.Save, r.Copies && s.Save != "", s.LogAt
	}
	l.holds(func(all map[string]held) {
		for k, b := range all {
			if b.Dir != "" && slices.Contains(s.ReadRoots, b.Dir) {
				p.Roots, p.Loans = append(p.Roots, b.Dir), append(p.Loans, Loan{rand.Text(), k})
			}
		}
	})
	for _, o := range []string{s.Dirs.Work, s.Dirs.Tmp, s.Dirs.Scratch, s.Dirs.Checkpoint} {
		if o == "" {
			continue
		}
		if o == s.Dirs.Checkpoint && s.Env[contract.EnvCheckpointProt] != "" {
			p.Saves = o
			continue
		}
		p.Folders = append(p.Folders, folder{Path: o, Seen: o, Own: true})
	}
	for _, in := range s.InputPaths {
		if err := p.show(in); err != nil {
			return nil, err
		}
	}
	// Everything it needs is here before the job counts as begun. Its loans are
	// its own from here on: this worker may be another one when it ends.
	err := d.renew(ctx, p.Loans)
	if err == nil {
		err = fetchAll(ctx, d.of(p.Loans), p)
	}
	if err != nil {
		var known *contract.CauseError
		if errors.As(err, &known) {
			return nil, err
		}
		return nil, cause("donor_lost", "fetching what the job needs: "+err.Error())
	}
	return r.keep(ctx, s, p, l.Exe)
}

// show lets the job see one of its inputs. Only folders can be shared, so a
// file comes with the folder it is in, of which the job sees nothing else.
func (p *Plan) show(in string) error {
	dir, only := in, []string(nil)
	if st, err := os.Stat(in); err != nil {
		return err
	} else if !st.IsDir() {
		dir, only = filepath.Dir(in), []string{in}
	}
	for i, f := range p.Folders {
		switch {
		case !body.Under(dir, f.Path):
		case f.Only == nil:
			return nil
		case dir != f.Path:
			p.Folders[i].Only = append(f.Only, in) // the way to it
		case only == nil:
			p.Folders[i].Only = nil
			return nil
		default:
			p.Folders[i].Only = append(f.Only, in)
			return nil
		}
	}
	p.Folders = append(p.Folders, folder{Path: dir, Seen: dir, Only: only})
	return nil
}

// shows reports whether p, here, is something the job may see.
func (f folder) shows(p string) bool {
	return f.Only == nil || slices.ContainsFunc(f.Only, func(o string) bool { return body.Under(p, o) || body.Under(o, p) })
}

// keep starts the process that stands for the job.
func (r *Runner) keep(ctx context.Context, s contract.ProcessSpec, p Plan, exe string) (contract.Process, error) {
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
	s.Isolation, s.Network, s.PlainPayload, s.MemoryLimit = "unsandboxed", true, false, 0
	s.Env = map[string]string{"PATH": "/usr/bin:/bin", "HOME": s.Dirs.Tmp, "TMPDIR": s.Dirs.Tmp}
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
	if _, serr := os.Stat(beside(c.Dirs, "use")); errors.Is(serr, os.ErrNotExist) {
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
	own, _ := os.Stat(d.Tmp)
	for _, k := range []string{"TMPDIR", "TMP", "TEMP"} {
		if job[k] == "" {
			continue
		}
		// A Mac's worker gives a short link to it, which only the Mac has.
		if out[k] = job[k]; own != nil {
			if at, err := os.Stat(job[k]); err == nil && os.SameFile(at, own) {
				out[k] = d.Tmp
			}
		}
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
	Limit bool // what it ran out of was its own limit
	Moves bool // it can be put away whole and carry on elsewhere
	Away  bool // and that is how this ended
	Late  late // what it had to wait for
	Cause *contract.Cause
	// Over says that the job ended as this process did and that everything it
	// was told and left behind is right. Nothing else makes a result count.
	Over bool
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
			if !u.Over && e.Cause == nil {
				e.Cause = &contract.Cause{Operation: "follow", Class: "host", Code: "guest_failed", Reason: "nothing says how its guest ended"}
			}
			e.PutAway = u.Over && u.Away
			if u.OOM {
				e.OOM, e.MemoryLimitHit, e.RAMPeak = true, u.Limit, max(e.RAMPeak, u.RAM)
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

// Freeze holds the guest, whose processors belong to a process of the
// system's and not to the job's tree.
func (f *followed) Freeze() error {
	if err := os.WriteFile(f.file+pauseWanted, nil, 0o600); err != nil {
		return err
	}
	return f.held(true)
}

func (f *followed) Thaw(background bool) error {
	err := os.Remove(f.file + pauseWanted)
	if err == nil {
		err = f.held(false)
	} else if errors.Is(err, os.ErrNotExist) {
		err = nil
	}
	return errors.Join(err, f.yield(background), f.Process.Thaw(background))
}

func (f *followed) Background(on bool, keep float64) error {
	return errors.Join(f.yield(on), f.Process.Background(on, keep))
}

func (f *followed) yield(on bool) error {
	if on {
		return os.WriteFile(f.file+yieldWanted, nil, 0o600)
	}
	if err := os.Remove(f.file + yieldWanted); !errors.Is(err, os.ErrNotExist) {
		return err
	}
	return nil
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

//go:build !windows

package follow

import (
	"bytes"
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"maps"
	"net/http"
	"os"
	"path/filepath"
	goruntime "runtime"
	"slices"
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
	// Base is the lane for this machine's own processor, set when Arch is
	// another one: guests start from what that donor has and translate.
	Base    *Lane
	Machine string
	Arch    string
	State   string // what guests start from
	// Translator is a folder with a program that runs Intel ones, where the
	// system has none.
	Translator string
	Cache      string // the donor's files
	Exe        string
	Call       func(ctx context.Context, method, path string, in, out any) error

	once    sync.Once
	cant    error // why guests can't run Intel programs here
	mu      sync.Mutex
	donor   *Donor
	boot    *Donor // has the guests' program and kernel
	about   about
	intel   string            // the last kernel found able to translate
	keys    map[string]*Donor // environments held for jobs here
	dirs    map[string]bool   // where those are
	signals chan contract.HostSignal
}

// Start looks for a donor and keeps looking until ctx ends.
func (l *Lane) Start(ctx context.Context) {
	l.keys, l.dirs, l.signals = map[string]*Donor{}, map[string]bool{}, make(chan contract.HostSignal, 1)
	l.look(ctx)
	go func() {
		for {
			select {
			case <-ctx.Done():
				return
			case <-time.After(2 * contract.BodyPeriod):
			}
			if l.look(ctx) {
				select {
				case l.signals <- contract.SignalInventory:
				default:
				}
			}
		}
	}()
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
			if boot = d; !body.Virtual {
				l.once.Do(func() {
					if l.cant = try(l); l.cant != nil {
						log.Printf("follow: this machine can't run Intel programs: %v", l.cant)
					}
				})
				err = l.cant
			} else if l.Base == nil {
				err = l.kernel(d, a.Kernel)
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

// kernel makes sure guests here start from the donor's kernel.
func (l *Lane) kernel(d *Donor, sha string) error {
	if sha == "" {
		return errors.New("it has no guest kernel")
	}
	var f file
	at := filepath.Join(l.State, body.Kernel)
	if f.read(at); f.sha == sha {
		return nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	if err := os.MkdirAll(l.State, 0o700); err != nil {
		return err
	}
	return d.bring(ctx, routeKernel, sha, at)
}

// translates reports why guests here can't run the other processor's programs.
func (l *Lane) translates(boot *Donor, kernel string) error {
	if boot == nil {
		return errors.New("nothing for a guest to start from")
	}
	if !body.Intel("") {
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
		if t.OS == "linux" && (t.Arch == "" && goruntime.GOOS != "linux" || t.Arch == l.Arch) {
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
	native env.ToolProbe
	once   sync.Once
	out    chan contract.HostSignal
}

func (p *Prober) Signals() <-chan contract.HostSignal {
	p.once.Do(func() {
		p.out = make(chan contract.HostSignal)
		all := []<-chan contract.HostSignal{p.Prober.Signals()}
		for _, l := range p.Lanes {
			all = append(all, l.signals)
		}
		for _, c := range all {
			go func() {
				for s := range c {
					p.out <- s
				}
			}()
		}
	})
	return p.out
}

func (p *Prober) Inventory(ctx context.Context) (contract.Inventory, error) {
	inv, err := p.Prober.Inventory(ctx)
	if err != nil {
		return inv, err
	}
	inv.Lanes = []contract.ExecutionLane{{Kind: inv.Kind, Tools: inv.Tools, ToolsAsked: inv.ToolsAsked, ToolVersions: inv.ToolVersions, Sandbox: inv.Sandbox}}
	for _, l := range p.Lanes {
		if d, _ := l.now(); d != nil {
			inv.Lanes = append(inv.Lanes, contract.ExecutionLane{From: d.Body.Machine, Sandbox: []string{"guest"},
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
	l.mu.Lock()
	l.keys[p.Key], l.dirs[p.Dir] = d, p.Dir != ""
	l.mu.Unlock()
	return contract.Activation{Key: p.Key, Dir: p.Dir, Lent: true, Env: p.Env, Build: time.Since(began)}, nil
}

func (e *Environments) Release(keys ...string) {
	var own []string
	for _, k := range keys {
		var d *Donor
		for _, l := range e.Lanes {
			l.mu.Lock()
			d = cmp.Or(d, l.keys[k])
			l.mu.Unlock()
		}
		if d == nil {
			own = append(own, k)
			continue
		}
		go func() { _ = d.call(context.Background(), routeRelease, []string{k}, nil) }()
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
	l := r.Lanes.of(s.Target)
	if l == nil {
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
		Env: translate(s.Env, a.Base, s.Dirs), CPUs: goruntime.NumCPU(), Limit: s.MemoryLimit, Network: s.Network, Intel: l.Arch != goruntime.GOARCH, Translator: l.Translator}
	if p.Intel && p.Env["OPENBLAS_CORETYPE"] == "" {
		// The translator computes what an Intel processor does, to the last
		// bit, but calls itself another make. NumPy's and SciPy's library then
		// takes its oldest routines, whose rounding differs.
		p.Env["OPENBLAS_CORETYPE"] = "Haswell"
	}
	if p.Intel && p.Translator != "" {
		// It keeps what it translated for the next job. Its helper, which
		// ends with the job, is found by a name that no other job has.
		at, err := kept(p.Translator)
		if err != nil {
			return nil, err
		}
		p.Kept = at
		sum := sha256.Sum256([]byte(s.Dirs.Root))
		maps.Copy(p.Env, map[string]string{"FEX_SILENTLOG": "1", "FEX_DISKCACHE": "1", "FEX_APP_CACHE_LOCATION": body.Translator + "-cache/",
			"FEX_APP_DATA_LOCATION": "/run/", "FEX_SERVERSOCKETPATH": "/run/translator-" + hex.EncodeToString(sum[:8])})
	}
	p.Kind = strings.Join(append([]string{s.Env[contract.EnvEnvironmentDir]}, names(s.Command)...), " ")
	l.mu.Lock()
	for _, r := range s.ReadRoots {
		if l.dirs[r] {
			p.Roots = append(p.Roots, r)
		}
	}
	l.mu.Unlock()
	p.Known = beside(s.Dirs, "known")
	p.Own, p.Collect, p.Notes, p.Disk = []string{s.Dirs.Work, s.Dirs.Tmp}, s.Collects, p.Env[contract.EnvProgressFile], beside(s.Dirs, "disk")
	if s.Dirs.Scratch != "" {
		p.Own = append(p.Own, s.Dirs.Scratch)
	}
	if s.Dirs.Checkpoint != "" { // outlives the guest, so it can't be inside
		p.Shares = append(p.Shares, body.Share{Path: s.Dirs.Checkpoint})
	}
	for _, in := range s.InputPaths {
		if st, err := os.Stat(in); err == nil && !st.IsDir() {
			in = filepath.Dir(in) // only folders can be shared
		}
		if !slices.ContainsFunc(p.Own, func(o string) bool { return body.Under(in, o) }) && !slices.ContainsFunc(p.Shares, func(s body.Share) bool { return body.Under(in, s.Path) }) {
			p.Shares = append(p.Shares, body.Share{Path: in, ReadOnly: true})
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
	b, err := p.encode()
	if err != nil {
		return nil, err
	}
	plan := beside(s.Dirs, "plan")
	if err := os.WriteFile(plan, b, 0o600); err != nil {
		return nil, err
	}
	_ = os.Remove(beside(s.Dirs, "use"))
	// The guest is the confinement; the process around it is this program.
	s.Target = contract.ExecutionTarget{OS: goruntime.GOOS, Arch: goruntime.GOARCH, Platform: "cpu"}
	s.Command = []string{l.Exe, Command, plan, beside(s.Dirs, "use")}
	s.Isolation, s.Network, s.PlainPayload = "unsandboxed", true, false
	if body.Virtual { // else the guest's memory is this process's
		s.MemoryLimit = 0
	}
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
	if _, serr := os.Stat(beside(c.Dirs, "use")); serr != nil {
		return p, nil
	}
	return follow(p, beside(c.Dirs, "use")), nil
}

// kept is the folder for what exactly this translator has translated. What
// another one left there goes.
func kept(translator string) (string, error) {
	st, err := os.Stat(filepath.Join(translator, "FEX"))
	if err != nil {
		return "", err
	}
	all := translator + "-cache"
	at := filepath.Join(all, fmt.Sprintf("%x-%x", st.ModTime().UnixNano(), st.Size()))
	if _, err := os.Stat(at); err == nil {
		return at, nil
	}
	old, _ := filepath.Glob(filepath.Join(all, "*"))
	for _, o := range old {
		_ = os.RemoveAll(o)
	}
	return at, os.MkdirAll(at, 0o700)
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
	Late  late // what it had to wait for
	Cause *contract.Cause
}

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

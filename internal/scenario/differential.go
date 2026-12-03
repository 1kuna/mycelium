package scenario

import (
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"math"
	"math/rand/v2"
	"net/http"
	"net/http/httptest"
	"slices"
	"strconv"
	"strings"
	"time"
)

// Differential checking (plan item 4, "How a rewrite is swapped safely"): one
// seeded script of physically plausible fleets, jobs and samples runs against
// two backends through this package's HTTP seam, and the decisions each makes
// are compared step by step. The script is data, so a failing seed prints a
// replayable copy.

type Script struct {
	Seed     int64              `json:"seed"`
	Weights  map[string]float64 `json:"weights,omitempty"`
	Machines []ScriptMachine    `json:"machines"`
	Steps    []ScriptStep       `json:"steps"`
}

// ScriptMachine is one worker. Kind is cpu, cuda, xpu, unified-cuda, mac or
// mixed (a CUDA card beside an XPU card).
type ScriptMachine struct {
	ID       string       `json:"id"`
	Kind     string       `json:"kind"`
	Cores    int          `json:"cores"`
	RAM      float64      `json:"ram_gb"`
	Owners   float64      `json:"owners_gb,omitempty"` // Memory the machine's own users hold.
	Cards    []ScriptCard `json:"cards,omitempty"`
	Slots    int          `json:"slots,omitempty"`
	Sampled  bool         `json:"sampled,omitempty"`  // Sends sampled memory pools.
	Measured bool         `json:"measured,omitempty"` // Measured Linux RAM and XPU cards.
}

type ScriptCard struct {
	Backend string  `json:"backend"`
	GB      float64 `json:"gb"`
}

// ScriptJob is one submission. Jobs with the same Work, project and needs are
// the same work, so a completed run sizes the next.
type ScriptJob struct {
	Work            string  `json:"work"`
	Project         string  `json:"project"`
	Class           string  `json:"class,omitempty"`
	Backend         string  `json:"backend,omitempty"` // "", "any", "cuda" or "xpu".
	Cores           int     `json:"cores,omitempty"`
	CardGB          float64 `json:"card_gb,omitempty"`
	HostGB          float64 `json:"host_gb,omitempty"`
	MinHostGB       float64 `json:"min_host_gb,omitempty"`
	MinCardGB       float64 `json:"min_card_gb,omitempty"`
	PinHost         string  `json:"pin_host,omitempty"`
	PinDevice       string  `json:"pin_device,omitempty"`
	Resumable       bool    `json:"resumable,omitempty"`
	ExclusiveDevice bool    `json:"exclusive_device,omitempty"`
	PeakRAM         float64 `json:"peak_ram_gb"`
	PeakCard        float64 `json:"peak_card_gb,omitempty"`
	Seconds         int     `json:"seconds"`
}

// ScriptStep is one event. Op is submit, beat (one second passes and every
// awake worker checks in), silence (the machine misses N beats), stale (its
// next N samples are old), owners (its users now hold GB), disable, enable or
// restart (a fresh worker process).
type ScriptStep struct {
	Op      string     `json:"op"`
	Label   string     `json:"label,omitempty"`
	Job     *ScriptJob `json:"job,omitempty"`
	Machine string     `json:"machine,omitempty"`
	N       int        `json:"n,omitempty"`
	GB      float64    `json:"gb,omitempty"`
}

func (s Script) JSON() string {
	data, _ := json.MarshalIndent(s, "", " ")
	return string(data)
}

func ParseScript(data []byte) (Script, error) {
	var s Script
	err := json.Unmarshal(data, &s)
	return s, err
}

// GenerateScript makes the script for a seed: one to three machines, a few
// kinds of work across three weighted projects and both tiers, and a run of
// submissions, beats and disturbances. With long, a third of the seeds then
// run for minutes (longPhase).
func GenerateScript(seed int64, steps int, long bool) Script {
	r := rand.New(rand.NewPCG(uint64(seed), 0x6d796365))
	pick := func(vs ...float64) float64 { return vs[r.IntN(len(vs))] }
	chance := func(p float64) bool { return r.Float64() < p }
	s := Script{Seed: seed, Weights: map[string]float64{}}
	for _, p := range []string{"p1", "p2", "p3"} {
		if w := pick(1, 1, 2, 4); w != 1 {
			s.Weights[p] = w
		}
	}
	n := 1 + r.IntN(3)
	for i := range n {
		m := ScriptMachine{ID: "m" + strconv.Itoa(i+1), Cores: int(pick(4, 8, 16)), RAM: pick(16, 32, 64), Owners: pick(0, 1, 2, 4)}
		switch k := r.IntN(20); {
		case k < 5:
			m.Kind = "cpu"
		case k < 9:
			m.Kind = "cuda"
		case k < 13:
			m.Kind = "xpu"
		case k < 15:
			m.Kind = "unified-cuda"
		case k < 19:
			m.Kind = "mac"
		default:
			m.Kind = "mixed"
		}
		m.Sampled = chance(0.6)
		switch m.Kind {
		case "cpu":
			if chance(0.3) {
				m.Slots = int(pick(1, 2))
			}
		case "cuda", "xpu":
			m.RAM = pick(32, 64)
			cards := 1 + r.IntN(2)
			gb := pick(8, 16, 24)
			for range cards {
				m.Cards = append(m.Cards, ScriptCard{Backend: m.Kind, GB: gb})
			}
			m.Measured = m.Kind == "xpu" && m.Sampled && chance(0.5)
		case "unified-cuda":
			m.Cores, m.RAM, m.Owners, m.Sampled = 16, 119, 19, true
			m.Cards = []ScriptCard{{Backend: "cuda", GB: 56}}
		case "mac":
			m.RAM, m.Sampled = pick(16, 24, 64), true
			m.Cards = []ScriptCard{{Backend: "metal", GB: m.RAM}}
		case "mixed":
			m.RAM = 64
			m.Cards = []ScriptCard{{Backend: "cuda", GB: 16}, {Backend: "xpu", GB: 8}}
		}
		s.Machines = append(s.Machines, m)
	}
	var works []ScriptJob
	for i := range 2 + r.IntN(4) {
		w := ScriptJob{Work: "w" + strconv.Itoa(i+1), Project: "p" + strconv.Itoa(1+r.IntN(3)), Cores: 1 + r.IntN(4),
			PeakRAM: math.Round(pick(0.5, 1, 2, 4, 6, 10)*10) / 10, Seconds: 2 + r.IntN(10)}
		if chance(0.2) {
			w.Class = "production"
		}
		switch k := r.IntN(10); {
		case k < 4:
		case k < 7:
			w.Backend = "any"
		case k < 9:
			w.Backend = "cuda"
		default:
			w.Backend = "xpu"
		}
		if w.Backend != "" {
			w.PeakCard = pick(1, 2, 4, 6)
			if chance(0.5) {
				w.CardGB = pick(4, 6, 12, 20)
			}
			if chance(0.15) {
				w.MinCardGB = pick(4, 12)
			}
			if chance(0.1) {
				w.ExclusiveDevice = true
			}
		}
		if chance(0.3) {
			w.MinHostGB = pick(1, 2, 4, 8)
		}
		if chance(0.2) {
			w.HostGB = pick(2, 4, 8)
		}
		if chance(0.1) {
			w.PinHost = s.Machines[r.IntN(n)].ID
		}
		if w.Backend != "" && chance(0.1) {
			w.PinDevice = "0"
		}
		w.Resumable = chance(0.3)
		works = append(works, w)
	}
	s.Steps = append(s.Steps, ScriptStep{Op: "beat"})
	jobs := 0
	for range steps {
		m := s.Machines[r.IntN(n)].ID
		switch k := r.IntN(100); {
		case k < 30:
			for range 1 + r.IntN(2) {
				jobs++
				w := works[r.IntN(len(works))]
				s.Steps = append(s.Steps, ScriptStep{Op: "submit", Label: "j" + strconv.Itoa(jobs), Job: &w})
			}
		case k < 33:
			s.Steps = append(s.Steps, ScriptStep{Op: "silence", Machine: m, N: 3 + r.IntN(5)})
		case k < 36:
			s.Steps = append(s.Steps, ScriptStep{Op: "stale", Machine: m, N: 1 + r.IntN(3)})
		case k < 39:
			s.Steps = append(s.Steps, ScriptStep{Op: "owners", Machine: m, GB: pick(0, 1, 2, 4, 8, 16)})
		case k < 40:
			s.Steps = append(s.Steps, ScriptStep{Op: "disable", Machine: m}, ScriptStep{Op: "beat"}, ScriptStep{Op: "beat"}, ScriptStep{Op: "enable", Machine: m})
		case k < 41:
			s.Steps = append(s.Steps, ScriptStep{Op: "restart", Machine: m})
		default:
			s.Steps = append(s.Steps, ScriptStep{Op: "beat"})
		}
	}
	for range 5 {
		s.Steps = append(s.Steps, ScriptStep{Op: "beat"})
	}
	if long {
		s.Steps = append(s.Steps, longPhase(seed, s.Weights, works, jobs)...)
	}
	return s
}

// longPhase is what a third of the seeds do next: minutes-long runs of the
// least-weighted project's work, mostly resumable, fill the machines, and for
// about three minutes more work of every project keeps arriving behind them.
// Rank reclaim (MY-70, #2660) acts only for a head that has waited one
// production start window (150 s) behind finite resumable work of lower
// weight, which the short phase above never reaches. It draws from its own
// stream, so the steps before it are the same as without it.
func longPhase(seed int64, weights map[string]float64, works []ScriptJob, jobs int) []ScriptStep {
	r := rand.New(rand.NewPCG(uint64(seed), 0x6c6f6e67))
	if r.IntN(3) != 0 {
		return nil
	}
	weight := func(p string) float64 { return cmp.Or(weights[p], 1) }
	low := "p1"
	for _, p := range []string{"p2", "p3"} {
		if weight(p) < weight(low) {
			low = p
		}
	}
	var steps []ScriptStep
	submit := func(w ScriptJob) {
		jobs++
		steps = append(steps, ScriptStep{Op: "submit", Label: "j" + strconv.Itoa(jobs), Job: &w})
	}
	long := func(w ScriptJob) ScriptJob {
		w.Work, w.Seconds, w.Resumable = w.Work+"-long", 120+r.IntN(480), r.Float64() < 0.7
		return w
	}
	for range 4 + r.IntN(6) {
		w := long(works[r.IntN(len(works))])
		w.Project = low
		submit(w)
	}
	for range 165 + r.IntN(30) {
		if r.IntN(10) == 0 {
			w := works[r.IntN(len(works))]
			if r.IntN(2) == 0 {
				w = long(w)
			}
			submit(w)
		}
		steps = append(steps, ScriptStep{Op: "beat"})
	}
	return steps
}

// CostScript is the planner's cost fixture: twelve hosts of every kind, a
// few runs that teach sizes and durations, then queued work until 500 jobs
// are live, most of them waiting.
func CostScript() Script {
	s := Script{Seed: 0, Weights: map[string]float64{"p1": 4, "p2": 2}}
	kinds := []string{"cpu", "cpu", "cpu", "cpu", "cuda", "cuda", "cuda", "xpu", "xpu", "unified-cuda", "mac", "mixed"}
	for i, kind := range kinds {
		m := ScriptMachine{ID: "c" + strconv.Itoa(i+1), Kind: kind, Cores: 16, RAM: 64, Owners: 2, Sampled: true}
		switch kind {
		case "cuda", "xpu":
			m.Cards = []ScriptCard{{Backend: kind, GB: 16}, {Backend: kind, GB: 16}}
			m.Measured = kind == "xpu"
		case "unified-cuda":
			m.RAM, m.Owners = 119, 19
			m.Cards = []ScriptCard{{Backend: "cuda", GB: 56}}
		case "mac":
			m.Cards = []ScriptCard{{Backend: "metal", GB: 64}}
		case "mixed":
			m.Cards = []ScriptCard{{Backend: "cuda", GB: 16}, {Backend: "xpu", GB: 8}}
		}
		s.Machines = append(s.Machines, m)
	}
	var works []ScriptJob
	for i, w := range []struct {
		backend string
		cores   int
		ram     float64
		card    float64
	}{{"", 1, 1, 0}, {"", 2, 4, 0}, {"", 4, 8, 0}, {"any", 1, 2, 4}, {"cuda", 2, 4, 6}, {"xpu", 1, 2, 4}, {"any", 2, 6, 2}, {"", 1, 0.5, 0}} {
		for _, p := range []string{"p1", "p2", "p3"} {
			works = append(works, ScriptJob{Work: "w" + strconv.Itoa(i), Project: p, Backend: w.backend, Cores: w.cores, PeakRAM: w.ram, PeakCard: w.card, Seconds: 3})
		}
	}
	works[0].Class, works[4].Class = "production", "production"
	s.Steps = append(s.Steps, ScriptStep{Op: "beat"})
	label := 0
	submit := func(w ScriptJob) {
		label++
		s.Steps = append(s.Steps, ScriptStep{Op: "submit", Label: "j" + strconv.Itoa(label), Job: &w})
	}
	for _, w := range works {
		submit(w)
	}
	for range 5 {
		s.Steps = append(s.Steps, ScriptStep{Op: "beat"})
	}
	for label < 500 {
		w := works[label%len(works)]
		w.Seconds = 600
		submit(w)
	}
	s.Steps = append(s.Steps, ScriptStep{Op: "beat"}, ScriptStep{Op: "beat"})
	return s
}

// Trace is what one backend did with a script: its decisions step by step,
// the submissions it refused, and how well it filled the machines.
type Trace struct {
	Steps   []StepTrace
	Refused map[string]bool // Labels of submissions the backend refused.
	Fill    Fill
}

type StepTrace struct {
	Events  []string
	Suspect map[string]bool // The reference's worker freshness after the step's tick.
}

// Fill measures, from the simulator's ground truth, how full a backend kept
// the machines while work waited (MY-71: "fills machines at least as well as
// the old scheduler"). A unit is one card, or a machine's cores for CPU work.
// Each beat, on each machine that checked in and isn't off limits:
//   - Idle counts the units with room now, by the work's true peaks, cores
//     and the worker's slots, for queued work compatible with them;
//   - Used counts the attempts running on units some compatible queued work
//     waited for;
//   - Waiting counts queued jobs; Done counts jobs that succeeded.
type Fill struct {
	Idle, Used, Waiting, Done int
}

// ReplayOptions connects a replay to facts only the reference can supply,
// and to observers.
type ReplayOptions struct {
	// ReadSuspect reads the reference's own worker freshness classification
	// after each beat's tick.
	ReadSuspect func() map[string]bool
	// UseSuspect hands a candidate the reference's classification for the
	// same beat, so it plans from the same adapter fact.
	UseSuspect func(map[string]bool)
	// Reference is the reference's run of the same script: submissions it
	// refused are refused here too (submit validation is the queue core's).
	Reference *Trace
	// Observe sees every accepted request and the backend's reply.
	Observe func(path string, request, reply any)
	// Idle names, for each idle unit, the queued jobs whose work fits it.
	Idle func(machine, unit string, jobs []string)
	// Finally runs after the last step, while the backend is still open.
	Finally func()
}

type simAttempt struct {
	job     *Job
	label   string
	work    ScriptJob
	started time.Time
	stop    bool
	save    bool
	// Custody it was offered with, from this run's own record of what has
	// been measured: its cards whole, or the machine alone.
	whole, alone bool
}

type simMachine struct {
	ScriptMachine
	session  string
	sessions int
	silent   int
	stale    int
	off      bool   // Disabled by the operator.
	fresh    string // The previous session, when the next check-in is a fresh process.
	running  []*simAttempt
	checked  bool // It checked in this beat.
}

type replay struct {
	ctx      context.Context
	client   Client
	backend  Backend
	clock    *Clock
	opts     ReplayOptions
	ids      map[string]string // label -> job ID
	labels   map[string]string // job ID -> label
	works    map[string]ScriptJob
	machines []*simMachine
	events   []string
	states   map[string]string
	refused  map[string]bool
	fill     Fill
	beat     time.Time
	source   FileRef
	result   FileRef
	// measured is what this run has learned from clean runs, by work, sizing
	// platform and card count: "ram" or "card" (the fill counter's custody).
	measured map[string]bool
}

// Replay runs a script against one backend and returns what it did. A
// request the backend refuses is a decision too; only transport errors fail.
func Replay(ctx context.Context, root string, open Open, s Script, opts ReplayOptions) (Trace, error) {
	clock := &Clock{now: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)}
	backend, err := open(root, clock)
	if err != nil {
		return Trace{}, err
	}
	server := httptest.NewServer(backend.Handler)
	defer func() {
		server.Close()
		_ = backend.Close()
	}()
	r := &replay{ctx: ctx, client: Client{URL: server.URL, HTTP: server.Client(), Token: Token}, backend: backend, clock: clock, opts: opts,
		ids: map[string]string{}, labels: map[string]string{}, works: map[string]ScriptJob{}, states: map[string]string{}, refused: map[string]bool{}, beat: clock.Now(),
		measured: map[string]bool{}}
	for _, m := range s.Machines {
		r.machines = append(r.machines, &simMachine{ScriptMachine: m, session: m.ID + "-s1", sessions: 1})
	}
	if r.source, err = r.client.upload(ctx, []byte("source\n"), "job-input"); err != nil {
		return Trace{}, err
	}
	if r.result, err = r.client.upload(ctx, []byte("result\n"), ""); err != nil {
		return Trace{}, err
	}
	if err := r.policy(s.Weights); err != nil {
		return Trace{}, err
	}
	var trace Trace
	for i, step := range s.Steps {
		r.events = nil
		st := StepTrace{}
		if err := r.step(i, step, &st); err != nil {
			return trace, fmt.Errorf("step %d %s: %w", i, step.Op, err)
		}
		slices.Sort(r.events)
		st.Events = r.events
		trace.Steps = append(trace.Steps, st)
	}
	for _, state := range r.states {
		if state == "succeeded" {
			r.fill.Done++
		}
	}
	if opts.Finally != nil {
		opts.Finally()
	}
	trace.Refused, trace.Fill = r.refused, r.fill
	return trace, nil
}

// call sends one request and shows it to the observer when it's accepted.
func (r *replay) call(method, path string, in, out any) error {
	err := r.client.Call(r.ctx, method, path, in, out)
	if err == nil && r.opts.Observe != nil {
		r.opts.Observe(path, in, out)
	}
	return err
}

func (r *replay) policy(weights map[string]float64) error {
	var current struct {
		Revision uint64 `json:"revision"`
	}
	if err := r.client.Call(r.ctx, http.MethodGet, "/api/policy", nil, &current); err != nil {
		return err
	}
	projects := map[string]map[string]float64{}
	for p, w := range weights {
		projects[p] = map[string]float64{"weight": w}
	}
	policy := map[string]any{"version": 1, "tiers": defaultTiers(), "projects": projects}
	return r.call(http.MethodPut, "/api/policy", map[string]any{"expected_revision": current.Revision, "policy": policy}, nil)
}

func (r *replay) machine(id string) *simMachine {
	for _, m := range r.machines {
		if m.ID == id {
			return m
		}
	}
	return nil
}

func (r *replay) event(format string, args ...any) {
	r.events = append(r.events, fmt.Sprintf(format, args...))
}

func (r *replay) step(i int, step ScriptStep, st *StepTrace) error {
	m := r.machine(step.Machine)
	switch step.Op {
	case "submit":
		// Submit validation is the queue core's, not placement's: a job the
		// reference refuses is refused on both sides.
		if ref := r.opts.Reference; ref != nil && ref.Refused[step.Label] {
			r.refused[step.Label] = true
			r.event("submit %s refused by the reference", step.Label)
			return nil
		}
		return r.submit(step.Label, *step.Job)
	case "silence":
		m.silent = step.N
	case "stale":
		m.stale = step.N
	case "owners":
		m.Owners = step.GB
	case "disable", "enable":
		action := map[string]string{"disable": "disable", "enable": "resume"}[step.Op]
		if err := r.call(http.MethodPost, "/api/hosts/"+m.ID+"/maintenance", map[string]string{"action": action}, nil); err != nil {
			r.event("%s %s refused: %s", step.Op, m.ID, status(err))
		} else {
			m.off = step.Op == "disable"
		}
	case "restart":
		m.fresh = m.session
		m.sessions++
		m.session = m.ID + "-s" + strconv.Itoa(m.sessions)
		m.running = nil
	case "beat":
		r.beat = r.beat.Add(time.Second)
		r.clock.Advance(r.beat.Sub(r.clock.Now()))
		if err := r.backend.Tick(); err != nil {
			return err
		}
		if r.opts.ReadSuspect != nil {
			st.Suspect = r.opts.ReadSuspect()
		}
		if r.opts.UseSuspect != nil && r.opts.Reference != nil && i < len(r.opts.Reference.Steps) {
			r.opts.UseSuspect(r.opts.Reference.Steps[i].Suspect)
		}
		for _, m := range r.machines {
			m.checked = m.silent == 0
			if m.silent > 0 {
				m.silent--
				continue
			}
			if err := r.checkin(m); err != nil {
				return err
			}
		}
		if err := r.snapshot(); err != nil {
			return err
		}
		r.measure()
	}
	return nil
}

func status(err error) string {
	if e, ok := err.(*HTTPError); ok {
		return strconv.Itoa(e.Status)
	}
	return err.Error()
}

func (r *replay) submit(label string, w ScriptJob) error {
	s := Spec{Name: w.Work, Project: w.Project, Class: w.Class, Outputs: map[string]string{"result.txt": "results"},
		Files: FileManifest{"source.txt": r.source}}
	s.Run.Command = []string{"sh", "-c", "printf 'result\n' > result.txt"}
	switch w.Backend {
	case "":
	case "any":
		s.Needs.Platform.Any = true
	default:
		s.Needs.Platform.Required = []string{w.Backend}
	}
	s.Needs.CPUCores, s.Needs.MemoryGB, s.Needs.HostMemoryGB = w.Cores, w.CardGB, w.HostGB
	s.Needs.MinHostMemoryGB, s.Needs.MinDeviceMemoryGB = w.MinHostGB, w.MinCardGB
	if w.Resumable || w.PinHost != "" || w.PinDevice != "" || w.ExclusiveDevice {
		s.Advanced = &Advanced{Resumable: w.Resumable, ExclusiveDevice: w.ExclusiveDevice}
		if w.Resumable {
			s.Advanced.CheckpointPolicy = "local_files"
		}
		if w.PinHost != "" || w.PinDevice != "" {
			s.Advanced.Pin = &Pin{Host: w.PinHost, Device: w.PinDevice, Reason: "architecture: qualify this machine"}
		}
	}
	// Distinct submission times order equal ranks before any job ID can.
	r.clock.Advance(time.Millisecond)
	var j Job
	if err := r.call(http.MethodPost, "/api/jobs", s, &j); err != nil {
		r.refused[label] = true
		r.event("submit %s refused: %s", label, status(err))
		return nil
	}
	r.ids[label], r.labels[j.ID], r.works[label] = j.ID, label, w
	r.states[label] = j.State
	return nil
}

// footprints is what the machine's attempts hold now: RAM, and each card's
// use by ID.
func (m *simMachine) footprints() (float64, map[string]float64) {
	ram, cards := 0.0, map[string]float64{}
	for _, a := range m.running {
		ram += a.work.PeakRAM
		if !m.unified() {
			for _, d := range a.job.AllocatedDevices {
				cards[d] += a.work.PeakCard
			}
		}
	}
	return ram, cards
}

func (m *simMachine) unified() bool { return m.Kind == "unified-cuda" || m.Kind == "mac" }

// keep is what the worker's pool sample reserves: the measured Mac's keep,
// the unified host's owner reserve, nothing elsewhere.
func (m *simMachine) keep() float64 {
	switch m.Kind {
	case "mac":
		rate := map[float64]float64{16: 5.40, 24: 4.10, 64: 11.61}[m.RAM]
		return rate * (0.2 + 0.918)
	case "unified-cuda":
		return unifiedReserveGB
	}
	return 0
}

// report is the machine as the worker sees it now.
func (r *replay) report(m *simMachine) Machine {
	id := m.ID
	gpu := "cpu"
	if len(m.Cards) > 0 {
		gpu = m.Cards[0].Backend
	}
	layout := "separate"
	if m.unified() {
		layout = "unified"
	}
	osName, arch := "linux", "amd64"
	switch m.Kind {
	case "mac":
		osName, arch = "darwin", "arm64"
	case "unified-cuda":
		arch = "arm64"
	}
	ramUse, cardUse := m.footprints()
	used := m.Owners + ramUse
	free := max(0, m.RAM-used)
	out := Machine{ID: id, HostID: id, Session: m.session, GPU: gpu, MaxJobs: m.Slots, CPUIsolation: "select-none",
		Capabilities:       []string{"native_isolation_landlock", localFilesProtocol, saveAndExitCapability},
		HostMemoryMeasured: true, HostAvailableMemoryGB: free, FreeHostMemoryGB: free, Devices: []Device{},
		CapabilityProfile: &CapabilityProfile{OS: osName, Arch: arch, MemoryLayout: layout, LogicalCPUs: m.Cores, SystemMemoryBytes: uint64(m.RAM) << 30}}
	if m.Sampled {
		out.Capabilities = append(out.Capabilities, "pooled_memory_v1", "sampled_memory_pool_v1")
	}
	if m.Measured {
		out.Capabilities = append(out.Capabilities, measuredRAMCapability, measuredCardCapability, measuredGroupCapability)
		out.MemoryContainment = &MemoryContainment{State: "available"}
	}
	switch m.Kind {
	case "mac":
		out.Capabilities = append(out.Capabilities, "measured_darwin_memory_v1")
		out.MemoryObservation = &MemoryObservation{TotalGB: m.RAM, UsedGB: used}
	case "unified-cuda":
		out.HostMemoryBudgetGB = unifiedBudgetGB
		out.MemoryObservation = &MemoryObservation{TotalGB: m.RAM, UsedGB: used, ReserveGB: unifiedReserveGB}
		out.HostAvailableMemoryGB = max(0, m.RAM-used-unifiedReserveGB)
	}
	for i, c := range m.Cards {
		n := strconv.Itoa(i)
		d := Device{ID: n, Platform: c.Backend, Identity: "card-" + id + "-" + n, Fingerprint: "fixture", Selector: n,
			MemoryMode: "measured", TotalMemoryGB: c.GB, BudgetGB: c.GB, FreeMemoryGB: max(0, c.GB-cardUse[n]), Measured: true}
		if m.unified() {
			d.MemoryMode, d.Unified = "unified", true
			d.FreeMemoryGB = free
			if m.Kind == "unified-cuda" {
				d.TotalMemoryGB, d.BudgetGB, d.ReserveGB = 56, 40, unifiedReserveGB
				d.FreeMemoryGB = min(40, out.HostAvailableMemoryGB)
			}
		}
		out.Devices = append(out.Devices, d)
		out.CapabilityProfile.Accelerators = append(out.CapabilityProfile.Accelerators, AcceleratorProfile{Type: c.Backend, MemoryBytes: uint64(c.GB) << 30})
	}
	if len(out.Devices) > 0 {
		out.FreeMemoryGB, out.TotalMemoryGB, out.MemoryMeasured, out.UnifiedMemory = out.Devices[0].FreeMemoryGB, out.Devices[0].TotalMemoryGB, true, m.unified()
	}
	if !m.Sampled {
		return out
	}
	keep := m.keep()
	capacity := m.RAM - keep
	if m.Kind == "unified-cuda" {
		capacity = unifiedBudgetGB
	}
	pool := MemoryPool{Name: "ram", CapacityGB: capacity, KeepGB: keep, FreeGB: gib(m.RAM - used - keep), OwnersGB: m.Owners, FootprintGB: ramUse}
	cards := map[string]*MemoryPool{}
	if m.Measured {
		for i, c := range m.Cards {
			n := strconv.Itoa(i)
			cards[n] = &MemoryPool{Name: "card/" + n, CapacityGB: c.GB, FreeGB: gib(c.GB - cardUse[n]), FootprintGB: cardUse[n]}
		}
	}
	for _, a := range m.running {
		fp := a.work.PeakRAM
		commitment := fp
		hold := 0.0
		pool.Attempts = append(pool.Attempts, MemoryAttempt{ID: a.job.ID, Attempt: a.job.Attempt, FootprintGB: gib(fp), HighWaterGB: fp, HoldGB: &hold, CommitmentGB: &commitment})
		pool.CommitmentGB += commitment
		for _, d := range a.job.AllocatedDevices {
			if c := cards[d]; c != nil {
				cfp := a.work.PeakCard
				c.Attempts = append(c.Attempts, MemoryAttempt{ID: a.job.ID, Attempt: a.job.Attempt, FootprintGB: gib(cfp), HighWaterGB: cfp, HoldGB: &hold, CommitmentGB: &cfp})
				c.CommitmentGB += cfp
			}
		}
	}
	pool.SlackGB = pool.FreeGB
	age := time.Duration(0)
	if m.stale > 0 {
		age = 3 * time.Second
	}
	out.MemoryShadow = &MemorySample{Pools: []MemoryPool{pool}, ReactionSeconds: 11, Age: age}
	for i := range m.Cards {
		if c := cards[strconv.Itoa(i)]; c != nil {
			c.SlackGB = c.FreeGB
			out.MemoryShadow.Pools = append(out.MemoryShadow.Pools, *c)
		}
	}
	return out
}

func (r *replay) checkin(m *simMachine) error {
	now := r.clock.Now()
	// The worker first reports what has ended: released stops and finished runs.
	kept := m.running[:0]
	for _, a := range m.running {
		res := Result{Execution: Execution{ID: a.job.ID, Attempt: a.job.Attempt}, Machine: m.ID, Session: a.job.Session}
		switch {
		case a.stop:
			res.Interrupted, res.PoliteStop = true, a.save
		case now.Sub(a.started) >= time.Duration(a.work.Seconds)*time.Second:
			res.Success, res.OutputRefs = true, FileManifest{"result.txt": r.result}
			r.measured[m.sizing(a.work, a.job.AllocatedDevices, "ram")] = true
			if a.work.PeakCard > 0 && len(a.job.AllocatedDevices) > 0 && !m.unified() {
				r.measured[m.sizing(a.work, a.job.AllocatedDevices, "card")] = true
			}
			res.MemoryPeak = &MemoryPeak{HostGB: a.work.PeakRAM, Learned: &LearnedPeaks{RAM: LearnedPeak{PeakGB: a.work.PeakRAM, Complete: true}}}
			if a.work.PeakCard > 0 && len(a.job.AllocatedDevices) > 0 && !m.unified() {
				res.MemoryPeak.Learned.Card = LearnedPeak{PeakGB: a.work.PeakCard, Complete: true}
			}
		default:
			kept = append(kept, a)
			continue
		}
		if err := r.call(http.MethodPost, "/api/workers/complete", res, nil); err != nil {
			r.event("complete %s#%d refused: %s", a.label, a.job.Attempt, status(err))
		}
	}
	m.running = kept
	c := Checkin{Machine: r.report(m), AttemptProtocol: keyedAttemptProtocol}
	if m.fresh != "" {
		c.Fresh, c.PreviousSession = true, m.fresh
		m.fresh = ""
	}
	if m.stale > 0 {
		m.stale--
	}
	for _, a := range m.running {
		rep := AttemptReport{Execution: Execution{ID: a.job.ID, Attempt: a.job.Attempt}, Session: a.job.Session, Started: true}
		if m.Sampled {
			fp := a.work.PeakRAM
			rep.Memory = &CurrentHostMemory{SampleID: now.UnixNano(), NonreclaimableGB: fp, FootprintGB: gib(fp)}
			if len(a.job.AllocatedDevices) > 0 && !m.unified() {
				cfp := a.work.PeakCard
				rep.Memory.DeviceGB = &cfp
			}
		}
		c.Attempts = append(c.Attempts, rep)
	}
	var reply Reply
	if err := r.call(http.MethodPost, "/api/workers/checkin", c, &reply); err != nil {
		r.event("checkin %s refused: %s", m.ID, status(err))
		return nil
	}
	for _, d := range reply.Attempts {
		label := r.labels[d.ID]
		if label == "" {
			label = "?" + d.ID
		}
		i := slices.IndexFunc(m.running, func(a *simAttempt) bool { return a.job.ID == d.ID && a.job.Attempt == d.Attempt })
		switch {
		case d.Job != nil && i < 0:
			r.offer(m, label, d.Job)
		case d.Job == nil && i >= 0 && (d.Stop || d.Kill || d.PriorityStop != nil) && !m.running[i].stop:
			a := m.running[i]
			a.stop, a.save = true, d.SaveAndExit
			r.event("stop %s#%d on %s session=%s cause=%s save=%t", label, d.Attempt, m.ID, sessionName(a.job.Session), r.cause(d), d.SaveAndExit)
		}
	}
	for _, p := range reply.EnvironmentPlan {
		r.event("prepare %s on %s for %s", p.Key, m.ID, r.labels[p.Launch.Demand])
	}
	return nil
}

func sessionName(s string) string {
	if _, n, ok := strings.Cut(s, "-s"); ok {
		return "s" + n
	}
	return s
}

// cause is a stop's normalized cause and demand.
func (r *replay) cause(d AttemptDirective) string {
	var stop struct {
		Cause  string `json:"cause"`
		Demand string `json:"demand"`
	}
	if d.PriorityStop != nil {
		_ = json.Unmarshal(*d.PriorityStop, &stop)
	}
	cause := stop.Cause
	switch {
	case d.MoveReason == "memory_pool_pressure" || cause == "memory_pressure" || cause == "memory":
		cause = "memory"
	case cause == "priority_preemption" || cause == "priority" || cause == "rank":
		cause = "release"
	case cause == "scarce_host_yield" || cause == "move":
		cause = "move"
	case cause == "planned_host_maintenance" || cause == "maintenance":
		cause = "maintenance"
	}
	demand := stop.Demand
	if l := r.labels[demand]; l != "" {
		demand = l
	} else if cause == "memory" {
		demand = ""
	}
	if demand != "" {
		cause += " for " + demand
	}
	return cause
}

func (r *replay) offer(m *simMachine, label string, j *Job) {
	var memory struct {
		RAM struct {
			Charge float64 `json:"charge_gb"`
		} `json:"ram"`
		Card *struct {
			Charge float64 `json:"charge_gb"`
		} `json:"card"`
		Measured bool `json:"measured_ram"`
	}
	sizes := "unsized"
	if len(j.Memory) > 0 && json.Unmarshal(j.Memory, &memory) == nil {
		sizes = fmt.Sprintf("ram=%.3f", memory.RAM.Charge)
		if memory.Card != nil {
			sizes += fmt.Sprintf(" card=%.3f", memory.Card.Charge)
		}
		if memory.Measured {
			sizes += " measured"
		}
	}
	devices := slices.Clone(j.AllocatedDevices)
	slices.Sort(devices)
	r.event("offer %s#%d on %s devices=%v %s", label, j.Attempt, j.Machine, devices, sizes)
	launch := HostLaunch{Kind: "batch", Key: j.ID, Attempt: strconv.Itoa(j.Attempt), Machine: j.Machine, Session: j.Session}
	if err := r.call(http.MethodPost, "/api/workers/launch", launch, nil); err != nil {
		r.event("launch %s#%d refused: %s", label, j.Attempt, status(err))
		return
	}
	if err := r.call(http.MethodPost, "/api/workers/started", scenarioResult(j), nil); err != nil {
		r.event("started %s#%d refused: %s", label, j.Attempt, status(err))
		return
	}
	w := r.works[label]
	whole, alone := r.custody(m, w, j.AllocatedDevices)
	m.running = append(m.running, &simAttempt{job: j, label: label, work: w, started: r.clock.Now(), whole: whole, alone: alone})
}

// sizing keys what a clean run teaches: the work, the machine's OS, the
// backend and memory layout it ran on, and its card count.
func (m *simMachine) sizing(w ScriptJob, devices []string, pool string) string {
	osName, backend, layout := "linux", "cpu", "host"
	if m.Kind == "mac" {
		osName = "darwin"
	}
	if len(devices) > 0 {
		backend, layout = m.card(devices[0]).Backend, "discrete"
		if m.unified() {
			layout = "unified"
		}
	}
	return strings.Join([]string{w.Project, w.Work, osName, backend, layout, strconv.Itoa(len(devices)), pool}, "/")
}

func (m *simMachine) card(id string) ScriptCard {
	i, _ := strconv.Atoi(id)
	if i < len(m.Cards) {
		return m.Cards[i]
	}
	return ScriptCard{}
}

// custody is the custody a start of the work on these devices takes, from
// this run's own measurements: its cards whole when it is device-exclusive,
// has no measured card size there, or is a group not offered from
// measurements; the machine alone when it is a first CUDA run on unified
// memory, or a first run at the floor on a Mac.
func (r *replay) custody(m *simMachine, w ScriptJob, devices []string) (whole, alone bool) {
	if len(devices) > 0 && !m.unified() {
		whole = w.ExclusiveDevice || !r.measured[m.sizing(w, devices, "card")] || len(devices) > 1 && !m.Measured
	}
	cold := !r.measured[m.sizing(w, devices, "ram")]
	switch m.Kind {
	case "unified-cuda":
		alone = cold && len(devices) > 0
	case "mac":
		floor := w.MinHostGB
		if len(devices) > 0 {
			floor += w.MinCardGB
		}
		alone = cold && floor == 0
	}
	return whole, alone
}

func tier(w ScriptJob) int {
	if w.Class == "production" {
		return 0
	}
	return 1
}

// snapshot records each job's state change.
func (r *replay) snapshot() error {
	labels := make([]string, 0, len(r.ids))
	for l := range r.ids {
		labels = append(labels, l)
	}
	slices.Sort(labels)
	ids := make([]string, len(labels))
	for i, l := range labels {
		ids[i] = r.ids[l]
	}
	if len(ids) == 0 {
		return nil
	}
	var reply WaitReply
	if err := r.call(http.MethodPost, "/api/wait", WaitRequest{IDs: ids}, &reply); err != nil {
		return err
	}
	for _, w := range reply.Jobs {
		l := r.labels[w.ID]
		if r.states[l] != w.State {
			r.event("state %s %s -> %s", l, r.states[l], w.State)
			r.states[l] = w.State
		}
	}
	return nil
}

// measure adds one beat to the fill (see Fill), from what the simulated
// machines really hold. A queued job fits a unit only on a legal route: its
// floors (on unified memory the card floor too), a card group when one card
// is below its card floor, the custody each running attempt holds and the
// job would take, and tier isolation on CUDA and XPU cards.
func (r *replay) measure() {
	var queued []string
	for l, state := range r.states {
		if state == "queued" {
			queued = append(queued, l)
		}
	}
	slices.Sort(queued)
	r.fill.Waiting += len(queued)
	if len(queued) == 0 {
		return
	}
	for _, m := range r.machines {
		if !m.checked || m.off {
			continue
		}
		cores, ram, slots := m.Cores, m.RAM-m.Owners-m.keep(), m.Slots-len(m.running)
		cardUse, holders, whole, tiers := map[string]float64{}, map[string]int{}, map[string]bool{}, map[string][]int{}
		units := map[string]int{} // Attempts per unit: "cpu" or a card ID.
		alone := false
		for _, a := range m.running {
			cores -= max(1, a.work.Cores)
			ram -= a.work.PeakRAM
			alone = alone || a.alone
			if len(a.job.AllocatedDevices) == 0 {
				units["cpu"]++
			}
			for _, d := range a.job.AllocatedDevices {
				units[d]++
				holders[d]++
				whole[d] = whole[d] || a.whole
				tiers[d] = append(tiers[d], tier(a.work))
				if !m.unified() {
					cardUse[d] += a.work.PeakCard
				}
			}
		}
		compatible, fits := map[string]bool{}, map[string][]string{}
		for _, l := range queued {
			w := r.works[l]
			floor := w.MinHostGB
			if m.unified() && w.Backend != "" {
				floor += w.MinCardGB // One pool holds both.
			}
			if w.PinHost != "" && w.PinHost != m.ID || floor > m.RAM-m.keep() {
				continue
			}
			room := !alone && cores >= max(1, w.Cores) && (m.Slots == 0 || slots > 0) && ram >= max(w.PeakRAM, floor)
			if w.Backend == "" {
				compatible["cpu"] = true
				if _, solo := r.custody(m, w, nil); room && (!solo || len(m.running) == 0) {
					fits["cpu"] = append(fits["cpu"], l)
				}
				continue
			}
			var cards []string
			for i, c := range m.Cards {
				if id := strconv.Itoa(i); (w.Backend == "any" || w.Backend == c.Backend) && (w.PinDevice == "" || w.PinDevice == id) {
					cards = append(cards, id)
				}
			}
			if m.unified() {
				for _, id := range cards {
					compatible[id] = true
					if _, solo := r.custody(m, w, []string{id}); room && (!solo || len(m.running) == 0) {
						fits[id] = append(fits[id], l)
					}
				}
				continue
			}
			// The fewest cards of one backend whose equal shares meet the card
			// floor; a device pin takes its one card.
			byBackend := map[string][]string{}
			for _, id := range cards {
				byBackend[m.card(id).Backend] = append(byBackend[m.card(id).Backend], id)
			}
			for _, ids := range byBackend {
				gb := m.card(ids[0]).GB
				k := 1
				for w.PinDevice == "" && w.MinCardGB > float64(k)*gb && k < len(ids) {
					k++
				}
				share := max(w.PeakCard, w.MinCardGB/float64(k))
				if share > gb {
					continue
				}
				for _, id := range ids {
					compatible[id] = true
				}
				takesWhole, _ := r.custody(m, w, ids[:k])
				var free []string
				for _, id := range ids {
					mixed := (m.card(id).Backend == "cuda" || m.card(id).Backend == "xpu") && slices.ContainsFunc(tiers[id], func(t int) bool { return t != tier(w) })
					if !whole[id] && !mixed && gb-cardUse[id] >= share && (!takesWhole || holders[id] == 0) {
						free = append(free, id)
					}
				}
				if room && len(free) >= k {
					for _, id := range free {
						fits[id] = append(fits[id], l)
					}
				}
			}
		}
		for unit := range compatible {
			r.fill.Used += units[unit]
		}
		ids := make([]string, 0, len(fits))
		for unit := range fits {
			ids = append(ids, unit)
		}
		slices.Sort(ids)
		for _, unit := range ids {
			r.fill.Idle++
			if r.opts.Idle != nil {
				jobs := make([]string, len(fits[unit]))
				for i, l := range fits[unit] {
					jobs[i] = r.ids[l]
				}
				r.opts.Idle(m.ID, unit, jobs)
			}
		}
	}
}

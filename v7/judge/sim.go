// Command judge replays piles of work through whichever planner this tree
// holds, charging what each decision really costs, and scores the outcome.
// It knows every job's true run time and size; the planner sees only what
// the live queue would show it.
package main

import (
	"cmp"
	"fmt"
	"hash/fnv"
	"math"
	"math/rand/v2"
	"slices"
	"strings"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/learn"
)

const gib = float64(1 << 30)

var epoch = time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)

func at(s float64) time.Time      { return epoch.Add(time.Duration(s * float64(time.Second))) }
func dur(s float64) time.Duration { return time.Duration(s * float64(time.Second)) }

// Job is one piece of work: what its submitter said, and what is true.
type Job struct {
	At, Fin                                float64 // submitted; when its owner withdrew it (Outcome cancelled)
	Ready                                  *float64
	Dep                                    []int
	Hold                                   [][2]float64 // paused by its owner
	Project, Class, Priority, Group        string
	Limit                                  int
	Preemptible, Resumable, Window, Whole  bool
	Targets                                [][3]string
	Cores, MinCores, Mem, HostMem          float64 // declared; 0 = not said
	Allowed, Excluded                      []string
	PinWhy, Outcome, Work, MemWork, EnvKey string
	NameKey, LikeKey                       string
	RanOn, RanAs                           string
	Run, Setup, Ram, Card, Cpu, Staged     float64 // the truth
	RealWait                               [][2]float64
	RealRuns                               [][]any
	Forms                                  []Form `json:"-"`
}

// Form is one way the job can run, with its true cost. The first forms are
// the submitter's own; the rest come from a muscle.
type Form struct {
	Target [3]string
	Muscle string
	Slow   float64 // run time against the job's own
	Ready  float64 // one-off seconds the first time this environment reaches a machine
	Share  bool    // may share its card although the submitter asked for a whole one
	AnyPin bool    // may run on machines the submitter did not name
	Check  bool    // counts only after a trial matched a known result
}

type Machine struct {
	ID, OS, Arch     string
	Cores            int
	Ram              float64
	OwnRam, PeakRam  float64 // the owner's own use, and its 24 h peak
	OwnCpu           float64
	Cards            int
	Platform         string
	CardRam          float64 // 0 = unified
	Speed            float64 // 1 = the machine the run time was measured on
	Join, Leave, Die float64 // seconds; 0 = there from the start, never leaves, never dies
}

type World struct {
	Name       string
	Machines   []Machine
	Jobs       []*Job
	Span       float64 // score waiting and idling up to here; 0 = until done
	Pinned     string  // project whose production and deadline work policy keeps on PinnedTo
	PinnedTo   string
	ShareSlow  float64                                         // each extra tenant of a shared card adds this share of run time
	Rate       float64                                         // MiB/s for files that must travel
	Loss       float64                                         // seconds before a silent machine's work may start again
	Stops      bool                                            // print every stop
	On         map[string]bool                                 // muscles, for those that are not forms: move, pause
	Unportable float64                                         // share of kinds of work whose rebuilt form never matches
	Bare       bool                                            // the planner gets only the readings workers send today
	Known      bool                                            // every kind of work has run before
	Checkins   bool                                            // workers hear and report only at check-ins
	Trace      func(float64, contract.Snapshot, contract.Plan) `json:"-"`
}

type run struct {
	j        *state
	m        int
	form     int
	granted  float64
	start    float64
	left     float64 // reference seconds still to do
	rate     float64
	att      *contract.RunningAttempt
	stopAt   float64 // when a stopped attempt is gone; 0 = not stopping
	cause    string
	cardOver bool
	paused   bool
	trial    bool
	unsent   bool // granted, but the worker has not checked in since
	setup    float64
	start0   contract.Start
	short    float64 // GiB it still wanted when memory ran out
	to       string
}

type state struct {
	*Job
	id      string
	n       int
	r       *run
	done    bool
	gone    bool
	readyAt float64
	left    float64
	first   float64 // first grant
	waited  float64
	view    contract.JobView
	tries   int
	arch    string // where a frozen program can carry on
	carry   string
	kept    bool // left counts work already done
}

type interval struct {
	m                     int
	from, start, to       float64
	cores                 float64
	devs                  []string
	outcome, cause, class string
}

type sim struct {
	w       *World
	pl      contract.Planner
	now     float64
	js      []*state
	live    []*state // arrived, not finished
	runs    []*run
	envs    []map[string]bool
	est     contract.Estimator
	usage   map[string]float64
	usedAt  float64
	log     []interval
	score   *Score
	last    contract.Plan
	clair   int // >0: ignore the planner and schedule with full knowledge
	stretch []*stretch
	heard   []heard
	serial  int
	shown   map[string]bool // form key -> a trial matched (true) or never will (false)
}

func forms(j *Job, on map[string]bool, slow, cold map[string]float64) {
	for _, t := range j.Targets {
		j.Forms = append(j.Forms, Form{Target: t, Slow: 1})
	}
	own := j.Targets[0][2]
	add := func(f Form) {
		for _, g := range j.Forms {
			if g.Target == f.Target && !f.Share && !f.AnyPin {
				return
			}
		}
		j.Forms = append(j.Forms, f)
	}
	// Sharing an Intel card is its own muscle: it has hardly ever really been
	// done, and one job's failure can reset the card under all of them.
	shares := func(platform string) bool {
		return on["share"] && platform != "xpu" || on["sharexpu"] && platform == "xpu"
	}
	if j.Whole {
		for i := range j.Forms {
			j.Forms[i].Share = shares(j.Forms[i].Target[2])
		}
	}
	if on["unpin"] && j.PinWhy != "architecture" && (len(j.Allowed)+len(j.Excluded) > 0 || j.Class == "production" || j.Class == "deadline") {
		for _, f := range slices.Clone(j.Forms) {
			if separateForms {
				f.Muscle, f.AnyPin = "away", true
				j.Forms = append(j.Forms, f)
				continue
			}
			for i := range j.Forms {
				j.Forms[i].AnyPin = true
			}
		}
	}
	kinds := [][3]string{{"linux", "amd64", "cpu"}, {"linux", "arm64", "cpu"}, {"darwin", "arm64", "cpu"}}
	if on["anycpu"] && own == "cpu" {
		for _, k := range kinds {
			add(Form{Target: k, Muscle: "anycpu", Slow: slow["anycpu"], Ready: cold["anycpu"], AnyPin: on["unpin"]})
		}
	}
	if on["guest"] && own == "cpu" && j.Targets[0][0] != "darwin" {
		add(Form{Target: kinds[2], Muscle: "guest", Slow: slow["guest"], Ready: cold["guest"], AnyPin: on["unpin"]})
	}
	if on["anygpu"] && own != "cpu" {
		for _, k := range [][3]string{{"linux", "amd64", "xpu"}, {"linux", "arm64", "cuda"}, {"darwin", "arm64", "metal"}} {
			if k[2] != own {
				add(Form{Target: k, Muscle: "anygpu", Slow: cmp.Or(slow[own+">"+k[2]], slow["anygpu"]), Ready: cold["anygpu"], Check: true, Share: shares(k[2]), AnyPin: on["unpin"]})
			}
		}
	}
}

func (m *Machine) fits(t [3]string) bool {
	return (t[0] == "" || t[0] == m.OS) && (t[1] == "" || t[1] == m.Arch) && (t[2] == "cpu" || t[2] == m.Platform)
}

func (s *sim) up(i int) bool { m := s.w.Machines[i]; return s.now >= m.Join && !s.gone(i) }
func (s *sim) gone(i int) bool {
	m := s.w.Machines[i]
	return m.Leave > 0 && s.now >= m.Leave || m.Die > 0 && s.now >= m.Die+s.w.Loss
}
func (s *sim) silent(i int) bool { d := s.w.Machines[i].Die; return d > 0 && s.now >= d }

func (s *sim) allowed(j *state, f *Form, mi int) bool {
	m := &s.w.Machines[mi]
	if !m.fits(f.Target) {
		return false
	}
	if f.AnyPin {
		return true // its data leaves with it, so neither the job's pin nor the project's policy binds
	}
	if j.Project == s.w.Pinned && (j.Class == "production" || j.Class == "deadline") && s.w.PinnedTo != m.ID {
		return false
	}
	return (len(j.Allowed) == 0 || slices.Contains(j.Allowed, m.ID)) && !slices.Contains(j.Excluded, m.ID)
}

// trueRam is what the form needs of a machine's memory: a card's share
// lives in RAM where memory is unified.
func (s *sim) trueRam(j *state, f *Form, mi int) (ram, card float64) {
	m := &s.w.Machines[mi]
	if f.Target[2] == "cpu" {
		return j.Ram, 0
	}
	if m.CardRam > 0 {
		return j.Ram, max(j.Card, 0.1)
	}
	if f.Muscle != "" {
		return j.Ram + j.Card, 0
	}
	return j.Ram, 0
}

type usage struct {
	cpu, ram float64
	dev      map[string]int
	whole    map[string]bool
	card     map[string]float64
	claimed  float64
}

func (s *sim) use(mi int) usage {
	m := &s.w.Machines[mi]
	u := usage{cpu: m.OwnCpu, ram: m.OwnRam, dev: map[string]int{}, whole: map[string]bool{}, card: map[string]float64{}}
	for _, r := range s.runs {
		if r.m != mi {
			continue
		}
		u.claimed += r.att.Cores
		f := &r.j.Forms[r.form]
		ram, card := s.trueRam(r.j, f, mi)
		if s.now >= r.start {
			if !r.paused {
				u.cpu += r.j.Cpu
			}
			u.ram += ram
		}
		for _, d := range r.att.Devices {
			u.dev[d]++
			u.whole[d] = u.whole[d] || r.att.Whole
			if s.now >= r.start {
				u.card[d] += card
			}
		}
	}
	return u
}

// rates sets every attempt's speed from the machine it is on: processors
// shared out when oversubscribed, cards slowed by extra tenants.
func (s *sim) rates() {
	for mi := range s.w.Machines {
		u := s.use(mi)
		m := &s.w.Machines[mi]
		squeeze := 1.0
		if u.cpu > float64(m.Cores) {
			squeeze = max(0.05, (float64(m.Cores)-m.OwnCpu)/(u.cpu-m.OwnCpu))
		}
		for _, r := range s.runs {
			if r.m != mi {
				continue
			}
			f := &r.j.Forms[r.form]
			r.rate = squeeze * m.Speed / f.Slow
			for _, d := range r.att.Devices {
				if f.Share && u.dev[d] > 1 {
					r.rate /= 1 + s.w.ShareSlow*float64(u.dev[d]-1)
				}
			}
			if s.silent(mi) || r.paused {
				r.rate = 0
			}
		}
	}
}

func (s *sim) begin() {
	s.usage, s.est, s.shown = map[string]float64{}, learn.BuildCommitted(nil, nil), map[string]bool{}
	s.envs = make([]map[string]bool, len(s.w.Machines))
	s.stretch = make([]*stretch, len(s.w.Machines))
	if s.w.Checkins {
		s.heard = make([]heard, len(s.w.Machines))
	}
	for i := range s.envs {
		s.envs[i] = map[string]bool{}
	}
	for i, j := range s.w.Jobs {
		st := &state{Job: j, id: jobID(i), left: j.Run, first: -1, readyAt: math.Inf(1)}
		v := contract.JobView{ID: st.id, Project: j.Project, Class: j.Class, Priority: j.Priority, State: contract.StateQueued, Queued: at(j.At),
			Work: contract.WorkKey(j.Work), MemoryWork: contract.WorkKey(j.MemWork), Group: j.Group, GroupLimit: j.Limit, Preemptible: j.Preemptible, Resumable: j.Resumable, Logs: true, Ready: true}
		for _, f := range j.Forms {
			x := contract.Variant{Target: contract.ExecutionTarget{OS: f.Target[0], Arch: f.Target[1], Platform: f.Target[2]}, CPUCores: int(max(1, math.Ceil(j.Cores))), MinCPUCores: int(j.MinCores)}
			if f.Target[2] == "cpu" {
				x.FirstRunHost = uint64(j.Mem * gib)
			} else {
				x.Cards, x.Exclusive = 1, j.Whole && !f.Share
				x.FirstRunDevice, x.FirstRunHost = uint64(j.Mem*gib), uint64(j.HostMem*gib)
			}
			seamVariant(j, &f, &x)
			v.Variants = append(v.Variants, x)
		}
		v.Entry = j.NameKey
		st.view = v
		s.js = append(s.js, st)
	}
	if s.w.Known {
		s.teach()
	}
}

func jobID(i int) string {
	const h = "0123456789abcdef"
	b := []byte("j00000")
	for k := 5; k > 0; k-- {
		b[k] = h[i&15]
		i >>= 4
	}
	return string(b)
}

// Run plays the world to the end.
func Run(w *World, clair int) *Score {
	s := &sim{w: w, pl: newPlanner(), clair: clair, score: &Score{Reasons: map[string]float64{}}}
	s.begin()
	arrival := 0
	order := slices.Clone(s.js)
	slices.SortStableFunc(order, func(a, b *state) int { return cmp.Compare(a.At, b.At) })
	left := len(s.js)
	idleSince := 0.0 // nothing running and nothing due: work no machine will ever take
	cap := 100_000 + 50*len(s.js)
	if s.w.Checkins { // a step per check-in, at most one a second on each machine
		cap += int(2*w.Span) * len(w.Machines)
	}
	for steps := 0; left > 0 && steps < cap; steps++ {
		beat := math.Inf(1)
		// arrivals
		for arrival < len(order) && order[arrival].At <= s.now {
			s.live = append(s.live, order[arrival])
			arrival++
		}
		// ends, stops, losses
		for _, r := range slices.Clone(s.runs) {
			if !slices.Contains(s.runs, r) {
				continue // a neighbour took it down a moment ago
			}
			switch {
			case s.gone(r.m):
				s.end(r, contract.OutcomeHostFault, "machine left")
			case s.silent(r.m):
			case r.stopAt > 0 && s.now >= r.stopAt:
				s.end(r, contract.OutcomePlanned, r.cause)
			case s.now >= r.start && r.left <= 1e-6 && r.trial:
				s.endTrial(r)
			case s.now >= r.start && r.left <= 1e-6:
				o := contract.OutcomeAccepted
				if r.j.Outcome == "failed" {
					o = contract.OutcomeJobFault
				}
				s.end(r, o, "")
				r.j.done = true
			}
		}
		s.squeezeOut()
		n := s.live[:0]
		for _, j := range s.live {
			if !j.done && j.Fin > 0 && (j.Outcome == "cancelled" || j.Outcome == "failed" && j.RanOn == "") && s.now >= j.Fin {
				if j.r != nil {
					s.end(j.r, contract.OutcomeCancelled, "withdrawn by its owner")
				}
				j.gone = true
			}
			if len(j.Dep) == 1 && j.Dep[0] < 0 {
				j.gone = true // its producer is not in the record
			}
			if j.done || j.gone {
				left--
				j.readyAt = min(j.readyAt, s.now)
				if j.done {
					s.score.Finish = s.now
					s.score.Done++
				}
				continue
			}
			n = append(n, j)
		}
		s.live = n
		if left == 0 {
			break
		}
		if s.w.Checkins {
			s.checkIns(func(t float64) { beat = min(beat, t) })
		}
		var waiting []*state
		for _, j := range s.live {
			if math.IsInf(j.readyAt, 1) && s.ready(j) {
				j.readyAt = s.now
				if j.Window {
					b := at(s.now + 600)
					j.view.StartBy = &b
				}
			}
			if s.waits(j) {
				waiting = append(waiting, j)
			}
		}
		if len(waiting) > 0 || slices.ContainsFunc(s.runs, func(r *run) bool { return r.stopAt == 0 }) {
			s.decide(waiting)
		}
		waiting = slices.DeleteFunc(waiting, func(j *state) bool { return j.r != nil })
		s.rates()
		// the next thing that happens
		next := math.Inf(1)
		see := func(t float64) {
			if t > s.now {
				next = min(next, t)
			}
		}
		if s.w.Checkins && len(s.runs)+len(waiting) > 0 { // otherwise nothing hangs on them
			see(beat)
			for mi := range s.heard {
				if s.up(mi) && !s.silent(mi) {
					see(s.heard[mi].next)
				}
			}
		}
		if s.w.Checkins {
			s.lookIn(see)
		}
		if arrival < len(order) {
			see(order[arrival].At)
		}
		for _, r := range s.runs {
			see(r.start)
			if r.stopAt > 0 {
				see(r.stopAt)
			}
			if r.rate > 0 {
				see(max(s.now, r.start) + r.left/r.rate + 1e-3)
			}
		}
		for _, j := range s.live {
			if j.Outcome == "cancelled" || j.RanOn == "" {
				see(j.Fin)
			}
			if j.Ready != nil {
				see(*j.Ready)
			}
			for _, h := range j.Hold {
				see(h[0])
				see(h[1])
			}
		}
		for _, m := range s.w.Machines {
			see(m.Join)
			see(m.Leave)
			see(m.Die)
			if m.Die > 0 {
				see(m.Die + s.w.Loss)
			}
		}
		if len(waiting) > 0 {
			see(s.now + 60)
		}
		if len(s.runs) > 0 || next < s.now+60 && !s.w.Checkins || len(waiting) == 0 {
			idleSince = s.now
		}
		if math.IsInf(next, 1) || s.now > idleSince+7200 {
			s.score.Stuck = left
			break
		}
		if s.w.Checkins {
			next = max(next, s.now+0.05)
			s.pass(next)
		} else {
			next = max(next, s.now+0.5)
		}
		s.account(waiting, next)
		for _, r := range s.runs {
			if a := max(s.now, r.start); next > a {
				r.left -= (next - a) * r.rate
			}
			s.usage[r.j.Project] += (next - s.now) * float64(max(1, len(r.att.Devices)))
		}
		for p := range s.usage {
			s.usage[p] *= math.Exp2(-(next - s.now) / 86400)
		}
		s.now = next
	}
	if left > 0 && s.score.Stuck == 0 { // out of steps with work left: going round in circles
		s.score.Stuck, s.score.Livelock = left, true
	}
	s.finish()
	return s.score
}

func (s *sim) ready(j *state) bool {
	for _, d := range j.Dep {
		if d >= 0 && !s.js[d].done {
			return false
		}
	}
	return len(j.Dep) > 0 || j.Ready == nil || s.now >= *j.Ready
}

func (s *sim) waits(j *state) bool {
	if j.r != nil || math.IsInf(j.readyAt, 1) {
		return false
	}
	for _, h := range j.Hold {
		if s.now >= h[0] && s.now < h[1] {
			return false
		}
	}
	return true
}

// squeezeOut kills on a machine or card whose true use has passed what is
// there: the attempt furthest over what it was granted, the newest on a tie.
func (s *sim) squeezeOut() {
	for mi := range s.w.Machines {
		for {
			u := s.use(mi)
			m := &s.w.Machines[mi]
			var bad *run
			worst := 0.0
			for _, r := range s.runs {
				if r.m != mi || s.now < r.start {
					continue
				}
				over := u.ram > m.Ram
				for _, d := range r.att.Devices {
					over = over || m.CardRam > 0 && u.card[d] > m.CardRam
				}
				ram, card := s.trueRam(r.j, &r.j.Forms[r.form], mi)
				past := ram - float64(r.att.Expected["ram"])/gib
				if len(r.att.Devices) > 0 && u.ram <= m.Ram {
					past = card - float64(r.att.Expected[r.att.Devices[0]])/gib
				}
				past = max(0, past)
				if over && (bad == nil || past > worst || past == worst && r.start > bad.start) {
					bad, worst = r, past
					bad.cardOver, bad.short = u.ram <= m.Ram, u.ram-m.Ram
					if bad.cardOver {
						bad.short = 0
						for _, d := range r.att.Devices {
							bad.short = max(bad.short, u.card[d]-m.CardRam)
						}
					}
				}
			}
			if bad == nil {
				break
			}
			if bad.trial {
				s.score.TrialKills++
			} else {
				s.score.Kills++
			}
			s.end(bad, contract.OutcomeJobFault, "memory ran out")
		}
	}
}

// shape names a kind of work in one derived form: what a trial proves.
func (s *sim) shape(j *state, fi int) string {
	f := &j.Forms[fi]
	return j.Work + "/" + strings.Join(f.Target[:], "/")
}

func (s *sim) endTrial(r *run) {
	s.runs = slices.DeleteFunc(s.runs, func(x *run) bool { return x == r })
	k := s.shape(r.j, r.form)
	h := fnv.New32a()
	h.Write([]byte(k))
	s.shown[k] = float64(h.Sum32()%1000)/1000 >= s.w.Unportable
	s.score.Trials++
	s.score.TrialHours += (s.now - r.granted) / 3600
	s.learn(r, contract.OutcomeAccepted, false)
}

const neighbour = "a neighbour reset its card"

func (s *sim) end(r *run, o contract.Outcome, cause string) {
	if o == contract.OutcomeJobFault && s.w.Machines[r.m].Platform == "xpu" && cause != neighbour {
		for _, d := range r.att.Devices { // the card resets under everyone on it
			for _, x := range slices.Clone(s.runs) {
				if x != r && x.m == r.m && s.now >= x.start && slices.Contains(x.att.Devices, d) {
					s.score.Resets++
					s.end(x, contract.OutcomeJobFault, neighbour)
				}
			}
		}
	}
	if r.trial {
		s.runs = slices.DeleteFunc(s.runs, func(x *run) bool { return x == r })
		s.score.TrialHours += (s.now - r.granted) / 3600
		if cause == "memory ran out" {
			s.learn(r, o, true)
		}
		return
	}
	j := r.j
	s.runs = slices.DeleteFunc(s.runs, func(x *run) bool { return x == r })
	j.r, j.view.Running, j.view.State = nil, nil, contract.StateQueued
	s.log = append(s.log, interval{r.m, r.granted, r.start, s.now, r.att.Cores, r.att.Devices, string(o), cause, j.Class})
	lost := o != contract.OutcomeAccepted && cause != "" && cause != "withdrawn by its owner"
	j.arch, j.carry = "", r.to
	if lost && o == contract.OutcomePlanned && r.left < j.Run && (j.Resumable || s.frozen(r)) {
		j.left, j.kept = r.left, true
		if !j.Resumable {
			j.arch = s.w.Machines[r.m].Arch
		}
		s.score.Moved++
		s.score.MovedHours += (j.Run - r.left) / 3600
		lost = false
	} else if lost {
		j.kept = false
		s.score.Lost += (s.now - r.granted) / 3600
		j.left = j.Run
		s.score.LostWhy = addTo(s.score.LostWhy, cause, (s.now-r.granted)/3600)
	}
	s.learn(r, o, cause == "memory ran out")
}

// frozen: only Linux programs without a GPU have been shown to stop whole
// and carry on, and only on the same processor type.
func (s *sim) frozen(r *run) bool {
	return s.w.On["move"] && r.j.Forms[r.form].Target[2] == "cpu" && s.now > r.start
}

func (s *sim) learn(r *run, o contract.Outcome, killed bool) {
	j, m, f := r.j, &s.w.Machines[r.m], &r.j.Forms[r.form]
	ran := max(0, s.now-r.start)
	ob := contract.Observation{Job: j.id, Work: j.view.Work, MemoryWork: j.view.MemoryWork, Variant: contract.VariantKeyOn(j.view.Variants[r.form], s.kind(r.m)),
		Machine: m.ID, Platform: s.kind(r.m), Fingerprint: "fp", At: at(s.now), Outcome: o, Run: dur(ran), Setup: dur(r.start - r.granted), Prepared: f.Muscle == "",
		CPUCores: j.Cpu, Peaks: map[string]contract.PoolPeak{}}
	ram, card := s.trueRam(j, f, r.m)
	if killed { // it is seen only as far as it got, even when it died at once
		if r.cardOver {
			card = max(0, card-r.short)
		} else {
			ram = max(0, ram-r.short)
		}
	}
	if ran > 0 || killed {
		ob.Peaks["ram"] = contract.PoolPeak{Bytes: uint64(ram * gib), Expected: r.att.Expected["ram"], Clean: true, Killed: killed && !r.cardOver}
		if m.CardRam > 0 && len(r.att.Devices) > 0 {
			ob.Peaks["card"] = contract.PoolPeak{Bytes: uint64(card * gib), Expected: r.att.Expected[r.att.Devices[0]], Clean: true, Killed: killed && r.cardOver}
		}
	}
	ob.Stopped = ran > 0 && (o == contract.OutcomePlanned || o == contract.OutcomeCancelled) // its peak is a lower bound
	s.est.(interface {
		Fold([]contract.Observation, func(string) bool)
	}).Fold([]contract.Observation{ob}, nil)
}

func addTo(m map[string]float64, k string, v float64) map[string]float64 {
	if m == nil {
		m = map[string]float64{}
	}
	m[k] += v
	return m
}

func (s *sim) kind(mi int) contract.MachineKind {
	m := &s.w.Machines[mi]
	k := contract.MachineKind{OS: m.OS, Arch: m.Arch, Platforms: []string{"cpu"}, MemoryLayout: "unified"}
	if m.Platform != "" {
		k.Platforms = append(k.Platforms, m.Platform)
	}
	if m.OS == "linux" && (m.CardRam > 0 || m.Platform == "") {
		k.MemoryLayout = "discrete"
	}
	return k
}

func (s *sim) picture() contract.Snapshot {
	snap := contract.Snapshot{Now: at(s.now), Usage: map[string]float64{}}
	for k, v := range s.usage {
		snap.Usage[k] = v
	}
	for mi := range s.w.Machines {
		if !s.up(mi) {
			continue
		}
		m := &s.w.Machines[mi]
		u := s.use(mi)
		v := contract.MachineView{ID: m.ID, Role: "node", Fresh: !s.silent(mi), Silent: s.silent(mi), Lending: true, Allowance: 5 * time.Second,
			SetupPermits: max(1, int(min(float64(m.Cores), float64(m.Cores)-u.cpu))),
			Inventory:    contract.Inventory{Kind: s.kind(mi), LogicalCPUs: m.Cores, RAMBytes: uint64(m.Ram * gib), Chassis: "server", Fingerprint: "fp", Containment: "cgroup-v2", Sandbox: []string{"bwrap"}},
			Sample: contract.Sample{At: at(s.now), FreeCPUs: max(0, float64(m.Cores)-u.cpu),
				Pools: []contract.Pool{{Name: "ram", CapacityBytes: uint64(m.Ram * gib), FreeBytes: uint64(max(0, m.Ram-u.ram) * gib), ReserveBytes: uint64(m.Ram * gib / 16), OwnersPeakBytes: uint64(m.PeakRam * gib)}},
				Disk:  []contract.DiskVolume{{ID: "root", TotalBytes: 1000 << 30, FreeBytes: 500 << 30, RoomBytes: 460 << 30, LentBytes: 960 << 30}}}}
		for c := range m.Cards {
			d := contract.Device{ID: m.Platform + ":" + string(rune('0'+c)), Platform: m.Platform, MemoryBytes: uint64(m.CardRam * gib)}
			if m.CardRam == 0 {
				d.Unified, d.MemoryBytes = true, v.Inventory.RAMBytes
			} else {
				v.Sample.Pools = append(v.Sample.Pools, contract.Pool{Name: d.ID, CapacityBytes: d.MemoryBytes, FreeBytes: uint64(max(0, m.CardRam-u.card[d.ID]) * gib)})
			}
			v.Inventory.Devices = append(v.Inventory.Devices, d)
		}
		for _, r := range s.runs {
			if r.m != mi {
				continue
			}
			a := *r.att
			a.Launching = s.now < r.start
			foot := map[string]uint64{"ram": 0}
			ram, card := s.trueRam(r.j, &r.j.Forms[r.form], mi)
			if !a.Launching {
				a.StartedAt = at(r.start)
				foot["ram"] = uint64(ram * gib)
			}
			for _, d := range a.Devices {
				if m.CardRam > 0 {
					foot[d] = 0
					if !a.Launching {
						foot[d] = uint64(card * gib)
					}
				}
			}
			seamAttempt(s, r, &a)
			v.Running = append(v.Running, a)
			v.Sample.Attempts = append(v.Sample.Attempts, contract.AttemptReading{Ref: a.Ref, Footprint: foot, HighWater: foot, Clean: true, CPUSeconds: r.j.Cpu * max(0, s.now-r.start)})
			if !r.trial {
				ra := a
				r.j.view.Running = &ra
			}
		}
		seamMachine(s, mi, u, &v)
		if s.w.Checkins || s.w.Bare {
			seamBare(&v)
		}
		if s.w.Checkins {
			s.asHeard(mi, &v)
		}
		snap.Machines = append(snap.Machines, v)
	}
	return snap
}

// fill adds every live job to snap, with what is known of it on each machine.
func (s *sim) fill(snap *contract.Snapshot) {
	for _, j := range s.live {
		if j.r == nil && math.IsInf(j.readyAt, 1) || j.r == nil && !s.waits(j) {
			continue
		}
		v := j.view
		v.Allowed = j.Allowed
		if len(v.Allowed) == 0 {
			v.Allowed = nil
		}
		if j.Forms[0].AnyPin {
			v.Allowed = nil
		} else if j.Project == s.w.Pinned && (j.Class == "production" || j.Class == "deadline") {
			v.Allowed = []string{s.w.PinnedTo}
		}
		if !j.Forms[0].AnyPin {
			v.Excluded = j.Excluded
		}
		v.Estimates = map[contract.RouteKey]contract.Estimate{}
		for i, x := range v.Variants {
			for k := range snap.Machines {
				if m := snap.Machines[k]; x.Target.Matches(m.Inventory.Kind) {
					e := s.est.Estimate(contract.EstimateInput{Job: j.id, Work: v.Work, MemoryWork: v.MemoryWork}, x, m)
					if f := &j.Forms[i]; f.Muscle != "" && e.Duration == contract.Unknown {
						// what the learner knows of the job's own form, at this form's first guess
						if o := s.anywhere(j, snap.Machines); o != contract.Unknown {
							e.Duration, e.Spread, e.Samples = dur(o.Seconds()*f.Slow), dur(o.Seconds()*f.Slow), 1
						}
						e.Setup = dur(f.Ready)
					}
					seamEstimate(s, j, i, &e)
					v.Estimates[contract.RouteKey{Variant: i, Machine: m.ID}] = e
				}
			}
		}
		seamJob(j, &v)
		snap.Jobs = append(snap.Jobs, v)
	}
}

func (s *sim) decide(waiting []*state) {
	if s.clair > 0 {
		s.omniscient(waiting)
		return
	}
	snap := s.picture()
	s.fill(&snap)
	t := time.Now()
	p := s.pl.Plan(snap)
	s.score.plan(time.Since(t))
	s.last = p
	if s.w.Trace != nil {
		s.w.Trace(s.now, snap, p)
	}
	for _, j := range s.live {
		j.view.Opening = p.Openings[j.id]
	}
	for _, st := range p.Starts {
		s.launch(s.byID(st.Job), st, false)
	}
	for _, sp := range p.Stops {
		i := slices.IndexFunc(s.runs, func(r *run) bool { return r.att.Ref == sp.Ref })
		if i < 0 || s.runs[i].stopAt > 0 {
			continue
		}
		r := s.runs[i]
		j := r.j
		grace := 10.0
		if j.Resumable {
			grace = 30
		}
		r.stopAt, r.cause = s.now+grace, "stopped: "+string(sp.Cause)
		r.att.Stopping, r.att.StopAt, r.att.ReleaseBy = true, at(s.now), at(r.stopAt+5)
		if r.trial {
			s.score.TrialStops++
			continue
		}
		s.score.Stops++
		if s.w.Stops {
			fmt.Printf("%.3f h stop %s after %.0f s (%s %s) for %s cause %s\n", s.now/3600, sp.Ref.Job, s.now-r.granted, j.Class, j.Priority, sp.For, sp.Cause)
		}
		j.view.YieldTo = ""
		if sp.Cause == contract.StopYield {
			j.view.YieldTo = sp.For // until its next grant, as the queue records it
		}
		j.view.State = contract.StateStopping
		seamStop(s, sp, r)
	}
	seamPlan(s, p)
}

func (s *sim) anywhere(j *state, ms []contract.MachineView) time.Duration {
	for i, f := range j.Forms {
		if f.Muscle != "" {
			continue
		}
		for _, m := range ms {
			if j.view.Variants[i].Target.Matches(m.Inventory.Kind) {
				if e := s.est.Estimate(contract.EstimateInput{Job: j.id, Work: j.view.Work, MemoryWork: j.view.MemoryWork}, j.view.Variants[i], m); e.Duration != contract.Unknown {
					return e.Duration
				}
			}
		}
	}
	return contract.Unknown
}

func (s *sim) byID(id string) *state {
	for _, j := range s.live {
		if j.id == id {
			return j
		}
	}
	return nil
}

// launch refuses what a worker would: work already running, a machine that
// isn't there, a form that cannot run there, a card held whole.
func (s *sim) refuse(why string) {
	s.score.Refused++
	s.score.RefusedWhy = addTo(s.score.RefusedWhy, why, 1)
}

func (s *sim) launch(j *state, st contract.Start, trial bool) bool {
	mi := slices.IndexFunc(s.w.Machines, func(m Machine) bool { return m.ID == st.Machine })
	if j == nil || j.r != nil && !trial || mi < 0 || !s.up(mi) || s.silent(mi) || st.Variant >= len(j.Forms) || !s.allowed(j, &j.Forms[st.Variant], mi) {
		s.refuse("not there, not waiting or not allowed")
		return false
	}
	f := &j.Forms[st.Variant]
	u := s.use(mi)
	for _, d := range st.Devices {
		if u.whole[d] || st.Whole && u.dev[d] > 0 {
			s.refuse("card held whole")
			return false
		}
	}
	if f.Target[2] != "cpu" && len(st.Devices) == 0 {
		s.refuse("GPU form without a card")
		return false
	}
	if ok, tried := s.shown[s.shape(j, st.Variant)]; f.Check && separateForms && !trial && !(ok && tried) {
		s.refuse("form not shown yet")
		return false // nobody has seen this form give the right answer
	}
	if s.limited(j) && !trial {
		s.refuse("over the submitter's limit")
		return false
	}
	setup := max(1, j.Setup)
	if m := &s.w.Machines[mi]; m.ID != j.RanOn && !s.envs[mi][j.EnvKey] {
		setup += f.Ready + j.Staged*1024/s.w.Rate
	}
	s.envs[mi][j.EnvKey] = true
	if trial {
		s.serial++
		r := &run{j: j, m: mi, form: st.Variant, granted: s.now, start: s.now + setup, left: j.Run, trial: true}
		s.unsend(r, st)
		r.att = &contract.RunningAttempt{Ref: contract.AttemptRef{Job: j.id, Attempt: 1000 + s.serial}, Variant: st.Variant, Machine: st.Machine, Devices: st.Devices,
			Whole: st.Whole, Cores: st.Cores, Expected: st.Expected, StartedAt: at(s.now), Launching: true, Class: j.Class}
		seamStart(st, r.att)
		s.runs = append(s.runs, r)
		return true
	}
	if j.kept && j.arch != "" && (j.arch != s.w.Machines[mi].Arch || f.Target[2] != "cpu") {
		// a frozen program can't change processor type: it starts over
		s.score.Lost += (j.Run - j.left) / 3600
		s.score.LostWhy = addTo(s.score.LostWhy, "frozen, then started over", (j.Run-j.left)/3600)
		j.left, j.kept = j.Run, false
	}
	if j.kept && j.arch != "" {
		setup = 2 + 14*j.Ram // measured tonight: 1 GiB in 14 s, 2 GiB in 29 s
	}
	j.tries++
	r := &run{j: j, m: mi, form: st.Variant, granted: s.now, start: s.now + setup, left: j.left}
	s.unsend(r, st)
	r.att = &contract.RunningAttempt{Ref: contract.AttemptRef{Job: j.id, Attempt: j.tries}, Variant: st.Variant, Machine: st.Machine, Devices: st.Devices, Whole: st.Whole,
		Cores: st.Cores, Expected: st.Expected, StartedAt: at(s.now), Launching: true, Resumable: j.Resumable, Backfill: st.Backfill, Class: j.Class}
	seamStart(st, r.att)
	j.carry = ""
	j.r, j.view.State, j.view.Running = r, contract.StateRunning, r.att
	j.view.YieldTo = ""
	if j.first < 0 {
		j.first = s.now
	}
	s.runs = append(s.runs, r)
	return true
}

// limited: its submitter asked for no more of these at once.
func (s *sim) limited(j *state) bool {
	if j.Limit == 0 {
		return false
	}
	n := 0
	for _, r := range s.runs {
		if r.j.Group == j.Group && !r.trial {
			n++
		}
	}
	return n >= j.Limit
}

// omniscient is the yardstick: it knows every true size and run time, and
// starts the best remaining job wherever it finishes first.
func (s *sim) omniscient(waiting []*state) {
	key := func(j *state) (int, float64) {
		t := contract.JobTier(j.Class, j.Priority)
		switch s.clair {
		case 1: // shortest first inside a tier
			return t, j.left
		case 2: // longest first
			return t, -j.left
		case 3: // shortest, ignoring tiers below production
			if j.Class == "production" {
				return 0, j.left
			}
			return 1, j.left
		case 4: // fewest places first
			n := 0
			for mi := range s.w.Machines {
				if slices.ContainsFunc(j.Forms, func(f Form) bool { return s.allowed(j, &f, mi) }) {
					n++
				}
			}
			return n, j.left
		}
		return 0, j.At
	}
	w := slices.Clone(waiting)
	slices.SortStableFunc(w, func(a, b *state) int {
		x, y := key(a)
		p, q := key(b)
		return cmp.Or(cmp.Compare(x, p), cmp.Compare(y, q), strings.Compare(a.id, b.id))
	})
	for _, j := range w {
		best, bt := contract.Start{}, math.Inf(1)
		for mi := range s.w.Machines {
			for fi := range j.Forms {
				if st, ok := s.room(j, fi, mi); ok {
					t := j.left*j.Forms[fi].Slow/s.w.Machines[mi].Speed + rand.New(rand.NewPCG(1, uint64(mi))).Float64()*1e-3
					if !s.envs[mi][j.EnvKey] && s.w.Machines[mi].ID != j.RanOn {
						t += j.Forms[fi].Ready + j.Staged*1024/s.w.Rate
					}
					if t < bt {
						best, bt = st, t
					}
				}
			}
		}
		if !math.IsInf(bt, 1) {
			s.launch(j, best, false)
		}
	}
}

// room says whether the job truly fits on the machine right now.
func (s *sim) room(j *state, fi, mi int) (contract.Start, bool) {
	f := &j.Forms[fi]
	m := &s.w.Machines[mi]
	if !s.up(mi) || s.silent(mi) || !s.allowed(j, f, mi) || s.limited(j) || m.Leave > 0 && s.clair > 0 && s.now+j.left > m.Leave {
		return contract.Start{}, false
	}
	u := s.use(mi)
	pend := 0.0
	for _, r := range s.runs { // starting work has claimed its room although it uses none yet
		if r.m == mi && s.now < r.start {
			ram, card := s.trueRam(r.j, &r.j.Forms[r.form], mi)
			u.ram, pend = u.ram+ram, pend+r.j.Cpu
			for _, d := range r.att.Devices {
				u.card[d] += card
			}
		}
	}
	ram, card := s.trueRam(j, f, mi)
	need := min(j.Cpu, float64(m.Cores)-m.OwnCpu)
	if u.cpu+pend+need > float64(m.Cores)+1e-9 || u.ram+ram > m.Ram*15/16 {
		return contract.Start{}, false
	}
	st := contract.Start{Job: j.id, Machine: m.ID, Variant: fi, Cores: max(1, math.Ceil(need)), Expected: map[string]uint64{"ram": uint64(ram * gib)}, Whole: j.Whole && !f.Share}
	if f.Target[2] == "cpu" {
		return st, true
	}
	for c := range m.Cards {
		d := m.Platform + ":" + string(rune('0'+c))
		if u.whole[d] || st.Whole && u.dev[d] > 0 || m.CardRam > 0 && u.card[d]+card > m.CardRam {
			continue
		}
		if st.Devices == nil || u.dev[d] < u.dev[st.Devices[0]] {
			st.Devices = []string{d}
		}
	}
	if st.Devices == nil {
		return st, false
	}
	if m.CardRam > 0 {
		st.Expected[st.Devices[0]] = uint64(card * gib)
	}
	return st, true
}

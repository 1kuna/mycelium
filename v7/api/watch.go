package api

import (
	"bytes"
	"cmp"
	"compress/gzip"
	"crypto/sha256"
	_ "embed"
	"encoding/json"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/planrecord"
)

// Watch is what the watch page draws from. The queue leaves each finished
// plan here, with the snapshot it was made from: one pointer, written under
// the queue's lock and read without it. A picture is built only when someone
// asks for it, once per plan however many people are watching.
type Watch struct {
	Recorder *planrecord.Recorder // optional, set before the queue opens

	last  atomic.Pointer[seen]
	noted atomic.Int64 // when the notebook last looked, in Unix nanoseconds

	mu       sync.Mutex
	history  []moment
	notes    []*note
	machines map[string]*glimpse
	followed []contract.Observation // last snapshot the notes have been told of
	batchLen int
	batch    *batch
	built    *seen
	tag      string
	plain    []byte
	zipped   []byte

	batchLast *contract.Observation
}

type seen struct {
	snap contract.Snapshot
	plan contract.Plan
	runs []contract.Observation // finished attempts in row order, with old rows removed by retention
}

const (
	watchHistory = time.Hour
	watchMoment  = 5 * time.Second // the notebook's spacing: an hour is 720 rows
	watchNotes   = 24
	watchRows    = 160 // jobs drawn one by one on one computer; more are counted
	watchNext    = 40  // waiting jobs named one by one
	watchToday   = 24 * time.Hour
)

// See keeps the newest plan. It runs under the queue's lock, so it only
// stores a pointer, and at most once a second starts the notebook beside it.
func (w *Watch) See(snap contract.Snapshot, plan contract.Plan, runs []contract.Observation) {
	if w.Recorder != nil {
		w.Recorder.Offer(snap, plan)
	}
	w.last.Store(&seen{snap, plan, slices.Clip(runs)})
	now, before := snap.Now.UnixNano(), w.noted.Load()
	if (now < before || now-before >= int64(time.Second)) && w.noted.CompareAndSwap(before, now) {
		go w.note()
	}
}

// ---- the notebook ------------------------------------------------------------

// moment is the whole at one time. The page draws the last hour from these.
type moment struct {
	At        int64    `json:"t"` // Unix seconds
	Computers int      `json:"n"`
	Cores     float64  `json:"cores"`
	Used      *float64 `json:"used"`
	Running   int      `json:"running"`
	Waiting   int      `json:"waiting"`
}

// note is one computer coming or going, and what became of its work.
type note struct {
	ID      int       `json:"id"`
	At      time.Time `json:"at"`
	Kind    string    `json:"kind"` // joined | left | quiet | back
	Machine string    `json:"machine"`
	Name    string    `json:"name"`
	Cores   int       `json:"cores,omitempty"`
	Jobs    int       `json:"jobs,omitempty"` // running there when it went
	Moved   int       `json:"moved"`          // of those, finished since or running on another computer

	jobs map[string]bool // job -> seen elsewhere since
}

type glimpse struct {
	name  string
	state string
	cores int
	met   bool     // it has been here before
	jobs  []string // last seen running there
}

func (w *Watch) note() {
	w.mu.Lock()
	defer w.mu.Unlock()
	s := w.last.Load()
	now := s.snap.Now
	names := watchNames(s.snap.Machines)
	first := w.machines == nil
	if first {
		w.machines = map[string]*glimpse{}
	}
	add := func(kind, id string, g *glimpse, jobs []string) {
		n := &note{At: now, Kind: kind, Machine: id, Name: g.name, Cores: g.cores, Jobs: len(jobs), jobs: map[string]bool{}}
		if len(w.notes) > 0 {
			n.ID = w.notes[len(w.notes)-1].ID + 1
		}
		for _, j := range jobs {
			n.jobs[j] = false
		}
		w.notes = append(w.notes, n)
		if len(w.notes) > watchNotes {
			w.notes = slices.Delete(w.notes, 0, len(w.notes)-watchNotes)
		}
	}
	here := map[string]string{} // job -> the present computer it runs on
	starting := watchStarting(s.plan)
	present := map[string]bool{}
	m := moment{At: now.Unix()}
	var used float64
	measured := true
	for i := range s.snap.Machines {
		mv := &s.snap.Machines[i]
		state := watchState(mv)
		g := w.machines[mv.ID]
		if g == nil {
			g = &glimpse{}
			w.machines[mv.ID] = g
		}
		present[mv.ID] = true
		was := g.state
		g.name, g.state, g.cores = names[mv.ID], state, mv.Inventory.LogicalCPUs
		gone := state == "quiet" || state == "leaving"
		switch {
		case first:
		case gone && was != "quiet" && was != "leaving" && g.met:
			add(map[string]string{"quiet": "quiet", "leaving": "left"}[state], mv.ID, g, g.jobs)
		case state == "here" && !g.met:
			add("joined", mv.ID, g, nil)
		case state == "here" && was == "quiet":
			add("back", mv.ID, g, nil)
		}
		g.met = g.met || state == "here"
		if gone {
			continue
		}
		g.jobs = g.jobs[:0:0]
		for _, a := range mv.Running {
			if a.Inactive || a.Exited || a.Launching {
				continue
			}
			g.jobs = append(g.jobs, a.Ref.Job)
			if !a.Stopping {
				here[a.Ref.Job] = mv.ID
			}
		}
		if state == "here" {
			m.Computers++
			m.Cores += float64(g.cores)
			if mv.Sample.At.IsZero() {
				measured = false
			} else {
				used += coresUsed(mv)
			}
		}
		m.Running += len(g.jobs)
	}
	for id, g := range w.machines {
		if !present[id] {
			if g.state == "here" || g.state == "resting" {
				add("left", id, g, g.jobs)
			}
			delete(w.machines, id)
		}
	}
	for i := range s.snap.Jobs {
		if watchWaits(&s.snap.Jobs[i], starting) {
			m.Waiting++
		}
	}
	if measured {
		m.Used = &used
	}
	w.follow(s, here, now)
	if n := len(w.history); n > 0 && m.At < w.history[n-1].At {
		w.history = nil
	}
	if n := len(w.history); n == 0 || m.At-w.history[n-1].At >= int64(watchMoment/time.Second) {
		w.history = append(w.history, m)
	}
	if n := slices.IndexFunc(w.history, func(o moment) bool { return o.At > m.At-int64(watchHistory/time.Second) }); n > 0 {
		w.history = slices.Clone(w.history[n:])
	}
}

// follow counts the jobs of a computer that went which have since run on
// another one, or finished. It only counts runs added since the previous look.
func (w *Watch) follow(s *seen, here map[string]string, now time.Time) {
	fresh := newWatchRuns(w.followed, s.runs)
	w.followed = s.runs
	for _, n := range w.notes {
		if n.Moved == n.Jobs || now.Sub(n.At) > watchHistory {
			continue
		}
		for i := range fresh {
			if o := &fresh[i]; o.Outcome == contract.OutcomeAccepted {
				if counted, ours := n.jobs[o.Job]; ours && !counted {
					n.jobs[o.Job] = true
					n.Moved++
				}
			}
		}
		for j, counted := range n.jobs {
			if on := here[j]; !counted && on != "" && on != n.Machine {
				n.jobs[j] = true
				n.Moved++
			}
		}
	}
}

// Observation retention can remove rows from anywhere in the previous
// snapshot, but new rows are always appended after the ones retained.
func newWatchRuns(previous, current []contract.Observation) []contract.Observation {
	if len(previous) == 0 {
		return current
	}
	type runKey struct {
		job, machine string
		at           time.Time
		outcome      contract.Outcome
	}
	key := func(o *contract.Observation) runKey {
		return runKey{o.Job, o.Machine, o.At, o.Outcome}
	}
	last := len(previous) - 1
	if last < len(current) && key(&previous[last]) == key(&current[last]) {
		return current[last+1:]
	}
	known := make(map[runKey]bool, len(previous))
	for i := range previous {
		known[key(&previous[i])] = true
	}
	for i := len(current) - 1; i >= 0; i-- {
		if known[key(&current[i])] {
			return current[i+1:]
		}
	}
	return current
}

// ---- the picture --------------------------------------------------------------

type picture struct {
	At       time.Time        `json:"at"`
	Machines []watchedMachine `json:"machines"`
	Waiting  watchedWaiting   `json:"waiting"`
	Done     *watchedDone     `json:"done,omitempty"` // nil where this queue keeps no record of finished runs
	Notes    []*note          `json:"notes"`
	History  []moment         `json:"history"`
}

type watchedMachine struct {
	ID       string       `json:"id"`
	Name     string       `json:"name"`
	OS       string       `json:"os"`
	State    string       `json:"state"` // here | leaving | quiet | resting | off
	Seen     *time.Time   `json:"seen,omitempty"`
	Cores    int          `json:"cores"`
	Used     *float64     `json:"used,omitempty"` // cores busy, by everything on it
	Memory   uint64       `json:"memory"`
	MemUsed  *uint64      `json:"memory_used,omitempty"`
	Graphics []watchedGPU `json:"graphics,omitempty"`
	Running  int          `json:"running"`
	Jobs     []watchedJob `json:"jobs"`
}

type watchedGPU struct {
	Kind    string   `json:"kind"`
	Busy    *float64 `json:"busy,omitempty"` // 0 to 1; absent where nothing measures it
	Memory  uint64   `json:"memory,omitempty"`
	MemUsed *uint64  `json:"memory_used,omitempty"`
}

type watchedJob struct {
	ID    string    `json:"id"`
	Name  string    `json:"name"`
	Phase string    `json:"phase,omitempty"` // starting | paused | stopping | lost; empty: running
	Since time.Time `json:"since"`
	To    string    `json:"to,omitempty"` // the computer it is being carried to
}

type watchedWaiting struct {
	Total   int             `json:"total"`
	Paused  int             `json:"paused,omitempty"`
	Why     []watchedWhy    `json:"why"`
	Next    []watchedNext   `json:"next"` // in the order they will be placed
	Actions []watchedAction `json:"actions,omitempty"`
}

type watchedAction struct {
	Job  string `json:"job"`
	Next string `json:"next"`
}

type watchedWhy struct {
	Text  string `json:"text"`
	Count int    `json:"count"`
}

type watchedNext struct {
	ID    string    `json:"id"`
	Name  string    `json:"name"`
	Why   string    `json:"why"`
	Since time.Time `json:"since"`
}

type watchedDone struct {
	Today   int            `json:"today"`
	Seconds float64        `json:"seconds"` // measured run time of those, added up
	By      map[string]int `json:"by"`      // computer -> how many of them
	Recent  []watchedRun   `json:"recent"`  // newest first
	Batch   *batch         `json:"batch,omitempty"`
}

type watchedRun struct {
	ID      string    `json:"id"`
	Name    string    `json:"name"`
	Machine string    `json:"machine"`
	Seconds float64   `json:"seconds"`
	At      time.Time `json:"at"`
}

func draw(s *seen) picture {
	now := s.snap.Now
	p := picture{At: now, Machines: []watchedMachine{}, Notes: []*note{}, History: []moment{}}
	names := watchNames(s.snap.Machines)
	jobs := make(map[string]*contract.JobView, len(s.snap.Jobs))
	for i := range s.snap.Jobs {
		jobs[s.snap.Jobs[i].ID] = &s.snap.Jobs[i]
	}
	placed := map[string][]contract.Start{}
	for _, st := range s.plan.Starts {
		placed[st.Machine] = append(placed[st.Machine], st)
	}
	for i := range s.snap.Machines {
		p.Machines = append(p.Machines, drawMachine(&s.snap.Machines[i], now, names, jobs, placed))
	}
	slices.SortFunc(p.Machines, func(a, b watchedMachine) int { return strings.Compare(a.ID, b.ID) })
	p.Waiting = drawWaiting(s, jobs, watchStarting(s.plan), names)
	return p
}

func drawMachine(m *contract.MachineView, now time.Time, names map[string]string, jobs map[string]*contract.JobView, placed map[string][]contract.Start) watchedMachine {
	out := watchedMachine{ID: m.ID, Name: names[m.ID], OS: m.Inventory.Kind.OS, Cores: m.Inventory.LogicalCPUs, Memory: m.Inventory.RAMBytes, Jobs: []watchedJob{}}
	out.State = watchState(m)
	if at := m.LastSeen; !at.IsZero() {
		out.Seen = &at
	}
	live := out.State != "quiet" && !m.Sample.At.IsZero()
	pools := map[string]contract.Pool{}
	for _, pool := range m.Sample.Pools {
		pools[pool.Name] = pool
	}
	taken := func(name string, capacity uint64) *uint64 {
		pool, ok := pools[name]
		if !live || m.Sample.MemoryStale || !ok || pool.CapacityBytes == 0 || capacity == 0 {
			return nil
		}
		used := capacity - min(pool.FreeBytes, capacity)
		return &used
	}
	if live {
		used := coresUsed(m)
		out.Used = &used
	}
	out.MemUsed = taken("ram", out.Memory)
	for _, d := range m.Inventory.Devices {
		g := watchedGPU{Kind: d.Platform}
		if !d.Unified {
			g.Memory, g.MemUsed = d.MemoryBytes, taken(d.ID, d.MemoryBytes)
		}
		for _, sense := range m.Sample.Devices {
			if live && sense.ID == d.ID {
				g.Busy = sense.Busy
			}
		}
		out.Graphics = append(out.Graphics, g)
	}
	row := func(id, phase, to string, since time.Time) {
		out.Running++
		out.Jobs = append(out.Jobs, watchedJob{ID: id, Name: watchName(jobs[id]), Phase: phase, To: to, Since: since})
	}
	for _, a := range m.Running {
		phase := ""
		switch {
		case a.Exited || a.Inactive:
			continue // it finished here or may run elsewhere now; only its paperwork is left
		case out.State == "quiet":
			phase = "lost"
		case a.Stopping:
			phase = "stopping"
		case a.Launching:
			phase = "starting"
		case a.Paused:
			phase = "paused"
		}
		row(a.Ref.Job, phase, a.StopTo, a.StartedAt)
	}
	for _, st := range placed[m.ID] { // granted by this very plan
		row(st.Job, "starting", "", now)
	}
	// Oldest first, so the ones drawn stay the same as newer ones come.
	slices.SortFunc(out.Jobs, func(a, b watchedJob) int { return cmp.Or(a.Since.Compare(b.Since), strings.Compare(a.ID, b.ID)) })
	out.Jobs = out.Jobs[:min(len(out.Jobs), watchRows)]
	return out
}

func watchStarting(plan contract.Plan) map[string]bool {
	starting := make(map[string]bool, len(plan.Starts))
	for _, start := range plan.Starts {
		starting[start.Job] = true
	}
	return starting
}

func watchWaits(j *contract.JobView, starting map[string]bool) bool {
	return j != nil && j.State == contract.StateQueued && j.Running == nil && !starting[j.ID]
}

func drawWaiting(s *seen, jobs map[string]*contract.JobView, starting map[string]bool, names map[string]string) watchedWaiting {
	out := watchedWaiting{Why: []watchedWhy{}, Next: []watchedNext{}}
	count := map[string]int{}
	recordAction := func(j *contract.JobView, r contract.Reason) {
		if len(out.Actions) < watchNext && r.Next != "" && (r.Owner == contract.OwnerYou || r.Owner == contract.OwnerOperator) {
			out.Actions = append(out.Actions, watchedAction{Job: j.ID, Next: r.Next})
		}
	}
	why := func(j *contract.JobView) string {
		if len(s.snap.Machines) == 0 {
			return "no computer has joined yet"
		}
		r, ok := s.plan.Reasons[j.ID]
		if !ok && j.Reason != nil {
			r = *j.Reason
		}
		if host := onlyHost(j); names[host] != "" && (r.Code == contract.ReasonWaitingForRoom || r.Code == contract.ReasonBehindHigher) {
			return "it's tied to " + names[host] + ", which is full"
		}
		return plainReason(r, names)
	}
	for i := range s.snap.Jobs {
		switch j := &s.snap.Jobs[i]; {
		case j.State == contract.StatePaused:
			out.Paused++
			if j.Reason != nil {
				recordAction(j, *j.Reason)
			}
		case watchWaits(j, starting):
			out.Total++
			count[why(j)]++
			if r, ok := s.plan.Reasons[j.ID]; ok {
				recordAction(j, r)
			} else if j.Reason != nil {
				recordAction(j, *j.Reason)
			}
		}
	}
	for text, n := range count {
		out.Why = append(out.Why, watchedWhy{text, n})
	}
	slices.SortFunc(out.Why, func(a, b watchedWhy) int { return cmp.Or(b.Count-a.Count, strings.Compare(a.Text, b.Text)) })
	for _, id := range s.plan.Ranked {
		if j := jobs[id]; watchWaits(j, starting) {
			if out.Next = append(out.Next, watchedNext{j.ID, watchName(j), why(j), j.Queued}); len(out.Next) == watchNext {
				break
			}
		}
	}
	return out
}

// onlyHost is the one computer a job's sender allows, or "".
func onlyHost(j *contract.JobView) string {
	if j.PinHost == "" && len(j.Allowed) == 1 {
		return j.Allowed[0]
	}
	return j.PinHost
}

func drawDone(s *seen, b *batch) *watchedDone {
	out := &watchedDone{By: map[string]int{}, Recent: []watchedRun{}, Batch: b}
	for i := len(s.runs) - 1; i >= 0; i-- {
		o := &s.runs[i]
		if age := s.snap.Now.Sub(o.At); age < 0 || age > watchToday { // rows are in report order, not finish order
			continue
		}
		if o.Outcome != contract.OutcomeAccepted || o.Job == "" {
			continue
		}
		out.Today++
		out.Seconds += o.Run.Seconds()
		out.By[o.Machine]++
		if len(out.Recent) < 12 || len(out.Recent) < 400 && s.snap.Now.Sub(o.At) < 10*time.Second {
			out.Recent = append(out.Recent, watchedRun{o.Job, runName(o), o.Machine, o.Run.Seconds(), o.At})
		}
	}
	return out
}

// batch compares the largest recent run of alike jobs that several computers shared
// with the best of those computers doing it alone. Both sides are measured.
// Alone, a computer is credited with the most jobs it ever ran at once here,
// at the speed it showed here, so the saving is never flattered.
type batch struct {
	Name    string  `json:"name"`
	Jobs    int     `json:"jobs"`
	Shared  int     `json:"computers"`
	Took    float64 `json:"took"`  // seconds from its first start to its last finish
	Alone   float64 `json:"alone"` // seconds the quickest of them would have needed
	Machine string  `json:"machine"`
}

const (
	batchLookback = 5000
	batchEach     = 3 // finished runs that show a computer's speed
)

func largestBatch(runs []contract.Observation) *batch {
	type run struct {
		start, end time.Time
		machine    string
	}
	kinds := map[contract.WorkKey][]run{}
	var order []contract.WorkKey // by newest finish
	name := map[contract.WorkKey]string{}
	for i := len(runs) - 1; i >= max(0, len(runs)-batchLookback); i-- {
		o := &runs[i]
		if o.Outcome != contract.OutcomeAccepted || o.Job == "" || o.Run <= 0 {
			continue
		}
		if kinds[o.Work] == nil {
			order, name[o.Work] = append(order, o.Work), runName(o)
		}
		kinds[o.Work] = append(kinds[o.Work], run{o.At.Add(-o.Run), o.At, o.Machine})
	}
	var best *batch
	for _, kind := range order {
		all := kinds[kind]
		slices.SortFunc(all, func(a, b run) int { return b.end.Compare(a.end) })
		// Walk back from the newest until nothing of this kind was running.
		first, n := all[0].start, 0
		for n < len(all) && !all[n].end.Before(first) {
			if all[n].start.Before(first) {
				first = all[n].start
			}
			n++
		}
		on := map[string][]run{}
		for _, r := range all[:n] {
			on[r.machine] = append(on[r.machine], r)
		}
		out := batch{Name: name[kind], Jobs: n, Shared: len(on), Took: all[0].end.Sub(first).Seconds()}
		for machine, rs := range on {
			if len(rs) < batchEach {
				continue
			}
			var total time.Duration
			starts, ends := make([]int64, len(rs)), make([]int64, len(rs))
			for i, r := range rs {
				total += r.end.Sub(r.start)
				starts[i], ends[i] = r.start.UnixNano(), r.end.UnixNano()
			}
			slices.Sort(starts)
			slices.Sort(ends)
			peak, over := 1, 0
			for i, t := range starts {
				for ends[over] <= t {
					over++
				}
				peak = max(peak, i+1-over)
			}
			alone := total.Seconds() / float64(len(rs)) * float64(n) / float64(peak)
			if out.Machine == "" || alone < out.Alone {
				out.Alone, out.Machine = alone, machine
			}
		}
		if len(on) >= 2 && out.Machine != "" && out.Alone > out.Took && (best == nil || out.Jobs > best.Jobs) {
			best = &out
		}
	}
	return best
}

// ---- plain words ----------------------------------------------------------------

func watchState(m *contract.MachineView) string {
	switch {
	case m.Off == "leaving":
		return "leaving"
	case m.Silent:
		return "quiet"
	case m.Off != "":
		return "off"
	case !m.Fresh:
		return "quiet"
	case !m.Lending:
		return "resting"
	}
	return "here"
}

func coresUsed(m *contract.MachineView) float64 {
	n := float64(m.Inventory.LogicalCPUs)
	return min(n, max(0, n-m.Sample.FreeCPUs))
}

// watchNames makes each computer's ID readable: "Kims-Mac-mini.local-459f076b7394"
// is "Kims Mac mini". Two computers left with one name keep the end of their IDs.
func watchNames(machines []contract.MachineView) map[string]string {
	short := func(id string) string {
		name, _, dotted := strings.Cut(id, ".")
		if i := strings.LastIndexByte(name, '-'); !dotted && i > 0 && len(name)-i > 12 {
			name = name[:i]
		}
		return strings.TrimSpace(strings.NewReplacer("-", " ", "_", " ").Replace(name))
	}
	count, out := map[string]int{}, map[string]string{}
	for i := range machines {
		count[short(machines[i].ID)]++
	}
	for i := range machines {
		id := machines[i].ID
		out[id] = short(id)
		if count[out[id]] > 1 {
			out[id] += " " + id[max(0, len(id)-3):]
		}
	}
	return out
}

func watchName(j *contract.JobView) string {
	if j == nil {
		return "job"
	}
	return cmp.Or(j.Entry, j.Project, "job")
}

func runName(o *contract.Observation) string {
	_, name, _ := strings.Cut(o.Name, "/")
	return cmp.Or(name, o.Name, "job")
}

var plainReasons = map[string]string{
	"":                                 "about to be placed",
	contract.ReasonStarting:            "about to start",
	contract.ReasonWaitingForRoom:      "every computer that can run it is full",
	contract.ReasonBehindHigher:        "other jobs are ahead of it in line",
	contract.ReasonFasterElsewhere:     "a faster computer is nearly free",
	contract.ReasonPreparing:           "getting its files and tools ready",
	contract.ReasonReleasing:           "the job before it is still stopping",
	contract.ReasonMachineSilent:       "the computer it needs isn't answering",
	contract.ReasonQueueDelayed:        "the queue is catching up before it can place this job",
	contract.ReasonRetrying:            "starting again",
	contract.ReasonUpstream:            "an earlier job has to finish first",
	contract.ReasonDarwinRepair:        "a computer is being tidied up",
	contract.ReasonDarwinJobCleanup:    "a computer is being tidied up",
	contract.ReasonMemoryReading:       "waiting for a fresh reading of free memory",
	contract.ReasonMemoryHeadroom:      "not enough free memory",
	contract.ReasonDiskHeadroom:        "not enough free disk space",
	contract.ReasonPaused:              "paused",
	contract.ReasonNeedsYou:            "it needs a fix from whoever sent it",
	contract.ReasonCantRunAnywhere:     "no computer here can run it",
	contract.ReasonExtensionDeviceHold: "the graphics card it needs is on hold",
	contract.ReasonParityRequired:      "its results need checking on this kind of computer first",
	contract.ReasonMachineOff:          "the computer it needs is switched off for work",
	contract.ReasonCustodyUnconfirmed:  "making sure its last run has really stopped",
	contract.ReasonOwnerBusy:           "someone is using the computer it needs",
	contract.ReasonProjectLimit:        "its fan-out is at its concurrency limit",
	contract.ReasonLaunchFailure:       "it couldn't start on the computer it needs",
	contract.ReasonStorageDown:         "the storage it needs can't be reached",
}

func plainReason(r contract.Reason, names map[string]string) string {
	text, ok := plainReasons[r.Code]
	if !ok {
		text = strings.ReplaceAll(r.Code, "_", " ")
	}
	if name := names[r.Machine]; name != "" {
		switch r.Code {
		case contract.ReasonMachineSilent:
			return name + " isn't answering"
		case contract.ReasonMachineOff:
			return name + " is switched off for work"
		case contract.ReasonOwnerBusy:
			return "someone is using " + name
		}
	}
	return text
}

// ---- GET / and /api/watch ----------------------------------------------------------

//go:embed watch.html
var watchPage []byte

// page is GET /: one file that fetches nothing but /api/watch.
func (s *server) page(w http.ResponseWriter, _ *http.Request) {
	h := w.Header()
	h.Set("Content-Type", "text/html; charset=utf-8")
	h.Set("Cache-Control", "no-store")
	h.Set("Content-Security-Policy", "default-src 'none'; style-src 'unsafe-inline'; script-src 'unsafe-inline'; connect-src 'self'; img-src data:; base-uri 'none'; form-action 'none'")
	_, _ = w.Write(watchPage)
}

// picture answers from the newest plan. It never asks the queue for anything.
func (s *server) picture(w http.ResponseWriter, r *http.Request) {
	tag, plain, zipped, err := s.o.Watch.picture()
	if err != nil {
		fail(w, err)
		return
	}
	h := w.Header()
	h.Set("Content-Type", "application/json")
	h.Set("Cache-Control", "no-store")
	h.Set("Vary", "Accept-Encoding")
	h.Set("ETag", tag)
	if r.Header.Get("If-None-Match") == tag {
		w.WriteHeader(http.StatusNotModified)
		return
	}
	if acceptsGzip(r.Header.Values("Accept-Encoding")) {
		h.Set("Content-Encoding", "gzip")
		plain = zipped
	}
	_, _ = w.Write(plain)
}

func (w *Watch) picture() (tag string, plain, zipped []byte, err error) {
	var s *seen
	if w != nil {
		s = w.last.Load()
	}
	if s == nil {
		return "", nil, nil, &contract.APIError{Status: http.StatusServiceUnavailable, Code: "status_unavailable", Message: "the queue has not planned yet; try again in a second"}
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.built == s {
		return w.tag, w.plain, w.zipped, nil
	}
	p := draw(s)
	if s.runs != nil {
		// Observations are immutable. Retention can replace their backing
		// slice while a new completion leaves its length unchanged.
		var last *contract.Observation
		if len(s.runs) > 0 {
			last = &s.runs[len(s.runs)-1]
		}
		if len(s.runs) != w.batchLen || last != w.batchLast {
			w.batchLen, w.batchLast, w.batch = len(s.runs), last, largestBatch(s.runs)
		}
		p.Done = drawDone(s, w.batch)
	}
	p.Notes, p.History = append(p.Notes, w.notes...), append(p.History, w.history...)
	if plain, err = json.Marshal(p); err != nil {
		return "", nil, nil, err
	}
	var z bytes.Buffer
	gz, _ := gzip.NewWriterLevel(&z, gzip.BestSpeed)
	_, _ = gz.Write(plain)
	_ = gz.Close()
	w.built, w.tag, w.plain, w.zipped = s, fmt.Sprintf(`W/"%x"`, sha256.Sum256(plain)), plain, z.Bytes()
	return w.tag, w.plain, w.zipped, nil
}

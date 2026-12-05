package placement_test

import (
	"bytes"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"mycelium/internal/myce"
	"mycelium/internal/placement"
	"mycelium/internal/scenario"
)

// The differential test judges the planner by the rulings (MY-71), not by
// matching the former scheduler. Each seeded script runs on the planner harness,
// where every plan must pass placement.CheckPlan, and, in a sweep, on the
// current queue (internal/myce) as well, where the same rank property judges
// its offers through a mirror of its state. Both runs measure fill
// (scenario.Fill) from the simulated machines' ground truth.
//
// The quick gate runs the property checks on the fixed fast seeds, without
// the generator's long phase, which makes a seed minutes long. A sweep and a
// seed replay include it (rank reclaim needs it), and a sweep compares the harness with the queue adapter:
//
//	go test ./internal/placement -run TestDifferential -differential.seeds=2000
//
// A failing seed prints its script; replay it with -differential.replay=FILE.
var (
	diffSeeds  = flag.Int("differential.seeds", 0, "seeds to sweep against the queue adapter (0 runs the fast property seeds)")
	diffFrom   = flag.Int64("differential.from", 1, "first seed of a sweep")
	diffSteps  = flag.Int("differential.steps", 60, "generated steps per seed")
	diffReplay = flag.String("differential.replay", "", "replay a script file a failing seed printed")
	diffTrace  = flag.Bool("differential.trace", false, "log both runs' decisions when replaying")
	diffReport = flag.String("differential.report", "", "write per-seed sweep results to this TSV file")
	diffOld    = flag.Bool("differential.old", true, "compare a sweep with the queue adapter")
	diffFresh  = flag.Bool("differential.ownfresh", false, "plan from the harness's own worker freshness, not the queue adapter's")
	diffLong   = flag.Bool("differential.long", true, "give a sweep's seeds the generator's long phase (the queue adapter replays it slowly)")
)

// fastSeeds is the quick gate's fixed property sample: the first 24 seeds,
// then seeds whose traces found a planner or checker defect, each kept as its
// regression (#2674, Sol's MY-71 reviews).
var fastSeeds = []int64{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20, 21, 22, 23, 24,
	65, 96, 352, 541, 714, 776, 1138, 1549, 1693, 2499, 4101, 4537, 6002, 8550, 8695, 8755, 9355, 9538, 9778, 10360,
	10932, 11122, 11371, 11629, 13278}

// longSeeds are regressions whose defect showed only in the generator's long
// phase; the quick gate replays them with it. Only those that replay in
// about a second are kept; the sweep covers the rest.
var longSeeds = []int64{69, 305, 349, 758, 1076, 1329, 1464, 8508, 9011, 11825}

// openReference opens the current queue the way its own scenario test does,
// and reads its worker freshness classification for the harness.
func openReference(root string, clock *scenario.Clock, hosts []string) (scenario.Backend, func() map[string]bool, error) {
	queue, err := myce.Open(filepath.Join(root, "state", "queue.db"), filepath.Join(root, "checkpoints"), clock,
		myce.WithCheckpointAvailability(func() bool { return true }),
		myce.WithFileStore(filepath.Join(root, "files"), 1<<30, true))
	if err != nil {
		return scenario.Backend{}, nil, err
	}
	suspect := func() map[string]bool {
		out := map[string]bool{}
		for _, host := range hosts {
			status, err := queue.HostMaintenanceStatus(host)
			if err != nil {
				continue
			}
			for _, w := range status.Workers {
				out[w.Machine.ID] = w.Machine.Suspect
			}
		}
		return out
	}
	return scenario.Backend{Handler: myce.API{Queue: queue, Token: scenario.Token}.Handler(), Tick: queue.Tick, Close: queue.Close}, suspect, nil
}

// outcome is one seed on both backends.
type outcome struct {
	seed       int64
	plans      int
	violations []placement.Violation // The planner's.
	oldRank    []placement.Violation // The old scheduler's offers.
	oldOffers  int
	planner    scenario.Fill
	old        scenario.Fill
	idle       map[string]int // The planner's idle units by the waiting reason of the work that fit them.
	refused    int            // Submissions the queue adapter refused, which the planner run skips too.
	stops      map[string]int // The planner's stops by cause.
	diverged   string         // Where the two runs first decided differently (firstDivergence).
}

// runSeed replays one script on the planner harness, and with compare on
// the queue adapter first.
func runSeed(t *testing.T, s scenario.Script, compare bool) (outcome, scenario.Trace, scenario.Trace, error) {
	out := outcome{seed: s.Seed, idle: map[string]int{}, stops: map[string]int{}}
	var ref scenario.Trace
	var opts scenario.ReplayOptions
	var mu sync.Mutex
	current := map[string]bool{}
	if compare {
		hosts := make([]string, len(s.Machines))
		for i, m := range s.Machines {
			hosts[i] = m.ID
		}
		var suspect func() map[string]bool
		mir := &mirror{}
		var err error
		ref, err = scenario.Replay(t.Context(), t.TempDir(), func(root string, clock *scenario.Clock) (scenario.Backend, error) {
			b, read, err := openReference(root, clock, hosts)
			suspect = read
			mir.h, _ = newHarness("", clock)
			mir.h.suspect = func() map[string]bool { return mir.suspect }
			return b, err
		}, s, scenario.ReplayOptions{ReadSuspect: func() map[string]bool {
			mir.suspect = suspect()
			return mir.suspect
		}, Observe: mir.observe})
		if err != nil {
			return out, ref, scenario.Trace{}, fmt.Errorf("queue adapter: %w", err)
		}
		out.oldRank, out.oldOffers, out.old, out.refused = mir.violations, mir.offers, ref.Fill, len(ref.Refused)
		opts = scenario.ReplayOptions{Reference: &ref, UseSuspect: func(m map[string]bool) {
			mu.Lock()
			defer mu.Unlock()
			current = m
		}}
	}
	var h *harness
	opts.Idle = func(machine, unit string, jobs []string) {
		h.mu.Lock()
		defer h.mu.Unlock()
		code := placement.Place(h.snapshot(), h.clock).Waiting[jobs[0]].Code
		if code == "" {
			code = "startable"
		}
		out.idle[code]++
	}
	cand, err := scenario.Replay(t.Context(), "", func(_ string, clock *scenario.Clock) (scenario.Backend, error) {
		h, _ = newHarness("", clock)
		if compare && !*diffFresh {
			h.suspect = func() map[string]bool {
				mu.Lock()
				defer mu.Unlock()
				return current
			}
		}
		h.check = func(snap placement.Snapshot, plan placement.Plan) {
			out.plans++
			for _, st := range plan.Stops {
				out.stops[st.Cause]++
			}
			found := placement.CheckPlan(snap, plan, clock)
			if len(found) > 0 && *diffTrace {
				t.Logf("at %s:\n%s", clock.Now().Format("15:04:05.000"), placement.Describe(snap, plan, clock))
				for _, v := range found {
					t.Logf("  %s", v)
				}
			}
			out.violations = append(out.violations, found...)
		}
		return h.backend(), nil
	}, s, opts)
	if err != nil {
		return out, ref, cand, fmt.Errorf("planner: %w", err)
	}
	out.planner = cand.Fill
	if compare {
		out.diverged = firstDivergence(s, ref, cand)
	}
	return out, ref, cand, nil
}

// firstDivergence classifies the first step where the two runs offered
// differently: the same job on another route or size, work of equal rank
// chosen in another order, higher- or lower-ranked work first, or work only
// one side started.
func firstDivergence(s scenario.Script, ref, cand scenario.Trace) string {
	works := map[string]scenario.ScriptJob{}
	for _, st := range s.Steps {
		if st.Job != nil {
			works[st.Label] = *st.Job
		}
	}
	rank := func(label string) (int, float64) {
		w := works[label]
		tier := 1
		if w.Class == "production" {
			tier = 0
		}
		weight := s.Weights[w.Project]
		if weight == 0 {
			weight = 1
		}
		return tier, weight
	}
	offers := func(events []string) map[string]string {
		out := map[string]string{}
		for _, e := range events {
			if f := strings.Fields(e); len(f) > 2 && f[0] == "offer" {
				label, _, _ := strings.Cut(f[1], "#")
				out[label] = strings.Join(f[2:], " ")
			}
		}
		return out
	}
	for i := range min(len(ref.Steps), len(cand.Steps)) {
		a, b := offers(ref.Steps[i].Events), offers(cand.Steps[i].Events)
		var oldOnly, plOnly []string
		for l, route := range a {
			if other, ok := b[l]; ok && other != route {
				return "same job, another route or size"
			} else if !ok {
				oldOnly = append(oldOnly, l)
			}
		}
		for l := range b {
			if _, ok := a[l]; !ok {
				plOnly = append(plOnly, l)
			}
		}
		slices.Sort(oldOnly)
		slices.Sort(plOnly)
		switch {
		case len(oldOnly) > 0 && len(plOnly) > 0:
			ot, ow := rank(oldOnly[0])
			pt, pw := rank(plOnly[0])
			switch {
			case ot == pt && ow == pw:
				return "equal ranks in another order"
			case pt < ot || pt == ot && pw > ow:
				return "planner started higher-ranked work"
			}
			return "planner started lower-ranked work"
		case len(oldOnly) > 0:
			return "old started work the planner held"
		case len(plOnly) > 0:
			return "planner started work the old held"
		}
	}
	return "no difference in offers"
}

func TestDifferential(t *testing.T) {
	// The reference queue logs every slow request; the results are the evidence.
	log.SetOutput(io.Discard)
	t.Cleanup(func() { log.SetOutput(os.Stderr) })
	if *diffReplay != "" {
		var s scenario.Script
		if seed, ok := strings.CutPrefix(*diffReplay, "seed:"); ok {
			n, err := strconv.ParseInt(seed, 10, 64)
			if err != nil {
				t.Fatal(err)
			}
			s = scenario.GenerateScript(n, *diffSteps, true)
		} else {
			data, err := os.ReadFile(*diffReplay)
			if err != nil {
				t.Fatal(err)
			}
			if s, err = scenario.ParseScript(data); err != nil {
				t.Fatal(err)
			}
		}
		o, ref, cand, err := runSeed(t, s, *diffOld)
		if err != nil {
			t.Fatal(err)
		}
		if *diffTrace {
			for _, m := range s.Machines {
				t.Logf("machine %+v", m)
			}
			for i, step := range s.Steps {
				desc := step.Op + " " + step.Label + " " + step.Machine
				if step.Job != nil {
					desc += fmt.Sprintf(" %+v", *step.Job)
				}
				var old []string
				if i < len(ref.Steps) {
					old = ref.Steps[i].Events
				}
				t.Logf("%3d %s\n      old:     %q\n      planner: %q", i, desc, old, cand.Steps[i].Events)
			}
		}
		t.Logf("fill: planner %+v, old %+v; planner idle by reason %v", o.planner, o.old, o.idle)
		for _, v := range o.oldRank {
			t.Logf("queue adapter: %s", v)
		}
		for _, v := range o.violations {
			t.Errorf("planner: %s", v)
		}
		return
	}
	compare := *diffSeeds > 0 && *diffOld
	seeds := append(slices.Clone(fastSeeds), longSeeds...)
	if *diffSeeds > 0 {
		seeds = nil
		for i := range *diffSeeds {
			seeds = append(seeds, *diffFrom+int64(i))
		}
	}
	var mu sync.Mutex
	var results []outcome
	t.Run("seeds", func(t *testing.T) {
		for _, seed := range seeds {
			t.Run(fmt.Sprint(seed), func(t *testing.T) {
				t.Parallel()
				s := scenario.GenerateScript(seed, *diffSteps, *diffSeeds > 0 && *diffLong || *diffSeeds == 0 && slices.Contains(longSeeds, seed))
				o, _, _, err := runSeed(t, s, compare)
				if err != nil {
					t.Fatal(err)
				}
				mu.Lock()
				results = append(results, o)
				mu.Unlock()
				if len(o.violations) > 0 {
					var lines []string
					for _, v := range o.violations[:min(len(o.violations), 5)] {
						lines = append(lines, v.String())
					}
					t.Errorf("seed %d: %d property violations in %d plans:\n  %s\nreplay: save this script and run -differential.replay=FILE\n%s",
						seed, len(o.violations), o.plans, strings.Join(lines, "\n  "), s.JSON())
				}
			})
		}
	})
	slices.SortFunc(results, func(a, b outcome) int { return int(a.seed - b.seed) })
	summarize(t, results, compare)
}

type delta struct {
	seed int64
	d    int
}

// summarize reports the property results, and in a sweep the fill
// comparison and the queue adapter's rank violations.
func summarize(t *testing.T, results []outcome, compare bool) {
	plans, violations, stops := 0, map[string]int{}, map[string]int{}
	for _, o := range results {
		plans += o.plans
		for _, v := range o.violations {
			violations[v.Property]++
		}
		for k, v := range o.stops {
			stops[k] += v
		}
	}
	t.Logf("properties: %d seeds, %d plans checked, violations by property %v", len(results), plans, violations)
	t.Logf("planner stops by cause: %s", sorted(stops))
	if !compare {
		return
	}
	var planner, old scenario.Fill
	oldRank, oldOffers, oldSeeds, refused, refusedSeeds := 0, 0, 0, 0, 0
	losses, wins, ties := 0, 0, 0
	idle, lossIdle := map[string]int{}, map[string]int{}
	lossClass, lossByClass := map[string]int{}, map[string]int{}
	var deltas []delta
	add := func(sum *scenario.Fill, f scenario.Fill) {
		sum.Idle, sum.Used, sum.Waiting, sum.Done = sum.Idle+f.Idle, sum.Used+f.Used, sum.Waiting+f.Waiting, sum.Done+f.Done
	}
	for _, o := range results {
		add(&planner, o.planner)
		add(&old, o.old)
		oldRank += len(o.oldRank)
		oldOffers += o.oldOffers
		refused += o.refused
		if o.refused > 0 {
			refusedSeeds++
		}
		if len(o.oldRank) > 0 {
			oldSeeds++
		}
		d := o.planner.Idle - o.old.Idle
		deltas = append(deltas, delta{o.seed, d})
		for k, v := range o.idle {
			idle[k] += v
		}
		switch {
		case d > 0:
			losses++
			lossClass[o.diverged]++
			lossByClass[o.diverged] += d
			for k, v := range o.idle {
				lossIdle[k] += v
			}
		case d < 0:
			wins++
		default:
			ties++
		}
	}
	t.Logf("fill, planner: idle %d unit-s, used %d attempt-s, waiting %d job-s, done %d", planner.Idle, planner.Used, planner.Waiting, planner.Done)
	t.Logf("fill, old:     idle %d unit-s, used %d attempt-s, waiting %d job-s, done %d", old.Idle, old.Used, old.Waiting, old.Done)
	t.Logf("per seed idle (planner - old): %d seeds less idle, %d equal, %d more idle", wins, ties, losses)
	slices.SortFunc(deltas, func(a, b delta) int { return b.d - a.d })
	var worst []string
	for _, d := range deltas[:min(len(deltas), 12)] {
		if d.d > 0 {
			worst = append(worst, fmt.Sprintf("%d(+%d)", d.seed, d.d))
		}
	}
	t.Logf("worst seeds: %s", strings.Join(worst, " "))
	t.Logf("distribution of idle deltas: %s", histogram(deltas))
	t.Logf("planner idle by waiting reason, all seeds: %s", sorted(idle))
	t.Logf("planner idle by waiting reason, seeds it lost: %s", sorted(lossIdle))
	t.Logf("seeds it lost, by first divergence: %s", sorted(lossClass))
	t.Logf("idle it lost, by first divergence: %s", sorted(lossByClass))
	t.Logf("queue adapter rank violations: %d across %d of %d seeds, in %d offers", oldRank, oldSeeds, len(results), oldOffers)
	t.Logf("submissions the queue adapter refused (skipped by both runs): %d in %d seeds", refused, refusedSeeds)
	if *diffReport != "" {
		var b strings.Builder
		b.WriteString("seed\tplanner_idle\told_idle\tplanner_used\told_used\tplanner_waiting\told_waiting\tplanner_done\told_done\told_rank\tplanner_violations\tfirst_divergence\tidle_reasons\n")
		for _, o := range results {
			fmt.Fprintf(&b, "%d\t%d\t%d\t%d\t%d\t%d\t%d\t%d\t%d\t%d\t%d\t%s\t%s\n", o.seed, o.planner.Idle, o.old.Idle, o.planner.Used, o.old.Used,
				o.planner.Waiting, o.old.Waiting, o.planner.Done, o.old.Done, len(o.oldRank), len(o.violations), o.diverged, sorted(o.idle))
		}
		if err := os.WriteFile(*diffReport, []byte(b.String()), 0o644); err != nil {
			t.Error(err)
		}
	}
	if planner.Idle > old.Idle {
		t.Errorf("the planner left %d unit-seconds idle beside compatible work, the queue adapter %d", planner.Idle, old.Idle)
	}
}

func histogram(deltas []delta) string {
	buckets := []struct {
		name   string
		lo, hi int
	}{{"<-20", -1 << 30, -21}, {"-20..-6", -20, -6}, {"-5..-1", -5, -1}, {"0", 0, 0}, {"1..5", 1, 5}, {"6..20", 6, 20}, {">20", 21, 1 << 30}}
	counts := make([]int, len(buckets))
	for _, d := range deltas {
		for i, b := range buckets {
			if d.d >= b.lo && d.d <= b.hi {
				counts[i]++
			}
		}
	}
	var parts []string
	for i, b := range buckets {
		parts = append(parts, b.name+":"+strconv.Itoa(counts[i]))
	}
	return strings.Join(parts, " ")
}

func sorted(m map[string]int) string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Slice(keys, func(i, j int) bool { return m[keys[i]] > m[keys[j]] || m[keys[i]] == m[keys[j]] && keys[i] < keys[j] })
	var parts []string
	for _, k := range keys {
		parts = append(parts, fmt.Sprintf("%s=%d", k, m[k]))
	}
	return strings.Join(parts, " ")
}

// mirror follows the queue adapter through the replay's own requests and
// its replies, so its offers can be judged by the planner's rank property
// against the same facts the planner reads.
type mirror struct {
	h          *harness
	suspect    map[string]bool
	violations []placement.Violation
	offers     int
}

func (m *mirror) observe(path string, request, reply any) {
	h := m.h
	h.mu.Lock()
	defer h.mu.Unlock()
	h.Rev++
	now := h.clock.Now()
	switch {
	case path == "/api/policy":
		data, _ := json.Marshal(request.(map[string]any)["policy"])
		h.Policy = data
	case path == "/api/jobs":
		j := reply.(*scenario.Job)
		h.Jobs[j.ID] = &job{ID: j.ID, Spec: request.(scenario.Spec), State: j.State, Queued: now, Waiting: now, Rev: 1}
	case path == "/api/workers/checkin":
		m.checkin(request.(scenario.Checkin), reply.(*scenario.Reply))
	case path == "/api/workers/launch" || path == "/api/workers/started" || path == "/api/workers/complete":
		body, _ := json.Marshal(request)
		handle := map[string]func(*http.Request) (any, error){"/api/workers/launch": h.launch, "/api/workers/started": h.started, "/api/workers/complete": h.complete}[path]
		_, _ = handle(httptest.NewRequest(http.MethodPost, path, bytes.NewReader(body)))
	case strings.HasSuffix(path, "/maintenance"):
		host := strings.TrimSuffix(strings.TrimPrefix(path, "/api/hosts/"), "/maintenance")
		h.HostOff[host] = request.(map[string]string)["action"] == "disable"
	case path == "/api/wait":
		// The old scheduler's own state changes (a lost attempt requeued, a
		// result recorded) reach the mirror here.
		for _, w := range reply.(*scenario.WaitReply).Jobs {
			j := h.Jobs[w.ID]
			if j == nil || j.State == w.State {
				continue
			}
			if n := len(j.Attempts); n > 0 && j.Attempts[n-1].Live && w.State != "running" && w.State != "stopping" {
				j.Attempts[n-1].Live, j.Attempts[n-1].Ended = false, "lost"
				j.Waiting = now
			}
			j.State = w.State
		}
	}
}

// checkin records the worker's report, judges the queue adapter's new
// offers against the facts before them, then adopts its decisions.
func (m *mirror) checkin(c scenario.Checkin, reply *scenario.Reply) {
	h := m.h
	h.report(c, "", "")
	now := h.clock.Now()
	var starts []placement.Start
	type adopt struct {
		j *job
		a attempt
	}
	var adopted []adopt
	for _, d := range reply.Attempts {
		j := h.Jobs[d.ID]
		if j == nil {
			continue
		}
		n := len(j.Attempts)
		current := n > 0 && j.Attempts[n-1].Live && j.Attempts[n-1].Number == d.Attempt
		switch {
		case d.Job != nil && !current:
			st := offerStart(j, d.Job, c.Machine)
			starts = append(starts, st)
			adopted = append(adopted, adopt{j, attempt{Session: d.Job.Session, Attempt: placement.Attempt{Number: d.Attempt, Machine: st.Machine,
				Platform: st.Platform, Session: d.Job.Session, Devices: st.Devices, Cores: st.Cores, RAM: st.RAM, Card: st.Card,
				Measured: st.Measured, Offered: now, Live: true}}})
		case d.Job == nil && current && (d.Stop || d.Kill || d.PriorityStop != nil) && !j.Attempts[n-1].Stopping:
			a := &j.Attempts[n-1]
			var stop struct {
				Cause  string `json:"cause"`
				Demand string `json:"demand"`
			}
			if d.PriorityStop != nil {
				_ = json.Unmarshal(*d.PriorityStop, &stop)
			}
			cause := map[string]string{"priority_preemption": "priority", "memory_pressure": "memory", "scarce_host_yield": "move"}[stop.Cause]
			if d.MoveReason == "memory_pool_pressure" {
				cause = "memory"
			}
			if cause == "" {
				cause = stop.Cause
			}
			a.Stopping, a.StopCause, a.StopFor, a.StopAt, a.Save = true, cause, stop.Demand, now.Add(10*time.Second), d.SaveAndExit
			if cause == "priority" {
				j.Stopped++
			}
			j.State = "stopping"
		}
	}
	if len(starts) > 0 {
		m.offers += len(starts)
		m.violations = append(m.violations, placement.CheckRank(h.snapshot(), starts, nil, h.clock)...)
	}
	for _, a := range adopted {
		a.j.Attempts = append(a.j.Attempts, a.a)
		a.j.State = "running"
	}
}

// offerStart is a queue adapter offer as a planner start.
func offerStart(j *job, offer *scenario.Job, report scenario.Machine) placement.Start {
	var memory struct {
		RAM struct {
			Charge float64 `json:"charge_gb"`
		} `json:"ram"`
		Card *struct {
			Charge float64 `json:"charge_gb"`
		} `json:"card"`
		Measured bool `json:"measured_ram"`
	}
	_ = json.Unmarshal(offer.Memory, &memory)
	st := placement.Start{Job: j.ID, Machine: offer.Machine, Devices: offer.AllocatedDevices, Cores: max(1, j.Spec.Needs.CPUCores),
		RAM: memory.RAM.Charge, Measured: memory.Measured}
	if memory.Card != nil {
		st.Card = memory.Card.Charge
	}
	osName, arch := "linux", "amd64"
	if p := report.CapabilityProfile; p != nil {
		osName, arch = p.OS, p.Arch
	}
	backend, layout := "cpu", "host"
	for _, d := range report.Devices {
		if len(st.Devices) > 0 && d.ID == st.Devices[0] {
			backend, layout = d.Platform, "discrete"
			if d.Unified || d.MemoryMode == "unified" {
				layout = "unified"
			}
		}
	}
	st.Platform = osName + "/" + arch + "/" + backend + "/" + layout
	return st
}

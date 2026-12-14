package cutover_test

// The production replay's candidate leg (docs/v7/spec.md §7.3). It imports
// the same private backup the deployed leg opens, assembles the queue as
// `myce queue` does on a fake clock, and turns the captured worker readings
// (GET /api/status?view=snapshot&sections=machines, saved as workers.json)
// into v7 check-ins. It runs only when MYCE_V7_REPLAY_DIR names a private
// 0700 directory holding dump.jsonl, blobs.txt and workers.json, and writes
// replay.json there (job and machine IDs: keep it private).
//
//	MYCE_V7_REPLAY_DIR=<dir> MYCE_V7_REPLAY_AT=<snapshot UTC> \
//	  go test ./v7/cutover -run '^TestReplay$' -count=1 -v
//
// Two phases:
//   - offers: like the deployed leg, sweeps of check-ins at the snapshot
//     until no new start is offered; which job goes where, in which sweep,
//     and check-in latency;
//   - drain: machines run what they are given for the job's recorded run
//     time (its own last attempt, else the median for its project, else
//     ten minutes) and report it done, until no startable work is left or
//     MYCE_V7_REPLAY_HOURS (default 12) pass. Each step integrates the
//     planner's idle slots beside ready work, split legitimate and defect,
//     and checks that every waiting job has one valid reason.
//
// v7 workers start with fresh state roots at cutover (§6.2), so no
// environment is ready and no input is cached on the first check-in.

import (
	"bufio"
	"encoding/json"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"

	"mycelium/v7/api"
	"mycelium/v7/client"
	"mycelium/v7/contract"
	"mycelium/v7/core"
	"mycelium/v7/cutover"
	"mycelium/v7/dev"
)

// capture is the part of r6.77's machine snapshot the adapter reads.
type capture struct {
	ID              string  `json:"id"`
	Session         string  `json:"session"`
	FreeCPUCores    float64 `json:"free_cpu_cores"`
	HostAvailableGB float64 `json:"host_available_memory_gb"`
	Unified         bool    `json:"unified_memory"`
	Gone, Suspect   bool
	Devices         []struct {
		ID       string  `json:"id"`
		Platform string  `json:"platform"`
		FreeGB   float64 `json:"free_memory_gb"`
	} `json:"devices"`
	DiskVolumes []struct {
		ID         string   `json:"id"`
		Roots      []string `json:"roots"`
		TotalBytes uint64   `json:"total_bytes"`
		FreeBytes  uint64   `json:"free_bytes"`
		FloorBytes uint64   `json:"payload_floor_bytes"`
	} `json:"disk_volumes"`
}

type replayMachine struct {
	id, session string
	inv         contract.Inventory
	base        contract.Sample
	sentInv     bool
	held        map[contract.AttemptRef]*replayAttempt
}

type replayAttempt struct {
	ref     contract.AttemptRef
	launch  contract.Launch
	phase   contract.AttemptPhase
	started time.Time
	run     time.Duration
	stop    *contract.Directive
}

const gib = float64(1 << 30)

func (m *replayMachine) sample(now time.Time) contract.Sample {
	s := m.base
	s.At = now
	s.Pools = slices.Clone(m.base.Pools)
	var cores float64
	used := map[string]uint64{}
	for _, a := range m.held {
		if a.phase != contract.PhaseRunning && a.phase != contract.PhaseSaving {
			continue
		}
		cores += a.launch.Cores
		for pool, b := range a.launch.Expected {
			used[pool] += b
		}
		s.Attempts = append(s.Attempts, contract.AttemptReading{Ref: a.ref, Footprint: map[string]uint64{"ram": a.launch.Expected["ram"]},
			HighWater: map[string]uint64{"ram": a.launch.Expected["ram"]}, Clean: true})
	}
	s.FreeCPUs = max(0, s.FreeCPUs-cores)
	for i := range s.Pools {
		s.Pools[i].FreeBytes -= min(s.Pools[i].FreeBytes, used[s.Pools[i].Name])
	}
	return s
}

func TestReplay(t *testing.T) {
	dir := os.Getenv("MYCE_V7_REPLAY_DIR")
	if dir == "" {
		t.Skip("MYCE_V7_REPLAY_DIR is not set")
	}
	at, err := time.Parse(time.RFC3339, os.Getenv("MYCE_V7_REPLAY_AT"))
	if err != nil {
		t.Fatal("MYCE_V7_REPLAY_AT (RFC 3339 UTC) is required")
	}
	hours := 12.0
	if h, err := strconv.ParseFloat(os.Getenv("MYCE_V7_REPLAY_HOURS"), 64); err == nil {
		hours = h
	}
	ctx := t.Context()
	out := map[string]any{}

	root := filepath.Join(dir, "v7-replay")
	if err := os.MkdirAll(root, 0o700); err != nil {
		t.Fatal(err)
	}
	clock := contract.NewFakeClock(at)
	begin := time.Now()
	rep, err := cutover.Import(filepath.Join(dir, "dump.jsonl"), filepath.Join(root, "queue.db"), clock)
	if err != nil {
		t.Fatal(err)
	}
	out["import_ns"] = time.Since(begin).Nanoseconds()
	sparseStore(t, dir, root, rep.Files)
	begin = time.Now()
	node, err := dev.NewQueue(dev.QueueConfig{DB: filepath.Join(root, "queue.db"), Clock: clock, Retention: core.DefaultFileRetention})
	if err != nil {
		t.Fatal(err)
	}
	defer node.Close()
	out["load_ns"] = time.Since(begin).Nanoseconds()
	const token = "replay"
	srv := httptest.NewServer(node.HandlerWith(api.Options{Token: token}))
	defer srv.Close()
	c, err := client.New(client.Config{Queue: srv.URL, Token: token})
	if err != nil {
		t.Fatal(err)
	}

	// Machines: inventory from the dump (r6.77's own export), readings from
	// the capture taken with the backup.
	inventories := map[string]contract.Inventory{}
	f, err := os.Open(filepath.Join(dir, "dump.jsonl"))
	if err != nil {
		t.Fatal(err)
	}
	sc := bufio.NewScanner(f)
	sc.Buffer(make([]byte, 1<<20), 64<<20)
	for sc.Scan() {
		var l struct {
			Kind      string             `json:"kind"`
			ID        string             `json:"id"`
			Inventory contract.Inventory `json:"inventory"`
		}
		if json.Unmarshal(sc.Bytes(), &l) == nil && l.Kind == "machine" {
			inventories[l.ID] = l.Inventory
		}
	}
	f.Close()
	var snap struct {
		Machines []capture `json:"machines"`
	}
	raw, err := os.ReadFile(filepath.Join(dir, "workers.json"))
	if err != nil || json.Unmarshal(raw, &snap) != nil {
		t.Fatal("workers.json unreadable")
	}
	// r6.77 keeps tool inventories in memory only, so neither the backup
	// nor the capture has them. tools.json (machine -> tools) supplies the
	// same list to both legs; derive it from history: the needs.tools of
	// jobs that ran on each machine.
	tools := map[string][]string{}
	if raw, err := os.ReadFile(filepath.Join(dir, "tools.json")); err == nil && json.Unmarshal(raw, &tools) != nil {
		t.Fatal("tools.json unreadable")
	}
	var machines []*replayMachine
	for _, cm := range snap.Machines {
		inv, ok := inventories[cm.ID]
		if !ok || cm.Gone || cm.Suspect {
			continue
		}
		inv.Tools = tools[cm.ID]
		m := &replayMachine{id: cm.ID, session: "v7-" + cm.Session, inv: inv, held: map[contract.AttemptRef]*replayAttempt{}}
		ram := inv.RAMBytes
		m.base = contract.Sample{FreeCPUs: cm.FreeCPUCores,
			Owner: contract.OwnerPresence{LendingOn: true, OnExternal: true, Cool: true}}
		m.base.Pools = append(m.base.Pools, contract.Pool{Name: "ram", CapacityBytes: ram, FreeBytes: min(ram, uint64(cm.HostAvailableGB*gib))})
		for _, d := range inv.Devices {
			if d.Unified || inv.Kind.MemoryLayout == "unified" {
				continue
			}
			for _, cd := range cm.Devices {
				if d.Selector == cd.ID && d.Platform == cd.Platform {
					m.base.Pools = append(m.base.Pools, contract.Pool{Name: d.ID, CapacityBytes: d.MemoryBytes, FreeBytes: min(d.MemoryBytes, uint64(cd.FreeGB*gib))})
				}
			}
		}
		for _, v := range cm.DiskVolumes {
			m.base.Disk = append(m.base.Disk, contract.DiskVolume{ID: v.ID, Roots: v.Roots, TotalBytes: v.TotalBytes, FreeBytes: v.FreeBytes,
				RoomBytes: v.FreeBytes - min(v.FreeBytes, v.FloorBytes), LentBytes: v.TotalBytes - min(v.TotalBytes, v.FloorBytes)})
		}
		machines = append(machines, m)
	}
	sort.Slice(machines, func(a, b int) bool { return machines[a].id < machines[b].id })
	out["workers"] = len(machines)
	if len(machines) == 0 {
		t.Fatal("no reporting workers in the capture")
	}

	runTimes := recordedRunTimes(t, filepath.Join(dir, "dump.jsonl"))
	offers := map[string]string{}
	offerRound := map[string]int{}
	starts := 0
	var checkinNS []int64
	checkin := func(m *replayMachine, round int, measure bool) {
		now := clock.Now()
		in := contract.Checkin{Machine: m.id, Session: m.session, Version: "v7-replay", Sample: m.sample(now), Attempts: []contract.AttemptReport{}}
		if !m.sentInv {
			inv := m.inv
			in.Inventory = &inv
		}
		for _, a := range m.held {
			in.Attempts = append(in.Attempts, contract.AttemptReport{Ref: a.ref, Phase: a.phase, Started: true, StartedAt: &a.started})
		}
		t0 := time.Now()
		reply, err := c.Checkin(ctx, in)
		if measure {
			checkinNS = append(checkinNS, time.Since(t0).Nanoseconds())
		}
		if err != nil {
			t.Fatalf("check-in %s: %v", m.id, err)
		}
		m.sentInv = true
		for _, r := range in.Attempts {
			if a := m.held[r.Ref]; a != nil && a.phase == contract.PhaseReleased {
				delete(m.held, r.Ref)
			}
		}
		for _, ref := range reply.Stale {
			delete(m.held, ref)
		}
		for _, d := range reply.Directives {
			a := m.held[d.Ref]
			switch d.Action {
			case contract.ActStart:
				if a == nil && d.Launch != nil {
					m.held[d.Ref] = &replayAttempt{ref: d.Ref, launch: *d.Launch, phase: contract.PhaseRunning, started: now, run: runTimes.of(d.Ref.Job)}
					starts++
					if _, seen := offers[d.Ref.Job]; !seen {
						dest := m.id
						if len(d.Launch.Devices) > 0 {
							devs := slices.Clone(d.Launch.Devices)
							slices.Sort(devs)
							dest += "/" + strings.Join(devs, ",")
						}
						offers[d.Ref.Job], offerRound[d.Ref.Job] = dest, round
					}
				}
			case contract.ActStop, contract.ActKill:
				if a != nil && a.stop == nil {
					dd := d
					a.stop = &dd
				}
			case contract.ActRelease:
				if a != nil {
					a.phase = contract.PhaseReleased
				}
			}
		}
	}
	// finish reports every attempt whose run time passed, or that was told
	// to stop, as ended.
	finish := func(m *replayMachine) {
		now := clock.Now()
		for _, a := range m.held {
			if a.phase != contract.PhaseRunning {
				continue
			}
			code := 0
			res := contract.AttemptResult{Ref: a.ref, Machine: m.id, Session: m.session, ExitCode: &code, Released: true,
				Peaks: map[string]contract.PoolPeak{"ram": {Bytes: a.launch.Expected["ram"], Clean: true}}}
			switch {
			case a.stop != nil:
				code = 143
				res.Run = now.Sub(a.started)
				res.Outcome, res.Cause = contract.OutcomePlanned, &contract.Cause{Operation: "stop", Class: "planned", Code: string(a.stop.Cause)}
				if a.stop.Cause == contract.StopCancel {
					res.Outcome = contract.OutcomeCancelled
				}
			case now.Sub(a.started) >= a.run:
				res.Run, res.Success, res.Outcome, res.Outputs = a.run, true, contract.OutcomeAccepted, contract.FileManifest{}
			default:
				continue
			}
			if err := c.Complete(ctx, res); err != nil {
				t.Logf("complete %s: %v", a.ref.Job, err)
			}
			a.phase = contract.PhaseExited
		}
	}

	view := func() contract.View {
		v, err := node.Queue.View(ctx)
		if err != nil {
			t.Fatal(err)
		}
		return v
	}
	waiting := func(v contract.View) (ids []string, paused map[string]bool) {
		paused = map[string]bool{}
		for _, j := range v.Jobs {
			if j.State == contract.StateQueued || j.State == contract.StatePaused {
				ids = append(ids, j.ID)
				paused[j.ID] = j.State == contract.StatePaused
			}
		}
		return ids, paused
	}
	idleNow := func(v contract.View) (legit, defect []string) {
		seen := map[string]bool{}
		for _, s := range v.Plan.Idle {
			k := s.Machine + "/" + s.Slot
			if seen[k] {
				continue
			}
			seen[k] = true
			if s.Legitimate {
				legit = append(legit, k+" "+s.Code+" "+s.Job)
			} else {
				defect = append(defect, k+" "+s.Code+" "+s.Job)
			}
		}
		return legit, defect
	}
	reasons := map[string]int{}
	holds := map[string]string{}
	holdCodes := func(v contract.View) {
		clear(reasons)
		clear(holds)
		for _, j := range v.Jobs {
			if (j.State == contract.StateQueued || j.State == contract.StatePaused) && j.Hold != nil {
				reasons[j.Hold.Kind]++
				if j.State == contract.StateQueued {
					holds[j.ID] = j.Hold.Kind + ": " + j.Hold.Detail
				}
			}
		}
	}

	// Phase 1: offers at the snapshot.
	firstWaiting, paused := waiting(view())
	sweeps := 0
	for round := 1; round <= 3+len(firstWaiting); round++ {
		before := len(offers)
		if err := node.Queue.Tick(ctx); err != nil {
			t.Fatal(err)
		}
		if round == 1 {
			v := view()
			l, d := idleNow(v)
			holdCodes(v)
			out["snapshot_idle_slots"] = map[string]any{"legitimate": l, "defect": d}
			out["snapshot_hold_codes"] = maps(reasons)
			out["snapshot_queued_holds"] = mapsS(holds)
		}
		for _, m := range machines {
			checkin(m, round, round <= 3)
		}
		sweeps = round
		if round >= 3 && len(offers) == before {
			break
		}
	}
	v := view()
	l, d := idleNow(v)
	holdCodes(v)
	jobs := map[string]string{}
	for _, id := range firstWaiting {
		jobs[id] = offers[id]
	}
	out["offers"] = map[string]any{"sweeps": sweeps, "jobs": jobs, "offer_round": offerRound, "paused": paused,
		"idle_slots_after": map[string]any{"legitimate": l, "defect": d}, "hold_codes_after": maps(reasons), "queued_holds_after": mapsS(holds)}
	out["checkin_ns"] = checkinNS
	unreasoned := map[string]bool{}
	for _, b := range waitingWithoutReason(t, node) {
		unreasoned[b] = true
	}

	// Phase 2: drain, one check-in round per 10 s of fake time.
	const step = 10 * time.Second
	var legitH, defectH float64
	defectBySlot := map[string]float64{}
	var lastFinish time.Time
	end := at.Add(time.Duration(hours * float64(time.Hour)))
	finishedAt := map[string]time.Time{}
	for clock.Now().Before(end) {
		clock.Advance(step)
		for _, m := range machines {
			finish(m)
		}
		if err := node.Queue.Tick(ctx); err != nil {
			t.Fatal(err)
		}
		for _, m := range machines {
			checkin(m, -1, false)
		}
		v := view()
		seen := map[string]bool{}
		for _, s := range v.Plan.Idle {
			k := s.Machine + "/" + s.Slot
			if seen[k] {
				continue
			}
			seen[k] = true
			if s.Legitimate {
				legitH += step.Hours()
			} else {
				defectH += step.Hours()
				defectBySlot[k+" "+s.Code] += step.Hours()
			}
		}
		for _, b := range unreasonedIn(v) {
			unreasoned[b] = true
		}
		startable, running := 0, 0
		for _, j := range v.Jobs {
			switch {
			case j.State == contract.StateRunning || j.State == contract.StateStopping:
				running++
			case j.State == contract.StateQueued:
				startable++
			case j.State.Terminal() && j.FinishedAt != nil && j.FinishedAt.After(at):
				if _, ok := finishedAt[j.ID]; !ok {
					finishedAt[j.ID] = *j.FinishedAt
					if j.FinishedAt.After(lastFinish) {
						lastFinish = *j.FinishedAt
					}
				}
			}
		}
		if running == 0 && startable == 0 {
			break
		}
	}
	v = view()
	holdCodes(v)
	var left []string
	for _, j := range v.Jobs {
		if j.State == contract.StateQueued || j.State == contract.StateRunning || j.State == contract.StateStopping {
			hold := ""
			if j.Hold != nil {
				hold = j.Hold.Kind
			}
			left = append(left, j.ID+" "+string(j.State)+" "+hold)
		}
	}
	completion := 0.0
	if !lastFinish.IsZero() {
		completion = lastFinish.Sub(at).Hours()
	}
	terminal := map[string]int{}
	for id := range finishedAt {
		for _, j := range v.Jobs {
			if j.ID == id {
				terminal[string(j.State)]++
			}
		}
	}
	out["drain"] = map[string]any{"simulated_hours": clock.Now().Sub(at).Hours(), "starts": starts,
		"idle_while_waiting_slot_hours": map[string]float64{"legitimate": legitH, "defect": defectH},
		"defect_by_slot":                defectBySlot, "finished": len(finishedAt), "finished_by_state": terminal,
		"queue_completion_hours": completion, "left_queued_or_running": left, "hold_codes_at_end": maps(reasons)}
	var bad []string
	for b := range unreasoned {
		bad = append(bad, b)
	}
	slices.Sort(bad)
	out["waiting_without_valid_reason"] = bad
	if len(bad) > 0 {
		t.Errorf("%d waiting jobs had no valid reason during the replay", len(bad))
	}
	data, _ := json.MarshalIndent(out, "", " ")
	if err := os.WriteFile(filepath.Join(dir, "replay.json"), data, 0o600); err != nil {
		t.Fatal(err)
	}
	t.Logf("offers %d in %d sweeps; drain: %d starts, %d finished, completion %.2f h, idle legit %.2f defect %.2f slot-h",
		len(offers), sweeps, starts, len(finishedAt), completion, legitH, defectH)
}

func mapsS(m map[string]string) map[string]string {
	out := make(map[string]string, len(m))
	for k, v := range m {
		out[k] = v
	}
	return out
}

func maps(m map[string]int) map[string]int {
	out := make(map[string]int, len(m))
	for k, v := range m {
		out[k] = v
	}
	return out
}

func sparseStore(t *testing.T, dir, root string, refs []contract.FileRef) {
	listed := map[string]int64{}
	f, err := os.Open(filepath.Join(dir, "blobs.txt"))
	if err != nil {
		t.Fatal(err)
	}
	s := bufio.NewScanner(f)
	for s.Scan() {
		if fields := strings.Fields(s.Text()); len(fields) == 2 {
			if size, err := strconv.ParseInt(fields[1], 10, 64); err == nil {
				listed[fields[0]] = size
			}
		}
	}
	f.Close()
	for _, ref := range refs {
		size, ok := listed[ref.SHA256]
		if !ok {
			continue
		}
		p := filepath.Join(root, "blobs", ref.SHA256[:2], ref.SHA256)
		os.MkdirAll(filepath.Dir(p), 0o700)
		f, err := os.Create(p)
		if err != nil {
			t.Fatal(err)
		}
		f.Truncate(size)
		f.Close()
	}
}

type runTimes struct {
	job     map[string]time.Duration
	project map[string]time.Duration
	jobProj map[string]string
}

func (r runTimes) of(job string) time.Duration {
	if d := r.job[job]; d > 0 {
		return d
	}
	if d := r.project[r.jobProj[job]]; d > 0 {
		return d
	}
	return 10 * time.Minute
}

// recordedRunTimes reads r6.77's attributed attempts: a job's own latest
// run time, and the median per project.
func recordedRunTimes(t *testing.T, dump string) runTimes {
	r := runTimes{job: map[string]time.Duration{}, project: map[string]time.Duration{}, jobProj: map[string]string{}}
	f, err := os.Open(dump)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	byProject := map[string][]time.Duration{}
	var obs []contract.Observation
	s := bufio.NewScanner(f)
	s.Buffer(make([]byte, 1<<20), 64<<20)
	for s.Scan() {
		var l struct {
			Kind        string                `json:"kind"`
			ID          string                `json:"id"`
			Spec        contract.Spec         `json:"spec"`
			Observation *contract.Observation `json:"observation"`
		}
		if json.Unmarshal(s.Bytes(), &l) != nil {
			continue
		}
		switch {
		case l.Kind == "job":
			r.jobProj[l.ID] = l.Spec.Project
		case l.Kind == "observation" && l.Observation != nil && l.Observation.Run > 0:
			r.job[l.Observation.Job] = l.Observation.Run
			obs = append(obs, *l.Observation)
		}
	}
	for _, o := range obs {
		p := r.jobProj[o.Job]
		byProject[p] = append(byProject[p], o.Run)
	}
	for p, ds := range byProject {
		slices.Sort(ds)
		r.project[p] = ds[len(ds)/2]
	}
	return r
}

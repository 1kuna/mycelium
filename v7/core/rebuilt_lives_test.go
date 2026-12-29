package core

import (
	"fmt"
	"maps"
	"math/rand/v2"
	"os"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/store"
)

const cudaForm = "linux/arm64/cuda/1/gpu-from-xpu"

// made is a form as one translation built it.
type made struct{ form, version string }

// proven is what a verdict is about: one program in one form. It says nothing
// of another program, which has its own check.
type proven struct {
	program contract.WorkKey
	made
}

// otherForm is a second GPU the same work is rebuilt for.
func otherForm() contract.Variant {
	return contract.Variant{Target: contract.ExecutionTarget{OS: "linux", Platform: "cuda"}, Cards: 1, CPUCores: 1, Exclusive: true,
		Form: &contract.Form{Kind: contract.FormGPU, From: "xpu", Check: true}}
}

// Random lives of a job that saves, on the GPU it was written for and on two it
// is rebuilt for. Workers are updated between a grant and its delivery, while
// they stage and while they run, rebuilding is turned off and on, and forms are
// refused at any time. The test keeps its own account of which translation truly
// ran and what it went on from. The workers report their newest one instead.
func TestRandomLivesOfRebuiltWork(t *testing.T) {
	t.Parallel()
	const corpusSize = 200
	from, n := 0, corpusSize
	if v := os.Getenv("REBUILT_LIVES"); v != "" { // e.g. 20-40
		if count, err := fmt.Sscanf(v, "%d-%d", &from, &n); err != nil || count != 2 || from < 0 || n <= from {
			t.Fatalf("invalid REBUILT_LIVES range %q: use START-END, with END exclusive", v)
		}
	}
	seen, bads, first := map[string]int{}, map[string]int{}, map[string]string{}
	for seed := from; seed < n; seed++ {
		rebuiltLife(t, seed, seen, func(kind, what string) {
			if bads[kind]++; bads[kind] == 1 {
				first[kind] = what
			}
		})
	}
	for _, k := range slices.Sorted(maps.Keys(seen)) {
		t.Logf("%6d %s", seen[k], k)
	}
	for _, k := range slices.Sorted(maps.Keys(bads)) {
		t.Errorf("%d x %s\n%s", bads[k], k, first[k])
	}
	// A replay of selected seeds checks every invariant for those lives.
	// Only the full corpus is expected to exercise every transition.
	if from != 0 || n < corpusSize {
		return
	}
	for _, k := range []string{"updated before delivery", "updated while staging", "updated while running", "turned off while running"} {
		if seen[k] == 0 {
			t.Errorf("never happened: %s", k)
		}
	}
}

func rebuiltLife(t *testing.T, seed int, seen map[string]int, report func(kind, what string)) {
	r := rand.New(rand.NewPCG(uint64(seed), 3992))
	f := newFormRig(t, 1, otherForm())
	mac, nv := f.macs[0], gpuStation(f.rig, "nv", "linux", "arm64", "cuda")
	nv.report(t)
	f.macs = append(f.macs, nv)
	all := []*station{f.home, mac, nv}
	formOf := map[*station]string{mac: metalForm, nv: cudaForm}
	version := map[*station]string{mac: "v1", nv: "v1"}
	s := spec("python", "a.py", "--seed", "1")
	s.Outputs = map[string]string{"out.json": "results"}
	first, last := s.ProgramRecipe(), spec("python", "last.py").ProgramRecipe()
	refused, known := map[proven]bool{}, map[proven]bool{}
	var log []string
	note := func(s string, a ...any) { log = append(log, fmt.Sprintf(s, a...)) }
	stop := false
	bad := func(kind, s string, a ...any) {
		stop = true
		report(kind, fmt.Sprintf("seed %d: %s\n  %s", seed, fmt.Sprintf(s, a...), strings.Join(log, "\n  ")))
	}
	fits := func(st *station) {
		m := proven{first, made{formOf[st], version[st]}}
		if !refused[m] && !known[m] {
			known[m] = true
			f.know(t, m.form, contract.FormResult{Shown: true, Version: m.version})
		}
	}
	for _, st := range f.macs {
		f.replaceWorker(t, st, "v1")
		fits(st)
	}
	if r.IntN(2) == 0 {
		f.occupyHome(t)
	}
	s.Resumable, s.Preemptible, s.CheckpointPolicy = true, true, "local_files"
	id := f.queue(t, s).ID
	owner := map[string]map[proven]bool{} // save file -> everything rebuilt behind it
	runs := map[string]map[proven]bool{}  // attempt -> same
	truth := map[string]map[proven]bool{} // finished job -> same
	takes := map[string]string{}
	prods := map[string]bool{}
	mayDrop := map[string]bool{} // form: something happened that may drop its save
	had := map[string]int64{}
	written := int64(0)
	hit := func(m map[proven]bool) bool {
		for k := range m {
			if refused[k] {
				return true
			}
		}
		return false
	}
	started := func(st *station) {
		d := f.live[st]
		if d == nil {
			return
		}
		key := store.AttemptID(d.Ref)
		if runs[key] != nil {
			return
		}
		m := proven{first, made{formOf[st], version[st]}}
		if d.Launch.Trial != "" {
			return
		}
		if d.Ref.Job != id {
			m.program = last
		}
		if st != f.home && d.Ref.Job == id && (refused[m] || !known[m]) {
			bad("started in a form not shown there", "%v in %v: refused %t, shown %t", d.Ref, m, refused[m], known[m])
		}
		mine := map[proven]bool{}
		if d.Launch.Resume != nil {
			for _, x := range d.Launch.Resume.Files {
				maps.Copy(mine, owner[x.SHA256])
			}
		}
		if d.Ref.Job == id {
			note("start %v on %s %s from %d %v", d.Ref, st.Machine, version[st], resumes(d), mine)
			if hit(mine) {
				bad("goes on from a refused form's save", "%v started from %v; refused %v", d.Ref, mine, refused)
			}
			if st == f.home && len(mine) > 0 {
				bad("as written from a rebuilt save", "%v", mine)
			}
			if st == f.home && resumes(d) != written {
				bad("as written lost its place", "from %d, saved %d", resumes(d), written)
			}
			if st != f.home {
				if n := had[formOf[st]]; n > 0 && resumes(d) != n && !mayDrop[formOf[st]] {
					bad("a good save was lost", "%s goes on from %d, had %d", formOf[st], resumes(d), n)
				}
			}
			seen[fmt.Sprintf("start rebuilt=%t resume=%t", st != f.home, resumes(d) > 0)]++
		}
		if st != f.home {
			mine[m] = true
		}
		if p := takes[d.Ref.Job]; p != "" {
			maps.Copy(mine, truth[p])
			if prods[d.Ref.Job] && len(truth[p]) > 0 {
				bad("production started on a rebuilt result", "%v", truth[p])
			}
		}
		runs[key] = mine
	}
	// begin starts what the worker on st was sent. One updated while it stages
	// has a successor that finds the grant was made for another translation.
	begin := func(st *station, d *contract.Directive) {
		if d == nil {
			return
		}
		if st != f.home {
			if d.Launch.FormVersion != version[st] {
				bad("sent to run under another translation", "%v granted for %q, worker has %s", d.Ref, d.Launch.FormVersion, version[st])
			}
			if r.IntN(8) == 0 {
				old := version[st]
				version[st] = "v" + strconv.Itoa(1+r.IntN(4))
				note("worker on %s replaced while staging %v, now %s", st.Machine, d.Ref, version[st])
				f.live[st] = d
				f.replaceWorker(t, st, version[st])
				if version[st] != old {
					seen["updated while staging"]++
					delete(f.live, st)
					before := f.q.storedJob(d.Ref.Job)
					st.report(t, contract.AttemptReport{Ref: d.Ref, Phase: contract.PhaseRefused,
						Cause: &contract.Cause{Operation: "launch", Class: "host", Code: contract.CauseImplementationChanged}})
					st.report(t)
					if j := f.q.storedJob(d.Ref.Job); j.Losses+j.InfraRetries > before.Losses+before.InfraRetries {
						bad("an update was charged to the job", "%+v", j)
					}
					return
				}
			}
		}
		f.live[st] = d
		st.report(t, running(d.Ref))
		started(st)
	}
	round := func() {
		must(t, f.q.judgeTrials(t.Context())) // not in the background, so that a seed gives the same life every time
		f.plan(t)
		for _, st := range all {
			if st != f.home && r.IntN(12) == 0 {
				version[st] = "v" + strconv.Itoa(1+r.IntN(4))
				note("worker on %s replaced, now %s", st.Machine, version[st])
				for _, a := range f.q.attempts {
					if a.Machine == st.Machine && a.Unsent && a.Live() {
						seen["updated before delivery"]++
					}
				}
				begin(st, find(f.replaceWorker(t, st, version[st]), contract.ActStart))
				fits(st)
				continue
			}
			var on []contract.AttemptReport
			if d := f.live[st]; d != nil {
				on = append(on, running(d.Ref))
			}
			begin(st, find(st.report(t, on...), contract.ActStart))
		}
	}
	end := func(st *station, res contract.AttemptResult) {
		if st != f.home {
			res.Form = &contract.FormReport{Version: version[st], Checked: 3} // not what it began under
		}
		f.end(t, st, res)
	}
	save := func(st *station) {
		d := f.live[st]
		a := f.q.attempts[store.AttemptID(d.Ref)]
		j := f.q.jobs[id]
		if a == nil || j == nil {
			return
		}
		last := resumes(d)
		if c := j.SaveFor(a.VariantKey); c != nil {
			last = max(last, c.Generation)
		}
		gen := last + 1 + int64(r.IntN(3))
		file := f.blobs.keep(fmt.Sprint("w", seed, " ", len(log), st.Machine, gen))["out.json"]
		owner[file.SHA256] = runs[store.AttemptID(d.Ref)]
		name := fmt.Sprintf("%s%d/%s", contract.CheckpointGenerationDir, gen, contract.CheckpointPortableFile)
		ack, err := f.q.PublishCheckpoint(t.Context(), contract.CheckpointPublication{Ref: d.Ref, Machine: st.Machine, Session: st.Session, SaveSeconds: 1,
			Checkpoint: contract.FileCheckpoint{Generation: gen, Files: contract.FileManifest{name: file}}, Marker: f.blobs.keep(fmt.Sprint("m", name))["out.json"]})
		note("save %d on %s: %+v %v", gen, st.Machine, ack, err)
		if !ack.Accepted {
			return
		}
		seen["saved"]++
		if st != f.home {
			had[formOf[st]], mayDrop[formOf[st]] = gen, f.cfg.RebuildFor != nil
			return
		}
		written = gen
		for form, n := range had {
			if n <= gen {
				delete(had, form)
			}
		}
	}
	listed := func() {
		v, err := f.q.View(t.Context())
		must(t, err)
		for _, j := range v.Jobs {
			tr, ok := truth[j.ID]
			if !ok {
				continue
			}
			for m := range tr {
				if !slices.ContainsFunc(j.RebuiltBy, func(x contract.RebuiltBy) bool {
					return x.Program == m.program && x.Form == m.form && x.Version == m.version
				}) {
					bad("a result doesn't name a form behind it", "job %s truly %v, says %+v", j.ID, tr, j.RebuiltBy)
				}
			}
			why, _ := j.RefusedResult()
			if hit(tr) && why == "" {
				bad("a refused result is not marked", "job %s truly %v, refused %v, says %+v", j.ID, tr, refused, j.RebuiltBy)
			}
			if !hit(tr) && why != "" {
				seen["marked though nothing behind it was refused"]++
			}
			if hit(tr) {
				seen["marked"]++
			}
			if prods[j.ID] && len(tr) > 0 {
				bad("production took a rebuilt result", "%v", tr)
			}
		}
	}
	done := func(st *station) {
		d := f.live[st]
		zero := 0
		note("%v succeeds on %s", d.Ref, st.Machine)
		end(st, contract.AttemptResult{Success: true, ExitCode: &zero, Outputs: f.blobs.keep(`{"p": [0.51234]}`)})
		if j := f.q.storedJob(d.Ref.Job); j.State == contract.StateSucceeded && j.Trial == nil && runs[store.AttemptID(d.Ref)] != nil {
			truth[j.ID] = runs[store.AttemptID(d.Ref)]
			if j.ID == id && hit(truth[id]) {
				bad("a refused result was accepted", "%v", truth[id])
			}
			seen[fmt.Sprintf("done rebuilt behind it=%d", len(truth[j.ID]))]++
		}
	}
	failed := func() bool { j := f.q.storedJob(id); return j.State == contract.StateFailed }
	reopen := func() {
		j := f.q.storedJob(id)
		_, err := f.q.Resume(t.Context(), id, contract.ResumeJobRequest{IfRevision: j.PauseRevision})
		note("resume: %v", err)
		if err == nil {
			seen["resumed "+string(j.State)]++
		}
	}
	after := func(prod bool) {
		c := spec("python", "last.py")
		c.Outputs = map[string]string{"out.json": "results"}
		if prod {
			c = forProductionAfter(id, "")
		} else {
			c.After = &contract.PieceDependency{Job: id, Outputs: map[string]string{"in.json": "out.json"}}
		}
		j, err := f.q.Submit(t.Context(), contract.SubmitRequest{Spec: c})
		note("after (production %t): %s %v", prod, j.ID, err)
		if err == nil {
			takes[j.ID], prods[j.ID] = id, prod
			if prod {
				mayDrop[metalForm], mayDrop[cudaForm] = true, true
			}
		}
	}
	for range 60 {
		var on []*station
		for _, st := range all {
			if f.live[st] != nil {
				on = append(on, st)
			}
		}
		pick := func() *station { return on[r.IntN(len(on))] }
		switch op := r.IntN(18); {
		case op < 5 && len(on) > 0:
			if st := pick(); f.live[st].Ref.Job == id && f.live[st].Launch.Trial == "" {
				save(st)
			}
		case op == 5 && len(on) > 0:
			st := pick()
			note("moved off %s", st.Machine)
			end(st, moved)
		case op == 6 && len(on) > 0:
			st := pick()
			note("%s lost it", st.Machine)
			end(st, contract.AttemptResult{Outcome: contract.OutcomeHostFault, Cause: &contract.Cause{Operation: "run", Class: "host", Code: "host_lost"}})
		case op == 7 && r.IntN(2) == 0:
			m := proven{first, made{formOf[f.macs[r.IntN(2)]], "v" + strconv.Itoa(1+r.IntN(4))}}
			refused[m] = true
			mayDrop[m.form] = true
			note("refused %v", m)
			f.know(t, m.form, contract.FormResult{Refused: "different", Version: m.version})
		case op == 8:
			note("restart")
			if r.IntN(4) == 0 {
				if f.cfg.RebuildFor == nil {
					f.cfg.RebuildFor = []string{}
					for _, st := range f.macs {
						if d := f.live[st]; d != nil && d.Ref.Job == id {
							seen["turned off while running"]++
						}
					}
					mayDrop[metalForm], mayDrop[cudaForm] = true, true
				} else {
					f.cfg.RebuildFor = nil
				}
				note("rebuild for %v", f.cfg.RebuildFor)
			}
			f.restart(t)
			for _, st := range all {
				if d := f.live[st]; d != nil {
					st.report(t, running(d.Ref))
				} else {
					st.report(t)
				}
			}
		case op == 9 && f.q.jobs[id] != nil:
			if f.q.jobs[id].State == contract.StatePaused {
				reopen()
			} else if r.IntN(3) == 0 {
				_, err := f.q.Pause(t.Context(), id, contract.PauseJobRequest{Reason: "wait"})
				note("pause %v", err)
			}
		case op == 10:
			st, off := all[r.IntN(3)], r.IntN(2) == 0
			_, err := f.q.SetHostOff(t.Context(), contract.HostOff{Machine: st.Machine, Off: off, Reason: "test"})
			note("%s off %t %v", st.Machine, off, err)
		case op == 11 && len(on) > 0 && r.IntN(4) == 0:
			done(pick())
		case op == 12:
			if failed() {
				reopen()
			} else if j := f.q.jobs[id]; j != nil && j.State == contract.StateQueued {
				f.q.mu.Lock()
				err := f.q.tx(func(w *txn) error {
					f.q.finish(w, w.job(id), contract.StateFailed, "infrastructure_retries_exhausted", "")
					return nil
				})
				f.q.mu.Unlock()
				must(t, err)
				note("gave up")
				seen["gave up"]++
			}
		case op == 13 && len(takes) < 3 && r.IntN(3) == 0:
			after(r.IntN(3) == 0)
		case op == 14 && r.IntN(2) == 0:
			st := f.macs[r.IntN(2)]
			if f.live[st] != nil {
				seen["updated while running"]++
			}
			version[st] = "v" + strconv.Itoa(1+r.IntN(4))
			note("worker on %s replaced, now %s", st.Machine, version[st])
			begin(st, find(f.replaceWorker(t, st, version[st]), contract.ActStart))
			fits(st)
		default:
			round()
			f.clock.Advance(time.Second)
		}
		listed()
		if j := f.q.jobs[id]; j != nil { // every kept save is held, and nothing else is
			held, err := f.q.LiveCheckpoints()
			must(t, err)
			for _, x := range j.SavedFiles() {
				if !slices.ContainsFunc(held, func(h contract.FileRef) bool { return h.SHA256 == x.SHA256 }) {
					bad("a save's file is not held", "%v", x)
				}
			}
			if len(j.FormSaves) > 2 || len(held) > 2*3 {
				bad("saves pile up", "%d saves, %d files", len(j.FormSaves), len(held))
			}
		}
		if stop {
			return
		}
	}
	f.cfg.RebuildFor = nil
	for _, st := range all {
		_, err := f.q.SetHostOff(t.Context(), contract.HostOff{Machine: st.Machine, Reason: "test"})
		must(t, err)
	}
	if st := f.q.storedJob(id).State; st == contract.StatePaused || st == contract.StateFailed {
		reopen()
	}
	note("everything is back")
	pending := func() bool {
		if !f.q.storedJob(id).State.Terminal() {
			return true
		}
		for c := range takes {
			if !f.q.storedJob(c).State.Terminal() {
				return true
			}
		}
		return false
	}
	for i := 0; i < 50 && pending() && !stop; i++ {
		round()
		f.clock.Advance(time.Minute)
		for _, st := range all {
			if f.live[st] != nil && !stop {
				done(st)
			}
		}
	}
	if stop {
		return
	}
	listed()
	if pending() {
		bad("something never ends", "%s; reasons %+v", f.q.storedJob(id).State, f.q.plan.Reasons)
	}
	seen["job "+string(f.q.storedJob(id).State)]++
	for c := range takes {
		seen[fmt.Sprintf("taker production=%t %s %s", prods[c], f.q.storedJob(c).State, f.q.storedJob(c).Diagnostic)]++
	}
	if held, err := f.q.LiveCheckpoints(); err != nil || len(held) != 0 && !pending() {
		bad("saves are held after the end", "%v %v", held, err)
	}
}

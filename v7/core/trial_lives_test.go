package core

import (
	"fmt"
	"maps"
	"math/rand/v2"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/store"
)

// Random lives in which no one tells the queue a verdict: trials find it. Each
// translation of each form truly gives a right, a close or a wrong answer, and
// a worker's update between any two steps changes which one runs. A wrong
// translation may never be shown, a right one never refused, and every result,
// through fan-outs and after:, must name the translations that truly made it.
func TestRandomLivesOfTrials(t *testing.T) {
	t.Parallel()
	from, n := 0, 100
	if v := os.Getenv("TRIAL_LIVES"); v != "" { // e.g. 0-1500
		fmt.Sscanf(v, "%d-%d", &from, &n)
	}
	seen, bads, first := map[string]int{}, map[string]int{}, map[string]string{}
	for seed := from; seed < n; seed++ {
		trialLife(t, seed, seen, func(kind, what string) {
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
	if seen["rebuilt start "+contract.TrialNoise] == 0 {
		t.Error("no noise run ever started")
	}
}

func trialLife(t *testing.T, seed int, seen map[string]int, report func(kind, what string)) {
	r := rand.New(rand.NewPCG(uint64(seed), 77))
	f := newFormRig(t, 2, otherForm())
	nv := gpuStation(f.rig, "nv", "linux", "arm64", "cuda")
	nv.report(t)
	f.macs = append(f.macs, nv)
	all := append([]*station{f.home}, f.macs...)
	form := func(s *station) string {
		if s == nv {
			return cudaForm
		}
		return metalForm
	}
	quality := map[made]int{} // 0 exact, 1 close, 2 wrong, 3 far off
	how := func(m made) int {
		if _, ok := quality[m]; !ok {
			quality[m] = r.IntN(4)
		}
		return quality[m]
	}
	var log []string
	note := func(s string, a ...any) { log = append(log, fmt.Sprintf(s, a...)) }
	stop := false
	bad := func(kind, s string, a ...any) {
		if stop {
			return
		}
		stop = true
		report(kind, fmt.Sprintf("seed %d: %s\n  %s", seed, fmt.Sprintf(s, a...), strings.Join(log, "\n  ")))
	}
	version := map[*station]string{}
	update := func(s *station) *contract.Directive {
		version[s] = "v" + fmt.Sprint(1+r.IntN(3))
		note("%s now %s (%d)", s.Machine, version[s], how(made{form: form(s), version: version[s]}))
		return find(f.replaceWorker(t, s, version[s]), contract.ActStart)
	}
	for _, s := range f.macs {
		update(s)
	}
	ran := map[string]made{} // attempt -> what truly ran
	truth := map[string]map[made]bool{}
	take := map[string]string{}
	refused := map[made]bool{}
	begin := func(s *station, d *contract.Directive) {
		if d == nil {
			return
		}
		if s != f.home && r.IntN(6) == 0 { // updated while staging
			old := version[s]
			f.live[s] = d
			update(s)
			if version[s] != old {
				seen["updated while staging"]++
				delete(f.live, s)
				s.report(t, contract.AttemptReport{Ref: d.Ref, Phase: contract.PhaseRefused, Cause: &contract.Cause{Operation: "launch", Class: "host", Code: contract.CauseImplementationChanged}})
				s.report(t)
				return
			}
		}
		f.live[s] = d
		s.report(t, running(d.Ref))
		if s != f.home {
			m := made{form: form(s), version: version[s]}
			ran[store.AttemptID(d.Ref)] = m
			note("start %v %s on %s %s", d.Ref, d.Launch.Trial, s.Machine, version[s])
			seen["rebuilt start "+d.Launch.Trial]++
			if refused[m] {
				bad("started in a refused form", "%v", m)
			}
		}
	}
	round := func() {
		f.plan(t)
		for _, s := range all {
			if s != f.home && r.IntN(8) == 0 {
				begin(s, update(s))
				continue
			}
			var on []contract.AttemptReport
			if d := f.live[s]; d != nil {
				on = append(on, running(d.Ref))
			}
			d := find(s.report(t, on...), contract.ActStart)
			begin(s, d)
		}
	}
	verdicts := func() {
		must(t, f.q.judgeTrials(t.Context()))
		for _, o := range f.q.obs {
			if o.Form == nil {
				continue
			}
			m := made{form: o.Variant, version: o.Form.Version}
			switch {
			case o.Form.Shown && how(m) > 1:
				bad("a wrong translation was shown right", "%v quality %d", m, how(m))
			case o.Form.Refused != "" && how(m) < 2:
				bad("a right translation was refused", "%v quality %d: %s", m, how(m), o.Form.Refused)
			case o.Form.Refused != "":
				refused[m] = true
			}
		}
	}
	finish := func(s *station) {
		d := f.live[s]
		answer, zero := `{"p": [0.51000, 0.7323, 0.1118]}`, 0
		m, rebuilt := ran[store.AttemptID(d.Ref)]
		if rebuilt {
			answer = []string{answer, `{"p": [0.51012, 0.7323, 0.1118]}`, `{"p": [0.6, 0.7323, 0.1118]}`, `{"p": [0.9, 0.2, 0.4]}`}[how(m)]
			if d.Launch.Trial == contract.TrialNoise {
				answer = strings.Replace(answer, "0.51012", "0.51021", 1)
				answer = strings.Replace(answer, "0.7323", "0.7323"+fmt.Sprint(1+r.IntN(3)), 1)
			}
		}
		res := contract.AttemptResult{Success: true, ExitCode: &zero, Outputs: f.blobs.keep(answer)}
		if rebuilt {
			res.Form = &contract.FormReport{Checked: 3, Version: version[s]}
		}
		note("end %v on %s", d.Ref, s.Machine)
		f.end(t, s, res)
		if j := f.q.storedJob(d.Ref.Job); j != nil && j.State == contract.StateSucceeded && j.Trial == nil {
			truth[j.ID] = map[made]bool{}
			if rebuilt {
				truth[j.ID][m] = true
				seen["result made rebuilt"]++
			}
		}
	}
	var ids []string
	submit := func() {
		f.seed++
		s := spec("python", "a.py", "--seed", fmt.Sprint(f.seed))
		s.Outputs = map[string]string{"out.json": "results"}
		var from string
		switch k := r.IntN(5); {
		case k == 0:
			s.FanOut = &contract.FanOut{Pieces: []contract.FanOutPiece{{Key: "a"}, {Key: "b"}, {Key: "c"}}}
		case k == 1 && len(ids) > 0:
			from = ids[r.IntN(len(ids))]
			out := "out.json"
			if len(f.q.storedJob(from).Children) > 0 {
				out = []string{"a", "b", "c"}[r.IntN(3)] + "/out.json"
			}
			s.After = &contract.PieceDependency{Job: from, Outputs: map[string]string{"in.json": out}}
			from += "\x00" + strings.TrimSuffix(strings.TrimSuffix(out, "out.json"), "/")
		}
		j, err := f.q.Submit(t.Context(), contract.SubmitRequest{Spec: s})
		if err != nil {
			return
		}
		ids, take[j.ID] = append(ids, j.ID), from
	}
	var behind func(id string) map[made]bool
	behind = func(id string) map[made]bool {
		out := maps.Clone(truth[id])
		if out == nil {
			out = map[made]bool{}
		}
		for _, c := range f.q.storedJob(id).Children {
			maps.Copy(out, truth[c])
		}
		if from := take[id]; from != "" {
			p, piece, _ := strings.Cut(from, "\x00")
			if piece == "" {
				maps.Copy(out, behind(p))
			} else {
				for _, c := range f.q.storedJob(p).Children {
					if f.q.storedJob(c).Piece == piece {
						maps.Copy(out, behind(c))
					}
				}
			}
		}
		return out
	}
	check := func() {
		v, err := f.q.View(t.Context())
		must(t, err)
		for _, j := range v.Jobs {
			if j.State != contract.StateSucceeded || !slices.Contains(ids, j.ID) {
				continue
			}
			got := map[made]bool{}
			for _, x := range j.RebuiltBy {
				got[made{form: x.Form, version: x.Version}] = true
			}
			want := behind(j.ID)
			if !maps.Equal(got, want) {
				bad("a result names the wrong translations", "job %s from %q: says %v, truly %v", j.ID, take[j.ID], got, want)
			}
			hit := false
			for m := range want {
				hit = hit || refused[m]
			}
			if why, _ := j.RefusedResult(); hit != (why != "") {
				bad("a mark is wrong", "job %s refused %t, says %q", j.ID, hit, why)
			}
			seen[fmt.Sprintf("checked result, behind it %d", len(want))]++
		}
	}
	for range 70 {
		switch op := r.IntN(12); {
		case op < 2 && len(ids) < 14:
			submit()
		case op < 5:
			s := all[r.IntN(len(all))]
			if f.live[s] != nil {
				finish(s)
			}
		case op == 5:
			verdicts()
		case op == 6 && r.IntN(3) == 0:
			note("restart")
			if r.IntN(3) == 0 {
				if f.cfg.RebuildFor == nil {
					f.cfg.RebuildFor = []string{}
				} else {
					f.cfg.RebuildFor = nil
				}
			}
			f.restart(t)
			for _, s := range all {
				if d := f.live[s]; d != nil {
					s.report(t, running(d.Ref))
				} else {
					s.report(t)
				}
			}
		case op == 7:
			s := f.macs[r.IntN(3)]
			begin(s, update(s))
		default:
			round()
		}
		if stop {
			return
		}
	}
	if verdicts(); stop {
		return
	}
	check()
	for i := 0; i < 90 && !stop; i++ {
		open := 0
		for _, id := range ids {
			if !f.q.storedJob(id).State.Terminal() {
				open++
			}
		}
		if open == 0 {
			break
		}
		round()
		f.clock.Advance(time.Minute)
		for _, s := range all {
			if f.live[s] != nil {
				finish(s)
			}
		}
		verdicts()
		if i == 89 {
			bad("something never ends", "%d open; %+v", open, f.q.plan.Reasons)
		}
	}
	check()
}

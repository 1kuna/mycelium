package main

import (
	"cmp"
	"fmt"
	"math"
	"slices"
	"strings"
	"time"
)

// Score is what one run of a world came to. Hours unless named otherwise.
type Score struct {
	Done, Stuck, Stops, Kills, Refused int
	MaxTries                           int                // most starts any one job needed
	Finish                             float64            // seconds: when the last job was done
	Idle                               float64            // machine-hours beside waiting work a form it has could have used, by true sizes
	Room                               float64            // machine-hours with half the cores or a card unclaimed while anything waited
	RoomBy                             map[string]float64 // the same by machine
	Claimed                            map[string]float64 // share of cores claimed, by machine
	Wait                               float64            // ready and waiting, first start or later, all but production with a start window
	WaitBy                             map[string]float64
	Commands, Withdrawn                int
	WithdrawnWhy                       map[string]float64
	Joined                             []string
	Production                         []float64 // seconds from ready to first grant, sorted
	Lost                               float64
	LostWhy                            map[string]float64
	Moved                              int     // stops that kept their progress
	MovedHours                         float64 // the progress they kept
	Resets                             int     // attempts lost to a neighbour's failure on a shared card
	RefusedWhy                         map[string]float64
	Livelock                           bool // decisions went on and on without finishing the work
	TrialStops, TrialKills             int
	Trials, Pauses                     int
	TrialHours                         float64
	Setup                              float64 // machine-hours holding room while getting ready
	Reasons                            map[string]float64
	Plans                              int
	PlanMS                             []float64 `json:"-"`
	PlanP50, PlanP99, PlanMax          float64
	Worst                              []stretch
	Jobs                               [][2]float64 // each job's hours waited and starts
}

type stretch struct {
	Machine, Why string
	From, Hours  float64
	why          map[string]float64
	seen         float64
}

func (c *Score) plan(d time.Duration) {
	c.Plans++
	c.PlanMS = append(c.PlanMS, float64(d.Microseconds())/1000)
}

func (s *sim) kindOf(j *state) string {
	k := j.Targets[0][2]
	if k != "cpu" && j.Whole {
		k += " whole"
	}
	if len(j.Allowed) == 1 {
		k += " pinned"
	}
	return k
}

// account charges the time from now to next to whoever wasted it.
func (s *sim) account(waiting []*state, next float64) {
	c := s.score
	end := next
	if s.w.Span > 0 {
		end = min(next, s.w.Span)
	}
	h := max(0, end-s.now) / 3600
	if h == 0 {
		return
	}
	if c.WaitBy == nil {
		c.WaitBy, c.RoomBy, c.Claimed = map[string]float64{}, map[string]float64{}, map[string]float64{}
	}
	any := false
	for _, j := range waiting {
		if j.Window {
			continue
		}
		any = true
		c.Wait += h
		j.waited += h
		c.WaitBy[s.kindOf(j)] += h
	}
	for _, r := range s.runs {
		if s.now < r.start {
			c.Setup += h
		}
	}
	taken := map[*state]bool{}
	for mi := range s.w.Machines {
		m := &s.w.Machines[mi]
		if !s.up(mi) || s.silent(mi) {
			continue
		}
		u := s.use(mi)
		c.Claimed[m.ID] += h * u.claimed / float64(m.Cores)
		free := m.Cards > len(u.dev)
		if any && (float64(m.Cores)-u.claimed >= float64(m.Cores)/2 || free) {
			c.Room += h
			c.RoomBy[m.ID] += h
		}
		var could *state
		for _, j := range waiting {
			if taken[j] {
				continue
			}
			for fi := range j.Forms {
				if _, ok := s.room(j, fi, mi); ok {
					could = j
					break
				}
			}
			if could != nil {
				break
			}
		}
		x := s.stretch[mi]
		if could == nil {
			if x != nil {
				s.shut(mi)
			}
			continue
		}
		taken[could] = true
		c.Idle += h
		why := "not started"
		if r, ok := s.last.Reasons[could.id]; ok && r.Code != "" {
			why = r.Code
		}
		why = s.kindOf(could) + ": " + why
		c.Reasons[why] += h
		if x == nil {
			x = &stretch{Machine: m.ID, From: s.now, why: map[string]float64{}}
			s.stretch[mi] = x
		}
		x.Hours += h
		x.why[why] += h
	}
}

func (s *sim) shut(mi int) {
	x := s.stretch[mi]
	s.stretch[mi] = nil
	for k, v := range x.why {
		if v > x.seen || v == x.seen && k < x.Why {
			x.seen, x.Why = v, k
		}
	}
	s.score.Worst = append(s.score.Worst, *x)
}

func (s *sim) finish() {
	c := s.score
	for mi, x := range s.stretch {
		if x != nil {
			s.shut(mi)
		}
	}
	slices.SortFunc(c.Worst, func(a, b stretch) int { return cmp.Compare(b.Hours, a.Hours) })
	c.Worst = c.Worst[:min(10, len(c.Worst))]
	span := s.w.Span
	if span == 0 {
		span = max(c.Finish, 1)
	}
	for k := range c.Claimed {
		c.Claimed[k] /= span / 3600
	}
	c.Joined = s.joined()
	for _, j := range s.js {
		c.MaxTries = max(c.MaxTries, j.tries)
		c.Jobs = append(c.Jobs, [2]float64{j.waited, float64(j.tries)})
		if j.Class == "production" && j.first >= 0 {
			c.Production = append(c.Production, j.first-j.readyAt)
			if s.w.Stops && j.first-j.readyAt > 600 {
				fmt.Printf("production %s ready at %.2f h waited %.0f s, own form %v\n", j.id, j.readyAt/3600, j.first-j.readyAt, j.Forms[0].Target)
			}
		}
	}
	slices.Sort(c.Production)
	slices.Sort(c.PlanMS)
	c.PlanP50, c.PlanP99, c.PlanMax = pick(c.PlanMS, .5), pick(c.PlanMS, .99), pick(c.PlanMS, 1)
}

func pick(v []float64, q float64) float64 {
	if len(v) == 0 {
		return 0
	}
	return v[min(len(v)-1, int(q*float64(len(v))))]
}

func table(m map[string]float64, n int, pct bool) string {
	type kv struct {
		k string
		v float64
	}
	var l []kv
	for k, v := range m {
		l = append(l, kv{k, v})
	}
	slices.SortFunc(l, func(a, b kv) int { return cmp.Or(cmp.Compare(b.v, a.v), strings.Compare(a.k, b.k)) })
	var b strings.Builder
	for i, x := range l {
		if i == n {
			break
		}
		if pct {
			fmt.Fprintf(&b, "%s %.0f%%, ", x.k, 100*x.v)
		} else {
			fmt.Fprintf(&b, "%s %.1f, ", x.k, x.v)
		}
	}
	return strings.TrimSuffix(b.String(), ", ")
}

func (c *Score) String() string {
	var b strings.Builder
	f := func(k, format string, a ...any) { fmt.Fprintf(&b, "  %-22s "+format+"\n", append([]any{k}, a...)...) }
	f("idle beside work", "%.1f machine-hours a form it has could have used (%.0f with room beside anything waiting)", c.Idle, c.Room)
	f("  why", "%s", table(c.Reasons, 6, false))
	f("waited", "%.1f h (%s)", c.Wait, table(c.WaitBy, 6, false))
	f("production", "%d jobs, half within %.0f s, 95%% within %.0f s, worst %.0f s", len(c.Production), pick(c.Production, .5), pick(c.Production, .95), pick(c.Production, 1))
	f("everything done", "%.2f h, %d done, %d never%s", c.Finish/3600, c.Done, c.Stuck, map[bool]string{true: ", GOING IN CIRCLES"}[c.Livelock])
	f("thrown away", "%.1f h (%s)", c.Lost, table(c.LostWhy, 5, false))
	f("kept", "%d stops kept %.1f h of progress; %d trials took %.1f machine-hours (%d stopped, %d out of memory); %d pauses", c.Moved, c.MovedHours, c.Trials, c.TrialHours, c.TrialStops, c.TrialKills, c.Pauses)
	f("thrash", "%d stops, %d memory kills, %d lost to a neighbour, most starts for one job %d, bad orders %d %s", c.Stops, c.Kills, c.Resets, c.MaxTries, c.Refused, table(c.RefusedWhy, 4, false))
	f("claimed", "%s", table(c.Claimed, 9, true))
	if c.Commands > 0 {
		f("check-ins", "%d grants for %d commands, %d withdrawn before the worker heard (%s)", c.Commands+c.Withdrawn, c.Commands, c.Withdrawn, table(c.WithdrawnWhy, 4, false))
		for _, l := range c.Joined {
			f("after joining", "%s", l)
		}
	}
	f("planning", "%d plans, half in %.1f ms, 99%% in %.1f ms, worst %.0f ms", c.Plans, c.PlanP50, c.PlanP99, c.PlanMax)
	for _, x := range c.Worst {
		f("  idle stretch", "%.1f h on %s from hour %.1f: %s", x.Hours, x.Machine, x.From/3600, x.Why)
	}
	return b.String()
}

// Bound is the soonest any scheduler could finish the pile: no job faster
// than its fastest form after everything it waits on, and no group of
// machines doing more than its cores and cards allow.
func Bound(w *World) float64 {
	s := &sim{w: w}
	best := make([]float64, len(w.Jobs)) // fastest run
	end := make([]float64, len(w.Jobs))
	type demand struct{ card, core float64 }
	load := map[string]*demand{}
	longest := 0.0
	for i, j := range w.Jobs {
		st := &state{Job: j}
		best[i] = math.Inf(1)
		var cards, cores []string
		cpu := false
		for mi := range w.Machines {
			for fi := range j.Forms {
				f := &j.Forms[fi]
				if s.allowed(st, f, mi) {
					best[i] = min(best[i], j.Run*f.Slow/w.Machines[mi].Speed)
					cores = append(cores, w.Machines[mi].ID)
					if f.Target[2] == "cpu" {
						cpu = true
					} else {
						cards = append(cards, w.Machines[mi].ID)
					}
				}
			}
		}
		if math.IsInf(best[i], 1) {
			continue
		}
		from := j.At
		for _, d := range j.Dep {
			if d >= 0 && d < i {
				from = max(from, end[d])
			}
		}
		end[i] = from + best[i]
		longest = max(longest, end[i])
		slices.Sort(cores)
		slices.Sort(cards)
		k := strings.Join(slices.Compact(cores), "+")
		if load[k] == nil {
			load[k] = &demand{}
		}
		load[k].core += best[i] * j.Cpu
		if !cpu && j.Whole {
			k = "card " + strings.Join(slices.Compact(cards), "+")
			if load[k] == nil {
				load[k] = &demand{}
			}
			load[k].card += best[i]
		}
	}
	for k := range load { // the work that can only go inside k, against k's capacity
		isCard := strings.HasPrefix(k, "card ")
		in := strings.Split(strings.TrimPrefix(k, "card "), "+")
		work, room := 0.0, 0.0
		for q, d := range load {
			if strings.HasPrefix(q, "card ") != isCard {
				continue
			}
			sub := true
			for _, m := range strings.Split(strings.TrimPrefix(q, "card "), "+") {
				sub = sub && slices.Contains(in, m)
			}
			if sub {
				work += d.card + d.core
			}
		}
		for _, m := range w.Machines {
			if slices.Contains(in, m.ID) {
				if isCard {
					room += float64(m.Cards)
				} else {
					room += float64(m.Cores)
				}
			}
		}
		if room > 0 {
			longest = max(longest, work/room)
		}
	}
	return longest
}

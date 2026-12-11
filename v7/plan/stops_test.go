package plan

import (
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"mycelium/v7/contract"
)

func TestOrdinaryReleaseClaimsShareOneRAMLedger(t *testing.T) {
	for _, tc := range []struct {
		name          string
		ram           uint64
		sharedRelease bool
	}{
		{name: "distinct releases leave no surplus", ram: 10},
		{name: "shared holder credits its RAM once", ram: 10, sharedRelease: true},
		{name: "lower rank uses genuine surplus", ram: 14},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fixture := func(ram uint64) contract.Snapshot {
				m := node("host", 16, ram, card{"xpu:0", "xpu", 24}, card{"xpu:1", "xpu", 24})
				a := cardJob("first-holder", "xpu", 1, 1, 2, 24)
				b := cardJob("second-holder", "xpu", 1, 1, 2, 24)
				by := t0.Add(6 * time.Second)
				if tc.sharedRelease {
					a.Variants[0].FirstRunHost = 4 * gb
					run(&m, &a, t0.Add(-time.Minute), "xpu:0", "xpu:1")
					forecastInFixture(&m, &a, by)
					b.State = contract.StateSucceeded
				} else {
					run(&m, &a, t0.Add(-time.Minute), "xpu:0")
					run(&m, &b, t0.Add(-time.Minute), "xpu:1")
					forecastInFixture(&m, &a, by)
					releasing := &m.Running[1]
					releasing.Stopping, releasing.ReleaseBy = true, by
					b.State, b.Running = contract.StateStopping, releasing
				}
				first := cardJob("first-waiter", "xpu", 1, 1, 5, 24)
				second := cardJob("second-waiter", "xpu", 1, 1, 5, 24)
				first.Class, first.PinDevice = "production", "xpu:0"
				second.Class, second.PinDevice = "production", "xpu:1"
				lower := cpuJob("lower-rank", 1, 4)
				return snapshot([]contract.MachineView{m}, a, b, first, second, lower)
			}
			s := fixture(tc.ram)
			p := planChecked(t, s)
			if len(p.ReleaseClaims) != 2 {
				t.Fatalf("release claims = %+v, want both production claims", p.ReleaseClaims)
			}
			starts := tc.ram == 14
			if got := startOf(p, "lower-rank"); (got != nil) != starts {
				t.Fatalf("lower rank start = %+v, want start %t", got, starts)
			}
			if !starts {
				overbooked := New().Plan(fixture(14))
				errs := Check(s, overbooked)
				if !slices.ContainsFunc(errs, func(err error) bool {
					return strings.Contains(err.Error(), "start of lower-rank on host is not admissible")
				}) {
					t.Fatalf("replay accepted the overbooked start: %v", errs)
				}
			}
		})
	}
}

func forecastInFixture(m *contract.MachineView, j *contract.JobView, by time.Time) {
	a := &m.Running[0]
	a.Stopping, a.ReleaseBy = true, by
	j.State, j.Running = contract.StateStopping, a
}

func TestOrdinaryReleaseSelectsDisjointFencedRoom(t *testing.T) {
	for _, ram := range []uint64{10, 32} {
		t.Run(gib(int64(ram*gb)), func(t *testing.T) {
			m := node("host", 16, ram, card{"xpu:0", "xpu", 24}, card{"xpu:1", "xpu", 24})
			a := cardJob("first-holder", "xpu", 1, 1, 4, 24)
			b := cardJob("second-holder", "xpu", 1, 1, 4, 24)
			run(&m, &a, t0.Add(-time.Minute), "xpu:0")
			run(&m, &b, t0.Add(-time.Minute), "xpu:1")
			head := cardJob("head", "xpu", 1, 1, 5, 24)
			head.Class, head.PinDevice = "production", "xpu:0"
			next := cardJob("next", "xpu", 1, 1, 5, 24)
			next.Class, next.Queued = "production", head.Queued.Add(time.Second)
			p := planChecked(t, snapshot([]contract.MachineView{m}, a, b, head, next))
			if len(p.Stops) != 2 || p.Stops[0].For != head.ID || p.Stops[0].Ref.Job != a.ID ||
				p.Stops[1].For != next.ID || p.Stops[1].Ref.Job != b.ID {
				t.Fatalf("stops = %+v, want one holder for each waiter", p.Stops)
			}
			if !slices.Equal(p.ReleaseClaims[head.ID].Devices, []string{"xpu:0"}) ||
				!slices.Equal(p.ReleaseClaims[next.ID].Devices, []string{"xpu:1"}) ||
				startOf(p, head.ID) != nil || startOf(p, next.ID) != nil {
				t.Fatalf("claims = %+v, starts = %+v", p.ReleaseClaims, p.Starts)
			}
		})
	}
}

func TestQueueStopControlWindows(t *testing.T) {
	for _, elapsed := range []int{0, 6, 12, 18} {
		t.Run((time.Duration(elapsed) * time.Second).String(), func(t *testing.T) {
			ms := []contract.MachineView{
				node("a", 4, 32, card{"xpu:0", "xpu", 24}),
				node("b", 4, 32, card{"xpu:0", "xpu", 24}),
				node("c", 4, 32, card{"xpu:0", "xpu", 24}),
			}
			var owners []contract.JobView
			for i := range ms {
				ms[i].Allowance = 6 * time.Second
				j := cardJob("holder-"+ms[i].ID, "xpu", 1, 1, 4, 24)
				run(&ms[i], &j, t0.Add(-time.Minute), "xpu:0")
				owners = append(owners, j)
			}
			waiter := cardJob("waiter", "xpu", 1, 1, 4, 24)
			waiter.Class = "production"
			by := t0.Add(18 * time.Second)
			if elapsed != 0 {
				forecastInFixture(&ms[0], &owners[0], by)
			}
			s := snapshot(ms, append(owners, waiter)...)
			s.Now = t0.Add(time.Duration(elapsed) * time.Second)
			p := planChecked(t, s)
			switch elapsed {
			case 0:
				if len(p.Stops) != 1 || p.Stops[0].Grace != 6*time.Second || p.Stops[0].Alternate || p.Stops[0].Ref.Job != owners[0].ID {
					t.Fatalf("initial stops = %+v", p.Stops)
				}
			case 6, 12:
				if len(p.Stops) != 0 {
					t.Fatalf("extra stops within the original window: %+v", p.Stops)
				}
			case 18:
				if len(p.Stops) != 1 || !p.Stops[0].Alternate || p.Stops[0].Ref.Job == owners[0].ID {
					t.Fatalf("alternate stops = %+v", p.Stops)
				}
			}
			if elapsed < 18 {
				if got := p.Reasons[waiter.ID].By; got == nil || !got.Equal(by) {
					t.Fatalf("release deadline = %v, want %s", got, by)
				}
			}
			if startOf(p, waiter.ID) != nil {
				t.Fatal("started on forecast room")
			}
		})
	}
}

func TestOrdinaryStopClaims(t *testing.T) {
	for _, tc := range []struct {
		name      string
		released  bool
		alternate bool
		starts    bool
	}{
		{name: "free card fenced while credible stops are pending"},
		{name: "overdue card excluded and one alternate asked", alternate: true},
		{name: "partial release fenced while alternate is pending", released: true, alternate: true},
		{name: "exact fitting three cards start", released: true, alternate: true, starts: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			m := node("host", 16, 64, card{"xpu:0", "xpu", 24}, card{"xpu:1", "xpu", 24},
				card{"xpu:2", "xpu", 24}, card{"xpu:3", "xpu", 24})
			m.Allowance = 6 * time.Second
			waiter := cardJob("waiter", "xpu", 1, 1, 4, 60)
			waiter.Class = "production"
			waiter.Variants[0].Shardable = true
			lower := cardJob("lower", "xpu", 1, 1, 4, 16)
			lower.PinDevice = "xpu:0"

			old := cardJob("old", "xpu", 1, 1, 4, 24)
			run(&m, &old, t0.Add(-time.Minute), "xpu:1")
			oldBy := t0.Add(time.Second)
			if tc.alternate {
				oldBy = t0
			}
			forecastInFixture(&m, &old, oldBy)

			second := cardJob("second", "xpu", 1, 1, 4, 24)
			if !tc.released {
				run(&m, &second, t0.Add(-time.Minute), "xpu:2")
				a := &m.Running[1]
				a.Stopping, a.ReleaseBy = true, t0.Add(4*time.Second)
				second.State, second.Running = contract.StateStopping, a
			}
			last := cardJob("last", "xpu", 1, 1, 4, 24)
			if !tc.starts {
				run(&m, &last, t0.Add(-time.Minute), "xpu:3")
				if tc.released {
					a := &m.Running[len(m.Running)-1]
					a.Stopping, a.ReleaseBy = true, t0.Add(18*time.Second)
					last.State, last.Running = contract.StateStopping, a
					waiter.AlternateYield = &a.Ref
				}
			}
			p := planChecked(t, snapshot([]contract.MachineView{m}, waiter, lower, old, second, last))
			want := []string{"xpu:0", "xpu:1", "xpu:2"}
			if tc.alternate {
				want = []string{"xpu:0", "xpu:2", "xpu:3"}
			}
			if tc.starts {
				s := startOf(p, waiter.ID)
				if s == nil || !slices.Equal(s.Devices, want) {
					t.Fatalf("waiter start = %+v, want %v", s, want)
				}
			} else if got := p.ReleaseClaims[waiter.ID].Devices; !slices.Equal(got, want) || startOf(p, waiter.ID) != nil {
				t.Fatalf("waiter claim = %v, want %v, starts = %+v", got, want, p.Starts)
			}
			if startOf(p, lower.ID) != nil {
				t.Fatal("lower rank took the waiter's free card")
			}
			if tc.alternate && !tc.released {
				if len(p.Stops) != 1 || p.Stops[0].Ref.Job != last.ID || !p.Stops[0].Alternate {
					t.Fatalf("alternate stops = %+v", p.Stops)
				}
			} else if len(p.Stops) != 0 {
				t.Fatalf("unexpected stops = %+v", p.Stops)
			}
		})
	}
}

func TestOnlyNeededReleaseProtectsProduction(t *testing.T) {
	m := node("host", 16, 12, card{"xpu:0", "xpu", 24}, card{"xpu:1", "xpu", 24})
	first := cardJob("required-holder", "xpu", 1, 1, 4, 24)
	extra := cardJob("unrelated-holder", "xpu", 1, 1, 4, 24)
	run(&m, &first, t0.Add(-time.Minute), "xpu:0")
	run(&m, &extra, t0.Add(-time.Minute), "xpu:1")
	by := t0.Add(3 * time.Second)
	forecastInFixture(&m, &first, by)
	a := &m.Running[1]
	a.Stopping, a.ReleaseBy = true, t0.Add(30*time.Second)
	extra.State, extra.Running = contract.StateStopping, a
	prod := cardJob("production-waiter", "xpu", 1, 1, 7, 24)
	prod.Class, prod.PinDevice = "production", "xpu:0"
	tail := cpuJob("lower-rank", 1, 3)
	p := planChecked(t, snapshot([]contract.MachineView{m}, first, extra, prod, tail))
	if !slices.Equal(p.ReleaseClaims[prod.ID].Holders, []contract.AttemptRef{first.Running.Ref}) ||
		startOf(p, tail.ID) != nil || p.Reasons[prod.ID].By == nil || !p.Reasons[prod.ID].By.Equal(by) {
		t.Fatalf("claim=%+v, lower start=%+v, production by=%v, required release=%v",
			p.ReleaseClaims[prod.ID], startOf(p, tail.ID), p.Reasons[prod.ID].By, by)
	}
}

func TestOrdinaryReleaseSelectsEarliestStartAndProtectsBackfill(t *testing.T) {
	t.Run("15 GiB host chooses 3s release over 30s and blocks 3 GiB backfill", func(t *testing.T) {
		m := node("host", 16, 15, card{"xpu:0", "xpu", 24}, card{"xpu:1", "xpu", 24})
		slow := cardJob("slow-holder", "xpu", 1, 1, 7, 24)
		fast := cardJob("fast-holder", "xpu", 1, 1, 4, 24)
		run(&m, &slow, t0.Add(-time.Minute), "xpu:0")
		run(&m, &fast, t0.Add(-time.Minute), "xpu:1")
		slowBy, fastBy := t0.Add(30*time.Second), t0.Add(3*time.Second)
		forecastInFixture(&m, &slow, slowBy)
		a := &m.Running[1]
		a.Stopping, a.ReleaseBy = true, fastBy
		fast.State, fast.Running = contract.StateStopping, a
		prod := cardJob("production-waiter", "xpu", 1, 1, 8, 24)
		prod.Class = "production"
		tail := cpuJob("lower-rank", 1, 3)

		p := planChecked(t, snapshot([]contract.MachineView{m}, slow, fast, prod, tail))
		claim := p.ReleaseClaims[prod.ID]
		if len(p.Stops) != 0 || !slices.Equal(claim.Devices, []string{"xpu:1"}) ||
			!slices.Equal(claim.Holders, []contract.AttemptRef{fast.Running.Ref}) ||
			p.Reasons[prod.ID].By == nil || !p.Reasons[prod.ID].By.Equal(fastBy) {
			t.Fatalf("stops=%+v, claim=%+v, production by=%v, want xpu:1 releasing at %v",
				p.Stops, claim, p.Reasons[prod.ID].By, fastBy)
		}
		if startOf(p, tail.ID) != nil {
			t.Fatalf("lower-rank CPU backfill started and would delay production: %+v", startOf(p, tail.ID))
		}

		// Exact release of the 3s holder starts production immediately on xpu:1.
		mAfter := node("host", 16, 15, card{"xpu:0", "xpu", 24}, card{"xpu:1", "xpu", 24})
		slowAfter := cardJob("slow-holder", "xpu", 1, 1, 7, 24)
		run(&mAfter, &slowAfter, t0.Add(-time.Minute), "xpu:0")
		forecastInFixture(&mAfter, &slowAfter, slowBy)
		sAfter := snapshot([]contract.MachineView{mAfter}, slowAfter, prod, tail)
		sAfter.Now = fastBy
		pAfter := planChecked(t, sAfter)
		if st := startOf(pAfter, prod.ID); st == nil || !slices.Equal(st.Devices, []string{"xpu:1"}) {
			t.Fatalf("production start after exact 3s release = %+v, want xpu:1", st)
		}
	})

	t.Run("multi-card sharded waiter picks earliest fitting card set", func(t *testing.T) {
		m := node("host", 16, 64, card{"xpu:0", "xpu", 24}, card{"xpu:1", "xpu", 24},
			card{"xpu:2", "xpu", 24}, card{"xpu:3", "xpu", 24})
		slow := cardJob("slow", "xpu", 1, 1, 4, 24)
		fast1 := cardJob("fast-1", "xpu", 1, 1, 4, 24)
		fast2 := cardJob("fast-2", "xpu", 1, 1, 4, 24)
		run(&m, &slow, t0.Add(-time.Minute), "xpu:1")
		run(&m, &fast1, t0.Add(-time.Minute), "xpu:2")
		run(&m, &fast2, t0.Add(-time.Minute), "xpu:3")
		slowBy, fast1By, fast2By := t0.Add(30*time.Second), t0.Add(3*time.Second), t0.Add(5*time.Second)
		forecastInFixture(&m, &slow, slowBy)
		m.Running[1].Stopping, m.Running[1].ReleaseBy = true, fast1By
		fast1.State, fast1.Running = contract.StateStopping, &m.Running[1]
		m.Running[2].Stopping, m.Running[2].ReleaseBy = true, fast2By
		fast2.State, fast2.Running = contract.StateStopping, &m.Running[2]
		prod := cardJob("prod-sharded", "xpu", 1, 1, 4, 60)
		prod.Class = "production"
		prod.Variants[0].Shardable = true

		p := planChecked(t, snapshot([]contract.MachineView{m}, slow, fast1, fast2, prod))
		want := []string{"xpu:0", "xpu:2", "xpu:3"}
		if !slices.Equal(p.ReleaseClaims[prod.ID].Devices, want) ||
			p.Reasons[prod.ID].By == nil || !p.Reasons[prod.ID].By.Equal(fast2By) {
			t.Fatalf("claim=%+v, by=%v, want devices %v by %v", p.ReleaseClaims[prod.ID], p.Reasons[prod.ID].By, want, fast2By)
		}
	})

	t.Run("multi-host chooses machine releasing sooner", func(t *testing.T) {
		ma := node("host-a", 16, 32, card{"xpu:0", "xpu", 24})
		mb := node("host-b", 16, 32, card{"xpu:0", "xpu", 24})
		slow := cardJob("slow", "xpu", 1, 1, 4, 24)
		fast := cardJob("fast", "xpu", 1, 1, 4, 24)
		run(&ma, &slow, t0.Add(-time.Minute), "xpu:0")
		run(&mb, &fast, t0.Add(-time.Minute), "xpu:0")
		slowBy, fastBy := t0.Add(30*time.Second), t0.Add(3*time.Second)
		forecastInFixture(&ma, &slow, slowBy)
		forecastInFixture(&mb, &fast, fastBy)
		prod := cardJob("prod", "xpu", 1, 1, 4, 24)
		prod.Class = "production"

		p := planChecked(t, snapshot([]contract.MachineView{ma, mb}, slow, fast, prod))
		if p.Reasons[prod.ID].Machine != "host-b" || p.Reasons[prod.ID].By == nil || !p.Reasons[prod.ID].By.Equal(fastBy) {
			t.Fatalf("production reason = %+v, want host-b by %v", p.Reasons[prod.ID], fastBy)
		}
	})

	t.Run("equal release deadline claims smallest sufficient release", func(t *testing.T) {
		for _, tc := range []struct {
			name    string
			bigCard string
			smCard  string
		}{
			{name: "larger holder on first card", bigCard: "xpu:0", smCard: "xpu:1"},
			{name: "larger holder on second card", bigCard: "xpu:1", smCard: "xpu:0"},
		} {
			t.Run(tc.name, func(t *testing.T) {
				m := node("host", 16, 15, card{"xpu:0", "xpu", 24}, card{"xpu:1", "xpu", 24})
				big := cardJob("big-holder", "xpu", 1, 1, 7, 24)
				small := cardJob("small-holder", "xpu", 1, 1, 4, 24)
				run(&m, &big, t0.Add(-time.Minute), tc.bigCard)
				run(&m, &small, t0.Add(-time.Minute), tc.smCard)
				by := t0.Add(3 * time.Second)
				forecastInFixture(&m, &big, by)
				m.Running[1].Stopping, m.Running[1].ReleaseBy = true, by
				small.State, small.Running = contract.StateStopping, &m.Running[1]
				prod1 := cardJob("prod-1", "xpu", 1, 1, 8, 24)
				prod1.Class = "production"
				prod2 := cardJob("prod-2", "xpu", 1, 1, 7, 24)
				prod2.Class, prod2.Queued = "production", prod1.Queued.Add(time.Second)
				tail := cpuJob("tail", 1, 3)

				p := planChecked(t, snapshot([]contract.MachineView{m}, big, small, prod1, prod2, tail))
				if !slices.Equal(p.ReleaseClaims[prod1.ID].Devices, []string{tc.smCard}) ||
					!slices.Equal(p.ReleaseClaims[prod1.ID].Holders, []contract.AttemptRef{small.Running.Ref}) ||
					p.Reasons[prod1.ID].By == nil || !p.Reasons[prod1.ID].By.Equal(by) {
					t.Fatalf("prod1 claim=%+v, by=%v, want smallest sufficient release %s by %v",
						p.ReleaseClaims[prod1.ID], p.Reasons[prod1.ID].By, tc.smCard, by)
				}
				if !slices.Equal(p.ReleaseClaims[prod2.ID].Devices, []string{tc.bigCard}) ||
					!slices.Equal(p.ReleaseClaims[prod2.ID].Holders, []contract.AttemptRef{big.Running.Ref}) ||
					startOf(p, tail.ID) != nil {
					t.Fatalf("prod2 claim=%+v, tail=%+v, want prod2 on %s and tail waiting",
						p.ReleaseClaims[prod2.ID], startOf(p, tail.ID), tc.bigCard)
				}
			})
		}
	})

	t.Run("equal release deadline CPU claims single covering holder so second production starts", func(t *testing.T) {
		m := node("host", 12, 24)
		one := cpuJob("one-holder", 6, 4)
		twoA := cpuJob("two-a", 2, 6)
		twoB := cpuJob("two-b", 2, 6)
		run(&m, &one, t0.Add(-time.Minute))
		run(&m, &twoA, t0.Add(-time.Minute))
		run(&m, &twoB, t0.Add(-time.Minute))
		by := t0.Add(3 * time.Second)
		for i, j := range []*contract.JobView{&one, &twoA, &twoB} {
			m.Running[i].Stopping, m.Running[i].ReleaseBy = true, by
			j.State, j.Running = contract.StateStopping, &m.Running[i]
		}
		prod1 := cpuJob("prod-1", 6, 8)
		prod1.Class = "production"
		prod2 := cpuJob("prod-2", 2, 4)
		prod2.Class, prod2.Queued = "production", prod1.Queued.Add(time.Second)

		p := planChecked(t, snapshot([]contract.MachineView{m}, one, twoA, twoB, prod1, prod2))
		if !slices.Equal(p.ReleaseClaims[prod1.ID].Holders, []contract.AttemptRef{one.Running.Ref}) {
			t.Fatalf("prod1 claim=%+v, want single covering holder %v", p.ReleaseClaims[prod1.ID], one.Running.Ref)
		}
		if startOf(p, prod2.ID) == nil {
			t.Fatalf("second production job stayed queued: reason=%+v", p.Reasons[prod2.ID])
		}
	})

	t.Run("equal release deadline GPU claims single covering holder so second production starts", func(t *testing.T) {
		m := node("host", 12, 24, card{"xpu:0", "xpu", 24}, card{"xpu:1", "xpu", 24},
			card{"xpu:2", "xpu", 24}, card{"xpu:3", "xpu", 24})
		one := cardJob("one-holder", "xpu", 1, 6, 4, 24)
		twoA := cardJob("two-a", "xpu", 1, 2, 6, 24)
		twoB := cardJob("two-b", "xpu", 1, 2, 6, 24)
		run(&m, &one, t0.Add(-time.Minute), "xpu:0")
		run(&m, &twoA, t0.Add(-time.Minute), "xpu:1")
		run(&m, &twoB, t0.Add(-time.Minute), "xpu:2")
		by := t0.Add(3 * time.Second)
		for i, j := range []*contract.JobView{&one, &twoA, &twoB} {
			m.Running[i].Stopping, m.Running[i].ReleaseBy = true, by
			j.State, j.Running = contract.StateStopping, &m.Running[i]
		}
		prod1 := cardJob("prod-1", "xpu", 1, 6, 8, 24)
		prod1.Class, prod1.PinDevice = "production", "xpu:3"
		prod2 := cpuJob("prod-2", 2, 4)
		prod2.Class, prod2.Queued = "production", prod1.Queued.Add(time.Second)

		p := planChecked(t, snapshot([]contract.MachineView{m}, one, twoA, twoB, prod1, prod2))
		if !slices.Equal(p.ReleaseClaims[prod1.ID].Holders, []contract.AttemptRef{one.Running.Ref}) {
			t.Fatalf("prod1 claim=%+v, want single covering holder %v", p.ReleaseClaims[prod1.ID], one.Running.Ref)
		}
		if startOf(p, prod2.ID) == nil {
			t.Fatalf("second production job stayed queued: reason=%+v", p.Reasons[prod2.ID])
		}
	})

	t.Run("equal release deadline CPU pure RAM prefers single covering holder over two", func(t *testing.T) {
		m := node("host", 16, 16)
		big := cpuJob("big", 1, 6)
		s1 := cpuJob("small-1", 1, 4)
		s2 := cpuJob("small-2", 1, 4)
		run(&m, &big, t0.Add(-time.Minute))
		run(&m, &s1, t0.Add(-time.Minute))
		run(&m, &s2, t0.Add(-time.Minute))
		by := t0.Add(3 * time.Second)
		for i, j := range []*contract.JobView{&big, &s1, &s2} {
			m.Running[i].Stopping, m.Running[i].ReleaseBy = true, by
			j.State, j.Running = contract.StateStopping, &m.Running[i]
		}
		prod := cpuJob("prod", 1, 8)
		prod.Class = "production"

		p := planChecked(t, snapshot([]contract.MachineView{m}, big, s1, s2, prod))
		if !slices.Equal(p.ReleaseClaims[prod.ID].Holders, []contract.AttemptRef{big.Running.Ref}) {
			t.Fatalf("prod claim=%+v, want single covering holder %v", p.ReleaseClaims[prod.ID], big.Running.Ref)
		}
	})

	t.Run("genuine surplus backfill still starts beside earliest release", func(t *testing.T) {
		m := node("host", 16, 15, card{"xpu:0", "xpu", 24}, card{"xpu:1", "xpu", 24})
		slow := cardJob("slow-holder", "xpu", 1, 1, 7, 24)
		fast := cardJob("fast-holder", "xpu", 1, 1, 4, 24)
		run(&m, &slow, t0.Add(-time.Minute), "xpu:0")
		run(&m, &fast, t0.Add(-time.Minute), "xpu:1")
		slowBy, fastBy := t0.Add(30*time.Second), t0.Add(3*time.Second)
		forecastInFixture(&m, &slow, slowBy)
		m.Running[1].Stopping, m.Running[1].ReleaseBy = true, fastBy
		fast.State, fast.Running = contract.StateStopping, &m.Running[1]
		prod := cardJob("prod", "xpu", 1, 1, 7, 24)
		prod.Class = "production"
		surplus := cpuJob("surplus", 1, 1)

		p := planChecked(t, snapshot([]contract.MachineView{m}, slow, fast, prod, surplus))
		if !slices.Equal(p.ReleaseClaims[prod.ID].Devices, []string{"xpu:1"}) || startOf(p, surplus.ID) == nil {
			t.Fatalf("claim=%+v, surplus start=%+v, want xpu:1 with surplus starting", p.ReleaseClaims[prod.ID], startOf(p, surplus.ID))
		}
	})

	t.Run("macOS plain release claims share one job-slot ledger", func(t *testing.T) {
		m := node("mac", 16, 64)
		m.Inventory.Kind = contract.MachineKind{OS: "darwin", Arch: "arm64", Platforms: []string{"cpu"}}
		m.Inventory.DarwinJobSlots = 2
		h1 := cpuJob("holder-1", 1, 4)
		h2 := cpuJob("holder-2", 1, 4)
		h1.Variants[0].Target = contract.ExecutionTarget{OS: "darwin", Arch: "arm64", Platform: "cpu"}
		h2.Variants[0].Target = h1.Variants[0].Target
		run(&m, &h1, t0.Add(-time.Minute))
		run(&m, &h2, t0.Add(-time.Minute))
		by := t0.Add(5 * time.Second)
		forecastInFixture(&m, &h1, by)
		m.Running[1].Stopping, m.Running[1].ReleaseBy = true, by
		h2.State, h2.Running = contract.StateStopping, &m.Running[1]
		w1 := cpuJob("waiter-1", 1, 4)
		w2 := cpuJob("waiter-2", 1, 4)
		w3 := cpuJob("waiter-3", 1, 4)
		for _, j := range []*contract.JobView{&w1, &w2, &w3} {
			j.Class = "production"
			j.Variants[0].Target = h1.Variants[0].Target
		}
		w2.Queued = w1.Queued.Add(time.Second)
		w3.Queued = w2.Queued.Add(time.Second)

		p := planChecked(t, snapshot([]contract.MachineView{m}, h1, h2, w1, w2, w3))
		if len(p.ReleaseClaims) != 2 || startOf(p, w3.ID) != nil {
			t.Fatalf("claims=%+v, starts=%+v, want two macOS job-slot claims only", p.ReleaseClaims, p.Starts)
		}
	})

	t.Run("equal release deadline prefers one needed holder over two", func(t *testing.T) {
		m := node("host", 16, 15, card{"xpu:0", "xpu", 24}, card{"xpu:1", "xpu", 24}, card{"xpu:2", "xpu", 24})
		h0 := cardJob("h0", "xpu", 1, 1, 3, 24)
		h1 := cardJob("h1", "xpu", 1, 1, 4, 24)
		h2 := cardJob("h2", "xpu", 1, 1, 4, 24)
		run(&m, &h0, t0.Add(-time.Minute), "xpu:0")
		run(&m, &h1, t0.Add(-time.Minute), "xpu:1")
		run(&m, &h2, t0.Add(-time.Minute), "xpu:2")
		by := t0.Add(3 * time.Second)
		for i, j := range []*contract.JobView{&h0, &h1, &h2} {
			m.Running[i].Stopping, m.Running[i].ReleaseBy = true, by
			j.State, j.Running = contract.StateStopping, &m.Running[i]
		}
		prod := cardJob("prod", "xpu", 1, 1, 8, 24)
		prod.Class = "production"

		p := planChecked(t, snapshot([]contract.MachineView{m}, h0, h1, h2, prod))
		claim := p.ReleaseClaims[prod.ID]
		if len(claim.Holders) != 1 || !slices.Equal(claim.Devices, []string{"xpu:1"}) {
			t.Fatalf("claim=%+v, want single-holder claim on xpu:1", claim)
		}
	})

	t.Run("wide 16-card hosts with 24 waiters pack claims across all hosts", func(t *testing.T) {
		s := wideHostsSnapshot(true)
		p := planChecked(t, s)
		if len(p.ReleaseClaims) != 15 || len(p.Stops) != 0 {
			t.Fatalf("claims=%d stops=%d, want 15 zero-stop claims across three 16-card hosts", len(p.ReleaseClaims), len(p.Stops))
		}
	})

	t.Run("multi-dimensional greedy prunes redundant holder smallest-first", func(t *testing.T) {
		// Host has 18 cores and 18 GiB RAM (2 cores and 2 GiB free), with three
		// equal-deadline stopping holders leaving a 10-core, 10-GiB deficit:
		//   mid: 6 cores, 6 GiB (highest initial 2D progress score 1.2)
		//   ram: 2 cores, 8 GiB (score 1.0)
		//   cpu: 8 cores, 2 GiB (score 1.0)
		// Greedy picks mid, then cpu, then ram; smallest-first pruning drops mid
		// because ram + cpu already covers the 10-core, 10-GiB deficit cleanly.
		m := node("host", 18, 18)
		mid := cpuJob("mid", 6, 6)
		ram := cpuJob("ram", 2, 8)
		cpu := cpuJob("cpu", 8, 2)
		run(&m, &mid, t0.Add(-time.Minute))
		run(&m, &ram, t0.Add(-time.Minute))
		run(&m, &cpu, t0.Add(-time.Minute))
		by := t0.Add(3 * time.Second)
		for i, j := range []*contract.JobView{&mid, &ram, &cpu} {
			m.Running[i].Stopping, m.Running[i].ReleaseBy = true, by
			j.State, j.Running = contract.StateStopping, &m.Running[i]
		}
		prod := cpuJob("prod", 12, 12)
		prod.Class = "production"

		p := planChecked(t, snapshot([]contract.MachineView{m}, mid, ram, cpu, prod))
		got := p.ReleaseClaims[prod.ID].Holders
		want := []contract.AttemptRef{ram.Running.Ref, cpu.Running.Ref}
		if len(got) != 2 || !slices.Contains(got, want[0]) || !slices.Contains(got, want[1]) {
			t.Fatalf("claim=%+v, want redundant mid pruned leaving %+v", got, want)
		}
	})
}

func wideHostsSnapshot(stopping bool) contract.Snapshot {
	const hosts, perHost, waiters = 3, 16, 24
	var ms []contract.MachineView
	var jobs []contract.JobView
	for hi := range hosts {
		cards := make([]card, perHost)
		for ci := range perHost {
			cards[ci] = card{fmt.Sprintf("xpu:%d", ci), "xpu", 24}
		}
		m := node(fmt.Sprintf("host-%d", hi), 64, 256, cards...)
		for ci := range perHost {
			h := cardJob(fmt.Sprintf("h-%d-%d", hi, ci), "xpu", 1, 2, 8, 24)
			run(&m, &h, t0.Add(-time.Minute), cards[ci].id)
			if stopping {
				a := &m.Running[len(m.Running)-1]
				a.Stopping, a.ReleaseBy = true, t0.Add(time.Duration(3+(ci%4))*time.Second)
				h.State, h.Running = contract.StateStopping, a
			}
			jobs = append(jobs, h)
		}
		ms = append(ms, m)
	}
	for wi := range waiters {
		w := cardJob(fmt.Sprintf("w-%d", wi), "xpu", 1, 4, 16, 72)
		w.Class = "production"
		w.Variants[0].Shardable = true
		w.Queued = t0.Add(time.Duration(wi) * time.Second)
		jobs = append(jobs, w)
	}
	return snapshot(ms, jobs...)
}

func BenchmarkWideHostsReleasePlanning(b *testing.B) {
	for _, tc := range []struct {
		name     string
		stopping bool
	}{
		{name: "stopping_holders", stopping: true},
		{name: "running_holders", stopping: false},
	} {
		b.Run(tc.name, func(b *testing.B) {
			s := wideHostsSnapshot(tc.stopping)
			b.ResetTimer()
			for range b.N {
				New().Plan(s)
			}
		})
	}
}

func sharedCardStoppingSnapshot(holders int, cardGiB, waiterMiB uint64) contract.Snapshot {
	const mib = uint64(1) << 20
	m := node("host", 128, 256, card{"cuda:0", "cuda", cardGiB})
	by := t0.Add(5 * time.Second)
	jobs := make([]contract.JobView, 0, holders+1)
	for i := range holders {
		j := cardJob(fmt.Sprintf("h-%02d", i), "cuda", 1, 1, 0, 0)
		commit := uint64(64+i) * mib
		j.Variants[0].FirstRunHost = commit
		j.Variants[0].FirstRunDevice = commit
		run(&m, &j, t0.Add(-time.Minute), "cuda:0")
		a := &m.Running[len(m.Running)-1]
		a.Stopping, a.ReleaseBy = true, by
		j.State, j.Running = contract.StateStopping, a
		jobs = append(jobs, j)
	}
	waiter := cardJob("prod", "cuda", 1, 1, 1, 0)
	waiter.Class = "production"
	waiter.Variants[0].FirstRunDevice = waiterMiB * mib
	jobs = append(jobs, waiter)
	return snapshot([]contract.MachineView{m}, jobs...)
}

func TestClaimReleasePolynomialSpeed(t *testing.T) {
	for _, tc := range []struct {
		name      string
		holders   int
		cardGiB   uint64
		waiterMiB uint64
		wantMin   int
	}{
		// Reviewer's 26-holder fixture: distinct 64..89 MiB commitments on one shared card.
		{name: "26_holders_distinct_64_89_MiB", holders: 26, cardGiB: 2, waiterMiB: 1024, wantMin: 12},
		// 64 holders with distinct 64..127 MiB commitments on one shared card.
		{name: "64_holders_distinct_commitments", holders: 64, cardGiB: 8, waiterMiB: 5120, wantMin: 27},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := sharedCardStoppingSnapshot(tc.holders, tc.cardGiB, tc.waiterMiB)
			p := planChecked(t, s)
			claim := p.ReleaseClaims["prod"]
			if len(p.Stops) != 0 || !slices.Equal(claim.Devices, []string{"cuda:0"}) || len(claim.Holders) != tc.wantMin {
				t.Fatalf("stops=%d claim=%+v, want 0 stops on cuda:0 with %d claimed holders", len(p.Stops), claim, tc.wantMin)
			}
			res := testing.Benchmark(func(b *testing.B) {
				for range b.N {
					New().Plan(s)
				}
			})
			limit := 5 * time.Millisecond
			if raceEnabled {
				limit *= 10
			}
			if per := time.Duration(res.NsPerOp()); per > limit {
				t.Fatalf("%s: %v per pass, want under %v", tc.name, per, limit)
			} else {
				t.Logf("%s: %v per pass (%d claimed holders)", tc.name, per, len(claim.Holders))
			}
		})
	}
}

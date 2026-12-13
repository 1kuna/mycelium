package plantrace

import (
	"errors"
	"fmt"
	"io"
	"reflect"
	"slices"

	"mycelium/v7/contract"
	"mycelium/v7/plan"
)

type delivery struct {
	machine string
	offered bool
	started bool
}

type Baseline struct {
	Plans, Grants, Contacts, Offers, Started int
}

// Verify checks a complete private interval at the recording revision.
// Reports for work already running at capture start supply no start evidence.
func Verify(r io.Reader) (Baseline, error) {
	var b Baseline
	grants := map[contract.AttemptRef]*delivery{}
	initial := map[contract.AttemptRef]string{}
	early := map[contract.AttemptRef]string{}
	for seq := uint64(1); ; seq++ {
		e, err := Read(r)
		if err != nil || e.Sequence != seq {
			return b, fmt.Errorf("incomplete recording at event %d", seq)
		}
		if end := e.Complete; end != nil {
			if end.Events != seq-1 || end.Dropped != 0 || e.Plan != nil || e.Contact != nil {
				return b, errors.New("invalid completion or dropped events")
			}
			if _, err := Read(r); err != io.EOF {
				return b, errors.New("data after completion")
			}
			if b.Started == 0 || b.Started != b.Grants {
				return b, errors.New("insufficient confirmed grant-to-start evidence")
			}
			return b, nil
		}
		if (e.Plan == nil) == (e.Contact == nil) {
			return b, fmt.Errorf("invalid event %d", seq)
		}
		if c := e.Contact; c != nil {
			b.Contacts++
			// The report precedes the reply. A resend cannot acknowledge itself.
			for _, report := range c.Reports {
				g := grants[report.Ref]
				if g == nil {
					if !report.Started {
						continue
					}
					if b.Plans == 0 {
						if prior, ok := early[report.Ref]; ok && prior != c.Machine.ID {
							return b, fmt.Errorf("conflicting initial custody at event %d", seq)
						}
						early[report.Ref] = c.Machine.ID
					} else if initial[report.Ref] != c.Machine.ID {
						return b, fmt.Errorf("unknown started attempt at event %d", seq)
					}
					continue
				}
				if !g.offered || g.machine != c.Machine.ID {
					return b, fmt.Errorf("unmatched report at event %d", seq)
				}
				if report.Started && !g.started {
					b.Started++
					g.started = true
				}
			}
			for _, ref := range c.Starts {
				g := grants[ref]
				if g == nil || g.machine != c.Machine.ID {
					return b, fmt.Errorf("unmatched offer at event %d", seq)
				}
				g.offered = true
				b.Offers++
			}
			continue
		}
		d := e.Plan
		if b.Plans == 0 {
			for _, m := range d.Input.Machines {
				for _, a := range m.Running {
					initial[a.Ref] = m.ID
				}
			}
			for ref, machine := range early {
				if initial[ref] != machine {
					return b, errors.New("unconfirmed initial custody")
				}
			}
		}
		b.Plans++
		got := plan.New().Plan(d.Input)
		if !slices.Equal(got.Ranked, d.Ranked) || !reflect.DeepEqual(got.Starts, d.Starts) ||
			!slices.Equal(got.Stops, d.Stops) || !reflect.DeepEqual(got.PrewarmJobs, d.PrewarmJobs) ||
			len(d.Grants) != len(d.Starts) {
			return b, fmt.Errorf("baseline diverged at event %d", seq)
		}
		if errs := plan.Check(d.Input, got); len(errs) > 0 {
			return b, fmt.Errorf("%d invariant failures at event %d", len(errs), seq)
		}
		for i, ref := range d.Grants {
			st := d.Starts[i]
			if ref.Job != st.Job || ref.Attempt < 1 || grants[ref] != nil || initial[ref] != "" {
				return b, fmt.Errorf("invalid grant at event %d", seq)
			}
			grants[ref] = &delivery{machine: st.Machine}
			b.Grants++
		}
	}
}

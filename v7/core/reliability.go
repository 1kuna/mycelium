package core

import (
	"cmp"
	"encoding/json"
	"slices"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/internal/paged"
	"mycelium/v7/store"
)

// endedAttempt is the part of a retained attempt that says how it ended.
type endedAttempt struct {
	Ref       contract.AttemptRef   `json:"ref"`
	Machine   string                `json:"machine"`
	GrantedAt time.Time             `json:"granted_at"`
	StartedAt *time.Time            `json:"started_at"`
	EndedAt   *time.Time            `json:"ended_at"`
	Phase     contract.AttemptPhase `json:"phase"`
	Stop      *store.StopOrder      `json:"stop"`
	Outcome   contract.Outcome      `json:"outcome"`
	Cause     *contract.Cause       `json:"cause"`
}

// fault names why the attempt failed its job through no doing of the job or
// of a planned stop. It is empty for every other ending.
func (a *endedAttempt) fault() string {
	turnedBack := a.Phase == contract.PhaseRefused && a.Outcome == contract.OutcomePlanned && a.Stop == nil
	lost := a.Cause != nil && a.Cause.Code == contactExpired.Code
	c := a.Cause
	switch {
	case a.Outcome != contract.OutcomeHostFault && !turnedBack && !lost:
		return ""
	case c == nil:
		return "no_cause_reported"
	case c.DetailCode == "package_platform_unsupported":
		return "" // the job's package doesn't support the machine
	}
	return cmp.Or(c.DetailCode, c.Code, c.Operation+"_"+c.Class)
}

func (q *Queue) Reliability(from, through time.Time) (contract.Reliability, error) {
	return q.local().reliability(from, through)
}

// reliability reads retained attempts, so any period in the retention window
// can be measured again, including one from before a deploy.
func (q queueView) reliability(from, through time.Time) (contract.Reliability, error) {
	attempts := map[string][]endedAttempt{}
	add := func(a endedAttempt) { attempts[a.Ref.Job] = append(attempts[a.Ref.Job], a) }
	var err error
	if q.pin != nil {
		err = planRows(q.pin, store.Attempts, func(v *paged.View, n int64) error {
			var a endedAttempt
			if err := readJSON(v, store.Column(store.Attempts, n, "data"), &a); err != nil {
				return err
			}
			add(a)
			return nil
		})
	} else {
		err = q.read(func(tx *store.Tx) error {
			return tx.Scan(store.Attempts, "", nil, func(_ string, data []byte) error {
				var a endedAttempt
				if err := json.Unmarshal(data, &a); err != nil {
					return err
				}
				add(a)
				return nil
			})
		})
	}
	if err != nil {
		return contract.Reliability{}, err
	}
	return tallyReliability(attempts, from, through), nil
}

func tallyReliability(attempts map[string][]endedAttempt, from, through time.Time) contract.Reliability {
	var out contract.Reliability
	faults := map[string]*contract.AttemptTally{}
	yields := &contract.AttemptTally{Cause: string(contract.StopYield)}
	for _, runs := range attempts {
		var ran, affected, interrupted, yielded bool
		counted := map[string]bool{}
		for i := range runs {
			a := &runs[i]
			if a.EndedAt == nil || a.EndedAt.Before(from) || a.EndedAt.After(through) {
				continue
			}
			ran = true
			hours := a.EndedAt.Sub(a.GrantedAt).Hours()
			fault := a.fault()
			if fault == "" && a.StartedAt != nil && a.Outcome == contract.OutcomePlanned && a.Stop != nil && a.Stop.Cause == contract.StopYield {
				if tookRoom(attempts[a.Stop.For], a) {
					yields.Attempts++
					yields.Hours += hours
					yielded = true
				} else {
					fault = "unused_scarce_yield"
				}
			}
			if fault == "" {
				continue
			}
			t := faults[fault]
			if t == nil {
				t = &contract.AttemptTally{Cause: fault}
				faults[fault] = t
			}
			t.Attempts++
			t.Hours += hours
			if !counted[fault] {
				counted[fault] = true
				t.Jobs++
			}
			affected = true
			interrupted = interrupted || a.StartedAt != nil
		}
		out.Ran += count(ran)
		out.Affected += count(affected)
		out.Interrupted += count(interrupted)
		yields.Jobs += count(yielded)
	}
	for _, t := range faults {
		out.Faults = append(out.Faults, *t)
	}
	slices.SortFunc(out.Faults, func(a, b contract.AttemptTally) int {
		return cmp.Or(cmp.Compare(b.Jobs, a.Jobs), cmp.Compare(b.Attempts, a.Attempts), cmp.Compare(a.Cause, b.Cause))
	})
	if yields.Attempts > 0 {
		out.Yields = yields
	}
	return out
}

func count(b bool) int {
	if b {
		return 1
	}
	return 0
}

// tookRoom reports whether the job a stop was made for went on to run on, or
// still holds, the machine that stop freed.
func tookRoom(beneficiary []endedAttempt, stopped *endedAttempt) bool {
	return slices.ContainsFunc(beneficiary, func(b endedAttempt) bool {
		return b.Machine == stopped.Machine && !b.GrantedAt.Before(stopped.Stop.At) && (b.StartedAt != nil || b.EndedAt == nil)
	})
}

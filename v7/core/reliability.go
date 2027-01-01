package core

import (
	"cmp"
	"context"
	"encoding/json"
	"slices"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/store"
)

// endedAttempt is the part of a retained attempt that says how it ended.
type endedAttempt struct {
	WorkerStartedAt *time.Time               `json:"worker_started_at"`
	Timing          *contract.ResultTiming   `json:"result_timing"`
	CPU             *contract.CPUUse         `json:"cpu"`
	Target          contract.ExecutionTarget `json:"target"`
	Class           string                   `json:"class"`
	PipelineParent  string                   `json:"pipeline_parent"`
	Ref             contract.AttemptRef      `json:"ref"`
	Machine         string                   `json:"machine"`
	GrantedAt       time.Time                `json:"granted_at"`
	StartedAt       *time.Time               `json:"started_at"`
	EndedAt         *time.Time               `json:"ended_at"`
	Phase           contract.AttemptPhase    `json:"phase"`
	Stop            *store.StopOrder         `json:"stop"`
	Outcome         contract.Outcome         `json:"outcome"`
	Cause           *contract.Cause          `json:"cause"`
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
	case c.PackagesRefused():
		return "" // the job's packages don't suit the machine, or any
	}
	return cmp.Or(c.DetailCode, c.Code, c.Operation+"_"+c.Class)
}

// interruption identifies a fault or a scheduling interruption. The detailed
// fault tally reports policy stops separately when they are useful.
func (a *endedAttempt) interruption(attempts map[string][]endedAttempt) string {
	if fault := a.fault(); fault != "" {
		return fault
	}
	if a.StartedAt != nil && a.Outcome == contract.OutcomePlanned && a.Stop != nil {
		switch a.Stop.Cause {
		case contract.StopRank, contract.StopPreempt:
			return string(a.Stop.Cause)
		case contract.StopYield:
			if tookRoom(attempts[a.Stop.For], a) {
				return string(contract.StopYield)
			}
			return "unused_scarce_yield"
		}
	}
	return ""
}

func (a *endedAttempt) commandFailed(exit *int) bool {
	if a.Outcome != contract.OutcomeJobFault || a.Cause == nil || a.Cause.Class != "command_exit" {
		return false
	}
	code := cmp.Or(a.Cause.ExitCode, exit)
	return code != nil && *code != 0
}

// HostHistory reads retained attempts without taking the queue lock.
func (q *Queue) HostHistory(ctx context.Context, machine string) ([]contract.HostAttempt, error) {
	out := []contract.HostAttempt{}
	err := q.read(func(tx *store.Tx) error {
		const finished = "json_extract(data, '$.machine') = ? AND json_extract(data, '$.ended_at') IS NOT NULL"
		return tx.Scan(store.Attempts, finished, []any{machine}, func(_ string, data []byte) error {
			if err := ctx.Err(); err != nil {
				return err
			}
			var a contract.HostAttempt
			if err := json.Unmarshal(data, &a); err != nil {
				return err
			}
			out = append(out, a)
			return nil
		})
	})
	if err != nil {
		return nil, err
	}
	slices.SortFunc(out, func(a, b contract.HostAttempt) int {
		return cmp.Or(b.EndedAt.Compare(a.EndedAt), cmp.Compare(a.Ref.Job, b.Ref.Job), cmp.Compare(b.Ref.Attempt, a.Ref.Attempt))
	})
	return out, nil
}

func readEndedAttempts(ctx context.Context, tx *store.Tx) (map[string][]endedAttempt, error) {
	attempts := map[string][]endedAttempt{}
	err := tx.Scan(store.Attempts, "", nil, func(_ string, data []byte) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		var a endedAttempt
		if err := json.Unmarshal(data, &a); err != nil {
			return err
		}
		attempts[a.Ref.Job] = append(attempts[a.Ref.Job], a)
		return nil
	})
	return attempts, err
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
			fault := a.interruption(attempts)
			switch fault {
			case string(contract.StopYield):
				yields.Attempts++
				yields.Hours += hours
				yielded = true
				continue
			case "", string(contract.StopRank), string(contract.StopPreempt):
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

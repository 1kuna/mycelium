package core

import (
	"context"
	"encoding/json"
	"slices"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/store"
)

type healthJob struct {
	State       contract.JobState `json:"state"`
	Queued      time.Time         `json:"queued"`
	Finished    *time.Time        `json:"finished_at"`
	Attempt     int               `json:"attempt"`
	LastGranted int               `json:"last_granted"`
	Starts      int               `json:"starts"`
	ExitCode    *int              `json:"exit_code"`
	Children    []string          `json:"children"`
	Spec        struct {
		After           *struct{}                  `json:"after"`
		FanOut          *struct{}                  `json:"fan_out"`
		Pipeline        *struct{}                  `json:"pipeline"`
		Targets         []contract.ExecutionTarget `json:"targets"`
		AllowedMachines []string                   `json:"allowed_machines"`
	} `json:"spec"`
}

// Both reports reuse the same attempt scan and read snapshot, outside q.mu.
func (q *Queue) ReadHealthHistory(ctx context.Context, from, through, now time.Time) (out contract.Reliability, history contract.HealthHistory, err error) {
	start := through.Add(-2 * contract.HealthWindow)
	middle := start.Add(contract.HealthWindow)
	var day [2]contract.HealthDay
	var waits [2][]float64
	var attempts map[string][]endedAttempt
	err = q.read(func(tx *store.Tx) error {
		attempts, err = readEndedAttempts(ctx, tx)
		if err != nil {
			return err
		}
		return tx.Scan(store.Jobs, "finished > ? OR live=1", []any{start.UnixNano()}, func(id string, data []byte) error {
			if err := ctx.Err(); err != nil {
				return err
			}
			var j healthJob
			if err := json.Unmarshal(data, &j); err != nil {
				return err
			}
			var interrupted, commandFailed, firstTry bool
			var first time.Time
			var run float64
			var timed int
			for _, a := range attempts[id] {
				if a.EndedAt == nil || a.EndedAt.After(through) {
					continue
				}
				if a.EndedAt.After(start) && a.Target.Platform == "cpu" && a.CPU != nil && a.StartedAt != nil &&
					a.PipelineParent == "" && a.Class != "production" && a.Class != "interactive" {
					d := &day[count(a.EndedAt.After(middle))]
					hours := a.CPU.Seconds / 3600
					d.CPUHours += hours
					if len(j.Spec.AllowedMachines) == 1 {
						d.OneHostHours += hours
					} else if targets := j.Spec.Targets; len(targets) > 0 && targets[0].OS != "" &&
						!slices.ContainsFunc(targets, func(t contract.ExecutionTarget) bool { return t.OS != targets[0].OS }) {
						d.OneOSHours += hours
					}
				}
				if j.Finished == nil || a.EndedAt.After(*j.Finished) {
					continue
				}
				interrupted = interrupted || a.interruption(attempts) != ""
				if a.Ref.Attempt == j.Attempt {
					firstTry = j.Attempt == 1 && j.LastGranted <= 1 && j.Starts == 1 && len(attempts[id]) == 1 &&
						a.Outcome == contract.OutcomeAccepted && a.StartedAt != nil
					commandFailed = a.commandFailed(j.ExitCode)
				}
				if a.Timing != nil && a.Timing.CommandSeconds != nil && a.StartedAt != nil && a.WorkerStartedAt != nil &&
					!a.WorkerStartedAt.Before(a.GrantedAt) && !a.WorkerStartedAt.After(*a.StartedAt) {
					timed++
					run += *a.Timing.CommandSeconds
					if first.IsZero() || a.WorkerStartedAt.Before(first) {
						first = *a.WorkerStartedAt
					}
				}
			}
			if j.Finished == nil || !j.Finished.After(start) || j.Finished.After(through) ||
				(j.State != contract.StateSucceeded && j.State != contract.StateFailed) ||
				len(j.Children) > 0 || j.Spec.FanOut != nil || j.Spec.Pipeline != nil {
				return nil
			}
			i := count(j.Finished.After(middle))
			d := &day[i]
			d.Finished++
			switch {
			case j.State == contract.StateSucceeded && firstTry:
				d.FirstTry++
			case interrupted:
				d.Interrupted++
			case commandFailed:
				d.CommandFailed++
			default:
				d.Unknown++
			}
			if j.Spec.After == nil && j.Starts > 0 {
				if timed != j.Starts || j.Queued.IsZero() || first.Before(j.Queued) {
					d.MissingTiming++
				} else if run <= contract.ShortJobSeconds {
					waits[i] = append(waits[i], first.Sub(j.Queued).Seconds())
				}
			}
			return nil
		})
	})
	if err != nil {
		return out, history, err
	}
	for i, samples := range waits {
		slices.Sort(samples)
		if n := len(samples); n > 0 {
			median := (samples[(n-1)/2] + samples[n/2]) / 2
			day[i].ShortJobs, day[i].MedianSeconds, day[i].P90Seconds = n, &median, &samples[n-1-n/10]
		}
	}
	cutoff := now.Add(-RecordRetention)
	if !middle.Before(cutoff) {
		history.Latest = &day[1]
	}
	if !start.Before(cutoff) {
		history.Previous = &day[0]
	}
	return tallyReliability(attempts, from, through), history, nil
}

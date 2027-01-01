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

const shortCommandSeconds = 60

// HealthHistory compares two adjacent days of retained queue records.
type HealthHistory struct {
	Latest   HealthDay `json:"latest"`
	Previous HealthDay `json:"previous"`
}

type HealthDay struct {
	From         time.Time     `json:"from"`
	Through      time.Time     `json:"through"`
	Unavailable  string        `json:"unavailable,omitempty"`
	FirstTry     *FirstTry     `json:"first_try,omitempty"`
	CPUPlacement *CPUPlacement `json:"cpu_placement,omitempty"`
	ShortWait    *ShortWait    `json:"short_job_wait,omitempty"`
	waits        []float64
	restrictions map[string]float64
}

type FirstTry struct {
	Finished  int `json:"finished"`
	Succeeded int `json:"succeeded_first_try"`
	Job       int `json:"job_failure"`
	Mycelium  int `json:"mycelium_interruption"`
	Unknown   int `json:"unknown"`
}

type CPUPlacement struct {
	Unavailable       string           `json:"share_unavailable"`
	MeteredHours      float64          `json:"metered_cpu_hours_on_ended_attempts"`
	UnmeteredAttempts int              `json:"attempts_without_cpu_time"`
	Restrictions      []CPURestriction `json:"recorded_restrictions,omitempty"`
}

type CPURestriction struct {
	Reason string  `json:"reason"`
	Hours  float64 `json:"cpu_hours"`
}

type ShortWait struct {
	Unavailable   string   `json:"unavailable,omitempty"`
	Jobs          int      `json:"jobs"`
	MissingTiming int      `json:"started_jobs_missing_complete_timing"`
	MaxRunSeconds int      `json:"max_command_seconds"`
	MedianSeconds *float64 `json:"median_seconds,omitempty"`
	P90Seconds    *float64 `json:"p90_seconds,omitempty"`
}

// Only the fields these counts use are decoded. No commands, output lists,
// or shared manifests are needed.
type healthJob struct {
	State       contract.JobState `json:"state"`
	Queued      time.Time         `json:"queued"`
	FinishedAt  *time.Time        `json:"finished_at"`
	Attempt     int               `json:"attempt"`
	LastGranted int               `json:"last_granted"`
	Starts      int               `json:"starts"`
	Spec        struct {
		After           *struct{}                  `json:"after"`
		FanOut          *struct{}                  `json:"fan_out"`
		Pipeline        *struct{}                  `json:"pipeline"`
		Targets         []contract.ExecutionTarget `json:"targets"`
		AllowedMachines []string                   `json:"allowed_machines"`
	} `json:"spec"`
	Children []string `json:"children"`
}

// ReadHealthHistory uses one database snapshot, without taking q.mu. The old
// detailed reliability breakdown reuses the attempt read for the comparison.
func (q *Queue) ReadHealthHistory(ctx context.Context, from, through, now time.Time) (contract.Reliability, json.RawMessage, error) {
	reliability, history, err := q.healthHistory(ctx, from, through, now)
	if err != nil {
		return reliability, nil, err
	}
	data, err := json.Marshal(history)
	return reliability, data, err
}

func (q *Queue) healthHistory(ctx context.Context, from, through, now time.Time) (contract.Reliability, HealthHistory, error) {
	var history HealthHistory
	history.Latest.Through = through
	history.Latest.From = through.Add(-contract.HealthWindow)
	history.Previous.Through = history.Latest.From
	history.Previous.From = history.Previous.Through.Add(-contract.HealthWindow)
	days := []*HealthDay{&history.Previous, &history.Latest}
	var attempts map[string][]endedAttempt
	err := q.read(func(tx *store.Tx) error {
		var err error
		attempts, err = readEndedAttempts(ctx, tx)
		if err != nil {
			return err
		}
		for _, day := range days {
			if day.From.Before(now.Add(-RecordRetention)) {
				day.Unavailable = "Some records for this day are past the queue's retention window."
				continue
			}
			day.FirstTry = &FirstTry{}
			day.CPUPlacement = &CPUPlacement{
				Unavailable: "The queue does not retain which systems could have run each job.",
			}
			day.ShortWait = &ShortWait{MaxRunSeconds: shortCommandSeconds}
			day.restrictions = map[string]float64{}
		}
		return tx.Scan(store.Jobs, "finished > ? OR live=1", []any{history.Previous.From.UnixNano()}, func(id string, data []byte) error {
			if err := ctx.Err(); err != nil {
				return err
			}
			var j healthJob
			if err := json.Unmarshal(data, &j); err != nil {
				return err
			}
			for _, day := range days {
				day.add(j, attempts[id])
			}
			return nil
		})
	})
	if err != nil {
		return contract.Reliability{}, HealthHistory{}, err
	}
	for _, day := range days {
		day.finish()
	}
	return tallyReliability(attempts, from, through), history, nil
}

func (d *HealthDay) contains(at *time.Time) bool {
	return at != nil && at.After(d.From) && !at.After(d.Through)
}

func (d *HealthDay) add(j healthJob, attempts []endedAttempt) {
	if d.Unavailable != "" {
		return
	}
	for _, a := range attempts {
		if a.Target.Platform == "cpu" && contract.JobTier(a.Class, "") >= contract.JobTier("experiment", "urgent") &&
			a.StartedAt != nil && a.PipelineParent == "" && d.contains(a.EndedAt) {
			if a.CPU == nil {
				d.CPUPlacement.UnmeteredAttempts++
				continue
			}
			hours := a.CPU.Seconds / 3600
			d.CPUPlacement.MeteredHours += hours
			if reason := j.cpuRestriction(); reason != "" {
				d.restrictions[reason] += hours
			}
		}
	}
	if !d.contains(j.FinishedAt) || j.State != contract.StateSucceeded && j.State != contract.StateFailed ||
		len(j.Children) != 0 || j.Spec.FanOut != nil || j.Spec.Pipeline != nil {
		return
	}
	d.FirstTry.add(j, attempts)
	if j.Spec.After == nil && j.Starts > 0 {
		d.shortWait(j, attempts)
	}
}

func (j healthJob) cpuRestriction() string {
	if len(j.Spec.AllowedMachines) == 1 {
		return "One computer listed by the job"
	}
	if len(j.Spec.Targets) == 0 {
		return ""
	}
	os := j.Spec.Targets[0].OS
	if os == "" || slices.ContainsFunc(j.Spec.Targets, func(t contract.ExecutionTarget) bool { return t.OS != os }) {
		return ""
	}
	switch os {
	case "darwin":
		os = "macOS"
	case "linux":
		os = "Linux"
	case "windows":
		os = "Windows"
	}
	return "Only " + os + " listed by the job"
}

func (f *FirstTry) add(j healthJob, attempts []endedAttempt) {
	f.Finished++
	if j.State == contract.StateSucceeded && j.Attempt == 1 && j.LastGranted <= 1 && j.Starts == 1 && len(attempts) == 1 {
		a := attempts[0]
		if a.Ref.Attempt == 1 && a.StartedAt != nil && a.Outcome == contract.OutcomeAccepted {
			f.Succeeded++
			return
		}
	}
	// Count an explicit interruption anywhere on the path to a result.
	// A command exit, a failed check or a generic build failure is ambiguous.
	jobFault := false
	for _, a := range attempts {
		if a.EndedAt == nil || a.EndedAt.After(*j.FinishedAt) {
			continue
		}
		if a.Stop != nil && a.Outcome == contract.OutcomePlanned {
			switch a.Stop.Cause {
			case contract.StopRank, contract.StopPreempt, contract.StopYield:
				f.Mycelium++
				return
			}
		}
		if a.Cause == nil {
			continue
		}
		switch a.Cause.Code {
		case contactExpired.Code, contract.CauseMemoryHeadroom, contract.CauseDiskHeadroom, contract.CauseIsolatedBuildUnavailable,
			contract.CauseImplementationChanged, contract.CodeFileStoreUnavailable:
			f.Mycelium++
			return
		case "tool_path_conflict", "workdir_invalid", "job_environment_invalid":
			jobFault = jobFault || (a.Ref.Attempt == j.Attempt && a.Outcome == contract.OutcomeJobFault)
		}
	}
	if jobFault {
		f.Job++
	} else {
		f.Unknown++
	}
}

func (d *HealthDay) shortWait(j healthJob, attempts []endedAttempt) {
	var first time.Time
	var run float64
	var timed int
	for _, a := range attempts {
		if a.StartedAt == nil || a.EndedAt == nil || a.EndedAt.After(*j.FinishedAt) ||
			a.Timing == nil || a.Timing.CommandSeconds == nil ||
			a.WorkerStartedAt == nil || a.WorkerStartedAt.Before(a.GrantedAt) || a.WorkerStartedAt.After(*a.StartedAt) {
			continue
		}
		timed++
		run += *a.Timing.CommandSeconds
		if first.IsZero() || a.WorkerStartedAt.Before(first) {
			first = *a.WorkerStartedAt
		}
	}
	if timed != j.Starts || j.Queued.IsZero() || first.Before(j.Queued) {
		d.ShortWait.MissingTiming++
	} else if run <= shortCommandSeconds {
		d.waits = append(d.waits, first.Sub(j.Queued).Seconds())
	}
}

func (d *HealthDay) finish() {
	if d.Unavailable != "" {
		return
	}
	for reason, hours := range d.restrictions {
		d.CPUPlacement.Restrictions = append(d.CPUPlacement.Restrictions, CPURestriction{reason, hours})
	}
	slices.SortFunc(d.CPUPlacement.Restrictions, func(a, b CPURestriction) int {
		return cmp.Or(cmp.Compare(b.Hours, a.Hours), cmp.Compare(a.Reason, b.Reason))
	})
	slices.Sort(d.waits)
	n := len(d.waits)
	d.ShortWait.Jobs = n
	if n > 0 {
		median := (d.waits[(n-1)/2] + d.waits[n/2]) / 2
		p90 := d.waits[n-1-n/10]
		d.ShortWait.MedianSeconds, d.ShortWait.P90Seconds = &median, &p90
	} else if d.ShortWait.MissingTiming > 0 {
		d.ShortWait.Unavailable = "No short jobs had complete start and command timing for this day."
	}
	d.waits, d.restrictions = nil, nil
}

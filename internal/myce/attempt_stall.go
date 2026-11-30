package myce

import (
	"fmt"
	"math"
	"time"
)

// AttemptStall is advisory evidence captured when the attempt crossed its bound.
// It stays stable across idle check-ins so observers get one revision per change.
type AttemptStall struct {
	Kind                string  `json:"kind"`
	Basis               string  `json:"basis"`
	Attempt             int     `json:"attempt"`
	ElapsedSeconds      float64 `json:"elapsed_seconds"`
	IdleSeconds         float64 `json:"idle_seconds"`
	BoundSeconds        float64 `json:"bound_seconds"`
	Checkins            int     `json:"checkins"`
	DurationSamples     int     `json:"duration_samples,omitempty"`
	CPU                 string  `json:"cpu"`
	IO                  string  `json:"io"`
	WorkDir             string  `json:"work_dir"`
	ApplicationProgress string  `json:"application_progress"`
	LogOutput           string  `json:"log_output"`
}

func (s AttemptStall) String() string {
	basis := fmt.Sprintf("%d check-ins without observed progress", s.Checkins)
	if s.DurationSamples > 0 {
		basis = fmt.Sprintf("%.0fs idle, %.0fs elapsed, %.0fs bound from %d matching durations", s.IdleSeconds, s.ElapsedSeconds, s.BoundSeconds, s.DurationSamples)
	}
	return fmt.Sprintf("stalled (%s; CPU %s, I/O %s, work-dir bytes %s, application progress %s, log output %s)", basis, s.CPU, s.IO, s.WorkDir, s.ApplicationProgress, s.LogOutput)
}

type stallProgress struct {
	lastCheckin, since, logAt time.Time
	arrivalAllowance          float64
	checkins                  int
	logOffset                 int64
	appStage                  int
	appCount                  float64
	appUnit                   string
	io                        *AttemptResources // Immutable, validated check-in observation.
}

func (j *Job) canObserveStall() bool {
	return j.State == "running" && j.StartedAt != nil && !j.ReleaseConfirmed && !j.OwnerFrozen && !cancelled(j)
}

func (j *Job) currentStall() *AttemptStall {
	if j.Stall != nil && j.Stall.Attempt == j.Attempt && j.canObserveStall() {
		return j.Stall
	}
	return nil
}

func (q *Queue) stallCadence(m *Machine) float64 {
	q.contactMu.Lock()
	defer q.contactMu.Unlock()
	if c := q.contacts[m.ID]; c != nil && c.session == m.Session {
		if c.period > 0 {
			return c.period.Seconds()
		}
		return c.cadence.Mean
	}
	return 0
}

// Called only for the fenced current attempt, after accepting progress reports.
func (q *Queue) observeAttemptStall(j *Job, m *Machine, r *AttemptReport, oldApp *ApplicationProgress, resources *AttemptResources) {
	if !r.Started || !j.canObserveStall() {
		j.Stall, j.stallProgress = nil, stallProgress{}
		return
	}
	p := &j.stallProgress
	now := q.clock.Now()
	cadence := q.stallCadence(m)
	// Cover a worker's liveness sampling window and require at least two
	// expected arrivals. Fast or batched reports cannot spend the window early.
	window := max(attemptLivenessMaxAge.Seconds(), 2*cadence)
	if gap := now.Sub(p.lastCheckin).Seconds(); p.lastCheckin.IsZero() || gap > p.arrivalAllowance || gap < 0 {
		p.since, p.checkins, j.Stall = now, 0, nil
	} else if now.After(p.lastCheckin) {
		p.checkins++
	}
	p.lastCheckin = now
	p.arrivalAllowance = max(window, q.workerArrivalAllowanceFrom(m, 0).Seconds())
	advance := func(age float64) {
		if age < now.Sub(p.since).Seconds() {
			p.since = now.Add(-time.Duration(age * float64(time.Second)))
			p.checkins, j.Stall = 0, nil
		}
	}
	if p.logAt.After(p.since) {
		p.since, p.checkins, j.Stall = p.logAt, 0, nil
	}

	app := j.ApplicationProgress
	if app != nil && app != oldApp && app.Attempt == j.Attempt && app.Machine == j.Machine && app.Session == j.Session {
		stage := 0
		if app.StageIndex != nil {
			stage = *app.StageIndex
		}
		if stage > p.appStage || stage == p.appStage && (p.appUnit == "" || p.appUnit == app.Unit && app.Completed > p.appCount) {
			p.appStage, p.appCount, p.appUnit = stage, app.Completed, app.Unit
			// Convert relative age to queue time. A delayed report may update
			// the high-water mark but cannot restart a newer silence window.
			if stage > 1 || app.Completed > 0 {
				advance(app.AgeSeconds)
			}
		}
	}

	cpu, dir := "unavailable", "unavailable"
	freshness := max(attemptLivenessMaxAge.Seconds(), cadence)
	signal := func(s LivenessSignal) string {
		if !validLivenessSignal(s) || s.Value == nil || s.Unavailable || s.AgeSeconds > freshness {
			return "unavailable"
		}
		if !s.Compared {
			return "no comparison"
		}
		advance(s.AgeSeconds + s.IdleSeconds)
		return "unchanged"
	}
	if r.Liveness != nil {
		cpu, dir = signal(r.Liveness.CPU), signal(r.Liveness.WorkDir)
	}
	io := "unavailable"
	if resources != nil && resources.IO.Unavailable == "" && !resources.SampledAt.IsZero() && resources.AgeSeconds <= freshness &&
		(resources.IO.ReadBytes != nil || resources.IO.WriteBytes != nil || resources.IO.ReadOps != nil || resources.IO.WriteOps != nil) {
		io = "no comparison"
		if previous := p.io; previous != nil && resources.SampledAt.After(previous.SampledAt) {
			old, next := previous.IO, resources.IO
			for _, pair := range [][2]*uint64{{old.ReadBytes, next.ReadBytes}, {old.WriteBytes, next.WriteBytes}, {old.ReadOps, next.ReadOps}, {old.WriteOps, next.WriteOps}} {
				if pair[0] == nil || pair[1] == nil || *pair[1] < *pair[0] {
					continue
				}
				io = "unchanged"
				if *pair[1] > *pair[0] {
					advance(resources.AgeSeconds)
					break
				}
			}
		}
		if p.io == nil || resources.SampledAt.After(p.io.SampledAt) {
			p.io = resources
		}
	}
	if j.Stall != nil || cadence <= 0 {
		return
	}
	elapsed, idle := now.Sub(*j.StartedAt).Seconds(), now.Sub(p.since).Seconds()
	history := durationRange{}
	if t := j.Timing; t != nil && t.Reason == "" && t.Execution.Attempt == j.Attempt && t.Machine == j.Machine && t.Session == j.Session {
		history = t.Durations
		if history.Samples == 0 && t.LastAcceptedSeconds != nil && validRate(*t.LastAcceptedSeconds) {
			history = history.add(*t.LastAcceptedSeconds) // Predecessor timing records.
		}
	}
	basis, bound := "checkin_cadence", window
	if history.Samples > 0 {
		// Use the slowest accepted time with room for the observed spread.
		// For tight or single-sample history, still allow a full observation window.
		basis, bound = "learned_duration", history.Max+max(history.Max-history.Min, window)
	} else if float64(p.checkins) < math.Ceil(window/cadence) {
		return
	}
	if idle < bound || elapsed < bound {
		return
	}
	application, logs := "unreported", "unobserved"
	if app != nil && app.Attempt == j.Attempt && app.Machine == j.Machine && app.Session == j.Session {
		application = "no advance observed"
	}
	if !p.logAt.IsZero() {
		logs = "no new bytes observed"
	} else if j.Spec.Logs == "none" {
		logs = "disabled"
	}
	j.Stall = &AttemptStall{
		Kind: "stalled", Basis: basis, Attempt: j.Attempt, Checkins: p.checkins,
		IdleSeconds: idle, ElapsedSeconds: elapsed, BoundSeconds: bound, DurationSamples: history.Samples,
		CPU: cpu, IO: io, WorkDir: dir, ApplicationProgress: application, LogOutput: logs,
	}
}

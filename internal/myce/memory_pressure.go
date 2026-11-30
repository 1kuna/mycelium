package myce

import (
	"fmt"
	"strings"
	"time"
)

const memoryPressureCause = "memory_pressure"

// MemoryPoolStop is the queue's decision-time comparison. The completion
// observation can show recovery after the victim released RAM.
type MemoryPoolStop struct {
	ObservedAt          time.Time `json:"observed_at"`
	AvailableGB         float64   `json:"available_gb"`
	ReserveGB           float64   `json:"reserve_gb"`
	GrowthRate          float64   `json:"growth_gb_per_second"`
	SustainedGrowthRate float64   `json:"sustained_growth_gb_per_second"`
	NextLossGB          float64   `json:"next_loss_gb"`
	GraceLossGB         float64   `json:"grace_loss_gb"`
	SampleSeconds       float64   `json:"sample_seconds"`
	GraceSeconds        float64   `json:"grace_seconds"`
	HostPressure        float64   `json:"host_pressure,omitempty"`
	Trigger             string    `json:"trigger"`
}

// DevicePoolStop records the discrete pool comparison that triggered a stop.
type DevicePoolStop struct {
	ObservedAt     time.Time `json:"observed_at"`
	BudgetGB       float64   `json:"budget_gb"`
	UsedGB         float64   `json:"used_gb"`
	FreeGB         float64   `json:"free_gb"`
	MemoryMeasured bool      `json:"memory_measured"`
	OverageGB      float64   `json:"overage_gb"`
	Trigger        string    `json:"trigger"`
}

// A memory_pressure stop shows the job's charge did not protect the pool
// beside its peers. Later attempts run alone on the pool rather than restart
// at the same charge beside the same contention (#2091). A clean completion
// ends the job; its exact peak sizes later runs of the workload as usual.
func pressureStoppedBefore(j *Job, attempt int) bool {
	for _, h := range j.AttemptHistory {
		if h.Attempt < attempt && (h.PriorityStop != nil && h.PriorityStop.Cause == memoryPressureCause ||
			h.ExecutionCause != nil && h.ExecutionCause.Class == memoryPressureCause) {
			return true
		}
	}
	return false
}

// Keep exclusive-retry custody for legacy XPU card stops and RAM pools
// where the attempt stop forecast is unavailable.
func legacyPoolPressureRetry(j *Job, m *Machine) bool {
	for _, h := range j.AttemptHistory {
		stop := h.PriorityStop
		if stop == nil || stop.Cause != memoryPressureCause {
			continue
		}
		legacyXPUCard := stop.DevicePool != nil && m.GPU == "xpu" &&
			(stop.MemorySample == nil || len(m.groupMembers) > 1)
		if legacyXPUCard || stop.MemoryPool != nil && !usesAttemptStopForecast(m, "ram") {
			return true
		}
	}
	return false
}

func legacyMemoryPressurePause(j *Job) bool {
	prefix := fmt.Sprintf("memory_capacity: attempt %d was stopped for memory_pressure while running alone;", j.Attempt)
	if !strings.HasPrefix(j.Pause.Reason, prefix) {
		return false
	}
	for _, h := range j.AttemptHistory {
		if h.Attempt == j.Attempt && (h.PriorityStop != nil && h.PriorityStop.Cause == memoryPressureCause ||
			h.ExecutionCause != nil && h.ExecutionCause.Class == memoryPressureCause) {
			return true
		}
	}
	return false
}

func (q *Queue) stopForPoolPressure(victim *Job, stop PriorityPreemption) {
	q.touchJob(victim.ID)
	stop.Cause = memoryPressureCause
	stop.Victim = victim.ID
	stop.Policy = q.priorityMatch(victim.Spec)
	for i := range victim.Copies {
		c := &victim.Copies[i]
		if c.Attempt == victim.Attempt && c.Machine == victim.Machine && c.Session == victim.Session {
			c.StopCause = memoryPressureCause
			c.PriorityStop = &stop
			c.Recoverable = false
		}
	}
	q.stopForDemand(victim, movePoolPressure, "memory pool", memoryPressureCause)
	victim.Reason = memoryPressureCause
}

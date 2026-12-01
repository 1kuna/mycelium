package myce

import (
	"encoding/json"
	"fmt"
	"slices"
	"strconv"
	"time"
)

const payloadDiskPressure = "payload_disk_pressure"
const payloadDiskAllocationHeader = "X-Myce-Payload-Disk-Allocation"
const payloadDiskPressureHeader = "X-Myce-Payload-Disk-Pressure"

// Check-ins and completion bodies have strict decoders on adjacent releases.
// Keep optional disk telemetry beside those bodies during rolling upgrades.
func payloadDiskCheckinWire(c Checkin) (Checkin, uint64) {
	var unit uint64
	c.Machine.DiskVolumes = slices.Clone(c.Machine.DiskVolumes)
	for i := range c.Machine.DiskVolumes {
		v := &c.Machine.DiskVolumes[i]
		if slices.Contains(v.Roots, "data") {
			unit = v.AllocationUnit
		}
		v.AllocationUnit, v.PayloadFloorBytes = 0, 0
	}
	return c, unit
}

func acceptPayloadDiskAllocation(c *Checkin, value string) {
	unit, err := strconv.ParseUint(value, 10, 64)
	if err != nil || unit == 0 {
		return
	}
	for i := range c.Machine.DiskVolumes {
		v := &c.Machine.DiskVolumes[i]
		if slices.Contains(v.Roots, "data") && v.TotalBytes >= unit {
			v.AllocationUnit, v.PayloadFloorBytes = unit, cacheFreeFloor(v.TotalBytes)
			return
		}
	}
}

func decodePayloadDiskPressure(value string) *PayloadDiskPressure {
	var e PayloadDiskPressure
	if value == "" || json.Unmarshal([]byte(value), &e) != nil || !e.valid() {
		return nil
	}
	return &e
}

type PayloadDiskPressure struct {
	Volume         string `json:"volume"`
	FreeBytes      uint64 `json:"free_bytes"`
	TotalBytes     uint64 `json:"total_bytes"`
	AllocationUnit uint64 `json:"allocation_unit"`
}

func (e *PayloadDiskPressure) valid() bool {
	return e != nil && (FileRef{SHA256: e.Volume}).Validate() == nil && e.TotalBytes > 0 && e.FreeBytes <= cacheFreeFloor(e.TotalBytes)
}

type payloadDiskWait struct {
	PayloadDiskPressure
	Session   string    `json:"session"`
	SampledAt time.Time `json:"sampled_at"`
	Scratch   uint64    `json:"scratch,omitempty"`
}

func (q *Queue) recordPayloadDiskWait(j *Job, e *PayloadDiskPressure, peak *AttemptStoragePeak) {
	wait := &payloadDiskWait{PayloadDiskPressure: *e, Session: j.Session}
	if m := q.s.Machines[j.Machine]; m != nil {
		for _, v := range m.DiskVolumes {
			if v.ID == e.Volume {
				wait.SampledAt = v.SampledAt
				break
			}
		}
	}
	// A stopped attempt supplies a lower bound for this job, never a clean
	// sample for its family. Leave room for at least one more allocation.
	if peak != nil && peak.Constrained && peak.ScratchBytes > 0 {
		wait.Scratch = addDiskBytes(peak.ScratchBytes, min(peak.AllocationUnit, e.AllocationUnit))
	}
	if previous := j.PayloadDiskWait; previous != nil {
		wait.Scratch = max(wait.Scratch, previous.Scratch)
	}
	j.PayloadDiskWait = wait
}

func payloadDiskWaitReason(j *Job, m *Machine, v DiskVolume) string {
	wait := j.PayloadDiskWait
	if wait == nil || wait.Volume != v.ID {
		return ""
	}
	if v.Error != "" || m.Session == wait.Session && !v.SampledAt.After(wait.SampledAt) {
		return fmt.Sprintf("disk_headroom: waiting for a fresh disk reading after measured payload pressure (free=%d bytes floor=%d bytes)", wait.FreeBytes, cacheFreeFloor(wait.TotalBytes))
	}
	return ""
}

// Probe the managed workspace independently of the slower metadata walk and
// queue round trips. This watches physical space, including other writers,
// sparse-file growth and writes outside the managed scratch accounting.
func (w Worker) watchPayloadDisk(p *process, state string) func() *PayloadDiskPressure {
	probe := w.DiskProbe
	if probe == nil {
		probe = workerDiskProbe
	}
	done := make(chan struct{})
	stopped := make(chan *PayloadDiskPressure, 1)
	go func() {
		tick := time.NewTicker(attemptMemorySamplePeriod)
		defer tick.Stop()
		observation := checkpointIO[DiskReading]{timeout: localObservationBudget}
		read := func(path string) (DiskReading, error) {
			return observation.run(path, func() (DiskReading, error) { return probe(path) })
		}
		for {
			select {
			case <-done:
				stopped <- nil
				return
			case <-tick.C:
				// Only probe known local roots. A custom workdir can refer to
				// remote storage, whereas TMPDIR remains on worker state.
				if e := w.stopForPayloadDisk(p, read, state); e != nil {
					stopped <- e
					return
				}

			}
		}
	}()
	return func() *PayloadDiskPressure {
		close(done)
		return <-stopped
	}
}

func (w Worker) stopForPayloadDisk(p *process, probe func(string) (DiskReading, error), path string) *PayloadDiskPressure {
	disk, err := probe(path)
	if err != nil || disk.TotalBytes == 0 || disk.FreeBytes > cacheFreeFloor(disk.TotalBytes) {
		return nil
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.stopped || p.killed || p.outcome.Exit != nil || p.native != nil && p.native.independentMemberFailureLocked() {
		return nil
	}
	p.shutdown = true
	p.stopGroup = !p.job.Spec.Needs.cpuOnly()
	// Deliver a checkpoint signal first. The CPU stop can escalate on the
	// next control tick; accelerators keep their existing device-safe grace.
	p.stopLocked(w.Clock.Now(), 0, false)
	if !p.stopped && !p.killed && p.stopAt == nil {
		return nil
	}
	return &PayloadDiskPressure{Volume: diskVolumeID(hostID(&w.Machine), disk.Volume),
		FreeBytes: disk.FreeBytes, TotalBytes: disk.TotalBytes, AllocationUnit: disk.BlockBytes}
}

func withPayloadDiskPressure(r Result, e *PayloadDiskPressure) Result {
	if e == nil || r.OutOfMemory || attemptDiskLimitFailure(r) || !r.Interrupted {
		return r
	}
	r.PayloadDiskPressure = e
	r.Success, r.PriorityStop = false, nil
	if r.StoragePeak != nil {
		r.StoragePeak.Constrained = true
	}
	r.ExecutionCause = &RuntimeCause{Operation: "command", Class: payloadDiskPressure}
	r.Error = r.ExecutionCause.String()
	return r
}

func payloadDiskInterrupted(r Result) bool {
	return !r.Success && r.Interrupted && !r.OutOfMemory && r.PayloadDiskPressure.valid() &&
		r.ExecutionCause != nil && r.ExecutionCause.Class == payloadDiskPressure
}

package myce

import (
	"fmt"
	"math"
	"slices"
	"strings"
	"time"
)

// DiskNeeds is an optional hint. Measured manifests take precedence per dimension.
type DiskNeeds struct {
	InputBytes      uint64 `json:"input_bytes,omitempty" yaml:"input_bytes,omitempty"`
	OutputBytes     uint64 `json:"output_bytes,omitempty" yaml:"output_bytes,omitempty"`
	CheckpointBytes uint64 `json:"checkpoint_bytes,omitempty" yaml:"checkpoint_bytes,omitempty"`
	// Peak work dir plus TMPDIR bytes, including outputs written there. A
	// Placement preference until there is a comparable accepted peak.
	ScratchBytes uint64 `json:"scratch_bytes,omitempty" yaml:"scratch_bytes,omitempty"`
	// Hard minimum workspace headroom even when comparable peaks are smaller.
	MinScratchBytes uint64 `json:"min_scratch_bytes,omitempty" yaml:"min_scratch_bytes,omitempty"`
}

// diskWork is disk demand beyond manifests: work dir/TMPDIR scratch (learned
// or declared), an environment build and model snapshots this host has not
// cached yet.
type diskWork struct {
	scratch, output, spool, checkpoint, environment, modelSnapshots uint64
	refusedStaging                                                  uint64
	scratchSource                                                   string
	useHints                                                        bool
	measured                                                        bool
}

func declaredDiskWork(j *Job) diskWork {
	w := diskWork{scratchSource: "manifest", useHints: true}
	if j.Spec.Disk != nil && j.Spec.Disk.ScratchBytes > 0 {
		w.scratch, w.scratchSource = j.Spec.Disk.ScratchBytes, "declared"
	}
	w.applyScratchMinimum(j)
	return w
}

func (w *diskWork) applyScratchMinimum(j *Job) {
	if d := j.Spec.Disk; d != nil && d.MinScratchBytes > 0 && d.MinScratchBytes >= w.scratch {
		w.scratch, w.scratchSource = d.MinScratchBytes, "minimum"
	}
}

// A measured peak (this exact work's, else its family's) beats the hint
// (MY-34). Lookups read queue memory only.
func (q *Queue) diskWork(j *Job, m *Machine) diskWork {
	w := diskWork{scratchSource: "manifest"}
	if m == nil {
		w.applyScratchMinimum(j)
		return w
	}
	if q.hasStorageProgram(j) {
		if p, basis, ok := q.learnedStorage(j, q.storageKey(j, m)); ok {
			w.measured = true
			w.scratch = p.Scratch.need(p.AllocationUnit)
			w.scratchSource = basis
			w.output = p.Output.need(1)
			w.spool = p.Spool.need(p.AllocationUnit)
			w.checkpoint = p.Checkpoint.need(p.AllocationUnit)
		}
	}
	if w.scratchSource == "manifest" {
		for _, v := range m.DiskVolumes {
			if slices.Contains(v.Roots, "data") && v.AllocationUnit > 0 {
				w.scratch, w.scratchSource = v.AllocationUnit, "exploratory"
				break
			}
		}
	}
	w.applyScratchMinimum(j)
	if wait := j.PayloadDiskWait; wait != nil && wait.Scratch > w.scratch {
		w.scratch, w.scratchSource = wait.Scratch, "pressure_lower_bound"
	}
	if q.environmentSizesKnown() {
		if key := environmentKey(j, m); key != "" && !slices.Contains(m.Environments, key) {
			w.environment = q.environmentBytes(key)
		}
	}
	w.modelSnapshots = q.uncachedSnapshotBytes(j, m)
	if r := j.StagingRoomRefusal; r != nil && r.Host == hostID(m) {
		w.refusedStaging = r.RequiredBytes
	}
	return w
}

// stagingRoomRefusal is a worker's refusal to stage this job for want of room:
// the bytes that admission still needed (its remaining need, after reclaiming
// what it could), and its cache-volume reading then. Placement on that host charges those bytes and
// waits for a newer reading, so a retry rests on measured room rather than a
// timer, and the disk demand asks the worker to free them.
type stagingRoomRefusal struct {
	Host          string    `json:"host"`
	Session       string    `json:"session"`
	SampledAt     time.Time `json:"sampled_at"`
	RequiredBytes uint64    `json:"required_bytes,omitempty"`
}

func (q *Queue) recordStagingRoomRefusal(j *Job, m *Machine, staging *StagingCause) {
	q.touchJob(j.ID)
	r := &stagingRoomRefusal{Host: hostID(m), Session: m.Session}
	if staging != nil && staging.RequiredBytes > 0 {
		r.RequiredBytes = uint64(staging.RequiredBytes)
	}
	for _, v := range m.DiskVolumes {
		if slices.Contains(v.Roots, "file-cache") {
			r.SampledAt = v.SampledAt
		}
	}
	j.StagingRoomRefusal = r
}

func stagingRoomWaitReason(j *Job, m *Machine, v DiskVolume) string {
	r := j.StagingRoomRefusal
	if r == nil || r.Host != hostID(m) || !slices.Contains(v.Roots, "file-cache") {
		return ""
	}
	if v.Error != "" || m.Session == r.Session && !v.SampledAt.After(r.SampledAt) {
		return fmt.Sprintf("disk_headroom: waiting for a disk reading newer than the worker's staging refusal (required=%d bytes)", r.RequiredBytes)
	}
	return ""
}

// Compare only live disk room. A hint never participates in a hold or
// release plan. Keep known writes and the admission floor in this comparison.
func (q *Queue) diskHintsFit(j *Job, m *Machine) bool {
	if !hasDiskHints(j.Spec.Disk) || j.PayloadDiskWait != nil {
		return true
	}
	work := q.diskWork(j, m)
	if work.measured {
		return true
	}
	work.useHints = true
	work.scratch = max(work.scratch, j.Spec.Disk.ScratchBytes)
	workspace := false
	for _, v := range m.DiskVolumes {
		demand, relevant := diskVolumeDemand(j, v, work, m)
		if relevant && diskVolumeReason(m, q.currentDiskVolume(v, m.DiskReceivedAt), demand.total()) != "" {
			return false
		}
		workspace = workspace || slices.Contains(v.Roots, "data")
	}
	return workspace // Unknown workspace room cannot establish a preference.
}

func hasDiskHints(d *DiskNeeds) bool {
	return d != nil && (d.ScratchBytes > 0 || d.InputBytes > 0 || d.OutputBytes > 0 || d.CheckpointBytes > 0)
}

// Declared snapshots this host does not hold charge its file-cache volume
// (where the snapshot cache lives) with the largest verified size any host
// reported for the same declaration. An unknown size charges nothing; the
// worker's own admission then refuses for disk and reports the size.
func (q *Queue) uncachedSnapshotBytes(j *Job, m *Machine) uint64 {
	var need uint64
	for _, s := range j.Spec.ModelSnapshots {
		id := snapshotIdentity(s)
		if slices.Contains(m.ModelSnapshots, id) {
			continue
		}
		var n uint64
		for _, other := range q.s.Machines {
			n = max(n, other.ModelSnapshotBytes[id])
		}
		need = addDiskBytes(need, n)
	}
	return need
}
func (q *Queue) environmentSizesKnown() bool {
	for _, m := range q.s.Machines {
		if len(m.EnvironmentBytes) > 0 {
			return true
		}
	}
	return false
}

// Largest built size any host reported for this exact environment key.
func (q *Queue) environmentBytes(key string) uint64 {
	var n uint64
	for _, m := range q.s.Machines {
		n = max(n, m.EnvironmentBytes[key])
	}
	return n
}

func addDiskBytes(a, b uint64) uint64 {
	if b > math.MaxUint64-a {
		return math.MaxUint64
	}
	return a + b
}
func manifestDiskBytes(files FileManifest) uint64 {
	var size uint64
	for _, f := range files {
		if f.SizeBytes > 0 {
			size = addDiskBytes(size, uint64(f.SizeBytes))
		}
	}
	return size
}
func diskInputOutput(j *Job, useHints bool) (input, output uint64) {
	files := jobInputFiles(j)
	input, output = manifestDiskBytes(files), manifestDiskBytes(j.OutputRefs)
	if !useHints || j.Spec.Disk == nil {
		return
	}
	unknownInput := len(files) == 0
	for _, f := range files {
		unknownInput = unknownInput || f.SizeBytes <= 0
	}
	// Only the preference considers hints for unknown sizes.
	if unknownInput {
		input = max(input, j.Spec.Disk.InputBytes)
	}
	if output == 0 {
		output = j.Spec.Disk.OutputBytes
	}
	return
}
func diskInputCacheBytes(j *Job, input uint64) uint64 {
	// NAS/path inputs are staged directly. Only immutable manifest inputs use
	// the file cache; a hint alone does not create a second physical copy.
	if j.Spec.ephemeral() || len(jobInputFiles(j)) == 0 {
		return 0
	}
	return input
}
func projectedDiskNeed(j *Job) uint64 {
	input, output := diskInputOutput(j, false)
	return addDiskBytes(addDiskBytes(input, output), diskInputCacheBytes(j, input))
}
func (q *Queue) diskVolumeNeed(j *Job, v DiskVolume, m *Machine) (uint64, bool) {
	demand, relevant := diskVolumeDemand(j, v, q.diskWork(j, m), m)
	return demand.total(), relevant
}

func checkpointDiskBytes(j *Job, useHints bool) uint64 {
	if j.ResumeFiles != nil {
		if bytes := manifestDiskBytes(j.ResumeFiles.Files); bytes > 0 {
			return bytes
		}
	}
	if useHints && j.Spec.Disk != nil {
		return j.Spec.Disk.CheckpointBytes
	}
	return 0
}

type diskCharge int

const (
	diskStagedFiles diskCharge = iota
	diskCachedFiles
	diskSharedInputs
	diskOutput
	diskScratch
	diskSpool
	diskCheckpoint
	diskEnvironment
	diskSnapshots
	diskRefusedStaging
	diskChargeCount
)

// Keep the arithmetic and its attribution together. Format only failed
// admissions, since the scheduler also evaluates this on passing routes.
type diskDemand [diskChargeCount]uint64

func (d *diskDemand) add(charge diskCharge, bytes uint64) {
	d[charge] = addDiskBytes(d[charge], bytes)
}

func (d diskDemand) total() uint64 {
	var total uint64
	for _, bytes := range d {
		total = addDiskBytes(total, bytes)
	}
	return total
}

func (d diskDemand) detail(work diskWork) string {
	scratch := work.scratchSource
	switch scratch {
	case "exploratory":
		scratch = "first-run scratch (one measured filesystem block)"
	case "declared":
		scratch = "declared disk.scratch_bytes"
	case "minimum":
		scratch = "hard disk.min_scratch_bytes"
	case "pressure_lower_bound":
		scratch = "this job's measured scratch at a disk-pressure stop plus one block"
	case "exact":
		scratch = "scratch from exact accepted peaks and measured margin"
	case "family":
		scratch = "scratch from accepted family peaks and measured margin"
	}
	labels := [diskChargeCount]string{
		diskStagedFiles:    "staged inputs (manifest or disk.input_bytes)",
		diskCachedFiles:    "file-cache input copies",
		diskSharedInputs:   "uncached shared inputs",
		diskOutput:         "outputs (manifest or disk.output_bytes)",
		diskScratch:        scratch,
		diskSpool:          "output spool copy",
		diskCheckpoint:     "checkpoints (manifest or disk.checkpoint_bytes)",
		diskEnvironment:    "measured uncached environment",
		diskSnapshots:      "measured uncached model snapshots",
		diskRefusedStaging: "room the refused staging still needed",
	}
	var parts []string
	for charge, bytes := range d {
		if bytes > 0 {
			parts = append(parts, fmt.Sprintf("%s=%d bytes", labels[charge], bytes))
		}
	}
	if d[diskScratch] == 0 && work.scratchSource == "exploratory" {
		parts = append(parts, scratch)
	}
	if len(parts) == 0 {
		return "; no estimated job writes on this volume"
	}
	return "; estimate: " + strings.Join(parts, ", ")
}

func diskVolumeDemand(j *Job, v DiskVolume, work diskWork, machines ...*Machine) (diskDemand, bool) {
	input, output := diskInputOutput(j, work.useHints)
	output = max(output, work.output)
	spool := uint64(0)
	// File generations always live on the worker data volume. The legacy
	// local-first estimate switches volumes only during a NAS outage.
	localCheckpoint := j.Spec.localFiles() || j.Spec.localFirst() && len(machines) > 0 && machines[0] != nil && storageRootUnavailable(machines[0], "nas")
	var demand diskDemand
	relevant := false
	for _, root := range v.Roots {
		switch root {
		case "data":
			relevant = true
			demand.add(diskStagedFiles, input)
			// Outputs are written inside the work dir, so scratch covers them.
			if work.scratch >= output && work.scratch > 0 {
				demand.add(diskScratch, work.scratch)
			} else {
				demand.add(diskOutput, output)
			}
			demand.add(diskSpool, spool)
			if localCheckpoint {
				demand.add(diskCheckpoint, max(checkpointDiskBytes(j, work.useHints), work.checkpoint))
			}
			if j.Spec.ephemeral() {
				for _, private := range j.Spec.SharedInputs {
					demand.add(diskSharedInputs, uint64(private.bytes()))
					if private.Archive != "" {
						demand.add(diskSharedInputs, uint64(private.SizeBytes))
					}
				}
				if work.useHints {
					demand.add(diskCheckpoint, checkpointDiskBytes(j, true))
				}
			}
		case "file-cache":
			if j.Spec.ephemeral() {
				continue
			}
			cache := diskInputCacheBytes(j, input)
			relevant = relevant || cache > 0 || len(j.Spec.SharedInputs) > 0 || work.modelSnapshots > 0
			demand.add(diskCachedFiles, cache)
			demand.add(diskSnapshots, work.modelSnapshots)
			for _, input := range j.Spec.SharedInputs {
				if len(machines) > 0 && machines[0] != nil && slices.Contains(machines[0].CachedSharedInputs, input.key()) {
					continue
				}
				if input.bytes() > 0 {
					demand.add(diskSharedInputs, uint64(input.bytes()))
				}
				if input.Archive != "" && input.SizeBytes > 0 {
					demand.add(diskSharedInputs, uint64(input.SizeBytes))
				}
			}
			// The worker's refusal is a floor under what this volume must hold.
			known := addDiskBytes(addDiskBytes(demand[diskCachedFiles], demand[diskSharedInputs]), demand[diskSnapshots])
			if work.refusedStaging > known {
				relevant = true
				demand.add(diskRefusedStaging, work.refusedStaging-known)
			}
		case "checkpoint":
			if j.Spec.ephemeral() || localCheckpoint {
				continue
			}
			if needsCheckpoint(j) || j.ResumeFiles != nil {
				relevant = true
				demand.add(diskCheckpoint, max(checkpointDiskBytes(j, work.useHints), work.checkpoint))
			}
		case "environment":
			relevant = relevant || j.Spec.Environment.Key() != "" || j.Spec.extensionJob() || work.environment > 0
			demand.add(diskEnvironment, work.environment)
		}
	}
	return demand, relevant
}
func diskFreeFloor(total uint64) uint64 {
	// Leave 1% for filesystem metadata and other writers; on small volumes keep
	// at least 256 MiB for control logs/state. This is headroom, not a job-size cap.
	return max(total/100, 256<<20)
}

// placementFloor is the free space placement keeps on a volume: the
// filesystem margin, or the fleet payload floor (MY-58) on the worker's data
// volume. The worker's disk demand uses it too, so the sweep frees what
// placement requires (#2655).
func (v DiskVolume) placementFloor() uint64 {
	return max(diskFreeFloor(v.TotalBytes), v.PayloadFloorBytes)
}
func diskVolumeReason(m *Machine, v DiskVolume, need uint64) string {
	label := fmt.Sprintf("disk_headroom: host %s %s", hostID(m), strings.Join(v.Roots, "+"))
	if v.Error != "" && !v.Retained || v.TotalBytes == 0 {
		return fmt.Sprintf("%s disk reading unavailable (last sample age %.1fs); need=%d bytes", label, v.AgeSeconds, need)
	}
	floor := v.placementFloor()
	if v.FreeBytes < floor || need > v.FreeBytes-floor {
		usable := v.FreeBytes - min(v.FreeBytes, floor)
		return fmt.Sprintf("%s disk: %.1f GiB needed, %.1f GiB free on %s; free=%d bytes floor=%d bytes need=%d bytes total=%d bytes", label, float64(need)/(1<<30), float64(usable)/(1<<30), hostID(m), v.FreeBytes, floor, need, v.TotalBytes)
	}
	return ""
}
func diskHeadroomReason(j *Job, m *Machine) string {
	return diskHeadroomReasonWith(j, m, declaredDiskWork(j))
}
func diskHeadroomReasonWith(j *Job, m *Machine, work diskWork) string {
	if m == nil {
		return ""
	}
	for _, v := range m.DiskVolumes {
		if demand, relevant := diskVolumeDemand(j, v, work, m); relevant {
			if reason := diskVolumeReason(m, v, demand.total()); reason != "" {
				return reason + demand.detail(work)
			}
		}
	}
	return ""
}

// Capacity readings use measured progress, bounded by the storage stall
// backstop rather than nominal heartbeat cadence. Busy workers can take several
// seconds to report even successful local observations (#321).
func (q *Queue) currentDiskVolume(v DiskVolume, receivedAt time.Time) DiskVolume {
	// SampledAt belongs to the worker clock. Advance its reported age only by
	// queue time since receipt, so clock skew cannot age or renew a sample.
	elapsed := max(0, q.clock.Now().Sub(receivedAt).Seconds())
	v.AgeSeconds = max(0, v.AgeSeconds) + elapsed
	age := v.AgeSeconds
	if slices.Contains(v.Roots, "checkpoint") {
		// A successful completion is progress too. Between observations there
		// may be no pending metadata; the nominal three-cycle window can expire
		// before a slow but working sampler reports again (#158, #234). Keep
		// that reading until 30s without progress, regardless of heartbeat rate.
		if v.ProbeAgeSeconds != nil && v.Retained {
			age = max(0, *v.ProbeAgeSeconds) + elapsed
			v.ProbeAgeSeconds = &age
		}
	}
	if receivedAt.IsZero() || v.SampledAt.IsZero() || age >= checkpointAvailabilityStallBudget.Seconds() {
		v.Error = "disk reading unavailable"
		v.Retained = false
	}
	return v
}
func (q *Queue) diskHeadroomReason(j *Job, m *Machine) string {
	if q == nil {
		return diskHeadroomReason(j, m)
	}
	if m == nil || len(m.DiskVolumes) == 0 {
		return ""
	}
	work := q.diskWork(j, m)
	for _, v := range m.DiskVolumes {
		demand, relevant := diskVolumeDemand(j, v, work, m)
		if !relevant {
			continue
		}
		v = q.currentDiskVolume(v, m.DiskReceivedAt)
		if reason := payloadDiskWaitReason(j, m, v); reason != "" {
			return reason + demand.detail(work)
		}
		if reason := stagingRoomWaitReason(j, m, v); reason != "" {
			return reason + demand.detail(work)
		}
		if reason := diskVolumeReason(m, v, demand.total()); reason != "" {
			return reason + demand.detail(work)
		}
	}
	return ""
}

// The start fence refuses only a current or retained observation below the free
// floor. Need was admitted at dispatch and staged inputs may already be
// reflected in free space; an expired reading is not evidence of exhaustion (s029).
func (q *Queue) startDiskFloorReason(j *Job, m *Machine) string {
	if m == nil {
		return ""
	}
	work := q.diskWork(j, m)
	for _, v := range m.DiskVolumes {
		if _, relevant := diskVolumeDemand(j, v, work, m); !relevant {
			continue
		}
		v = q.currentDiskVolume(v, m.DiskReceivedAt)
		if v.Error != "" && !v.Retained || v.TotalBytes == 0 {
			continue
		}
		if reason := diskVolumeReason(m, v, 0); reason != "" {
			return reason
		}
	}
	return ""
}

// Capacity preserves measured totals while removing transient use and errors.
func diskCapacityVolumes(volumes []DiskVolume) []DiskVolume {
	out := []DiskVolume{}
	for _, v := range volumes {
		if v.TotalBytes > 0 {
			v.FreeBytes = v.TotalBytes
			v.Error = ""
			out = append(out, v)
		}
	}
	return out
}
func (q *Queue) diskCapacityRefusal(j *Job) string {
	if !q.hasDiskReports("") {
		return ""
	}
	reasons := []string{}
	for _, m := range q.plannerMachines() {
		if !q.jobAllowsMachine(j, m.ID) || !jobTargetMatches(j, m) || !deviceAllowed(j, m) || !j.Spec.platformFits(m.GPU) {
			continue
		}
		copy := *m
		copy.DiskVolumes = diskCapacityVolumes(m.DiskVolumes)
		if reason := diskHeadroomReasonWith(j, &copy, q.diskWork(j, m)); reason != "" {
			reasons = append(reasons, reason)
		} else {
			return ""
		}
	}
	slices.Sort(reasons)
	return strings.Join(slices.Compact(reasons), "; ")
}

func (q *Queue) hasDiskReports(host string) bool {
	for _, m := range q.s.Machines {
		if len(m.DiskVolumes) > 0 && (host == "" || hostID(m) == host) {
			return true
		}
	}
	return false
}

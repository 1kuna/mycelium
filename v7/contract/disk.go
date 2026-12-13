package contract

import (
	"math"
	"slices"
)

// DiskBudget follows the grant through delivery and restart. Setup is spent
// before the command starts. Growth stays committed until the tree exits.
type DiskBudget struct {
	Setup  uint64 `json:"setup,omitempty"`
	Growth uint64 `json:"growth,omitempty"`
}

// AddDisk saturates because declarations and manifests can be independently large.
func AddDisk(a, b uint64) uint64 {
	return a + min(b, math.MaxUint64-a)
}

func (b DiskBudget) Total() uint64 { return AddDisk(b.Setup, b.Growth) }

// JobDisk separates the private working copies from cache entries that
// only cost space on a cold worker. Restore always targets the attempt.
type JobDisk struct {
	DiskNeeds
	Copies, Restore uint64
	Cache           map[string]uint64
}

func manifestBytes(files FileManifest) uint64 {
	var n uint64
	for _, f := range files {
		n = AddDisk(n, uint64(max(0, f.SizeBytes)))
	}
	return n
}

func EstimateDisk(spec Spec, files, resume FileManifest) JobDisk {
	d := JobDisk{Copies: manifestBytes(files), Restore: manifestBytes(resume)}
	if spec.Disk != nil {
		d.DiskNeeds = *spec.Disk
	}
	if len(files)+len(spec.SharedInputs) != 0 {
		d.Cache = make(map[string]uint64)
	}
	for _, f := range files {
		key := FileKey(f)
		d.Cache[key] = max(d.Cache[key], uint64(max(0, f.SizeBytes)))
	}
	for _, in := range spec.SharedInputs {
		key := SharedInputKey(in)
		size := AddDisk(uint64(max(0, in.SizeBytes)), uint64(max(0, in.UnpackedBytes)))
		d.Cache[key] = max(d.Cache[key], size, manifestBytes(in.Manifest))
	}
	return d
}

// BuildBytes estimates the installed tree. Isolated preparation also
// charges the temporary volume at its peak (PreparationDisk).
func (r *EnvironmentRecipe) BuildBytes(measured uint64) uint64 {
	if r.IsolatedImage() {
		return r.IsolatedStagingBytes(measured)
	}
	if measured != 0 {
		return measured
	}
	if r.LockFile != "" || len(r.Build) != 0 {
		return r.IsolatedStagingBytes(0)
	}
	return r.StagingEstimate
}

func (j *JobView) DiskBudget(v Variant, m *MachineView) DiskBudget {
	d := j.Disk
	growth := max(d.ScratchBytes, d.MinScratchBytes, v.MinScratch)
	growth = AddDisk(growth, AddDisk(d.OutputBytes, d.CheckpointBytes))
	inputs := d.Copies
	for key, size := range d.Cache {
		if j.Ephemeral || !slices.Contains(m.Cached, key) {
			inputs = AddDisk(inputs, size)
		}
	}
	setup := AddDisk(max(d.InputBytes, inputs), d.Restore)
	addBuild := func(r *EnvironmentRecipe) {
		if r == nil {
			return
		}
		private := j.Ephemeral && !r.LockedWheels() && !r.IsolatedImage() && !v.RetainsPublicEnvironment(m)
		if private || !slices.Contains(m.Ready, r.Key) {
			setup = AddDisk(setup, r.BuildBytes(m.BuildStaging[r.Key]))
		}
	}
	addBuild(v.Environment)
	for i := range v.SidecarEnvironments {
		addBuild(&v.SidecarEnvironments[i])
	}
	return DiskBudget{Setup: setup, Growth: growth}
}

// DiskReading measures net attempt growth since staging finished. Recover
// is the free space needed to replace an outstanding overrun.
type DiskReading struct {
	Ref     AttemptRef `json:"ref"`
	Bytes   uint64     `json:"bytes"`
	Recover uint64     `json:"recover,omitempty"`
}

// DiskRoom is the smallest headroom across worker volumes. A negative
// result blocks even launches without a declared disk footprint.
func (s Sample) DiskRoom() int64 {
	room := int64(math.MaxInt64)
	for _, vol := range s.Disk {
		if vol.FreeBytes < vol.FloorBytes {
			return -1
		}
		room = min(room, int64(min(vol.FreeBytes-vol.FloorBytes, math.MaxInt64)))
	}
	if s.DiskRecovery() > uint64(room) {
		return -1
	}
	return ChargeDisk(room, s.BuildDisk)
}

// DiskRecovery is the largest outstanding recovery target above the floor.
func (s Sample) DiskRecovery() uint64 {
	var target uint64
	for _, reading := range s.DiskUsage {
		target = max(target, reading.Recover)
	}
	return target
}

// ChargeDisk keeps an exhausted volume closed even if further charges overflow.
func ChargeDisk(room int64, bytes uint64) int64 {
	if room < 0 || bytes > math.MaxInt64 {
		return -1
	}
	return room - int64(bytes)
}

func (s Sample) PendingDisk(ref AttemptRef, budget DiskBudget, launching bool) uint64 {
	if launching {
		return budget.Total()
	}
	for _, reading := range s.DiskUsage {
		if reading.Ref == ref {
			return budget.Growth - min(budget.Growth, reading.Bytes)
		}
	}
	return budget.Growth
}

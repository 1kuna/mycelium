package contract

import (
	"maps"
	"math"
	"slices"
	"strings"
)

// DiskBudget follows the grant through delivery and restart. Setup is spent
// before the command starts. Growth stays committed until the tree exits.
type DiskBudget struct {
	// Shared is the part of Setup reusable by other grants, by identity.
	Shared map[string]uint64 `json:"shared,omitempty"`
	Build  uint64            `json:"build,omitempty"` // private setup remaining after staging
	Setup  uint64            `json:"setup,omitempty"`
	Growth uint64            `json:"growth,omitempty"`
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
	if len(files)+len(spec.SharedInputs)+len(spec.ModelSnapshots) != 0 {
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
	for _, model := range spec.ModelSnapshots {
		d.Cache[ModelKey(model)] = 0 // sized when the worker reads the manifest
	}
	// Apply the aggregate declaration to the cold identities before
	// looking at any worker. A cache hit then removes its own share,
	// including the estimate for a model without a manifest yet.
	known := d.Copies
	var unknown []string
	for key, size := range d.Cache {
		known = AddDisk(known, size)
		if size == 0 {
			unknown = append(unknown, key)
		}
	}
	if d.InputBytes > known && len(d.Cache) != 0 {
		if len(unknown) == 0 {
			unknown = slices.Collect(maps.Keys(d.Cache))
		}
		slices.Sort(unknown)
		extra := d.InputBytes - known
		for i, key := range unknown {
			share := extra / uint64(len(unknown)-i)
			d.Cache[key] += share
			extra -= share
		}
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
	b := DiskBudget{Growth: growth, Setup: AddDisk(d.Copies, d.Restore)}
	addShared := func(key string, size uint64) {
		if size <= b.Shared[key] {
			return
		}
		if b.Shared == nil {
			b.Shared = make(map[string]uint64)
		}
		b.Setup = AddDisk(b.Setup, size-b.Shared[key])
		b.Shared[key] = size
	}
	if len(d.Cache) == 0 {
		b.Setup = AddDisk(max(d.Copies, d.InputBytes), d.Restore)
	}
	for key, size := range d.Cache {
		if j.Ephemeral {
			b.Setup = AddDisk(b.Setup, size)
		} else if !slices.Contains(m.Cached, key) {
			addShared(key, size)
		}
	}
	addBuild := func(r *EnvironmentRecipe) {
		if r == nil {
			return
		}
		size := r.BuildBytes(m.BuildStaging[r.Key])
		private := j.Ephemeral && !r.LockedWheels() && !r.IsolatedImage() && !v.RetainsPublicEnvironment(m)
		if private {
			b.Build = AddDisk(b.Build, size)
			b.Setup = AddDisk(b.Setup, size)
		} else if !slices.Contains(m.Ready, r.Key) {
			addShared(BuildDiskKey(r.Key), size)
		}
	}
	addBuild(v.Environment)
	for i := range v.SidecarEnvironments {
		addBuild(&v.SidecarEnvironments[i])
	}
	return b
}

func BuildDiskKey(key string) string { return "env/" + key }

// DiskClaims tracks bytes already written or promised once on this host.
// Each grant keeps its complete budget so either owner can disappear.
type DiskClaims map[string]uint64

func (s Sample) DiskClaims(cached, ready []string) DiskClaims {
	claims := make(DiskClaims)
	maps.Copy(claims, s.SetupWritten)
	if s.BuildKey != "" {
		claims[BuildDiskKey(s.BuildKey)] = math.MaxUint64 // already held by DiskRoom
	}
	for _, key := range cached {
		claims[key] = math.MaxUint64
	}
	for _, key := range ready {
		claims[BuildDiskKey(key)] = math.MaxUint64
	}
	return claims
}

func (b DiskBudget) PrivateSetup() uint64 {
	n := b.Setup
	for _, size := range b.Shared {
		n -= min(n, size)
	}
	return n
}

func (c DiskClaims) Need(b DiskBudget) uint64 {
	setup := b.Setup
	for key, size := range b.Shared {
		setup -= min(setup, size, c[key])
	}
	return AddDisk(setup, b.Growth)
}

func (c DiskClaims) Hold(b DiskBudget) uint64 {
	n := c.Need(b)
	for key, size := range b.Shared {
		c[key] = max(c[key], size)
	}
	return n
}

// DiskReading measures net attempt growth since staging finished. Recover
// is the free space needed to replace an outstanding overrun.
type DiskReading struct {
	Staged     bool       `json:"staged,omitempty"`
	Prepared   bool       `json:"prepared,omitempty"`
	SetupBytes uint64     `json:"setup_bytes,omitempty"` // private staging already on disk
	Ref        AttemptRef `json:"ref"`
	Bytes      uint64     `json:"bytes"`
	Recover    uint64     `json:"recover,omitempty"`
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

func (s Sample) PendingDisk(ref AttemptRef, budget DiskBudget, launching bool) DiskBudget {
	var reading DiskReading
	for _, r := range s.DiskUsage {
		if r.Ref == ref {
			reading = r
			break
		}
	}
	if !launching || reading.Prepared {
		return DiskBudget{Growth: budget.Growth - min(budget.Growth, reading.Bytes)}
	}
	if reading.Staged {
		left := DiskBudget{Setup: budget.Build - min(reading.SetupBytes, budget.Build), Growth: budget.Growth}
		for key, size := range budget.Shared {
			if strings.HasPrefix(key, "env/") {
				if left.Shared == nil {
					left.Shared = make(map[string]uint64)
				}
				left.Shared[key] = size
				left.Setup = AddDisk(left.Setup, size)
			}
		}
		return left
	}
	private := budget.PrivateSetup()
	private -= min(private, budget.Build)
	budget.Setup -= min(private, reading.SetupBytes)
	return budget
}

package myce

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"syscall"
	"time"

	"mycelium/internal/probeguard"
)

// DiskVolume contains no local paths or raw filesystem IDs. ID is an opaque,
// stable host/volume hash. Roots name uses of the same volume; rate is signed
// free-space change, nil until two samples exist.
type DiskVolume struct {
	ID                    string    `json:"id,omitempty"`
	Roots                 []string  `json:"roots"`
	TotalBytes            uint64    `json:"total_bytes"`
	FreeBytes             uint64    `json:"free_bytes"`
	AllocationUnit        uint64    `json:"allocation_unit,omitempty"`
	PayloadFloorBytes     uint64    `json:"payload_floor_bytes,omitempty"`
	ChangeBytesPerHour    *float64  `json:"change_bytes_per_hour,omitempty"`
	SampledAt             time.Time `json:"sampled_at" jsonschema:"description=Worker-clock sample timestamp; freshness uses reported age plus queue time since receipt."`
	SampleIntervalSeconds float64   `json:"sample_interval_seconds,omitempty"`
	AgeSeconds            float64   `json:"age_seconds,omitempty" jsonschema:"description=Sample age on the worker at check-in; status adds queue-clock time since receipt."`
	Retained              bool      `json:"retained,omitempty"`
	ProbeAgeSeconds       *float64  `json:"probe_age_seconds,omitempty" jsonschema:"description=Age of an outstanding checkpoint capacity operation; queue time since receipt advances the 30-second stall backstop."`
	Error                 string    `json:"error,omitempty"`
}
type DiskReading struct {
	Volume                string
	TotalBytes, FreeBytes uint64
	BlockBytes            uint64
}

func diskVolumeID(host, volume string) string {
	return identityHash(struct{ Host, Volume string }{host, volume})
}

var workerDiskProbe = localDiskReading

func localDiskReading(path string) (DiskReading, error) {
	probeguard.Check()
	// Cache/checkpoint directories may not exist yet. Their nearest existing
	// ancestor identifies the target volume without creating anything.
	for {
		var st syscall.Statfs_t
		err := syscall.Statfs(path, &st)
		if os.IsNotExist(err) {
			parent := filepath.Dir(path)
			if parent != path {
				path = parent
				continue
			}
		}
		if err != nil {
			return DiskReading{}, err
		}
		block := diskBlockSize(&st)
		return DiskReading{Volume: fmt.Sprint(st.Fsid), TotalBytes: st.Blocks * block, FreeBytes: st.Bavail * block, BlockBytes: block}, nil
	}
}

type diskObservation struct {
	reading DiskReading
	at      time.Time
	cost    time.Duration
}
type diskRootSample struct {
	probe     checkpointIO[diskObservation]
	path      string
	last      diskObservation
	failed    bool
	cost      probeEstimate
	refreshAt time.Time
}
type workerDiskSampler struct {
	roots    [5]diskRootSample
	previous map[string]diskObservation
	checkin  probeTiming
}

func (s *diskRootSample) setPath(path string) {
	if s.path == path {
		return
	}
	s.probe.mu.Lock()
	if s.probe.pending != nil {
		s.probe.pending.discard = true
	}
	s.probe.mu.Unlock()
	s.path, s.last, s.failed = path, diskObservation{}, false
	s.cost, s.refreshAt = probeEstimate{}, time.Time{}
}

func (s *diskRootSample) sample(clock Clock, probe func(string) (DiskReading, error), network bool, reportLag time.Duration) (diskObservation, error) {
	if network && clock.Now().Before(s.refreshAt) {
		return s.last, nil
	}
	// Map I/O completion onto the injected clock without reading a mutable
	// fake clock from the probe goroutine.
	path := s.path
	startedAt, started := clock.Now(), time.Now()
	observation, err := s.probe.run(path, func() (diskObservation, error) {
		r, err := probe(path)
		cost := time.Since(started)
		return diskObservation{reading: r, at: startedAt.Add(cost), cost: cost}, err
	})
	if err != nil {
		if !errors.Is(err, errCheckpointIOPending) {
			s.failed = true
		}
		return s.last, err
	}
	if now := clock.Now(); observation.at.After(now) {
		observation.at = now
	}
	s.refreshAt = time.Time{}
	if network {
		s.cost.observe(max(time.Nanosecond, observation.cost).Seconds())
		r := observation.reading
		if !s.failed && r == s.last.reading && r.FreeBytes > diskFreeFloor(r.TotalBytes) {
			// Stable headroom is still useful for the queue's existing freshness
			// window. Leave time to reach the next check-in, run the operation,
			// and report it. Changing capacity and errors keep the fast path.
			nextCost := max(observation.cost, time.Duration(s.cost.upper()*float64(time.Second)))
			s.refreshAt = observation.at.Add(checkpointAvailabilityStallBudget - nextCost - 2*reportLag)
		}
	}
	s.last, s.failed = observation, false
	return observation, nil
}

func (w *Worker) sampleDisks(data, checkpoint string) []DiskVolume {
	if w.diskSampler == nil {
		w.diskSampler = &workerDiskSampler{previous: map[string]diskObservation{}}
	}
	sampler := w.diskSampler
	probe := w.DiskProbe
	if probe == nil {
		probe = workerDiskProbe
	}
	period := w.Interval
	if period <= 0 {
		period = time.Second
	}
	interval := period.Seconds()
	sampler.checkin.noteReport(w.Clock.Now())
	reportLag := max(period, time.Duration(sampler.checkin.delivery.upper()*float64(time.Second)))
	networkCheckpoint := false
	if checkpoint != "" && w.rootMonitor != nil {
		w.rootMonitor.mu.Lock()
		networkCheckpoint = w.rootMonitor.expected["checkpoint"] != ""
		w.rootMonitor.mu.Unlock()
	}
	fileCache, modelCache := w.FileCacheRoot, w.CacheRoot
	if fileCache == "" {
		fileCache = filepath.Join(data, "file-cache")
	}
	if modelCache == "" {
		modelCache = filepath.Join(data, "model-cache")
	}
	out := []DiskVolume{}
	seen := map[string]int{}
	next := map[string]diskObservation{}
	for i, root := range []struct{ name, path string }{{"data", data}, {"environment", w.EnvironmentRoot}, {"checkpoint", checkpoint}, {"file-cache", fileCache}, {"model-cache", modelCache}} {
		state := &sampler.roots[i]
		state.setPath(root.path)
		if root.path == "" {
			continue
		}
		// Keep one outstanding syscall per root. Local roots cost at most 4*25ms;
		// NAS uses the shared 750ms heartbeat budget, so network metadata latency
		// doesn't masquerade as lost storage or accumulate unbounded probe calls.
		state.probe.timeout = localObservationBudget
		if root.name == "checkpoint" {
			state.probe.timeout = heartbeatFilesystemBudget
		}
		observation, err := state.sample(w.Clock, probe, root.name == "checkpoint" && networkCheckpoint, reportLag)
		r := observation.reading
		sampleInterval := max(interval, state.refreshAt.Sub(observation.at).Seconds())
		v := DiskVolume{Roots: []string{root.name}, TotalBytes: r.TotalBytes, FreeBytes: r.FreeBytes, AllocationUnit: r.BlockBytes, SampledAt: observation.at, SampleIntervalSeconds: sampleInterval}
		if !observation.at.IsZero() {
			v.ID = diskVolumeID(hostID(&w.Machine), r.Volume)
			v.AgeSeconds = max(0, w.Clock.Now().Sub(observation.at).Seconds())
		}
		if err != nil {
			v.Error = "disk reading unavailable"
			v.Retained = !observation.at.IsZero()
			if root.name == "checkpoint" {
				// Statfs is one operation: retain its last good reading while
				// pending, bounded by the same 30s stall backstop as reachability.
				// Cold roots and completed errors cannot borrow earlier success.
				v.Retained = false
				if errors.Is(err, errCheckpointIOPending) && !state.failed && !observation.at.IsZero() {
					state.probe.mu.Lock()
					if state.probe.pending != nil && state.probe.key == root.path && !state.probe.pending.discard {
						age := time.Since(state.probe.pending.progressed).Seconds()
						v.ProbeAgeSeconds = &age
						v.Retained = age < checkpointAvailabilityStallBudget.Seconds()
					}
					state.probe.mu.Unlock()
					if v.Retained {
						v.Error = ""
					}
				}
			}
		}
		if old, ok := sampler.previous[r.Volume]; ok && r.TotalBytes == old.reading.TotalBytes && observation.at.After(old.at) {
			delta := float64(r.FreeBytes-min(r.FreeBytes, old.reading.FreeBytes)) - float64(old.reading.FreeBytes-min(r.FreeBytes, old.reading.FreeBytes))
			rate := delta / observation.at.Sub(old.at).Hours()
			v.ChangeBytesPerHour = &rate
		}
		if !observation.at.IsZero() {
			// Reusing a sample never advances its timestamp or the rate baseline.
			if previous, ok := next[r.Volume]; !ok || observation.at.After(previous.at) {
				next[r.Volume] = observation
			}
			if index, ok := seen[v.ID]; ok {
				roots := append(out[index].Roots, root.name)
				if v.SampledAt.After(out[index].SampledAt) || v.SampledAt.Equal(out[index].SampledAt) && v.Error == "" {
					out[index] = v
				}
				out[index].Roots = roots
				continue
			}
			seen[v.ID] = len(out)
		}
		out = append(out, v)
	}
	for i := range out {
		if out[i].TotalBytes > 0 && slices.Contains(out[i].Roots, "data") {
			out[i].PayloadFloorBytes = cacheFreeFloor(out[i].TotalBytes)
		}
	}
	sampler.previous = next
	return out
}

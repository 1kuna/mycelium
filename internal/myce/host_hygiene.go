package myce

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"sync"
	"time"
)

// These bounds limit diagnostic state and cold-start statistical uncertainty,
// not host capacity. Three consecutive outliers exclude a single brief spike.
const hostHealthHistorySize = 64
const hostHealthWarmup = 8
const hostHealthConfirmation = 3

type HostHealthReading struct {
	Load        float64 `json:"load"`
	Pressure    float64 `json:"pressure"`
	SwapBytes   float64 `json:"swap_bytes"`
	WakeSeconds float64 `json:"wake_seconds"`
	// Local source semantics; persisted/wire pressure keeps its raw OS units.
	pressurePSI bool
	// Local MemAvailable bytes; zero is unknown. Not on the wire (strict peers).
	availableBytes float64
}

type HostHealthSample struct {
	HostHealthReading
	At               time.Time          `json:"at"`
	HeartbeatSeconds float64            `json:"heartbeat_seconds"`
	SwapGrowth       float64            `json:"swap_growth_bytes_per_second"`
	DiskFree         map[string]float64 `json:"disk_free,omitempty"`
	Mounts           []HostMountHealth  `json:"mounts,omitempty"`
	Error            string             `json:"error,omitempty"`
}

type HostMountHealth struct {
	Adverse               bool              `json:"adverse,omitempty"`
	Root                  string            `json:"root"`
	LatencySeconds        float64           `json:"latency_seconds"`
	PendingSeconds        float64           `json:"pending_seconds"`
	OperationAgeSeconds   float64           `json:"operation_age_seconds,omitempty"`
	SlowThresholdSeconds  float64           `json:"slow_threshold_seconds,omitempty"` // Accepted from predecessor workers.
	StallAllowanceSeconds float64           `json:"stall_allowance_seconds,omitempty"`
	Reason                mountProbeOutcome `json:"reason,omitempty"`
}

// Executable and Service are basenames/identities only; never argv or env.
// User, AgeSeconds and GPUBytes are sent only to queues advertising
// hostForeignProtocol; strict older queues receive the original shape.
type ForeignConsumer struct {
	PID        int     `json:"pid"`
	Executable string  `json:"executable"`
	Service    string  `json:"service,omitempty"`
	CPUPercent float64 `json:"cpu_percent"`
	RSSBytes   uint64  `json:"rss_bytes"`
	User       string  `json:"user,omitempty"`
	AgeSeconds float64 `json:"age_seconds,omitempty"`
	// Device memory the GPU driver attributes to this process, where the
	// driver reports per-process use. Unified-memory allocations need not
	// appear in RSS, so this is reported separately and never summed.
	GPUBytes uint64 `json:"gpu_bytes,omitempty"`
}

// ForeignService totals every non-Mycelium process sharing one service or
// container identity, so a multi-process container is one row. AgeSeconds is
// the oldest member's age. Context only: nothing acts on it.
type ForeignService struct {
	Service    string  `json:"service"`
	User       string  `json:"user,omitempty"`
	Processes  int     `json:"processes"`
	CPUPercent float64 `json:"cpu_percent"`
	RSSBytes   uint64  `json:"rss_bytes"`
	GPUBytes   uint64  `json:"gpu_bytes,omitempty"`
	AgeSeconds float64 `json:"age_seconds,omitempty"`
}

type HostHealth struct {
	delivery *hostHealthDelivery // Queue-owned immutable receipt; never accepted from the wire.
	// Queue-owned explanation; workers omit it, including on strict older peers.
	PressureEvaluation *HostPressureEvaluation `json:"pressure_evaluation,omitempty"`
	Probe              *ProbeObservation       `json:"probe,omitempty"`
	DiskRecovery       map[string]float64      `json:"disk_recovery,omitempty"`
	PersistenceError   string                  `json:"persistence_error,omitempty"`
	History            []HostHealthSample      `json:"history"`
	Baseline           []HostHealthSample      `json:"baseline"`
	DrainReason        string                  `json:"drain_reason,omitempty"`
	Candidate          string                  `json:"candidate,omitempty"`
	Consecutive        int                     `json:"consecutive,omitempty"`
	Foreign            []ForeignConsumer       `json:"foreign,omitempty"`
	ForeignServices    []ForeignService        `json:"foreign_services,omitempty"`
	ForeignError       string                  `json:"foreign_error,omitempty"`
	ForeignAt          time.Time               `json:"foreign_at,omitempty"`
	AgeSeconds         float64                 `json:"age_seconds"`
}

// A robust prediction band is learned separately on every host. The widest
// observed adjacent change supplies resolution when a baseline is constant.
// Three interquartile ranges is Tukey's far-outlier fence, not a fleet limit.
func healthBand(samples []HostHealthSample, value func(HostHealthSample) float64) (float64, float64) {
	v := make([]float64, len(samples))
	var resolution float64
	for i, s := range samples {
		v[i] = value(s)
		if i > 0 {
			resolution = max(resolution, absHealth(v[i]-v[i-1]))
		}
	}
	sort.Float64s(v)
	q1, q3 := v[len(v)/4], v[len(v)*3/4]
	spread := max(q3-q1, resolution)
	return q1 - 3*spread, q3 + 3*spread
}
func absHealth(v float64) float64 { return max(v, -v) }

// Swap growth below the baseline's measured swap-level jitter is counter noise,
// even when every baseline growth sample is zero (#1299).
func swapGrowthNoise(base []HostHealthSample) float64 {
	noise := 0.0
	for i := 1; i < len(base); i++ {
		if dt := base[i].At.Sub(base[i-1].At).Seconds(); dt > 0 {
			noise = max(noise, absHealth(base[i].SwapBytes-base[i-1].SwapBytes)/dt)
		}
	}
	return noise
}

// Sustained over the confirmation horizon, swap growth is material only when
// it would consume more than one percent of available memory: the same swap
// budget attempt pressure evidence applies (hostPressureEvidence). Plentiful
// headroom then excuses proactive reclaim, while a nearly full host still
// drains on small growth. Unknown headroom keeps the band-only decision.
func materialSwapGrowth(rate, interval, availableBytes float64) bool {
	return availableBytes <= 0 || interval <= 0 || rate*interval*hostHealthConfirmation > availableBytes*.01
}

func (h *HostHealth) observe(s HostHealthSample) {
	if len(h.History) > 0 {
		previous := h.History[len(h.History)-1]
		if !s.At.After(previous.At) {
			return
		}
		if s.Error == "" && previous.Error == "" && s.SwapBytes >= previous.SwapBytes {
			s.SwapGrowth = (s.SwapBytes - previous.SwapBytes) / s.At.Sub(previous.At).Seconds()
		}
	}
	interval := 0.0
	if len(h.History) > 0 {
		interval = s.At.Sub(h.History[len(h.History)-1].At).Seconds()
	}
	reason := ""
	if s.Error == "" && len(h.Baseline) >= hostHealthWarmup {
		high := func(f func(HostHealthSample) float64) bool { _, hi := healthBand(h.Baseline, f); return f(s) > hi }
		_, pressureLimit := healthBand(h.Baseline, func(s HostHealthSample) float64 { return s.Pressure })
		swap := high(func(s HostHealthSample) float64 { return s.SwapGrowth }) && s.SwapGrowth > swapGrowthNoise(h.Baseline) &&
			materialSwapGrowth(s.SwapGrowth, interval, s.availableBytes)
		latency := high(func(s HostHealthSample) float64 { return s.WakeSeconds })
		heartbeat := s.HeartbeatSeconds > 0 && high(func(s HostHealthSample) float64 { return s.HeartbeatSeconds })
		pressure := s.Pressure > pressureLimit
		if s.pressurePSI {
			// An idle reference can be positive, too. PSI is time spent
			// stalled, not proof of harmful pressure; corroborate against
			// this host's swap/wake bands at every baseline, not just zero.
			pressure = pressure && latency || s.Pressure > 0 && swap
		}
		switch {
		case pressure:
			reason = "host_memory_pressure"
		case swap && latency:
			reason = "host_swap_growth"
		case latency && high(func(s HostHealthSample) float64 { return s.Load }):
			reason = "host_load_latency"
		case heartbeat && latency:
			reason = "host_heartbeat_latency"
		}
		for key, free := range s.DiskFree {
			base := slices.DeleteFunc(slices.Clone(h.Baseline), func(s HostHealthSample) bool { _, ok := s.DiskFree[key]; return !ok })
			if len(base) >= hostHealthWarmup {
				lo, _ := healthBand(base, func(s HostHealthSample) float64 { return s.DiskFree[key] })
				// Reserve the largest observed per-sample consumption over
				// the confirmation horizon. A harmless capacity step on a
				// large disk is not pressure merely for leaving a flat band.
				var burst float64
				previous, known := 0.0, false
				for _, sample := range append(slices.Clone(h.History), s) {
					if available, ok := sample.DiskFree[key]; ok {
						if known {
							burst = max(burst, previous-available)
						}
						previous, known = available, true
					}
				}
				if free == 0 || free < lo && free <= burst*hostHealthConfirmation {
					reason = "host_disk_pressure"
					if h.DiskRecovery == nil {
						h.DiskRecovery = map[string]float64{}
					}
					h.DiskRecovery[key] = max(h.DiskRecovery[key], min(max(0, lo), burst*hostHealthConfirmation))
				}
			}
		}
		// History eviction is not evidence of newly available space. Retain
		// the measured burst reserve until this volume positively recovers.
		for key, reserve := range h.DiskRecovery {
			if free, ok := s.DiskFree[key]; !ok || free == 0 || free < reserve {
				reason = "host_disk_pressure"
			} else {
				delete(h.DiskRecovery, key)
			}
		}
	}
	// Missing sensor evidence cannot establish recovery or poison a baseline.
	if s.Error == "" {
		candidate := reason
		if reason == "" && h.DrainReason != "" {
			candidate = "recovered"
		}
		if candidate != h.Candidate {
			h.Candidate, h.Consecutive = candidate, 0
		}
		if candidate != "" {
			h.Consecutive++
		}
		if h.Consecutive >= hostHealthConfirmation {
			h.DrainReason = reason
		}
		// Freeze on the first adverse sample, so sustained trouble does not
		// teach the worker that degradation is its new healthy baseline.
		if reason == "" && h.DrainReason == "" && !slices.ContainsFunc(s.Mounts, func(m HostMountHealth) bool { return m.Adverse || m.Reason != "" }) {
			h.Baseline = append(h.Baseline, s)
			if len(h.Baseline) > hostHealthHistorySize {
				h.Baseline = h.Baseline[1:]
			}
		}
	} else {
		h.Candidate, h.Consecutive = "", 0
	}
	h.History = append(h.History, s)
	if len(h.History) > hostHealthHistorySize {
		h.History = h.History[1:]
	}
}

type hostHealthMonitor struct {
	mu               sync.Mutex
	clock            Clock
	dir              string
	health           HostHealth
	heartbeat        float64
	source           func(context.Context) (HostHealthReading, error)
	foreign          func(context.Context) (foreignInventory, error)
	mountPeriod      time.Duration
	mounts           map[string]*hostMountProbe
	disks            map[string]float64
	done             chan struct{}
	timing           probeTiming
	foreignTiming    probeTiming
	persist          func(HostHealth) error
	storageBackings  map[string]*storageBacking
	storageRoots     map[string]storageRoot
	readStorageRoots func() map[string]storageRoot
}

// Version the on-disk probe evidence only. The wire shape is unchanged, and
// other host evidence and historical diagnostics survive an upgraded probe.
// v4: the checkpoint probe also fsyncs and reads back past the client cache
// (#2174), so its latency band is relearned rather than judged by v3's.
const hostMountProbeVersion = "metadata-idle-v4"

type hostHealthDisk struct {
	HostHealth
	MountProbeVersion string `json:"mount_probe_version,omitempty"`
}

func openHostHealth(dir string, clock Clock) (*hostHealthMonitor, error) {
	m := &hostHealthMonitor{dir: dir, clock: clock, mounts: map[string]*hostMountProbe{}}
	m.persist = func(h HostHealth) error {
		return saveWorkerJSON(dir, "host-health.json", hostHealthDisk{HostHealth: h, MountProbeVersion: hostMountProbeVersion})
	}
	b, err := os.ReadFile(filepath.Join(dir, "host-health.json"))
	if errors.Is(err, os.ErrNotExist) {
		return m, nil
	}
	if err != nil {
		return nil, err
	}
	var saved hostHealthDisk
	if err := decodeWorkerJSON(b, &saved); err != nil {
		return nil, err
	}
	m.health = saved.HostHealth
	if saved.MountProbeVersion != hostMountProbeVersion {
		for i := range m.health.Baseline {
			m.health.Baseline[i].Mounts = nil
		}
	}
	if len(m.health.History) > hostHealthHistorySize {
		m.health.History = m.health.History[len(m.health.History)-hostHealthHistorySize:]
	}
	if len(m.health.Baseline) > hostHealthHistorySize {
		m.health.Baseline = m.health.Baseline[len(m.health.Baseline)-hostHealthHistorySize:]
	}
	// A restart is a break in the consecutive evidence, not recovery.
	m.health.Candidate, m.health.Consecutive = "", 0
	return m, nil
}

func (m *hostHealthMonitor) record(ctx context.Context, at time.Time, r HostHealthReading, err error, observation *ProbeObservation) error {
	s := HostHealthSample{HostHealthReading: r, At: at}
	if err != nil {
		s.Error = "host_sensor_unavailable"
	}
	var foreign foreignInventory
	var foreignErr error
	m.mu.Lock()
	foreignDue := m.health.ForeignAt.IsZero() || !at.Before(m.foreignTiming.next)
	m.mu.Unlock()
	if foreignDue && m.foreign != nil {
		started := m.clock.Now()
		foreign, foreignErr = m.foreign(ctx)
		m.foreignTiming.base, m.foreignTiming.cores = m.timing.base, m.timing.cores
		m.foreignTiming.observe(started, m.clock.Now(), foreignErr != nil || !slices.Equal(foreign.processes, m.health.Foreign))
	}
	var storageRoots map[string]storageRoot
	if m.readStorageRoots != nil {
		storageRoots = m.readStorageRoots()
	}
	m.mu.Lock()
	if storageRoots != nil {
		m.storageRoots = storageRoots
	}
	s.HeartbeatSeconds, s.DiskFree = m.heartbeat, m.disks
	for _, probe := range m.mounts {
		s.Mounts = append(s.Mounts, probe.sample(at, m.health.Baseline))
	}
	slices.SortFunc(s.Mounts, func(a, b HostMountHealth) int {
		if a.Root < b.Root {
			return -1
		}
		if a.Root > b.Root {
			return 1
		}
		return 0
	})
	m.projectStorageFaults(&s)
	if observation.valid() {
		// The sensor lane runs independently of check-ins. Freeze the measured
		// report-path allowance into this new completion, never a cached one.
		completed := *observation
		completed.ValidSeconds += m.timing.delivery.upper()
		observation = &completed
	}
	m.health.Probe = observation
	m.health.observe(s)
	if foreignDue && m.foreign != nil {
		m.health.Foreign, m.health.ForeignServices, m.health.ForeignAt, m.health.ForeignError = foreign.processes, foreign.services, at, ""
		if foreignErr != nil {
			m.health.ForeignError = "foreign_inventory_unavailable"
		}
	}
	m.health.PersistenceError = ""
	durable := cloneHostHealth(m.health)
	m.mu.Unlock()
	// A stuck local fsync must not own the heartbeat/status snapshot mutex.
	err = m.persist(durable)
	m.mu.Lock()
	if err != nil {
		m.health.PersistenceError = "host_history_write_failed"
	}
	m.mu.Unlock()
	return err
}

func (m *hostHealthMonitor) snapshot(disks []DiskVolume) *HostHealth {
	if m == nil {
		return nil
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.snapshotLocked(disks)
}

// report is called once at send time. Local admission snapshots must not train
// report cadence or erase preparation time from the advertised sensor age.
func (m *hostHealthMonitor) report(disks []DiskVolume) *HostHealth {
	if m == nil {
		return nil
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.timing.noteReport(m.clock.Now())
	return m.snapshotLocked(disks)
}

func (m *hostHealthMonitor) snapshotLocked(disks []DiskVolume) *HostHealth {
	m.disks = map[string]float64{}
	for _, v := range disks {
		if v.Error == "" && !v.Retained && (len(v.Roots) > 1 || !slices.Contains(v.Roots, "checkpoint")) {
			m.disks[v.ID] = float64(v.FreeBytes)
		}
	}
	return m.currentSnapshotLocked()
}

// Admission reads current evidence without replacing the sampler's latest
// disk-volume measurements with an actor's older machine snapshot.
func (m *hostHealthMonitor) currentSnapshot() *HostHealth {
	if m == nil {
		return nil
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.currentSnapshotLocked()
}

func (m *hostHealthMonitor) currentSnapshotLocked() *HostHealth {
	h := m.health
	if len(h.History) > 0 {
		h.AgeSeconds = max(0, m.clock.Now().Sub(h.History[len(h.History)-1].At).Seconds())
	}
	// observe may append into these backing arrays on its next tick.
	h = cloneHostHealth(h)
	if len(h.History) == 0 && len(m.storageBackings) > 0 {
		h.History = []HostHealthSample{{At: m.clock.Now()}}
	}
	if len(h.History) > 0 {
		last := &h.History[len(h.History)-1]
		last.Mounts = slices.Clone(last.Mounts)
		m.projectStorageFaults(last)
	}
	return &h
}

func cloneHostHealth(h HostHealth) HostHealth {
	h.History, h.Baseline, h.Foreign, h.ForeignServices = slices.Clone(h.History), slices.Clone(h.Baseline), slices.Clone(h.Foreign), slices.Clone(h.ForeignServices)
	if h.DiskRecovery != nil {
		copy := map[string]float64{}
		for key, value := range h.DiskRecovery {
			copy[key] = value
		}
		h.DiskRecovery = copy
	}
	return h
}

func startWorkerHealth(ctx context.Context, w Worker, root *workerStore) (*hostHealthMonitor, error) {
	dir := root.dir
	w.CheckpointRoot = root.state.CheckpointRoot
	source := w.HostHealthSource
	if source == nil {
		source = workerHostHealthSource
	}
	if source == nil {
		return nil, nil
	}
	m, err := openHostHealth(dir, w.Clock)
	if err != nil {
		return nil, err
	}
	m.source = source
	// A cold or restarted source must positively establish its first observation.
	m.health.Probe = &ProbeObservation{}
	m.foreign = func(ctx context.Context) (foreignInventory, error) { return localForeignConsumers(ctx, dir) }
	m.done = make(chan struct{})
	m.mountPeriod = checkpointMetadataInterval
	m.readStorageRoots = w.storageRoots
	m.storageRoots = w.storageRoots()
	for role, path := range workerHealthMounts(w) {
		m.mounts[role] = &hostMountProbe{period: m.mountPeriod, root: role, path: path, clock: m.clock, probe: recoveryMountProbe(w, role, path), storage: m, timing: probeTiming{base: hostProbeControlPeriod(w.Interval), cores: w.Machine.EffectiveCPUCores}}
	}
	m.timing = probeTiming{base: hostProbeControlPeriod(w.Interval), cores: w.Machine.EffectiveCPUCores}
	// Copy the initial timing before reports can update the monitor's copy.
	lane := hostProbeLane[HostHealthReading]{clock: w.Clock, timing: m.timing}
	go func() {
		defer close(m.done)
		for {
			if completed, err := lane.step(ctx, m.source); completed {
				_ = m.record(ctx, lane.at, lane.value, err, lane.observation)
			}
			timer := time.NewTimer(lane.waitDuration())
			select {
			case <-ctx.Done():
				timer.Stop()
				return
			case <-timer.C:
			case <-lane.done:
			}
			timer.Stop()
		}
	}()
	return m, nil
}

func (m *hostHealthMonitor) wait() {
	if m != nil && m.done != nil {
		<-m.done
	}
}

func (m *hostHealthMonitor) noteHeartbeat(d time.Duration) {
	if m == nil {
		return
	}
	m.mu.Lock()
	m.heartbeat = d.Seconds()
	m.mu.Unlock()
}

func hostHygieneReason(m *Machine) string {
	if m != nil && m.HostHealth != nil {
		return m.HostHealth.DrainReason
	}
	return ""
}

func (q *Queue) hostHygieneReason(m *Machine) string {
	for _, other := range q.s.Machines {
		if hostID(other) == hostID(m) && other.Replacement == nil && !other.Gone && !q.unreported[other.ID] {
			if reason := q.hostHygieneReasonAt(other, q.clock.Now()); reason != "" {
				return reason
			}
		}
	}
	return q.hostHygieneReasonAt(m, q.clock.Now())
}

func hostHealthEvidenceValid(h *HostHealth, elapsed time.Duration) bool {
	if h == nil || h.Probe == nil {
		return true
	} // Legacy evidence has no new timing fields.
	return h.Probe.valid() && validMemoryValue(h.AgeSeconds) && elapsed >= 0 &&
		h.AgeSeconds < h.Probe.freshness().Seconds() &&
		elapsed < h.Probe.freshness()-time.Duration(h.AgeSeconds*float64(time.Second)) &&
		len(h.History) > 0 && h.History[len(h.History)-1].Error == ""
}
func (q *Queue) hostHygieneReasonAt(m *Machine, now time.Time) string {
	if reason := hostHygieneReason(m); reason != "" {
		return reason
	}
	if m != nil && !q.hostHealthEvidenceValid(m, now) {
		return "host_probe_unknown"
	}
	return ""
}

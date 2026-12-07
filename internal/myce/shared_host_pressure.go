package myce

import (
	"context"
	"errors"
	"os"
	"os/exec"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"time"

	"mycelium/internal/probeguard"
)

// Pressure readings are aggregate OS signals, never owner input or app names.
// AgeSeconds crosses clocks; ReceivedAt belongs exclusively to the queue.
type SharedHostPressure struct {
	CPUKnown    bool                    `json:"cpu_known,omitempty"`
	CPUPSI      float64                 `json:"cpu_psi,omitempty"`
	Probe       *ProbeObservation       `json:"probe,omitempty"`
	Learning    *sharedPressureLearning `json:"learning,omitempty"` // Queue-owned; never accepted from a worker.
	MemoryKnown bool                    `json:"memory_known"`
	WakeKnown   bool                    `json:"wake_known"`
	MemoryLevel int                     `json:"memory_level"`  // Darwin: normal=1, warning=2, critical=4.
	MemoryPSI   float64                 `json:"memory_psi"`    // Linux memory.some avg10, percent.
	WakeDelayMS float64                 `json:"wake_delay_ms"` // Normal-priority timer wake lateness.
	AgeSeconds  float64                 `json:"age_seconds"`
	ReceivedAt  time.Time               `json:"received_at"`
	// Queue-owned: this session's measured check-in delivery prediction,
	// frozen at acceptance. Never accepted from a worker.
	DeliverySeconds float64 `json:"delivery_seconds,omitempty"`
	// Queue-owned wall-time arrival allowance for this session, frozen at acceptance.
	CadenceSeconds float64 `json:"cadence_seconds,omitempty"`
	sampledAt      time.Time
}

const (
	sharedHostPressureCause  = "shared_host_pressure"
	sharedOwnerLatencyReason = "shared host owner scheduling latency"
	// A wake delayed beyond a 60 Hz interaction frame is material. Use the
	// documented 20/5 ms foreground bands for the macOS timer, whose routine
	// sub-millisecond variation can exceed the learned prediction (#2786).
	darwinWakeYieldMS   = 20
	darwinWakeRecoverMS = 5
)

// Compatibility only for legacy pressure reports with no frozen probe validity.
// This does not control worker freshness or loss; host-probe-v1 uses its sample.
const legacyPressureDeliveryAllowance = 30 * time.Second

type sharedPressureLearning struct {
	CPUKnown bool          `json:"cpu_known,omitempty"`
	CPU      probeEstimate `json:"cpu"`
	Wake     probeEstimate `json:"wake"`
	PSI      probeEstimate `json:"psi"`
	At       time.Time     `json:"at"`
}

func validSharedPressure(p *SharedHostPressure) bool {
	return p != nil && (!p.CPUKnown || validMemoryValue(p.CPUPSI) && p.CPUPSI <= 100) && p.MemoryKnown && p.WakeKnown && (p.MemoryLevel == 0 || p.MemoryLevel == 1 || p.MemoryLevel == 2 || p.MemoryLevel == 4) &&
		validMemoryValue(p.MemoryPSI) && p.MemoryPSI <= 100 && validMemoryValue(p.WakeDelayMS) &&
		validMemoryValue(p.AgeSeconds) && (p.Probe == nil || p.Probe.valid())
}

func (q *Queue) acceptSharedPressure(m, old *Machine, received, processed time.Time) {
	m.SharedHostYieldReason = ""
	m.SharedCPUEnforcement = sharedCPUEnforcementStatus(m)
	if q.s.HostMaintenance[hostID(m)].SharedHost == nil {
		m.SharedHostPressure = nil
		return
	}
	if old != nil && old.Session == m.Session {
		m.SharedHostYieldReason = old.SharedHostYieldReason
	}
	learned := sharedPressureLearning{}
	if old != nil && old.Session == m.Session && old.SharedHostPressure != nil && old.SharedHostPressure.Learning != nil {
		learned = *old.SharedHostPressure.Learning
	}
	p := m.SharedHostPressure
	if !validSharedPressure(p) || p.AgeSeconds >= p.Probe.freshness().Seconds() || processed.Before(received) {
		// Missing evidence invalidates admission, not session learning. Keep a
		// deliberately invalid observation carrying only queue-owned history.
		m.SharedHostPressure = &SharedHostPressure{Learning: &learned}
		return
	}
	p.CadenceSeconds = 0
	if p.Probe != nil {
		// Capture preceding delivery history before contact records this arrival,
		// so a delayed report cannot extend its own allowance.
		p.CadenceSeconds = q.workerArrivalAllowanceFrom(m, 0).Seconds()
	}
	p.AgeSeconds += processed.Sub(received).Seconds()
	if p.AgeSeconds >= p.sampleWindowSeconds() {
		m.SharedHostPressure = &SharedHostPressure{Learning: &learned}
		return
	}
	p.ReceivedAt = processed.Add(-time.Duration(p.AgeSeconds * float64(time.Second)))
	p.DeliverySeconds = q.checkinDeliveryUpper(m)
	// Only fresh observations can train, and an adverse episode freezes the
	// healthy baseline. OS warning/critical levels remain physical signals.
	first := learned.At.IsZero()
	darwin := m.CapabilityProfile != nil && m.CapabilityProfile.OS == "darwin"
	wakeHigh := !first && p.WakeDelayMS > learned.Wake.upper()
	wakeRecovered := p.WakeDelayMS <= learned.Wake.Mean
	if darwin {
		wakeHigh = p.WakeDelayMS >= darwinWakeYieldMS
		wakeRecovered = p.WakeDelayMS <= darwinWakeRecoverMS
	}
	psiHigh := !first && p.MemoryPSI > learned.PSI.upper()
	if p.MemoryLevel >= 2 {
		m.SharedHostYieldReason = "shared host memory pressure"
	} else if psiHigh || first && p.MemoryPSI > 0 {
		m.SharedHostYieldReason = "shared host memory PSI"
	} else if p.CPUKnown && (!learned.CPUKnown && p.CPUPSI > 0 || learned.CPUKnown && p.CPUPSI > learned.CPU.upper()) {
		m.SharedHostYieldReason = "shared host CPU PSI"
	} else if wakeHigh {
		m.SharedHostYieldReason = sharedOwnerLatencyReason
	} else if first && !darwin || p.MemoryLevel <= 1 && p.MemoryPSI <= learned.PSI.Mean && wakeRecovered && (!p.CPUKnown || !learned.CPUKnown || p.CPUPSI <= learned.CPU.Mean) {
		m.SharedHostYieldReason = ""
	}
	if m.SharedHostYieldReason == "" && (first || p.ReceivedAt.After(learned.At)) {
		if p.CPUKnown {
			learned.CPU.observe(p.CPUPSI)
			learned.CPUKnown = true
		}
		if !darwin {
			learned.Wake.observe(p.WakeDelayMS)
		}
		learned.PSI.observe(p.MemoryPSI)
		learned.At = p.ReceivedAt
	}
	p.Learning = &learned
}

func (p *SharedHostPressure) sampleWindowSeconds() float64 {
	return max(p.Probe.freshness().Seconds(), p.CadenceSeconds)
}

func (q *Queue) sharedPressureReason(m *Machine) string {
	if m.SharedHostYieldReason != "" {
		return m.SharedHostYieldReason
	}
	if !q.sharedPressureFresh(m) {
		return "shared host pressure observation unknown or stale"
	}
	return ""
}

// Expected owner yield is temporary occupancy, not an infrastructure failure.
// Health and alerts distinguish it from missing/stale sensor evidence.
func (q *Queue) sharedPressureFresh(m *Machine) bool {
	p := m.SharedHostPressure
	now := q.clock.Now()
	if !validSharedPressure(p) || p.AgeSeconds >= p.sampleWindowSeconds() || p.ReceivedAt.After(now) {
		return false
	}
	if p.Probe != nil {
		// Give the next report enough time for the measured arrival cadence
		// and the probe's own report plus delivery prediction. A stopped sensor
		// still fails on its next stale report; a silent worker expires here.
		reportAt := p.ReceivedAt.Add(time.Duration(p.AgeSeconds * float64(time.Second)))
		return now.Sub(reportAt).Seconds() < max(p.CadenceSeconds, p.Probe.freshness().Seconds()+p.DeliverySeconds)
	}
	// Legacy protocol: reuse bounded matching-session contact during queue delay. Successive
	// pending requests must never extend one observation beyond that budget.
	reportAt := p.ReceivedAt.Add(time.Duration(p.AgeSeconds * float64(time.Second)))
	contact := maxTime(reportAt, q.lastContact(m, now))
	return now.Sub(contact)+time.Duration(p.AgeSeconds*float64(time.Second)) < p.Probe.freshness() &&
		now.Sub(p.ReceivedAt) < p.Probe.freshness()+legacyPressureDeliveryAllowance
}

// hostPressureReason is the first owner-pressure reason among m's host
// workers: the yield latch or unknown/stale pressure evidence. It is
// temporary occupancy, never a qualification failure (#605).
func (q *Queue) hostPressureReason(m *Machine) string {
	for _, other := range q.s.Machines {
		if hostID(other) == hostID(m) && !other.Gone && !q.unreported[other.ID] && other.Replacement == nil {
			if reason := q.sharedPressureReason(other); reason != "" {
				return reason
			}
		}
	}
	return ""
}

// Planned stop intent is attached to the exact attempt. Existing delivery facts,
// checkpoint grace, cancellation precedence and cleanup custody remain in charge.
func (q *Queue) maintainSharedHosts() {
	q.yieldSharedOwnerPressure()
}

// Probe in the worker's bounded observation lane. Real elapsed time is sensor
// evidence; all freshness, admission and hysteresis decisions use Queue.Clock.
func localSharedHostPressure(ctx context.Context) (SharedHostPressure, error) {
	probeguard.Check()
	probeStart := time.Now()
	p := SharedHostPressure{MemoryKnown: true, WakeKnown: true}
	switch runtime.GOOS {
	case "darwin":
		b, err := exec.CommandContext(ctx, "/usr/sbin/sysctl", "-n", "kern.memorystatus_vm_pressure_level").Output()
		if err != nil {
			return p, err
		}
		n, err := strconv.Atoi(strings.TrimSpace(string(b)))
		if err != nil || n != 1 && n != 2 && n != 4 {
			return p, errors.New("memory pressure level unavailable")
		}
		p.MemoryLevel = n
	case "linux":
		b, err := os.ReadFile("/proc/pressure/memory")
		if err != nil {
			return p, err
		}
		p.MemoryPSI, err = sharedMemoryPSI(b)
		if err != nil {
			return p, err
		}
		b, err = os.ReadFile("/proc/pressure/cpu")
		if err != nil {
			return p, err
		}
		p.CPUPSI, err = sharedMemoryPSI(b)
		if err != nil {
			return p, err
		}
		p.CPUKnown = true
	default:
		return p, errors.New("host pressure unavailable")
	}
	// Spend one measured sensor-cost share on an OS timer wake, rather than
	// twenty fixed 5ms ticks. This observes OS scheduling, not merely Go queues.
	quantum := max(time.Nanosecond, time.Since(probeStart)/time.Duration(runtime.NumCPU()))
	started := time.Now()
	timer := time.NewTimer(quantum)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return p, ctx.Err()
	case <-timer.C:
	}
	p.WakeDelayMS = max(0, time.Since(started)-quantum).Seconds() * 1000
	return p, nil
}

func sharedMemoryPSI(b []byte) (float64, error) {
	for _, line := range strings.Split(string(b), "\n") {
		fields := strings.Fields(line)
		if len(fields) == 0 || fields[0] != "some" {
			continue
		}
		for _, f := range fields[1:] {
			if value, ok := strings.CutPrefix(f, "avg10="); ok {
				n, err := strconv.ParseFloat(value, 64)
				if err == nil && validMemoryValue(n) && n <= 100 {
					return n, nil
				}
			}
		}
	}
	return 0, errors.New("memory PSI unavailable")
}

// Pressure sampling has its own lane: a slow HTTP check-in must not delay
// consumption of a completed probe or the next refresh. A stuck source retains
// its original sample age; a completed failure immediately removes the sample.
type sharedPressureMonitor struct {
	mu      sync.Mutex
	clock   Clock
	source  func(context.Context) (SharedHostPressure, error)
	enabled bool
	current *SharedHostPressure
	lane    hostProbeLane[SharedHostPressure]
}

func (m *sharedPressureMonitor) snapshot(enabled bool) *SharedHostPressure {
	m.mu.Lock()
	defer m.mu.Unlock()
	now := m.clock.Now()
	// Learn even before profile activation, without renewing current evidence.
	m.lane.timing.noteReport(now)
	if m.enabled != enabled {
		m.enabled = enabled
		m.current = nil
		m.lane.known = false
		m.lane.timing.next = time.Time{}
		m.lane.discard = m.lane.pending != nil
	}
	if m.current == nil {
		return nil
	}
	p := *m.current
	p.AgeSeconds = now.Sub(p.sampledAt).Seconds()
	return &p
}

func (m *sharedPressureMonitor) sample(ctx context.Context) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if !m.enabled {
		return
	}
	if m.lane.clock == nil {
		m.lane.clock = m.clock
	}
	if completed, err := m.lane.step(ctx, m.source); completed {
		m.current = nil
		if err == nil {
			p := m.lane.value
			p.sampledAt, p.Probe = m.lane.at, m.lane.observation
			m.current = &p
		}
	}
}

func (m *sharedPressureMonitor) run(ctx context.Context) {
	for {
		m.sample(ctx)
		m.mu.Lock()
		done := m.lane.done
		wait := m.lane.waitDuration()
		if !m.enabled {
			done = nil
			wait = m.lane.timing.controlPeriod()
		}
		m.mu.Unlock()
		timer := time.NewTimer(wait)
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-timer.C:
		case <-done:
		}
		timer.Stop()
	}
}

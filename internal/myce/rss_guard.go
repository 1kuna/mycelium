package myce

import (
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"math"
	"os"
	"path/filepath"
	"time"
)

// Reuse the process-memory observer. Three observations over two periods
// distinguish sustained growth from a brief spike (such as a fork's shared
// pages before exec) without another polling loop. processMemorySamplePeriod
// is per platform: it follows what the process probe costs to run.
const processMemoryGrace = 2 * processMemorySamplePeriod
const rssLimitExceeded = "rss_limit_exceeded"
const poolFootprintLimitSuffix = "_pool_footprint"
const darwinRSSGuardStatus = "sampled RSS guard (native CPU); no kernel memory ceiling"

type RSSLimitEvidence struct {
	ObservedBytes uint64              `json:"observed_bytes"`
	LimitBytes    int64               `json:"limit_bytes"`
	Quality       string              `json:"quality"`
	MemoryRoom    *MemoryRoomDecision `json:"memory_room,omitempty"`
}

func (e *RSSLimitEvidence) pool() string {
	if e != nil {
		switch e.Quality {
		case "ram" + poolFootprintLimitSuffix:
			return "ram"
		case "card" + poolFootprintLimitSuffix:
			return "card"
		}
	}
	return ""
}

func safeRSSLimit(e *RSSLimitEvidence) *RSSLimitEvidence {
	if e.pool() != "" {
		if e.LimitBytes < 0 || e.ObservedBytes <= uint64(e.LimitBytes) {
			return nil
		}
		return &RSSLimitEvidence{ObservedBytes: e.ObservedBytes, LimitBytes: e.LimitBytes, Quality: e.Quality}
	}
	if e == nil || e.LimitBytes < 0 || e.LimitBytes == 0 && (safeMemoryRoom(e.MemoryRoom) == nil || e.MemoryRoom.RoomGB > 0) || e.ObservedBytes <= uint64(e.LimitBytes) || e.Quality != "owned_session_rss" && e.Quality != "cgroup_current" && e.Quality != footprintGuardQuality {
		return nil
	}
	copy := *e
	copy.MemoryRoom = safeMemoryRoom(e.MemoryRoom)
	return &copy
}

func (e *RSSLimitEvidence) String() string {
	if pool := e.pool(); pool != "" {
		return fmt.Sprintf("%s pool below keep with sampled footprint %d bytes above expected %d bytes", pool, e.ObservedBytes, e.LimitBytes)
	}
	if d := e.MemoryRoom; d != nil {
		return fmt.Sprintf("sampled memory %d bytes exceeded capacity bound %d bytes (computed room %g GiB; capacity %g GiB from %s; charges %g GiB; pending %g GiB)", e.ObservedBytes, e.LimitBytes, d.RoomGB, d.CapacityGB, d.CapacitySource, d.ChargeGB, d.PendingGB)
	}
	if e.Quality == "cgroup_current" {
		return fmt.Sprintf("sampled cgroup memory %d bytes exceeded resolved limit %d bytes (%s)", e.ObservedBytes, e.LimitBytes, e.Quality)
	}
	if e.Quality == footprintGuardQuality {
		return fmt.Sprintf("sampled phys_footprint %d bytes exceeded resolved limit %d bytes (%s)", e.ObservedBytes, e.LimitBytes, e.Quality)
	}
	return fmt.Sprintf("sampled RSS %d bytes exceeded resolved limit %d bytes (%s)", e.ObservedBytes, e.LimitBytes, e.Quality)
}

type rssGuard struct {
	limit       int64
	roots       map[int]string
	since, last time.Time
	samples     int
	exceeded    bool
}

func (g *rssGuard) observe(now time.Time, roots map[int]string, bytes uint64, members int, err error) *RSSLimitEvidence {
	if g.exceeded || g.limit <= 0 {
		return nil
	}
	valid := len(roots) > 0 && members > 0 && err == nil
	for pid, birth := range roots {
		valid = valid && pid > 0 && birth != ""
	}
	if !valid || bytes <= uint64(g.limit) {
		g.samples = 0
		return nil
	}
	// A replaced supervisor or backward clock starts a new window; a failed or
	// under-limit observation already did. A late sample is not evidence of a
	// dip: sampling slowed by host load, which is when a runaway thrashes the
	// host, must not postpone enforcement indefinitely.
	if g.samples == 0 || !maps.Equal(roots, g.roots) || now.Before(g.last) {
		g.since, g.samples, g.roots = now, 0, maps.Clone(roots)
	}
	g.last = now
	g.samples++
	if g.samples < 3 || now.Sub(g.since) < processMemoryGrace {
		return nil
	}
	g.exceeded = true
	return &RSSLimitEvidence{ObservedBytes: bytes, LimitBytes: g.limit, Quality: "owned_session_rss"}
}

func (p *process) rssRoots() map[int]string {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.rssRootsLocked()
}

func (p *process) rssRootsLocked() map[int]string {
	if p.native != nil && p.native.supervisor != nil {
		pid := p.native.supervisor.Process.Pid
		return map[int]string{pid: p.native.custody.Groups[pid][pid]}
	}
	if p.cmd != nil && p.cmd.Process != nil {
		return map[int]string{p.cmd.Process.Pid: p.birth}
	}
	return nil
}

// Persist the resource fact before using the ordinary exact-attempt stop and
// cleanup path. A completed/replaced execution cannot inherit a late sample.
func (p *process) stopRSS(now time.Time, roots map[int]string, evidence *RSSLimitEvidence) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.xpu || !maps.Equal(roots, p.rssRootsLocked()) || p.outcome.RSSLimit != nil {
		return false
	}
	observation := &p.exitObservation
	if p.native != nil && p.native.main != nil {
		if p.native.main.exitObservation == nil {
			p.native.main.exitObservation = new(nativeExitObservation)
		}
		observation = p.native.main.exitObservation
	}
	// Receipt commit and native exit observation arbitrate under the same lock.
	// Release it before stopLocked, whose signal path takes this lock itself.
	observation.mu.Lock()
	accepted := func() bool {
		if observation.exit != nil || p.outcome.Exit != nil || p.native != nil && p.native.main != nil && p.native.main.Exit != nil {
			return false
		}
		return p.recordRSSLocked(roots, evidence)
	}()
	observation.mu.Unlock()
	if !accepted {
		return false
	}
	p.applyMoveLocked(now, workerMove{kill: true, reason: movePoolPressure})
	return true
}

func (p *process) recordRSSLocked(roots map[int]string, evidence *RSSLimitEvidence) bool {
	for root, saved := range roots {
		birth, err := processBirth(root)
		if err != nil || birth != saved {
			return false
		}
	}
	next := p.outcome
	next.RSSLimit = safeRSSLimit(evidence)
	if next.RSSLimit == nil {
		return false
	}
	if p.native != nil {
		p.outcome = next
		if p.native.saveLocked() != nil {
			p.outcome.RSSLimit = nil
			return false
		}
	} else {
		if p.saveOutcome == nil || p.saveOutcome(next) != nil {
			return false
		}
		p.outcome = next
	}
	return true
}

// Recover the persisted limit fact even if the worker died between delivery
// and the final result. Cleanup/release is still performed by normal recovery.
func (s *workerStore) recoverRSSCause(machine string) error {
	if s.state.Result != nil {
		return nil
	}
	for _, native := range []bool{false, true} {
		name := s.state.Identity + ".outcome.json"
		if native {
			name = "native-" + s.state.Identity + ".json"
		}
		data, err := os.ReadFile(filepath.Join(s.dir, name))
		if errors.Is(err, os.ErrNotExist) {
			continue
		}
		if err != nil {
			return err
		}
		var facts memberOutcome
		if native {
			var record struct {
				Identity string
				Outcome  memberOutcome
			}
			if err := json.Unmarshal(data, &record); err != nil {
				return err
			}
			if record.Identity != s.state.Identity {
				return errors.New("mismatched RSS outcome custody")
			}
			facts = record.Outcome
		} else if err := json.Unmarshal(data, &facts); err != nil {
			return err
		}
		if safeRSSLimit(facts.RSSLimit) == nil {
			continue
		}
		r := classifyAttemptOutcome(Result{Machine: machine, Session: s.state.Session, Execution: Execution{ID: s.state.Job.ID, Attempt: s.state.Job.Attempt}, ReleasePending: true}, attemptCause{memberOutcome: facts})
		if err := saveWorkerJSON(s.dir, s.state.Identity+".result.json", r); err != nil {
			return err
		}
		s.state.Result = &r
		return nil
	}
	return nil
}

type MemoryRoomDecision struct {
	RoomGB           float64  `json:"room_gb"`
	FloorGB          float64  `json:"floor_gb"`
	AllowanceGB      float64  `json:"allowance_gb"`
	CapacityGB       float64  `json:"capacity_gb"`
	CapacitySource   string   `json:"capacity_source"`
	ChargeGB         float64  `json:"charges_gb"`
	PendingGB        float64  `json:"pending_gb"`
	AvailableGB      *float64 `json:"available_gb,omitempty"`
	ReserveGB        float64  `json:"reserve_gb"`
	OwnGrowthGB      float64  `json:"own_growth_gb"`
	HostLossGB       float64  `json:"host_loss_gb"`
	LedgerReadFailed bool     `json:"ledger_read_failed,omitempty"`
}

func safeMemoryRoom(d *MemoryRoomDecision) *MemoryRoomDecision {
	if d == nil || math.IsNaN(d.RoomGB) || math.IsInf(d.RoomGB, 0) {
		return nil
	}
	for _, v := range []float64{d.FloorGB, d.AllowanceGB, d.CapacityGB, d.ChargeGB, d.PendingGB, d.ReserveGB, d.OwnGrowthGB, d.HostLossGB} {
		if !validMemoryValue(v) {
			return nil
		}
	}
	if d.CapacitySource != "physical RAM" && d.CapacitySource != "host allowance" && d.CapacitySource != "unavailable" {
		return nil
	}
	out := *d
	if d.AvailableGB != nil {
		if !validMemoryValue(*d.AvailableGB) {
			return nil
		}
		v := *d.AvailableGB
		out.AvailableGB = &v
	}
	return &out
}

const footprintGuardQuality = "owned_session_footprint"
const metalFootprintGuardCapability = "metal_footprint_guard_v1"

func (w Worker) reportsProcessSample(j Job) bool {
	return w.processMemory != nil
}

func (w Worker) jobCeilingBytes(j Job) (int64, error) {
	if pooledMemory(&j) {
		return memoryBytes(memoryPools(&j).LimitGB)
	}
	if j.Spec.MemoryLimitGB != nil {
		return memoryBytes(*j.Spec.MemoryLimitGB)
	}
	return 0, nil
}

type processResidentSample struct {
	gb, growth, rate float64
	at               time.Time
	observed         bool
}

// Reuse the probe forecast without granting anonymous-resident credit to RSS.
// Shared pages may be counted repeatedly: they can increase a charge, never
// reduce live growth room. The actor ages this sample through the common path.
func (p *process) currentProcessHostMemory() *CurrentHostMemory {
	if p.custodian != nil {
		return p.custodian.snapshot().Memory
	}
	s := p.rssMemory.Load()
	if s == nil {
		return nil
	}
	gb := s.gb
	return &CurrentHostMemory{GrowthObserved: s.observed, GrowthRateGB: s.rate,
		FootprintGB: &gb, GrowthGB: s.growth, sampledAt: s.at}
}

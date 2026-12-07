package myce

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"maps"
	"slices"
	"strings"
	"sync"
	"time"

	"mycelium/internal/placement"
)

// IdleReport reads the per-slot ledger. Host fields decode reports from
// earlier queues for the existing CLI formatter.
type IdleReport struct {
	Slots          *UtilizationReport             `json:"slots,omitempty"`
	Since          time.Time                      `json:"since"`
	Through        time.Time                      `json:"through"`
	MachineHours   float64                        `json:"idle_machine_hours_while_runnable_work_waited,omitempty"`
	ByMachineClass map[string]*IdleClassHours     `json:"by_machine_class,omitempty"`
	ByReason       map[AdmissionPredicate]float64 `json:"by_refusal_reason,omitempty"`
	Intervals      []HostIdleInterval             `json:"intervals,omitempty"`
}

type IdleClassHours struct {
	States   map[string]float64             `json:"state_machine_hours"`
	ByReason map[AdmissionPredicate]float64 `json:"by_refusal_reason,omitempty"`
}

type HostIdleInterval struct {
	Host  string    `json:"host"`
	Start time.Time `json:"start"`
	End   time.Time `json:"end"`
	HostIdleEvidence
}

type HostIdleEvidence struct {
	Class          string             `json:"machine_class"`
	State          string             `json:"state"`
	Reason         AdmissionPredicate `json:"refusal_reason,omitempty"`
	Online         *bool              `json:"online,omitempty"`
	Maintenance    string             `json:"maintenance,omitempty"`
	Leaving        bool               `json:"leaving,omitempty"`
	InFlight       *int               `json:"in_flight,omitempty"`
	ReleaseCustody *int               `json:"release_custody,omitempty"`
	ReadyDemand    *int               `json:"dependency_ready_demand,omitempty"`
	Targets        []IdleTarget       `json:"targets,omitempty"`
}

type IdleTarget struct {
	Machine      string       `json:"machine"`
	Session      string       `json:"session"`
	Device       string       `json:"device,omitempty"`
	Platform     string       `json:"platform"`
	FreeCores    *int         `json:"free_cores,omitempty"`
	FreeHostGB   *float64     `json:"free_host_gb,omitempty"`
	FreeDeviceGB *float64     `json:"free_device_gb,omitempty"`
	Demand       []IdleDemand `json:"demand,omitempty"`
}

type IdleDemand struct {
	Job            string        `json:"job"`
	Attempt        int           `json:"attempt"`
	Piece          int           `json:"piece,omitempty"`
	ConsumerPaused bool          `json:"consumer_paused,omitempty"`
	Compatibility  string        `json:"compatibility"`
	Qualification  string        `json:"qualification"`
	NeedsDevice    bool          `json:"needs_device,omitempty"`
	Decision       *IdleDecision `json:"decision,omitempty"`
}

type IdleDecision struct {
	At        time.Time          `json:"at"`
	ExpiresAt time.Time          `json:"expires_at"`
	Outcome   AdmissionOutcome   `json:"outcome"`
	Stage     AdmissionStage     `json:"stage"`
	Predicate AdmissionPredicate `json:"predicate"`
	HoldKind  string             `json:"hold_kind,omitempty"`
}

const (
	idleRefused = "idle_compatible_demand_refused"
	idleUnknown = "unknown"
)

type idleCapture struct {
	index    *publishedReadIndex
	revision uint64
}

type slotEvidence struct {
	Class, State string
	Reason       AdmissionPredicate
}

type idleObservation struct {
	slotEvidence
	validUntil     time.Time
	inventoryUntil time.Time
	slot           SlotRefusal
}

var synchronousIdleHistoryDefault bool

type idleHistory struct {
	captureMu sync.Mutex
	latest    uint64
	pending   idleCapture
	done      chan struct{}
	stopped   bool

	mu       sync.Mutex
	previous map[idleSeries]idleObservation
	at       time.Time
	revision uint64
	open     map[idleSeries]idleStored
	closed   []idleStored
	dirty    map[idleSeries]bool
	bytes    uint64
	allow    uint64
	measured bool

	db          *sql.DB // Replacement takes both readMu and flushMu.
	readMu      sync.RWMutex
	rebuildDone <-chan struct{}
	rebuild     *[]idleRebuildDelta // Set only while copying, under flushMu.
	path        string
	incremental bool
	flushMu     sync.Mutex
	retained    uint64
	loaded      bool
	reclaim     bool // More free pages or a truncation blocked by a reader.
}

// A replaceable mailbox bounds speculative projection under pressure. A
// displaced commit is detected by revision and produces an unknown span.
func (q *Queue) offerIdleCapture(c idleCapture) {
	h := &q.idleHistory
	h.captureMu.Lock()
	if h.stopped || c.revision <= h.latest {
		h.captureMu.Unlock()
		return
	}
	h.latest, h.pending = c.revision, c
	done := h.done
	if done == nil {
		done = make(chan struct{})
		h.done = done
		// Deterministic queue fixtures use synchronous idle evidence.
		// Fleet check-ins schedule the projection in the background.
		if synchronousIdleHistoryDefault {
			h.captureMu.Unlock()
			h.build()
			return
		}
		go h.build()
	}
	h.captureMu.Unlock()
	if synchronousIdleHistoryDefault {
		<-done
	}
}

func (h *idleHistory) build() {
	for {
		h.captureMu.Lock()
		c := h.pending
		h.pending = idleCapture{}
		if c.index == nil {
			close(h.done)
			h.done = nil
			h.captureMu.Unlock()
			return
		}
		h.captureMu.Unlock()

		at := c.index.capture.source.clock.Now()
		next, err := projectIdleCapture(c, at)
		h.mu.Lock()
		h.observe(c.revision, at, next, err == nil)
		h.mu.Unlock()
	}
}

func projectIdleCapture(c idleCapture, at time.Time) (map[idleSeries]idleObservation, error) {
	source, err := c.index.capture.detachedQueue(context.Background(), at, func(g *readGeneration) (state, *queueRecords, error) {
		s, err := g.controlState()
		if err != nil {
			return state{}, nil, err
		}
		s.Jobs = map[string]*Job{}
		readWalk(g.root, true, func(key string, record *readRecord) {
			if err != nil || !strings.HasPrefix(key, "jobs/") {
				return
			}
			var value any
			value, err = record.decode(key)
			if err == nil {
				job := value.(*Job)
				s.Jobs[job.ID] = job
			}
		})
		return s, nil, err
	})
	if err != nil {
		return nil, err
	}
	return source.idleObservations(at), nil
}

// idleObservations reads each slot's demand from the plan: a ready or paused
// job uses a slot when the plan doesn't rule its machine out for the job and
// the job runs on that slot. The plan's reason there is the slot's
// refusal.
func (q *Queue) idleObservations(now time.Time) map[idleSeries]idleObservation {
	plan, facts := q.placementPlan()
	needs := make(map[string]placement.Needs, len(facts.snapshot.Jobs))
	for _, j := range facts.snapshot.Jobs {
		needs[j.ID] = j.Needs
	}
	var demand []*Job
	for id := range plan.Here {
		if j := q.s.Jobs[id]; j != nil && (j.State == "queued" || j.State == "paused" && j.Pause != nil) && !expired(j.Spec.GiveUpAt, now) {
			demand = append(demand, j)
		}
	}
	slices.SortFunc(demand, func(a, b *Job) int { return strings.Compare(a.ID, b.ID) })
	result := make(map[idleSeries]idleObservation, len(q.s.Machines))
	for _, id := range slices.Sorted(maps.Keys(q.s.Machines)) {
		m := q.s.Machines[id]
		if m.Replacement != nil {
			continue
		}
		until := m.LastSeen.Add(q.machineLossTimeout(m.ID))
		fresh := !q.unreported[m.ID] && now.Before(until) && q.workerFresh(m, now)
		for _, t := range q.machineTargets(m) {
			var slot []slotDemand
			for _, j := range demand {
				why := plan.Here[j.ID][m.ID]
				// A host without per-card inventory is one slot for all its work.
				uses := needs[j.ID].Uses(t.GPU, t.Device) || m.Devices == nil && needs[j.ID].Uses("cpu", "")
				if !why.Rules() && uses {
					slot = append(slot, slotDemand{j, why})
				}
			}
			result[slotIdleSeries(t)] = q.observeSlot(m, t, slot, fresh, until)
		}
	}
	return result
}

func (e *idleObservation) expire(at time.Time) {
	if e.validUntil.IsZero() || at.Before(e.validUntil) {
		e.validUntil = at
	}
}

func (h *idleHistory) observe(revision uint64, at time.Time, next map[idleSeries]idleObservation, valid bool) {
	if h.open == nil {
		h.open, h.dirty = map[idleSeries]idleStored{}, map[idleSeries]bool{}
	}
	displaced := !valid || revision != h.revision+1
	for series, old := range h.previous {
		if at.After(h.at) {
			stop, gap := at, idleStaleInventory
			if displaced {
				stop, gap = h.at, idleDisplacedCapture
			} else if !old.validUntil.IsZero() {
				stop = minTime(stop, old.validUntil)
			}
			h.extend(series, h.at, stop, old)
			from := maxTime(h.at, stop)
			if !displaced && !old.inventoryUntil.IsZero() && from.Before(old.inventoryUntil) {
				cut := minTime(at, old.inventoryUntil)
				h.extend(series, from, cut, unknownIdleObservation(old.Class, idleMissingReport))
				from = cut
			}
			h.extend(series, from, at, unknownIdleObservation(old.Class, gap))
		}
		if _, present := next[series]; valid && !present {
			h.closeSpan(series)
			delete(h.open, series)
			delete(h.dirty, series)
		}
	}
	if !valid {
		next = maps.Clone(h.previous)
		for series, old := range next {
			next[series] = unknownIdleObservation(old.Class, idleDisplacedCapture)
		}
	}
	h.previous, h.at, h.revision = next, maxTime(h.at, at), revision
}

func unknownIdleObservation(class, reason string) idleObservation {
	return idleObservation{slotEvidence: slotEvidence{Class: class, State: cardUnknown, Reason: AdmissionPredicate(reason)}}
}

func (h *idleHistory) extend(series idleSeries, start, end time.Time, e idleObservation) {
	if !end.After(start) {
		return
	}
	old, ok := h.open[series]
	if ok && old.end == start.UnixNano() && old.slot == e.slot && old.evidence == e.slotEvidence {
		old.end = end.UnixNano()
		h.open[series], h.dirty[series] = old, true
		return
	}
	data, err := json.Marshal(e.slot)
	if err != nil {
		return
	}
	if ok {
		h.closeSpan(series)
	}
	h.open[series], h.dirty[series] = idleStored{series: series, start: start.UnixNano(), end: end.UnixNano(),
		evidence: e.slotEvidence, slot: e.slot, data: data}, true
}

func (h *idleHistory) closeSpan(series idleSeries) {
	old := h.open[series]
	if h.dirty[series] && old.size() <= h.allow-min(h.allow, h.bytes) {
		h.closed = append(h.closed, old)
		h.bytes += old.size()
	}
}

func (r IdleReport) Lines() []string {
	if r.Slots != nil {
		return r.Slots.lines()
	}
	// Readers can still format a host-only report from an older queue.
	lines := []string{fmt.Sprintf("idle machine-hours while runnable work waited: %.3f (%s to %s)", r.MachineHours, r.Since.Format(time.RFC3339), r.Through.Format(time.RFC3339))}
	for _, kind := range slices.Sorted(maps.Keys(r.ByMachineClass)) {
		class := r.ByMachineClass[kind]
		lines = append(lines, fmt.Sprintf("  %s: %.3f idle with refused work, %.3f unknown machine-hours", kind, class.States[idleRefused], class.States[idleUnknown]))
		for _, reason := range slices.Sorted(maps.Keys(class.ByReason)) {
			lines = append(lines, fmt.Sprintf("    %s: %.3f", reason, class.ByReason[reason]))
		}
	}
	return lines
}

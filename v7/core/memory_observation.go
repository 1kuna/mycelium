package core

import (
	"encoding/json"
	"fmt"
	"maps"
	"strings"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/pour"
	"mycelium/v7/store"
)

func workRecipe(j, parent *store.Job) contract.WorkKey {
	if j.WorkRecipe != "" {
		return j.WorkRecipe
	}
	if parent != nil {
		if parent.WorkRecipe != "" {
			return parent.WorkRecipe
		}
		return parent.Spec.SiblingRecipe()
	}
	return j.Spec.SiblingRecipe()
}

// program is the kind of work: whose sizes and form proofs j can go by.
func (q *Queue) program(j *store.Job) contract.WorkKey {
	if j.Trial != nil {
		return j.Trial.Program
	}
	if j.Program != "" {
		return j.Program
	}
	if parent := q.jobs[j.Parent]; parent != nil {
		return q.program(parent)
	}
	return j.Spec.ProgramRecipe()
}

func isWorkRecipe(k contract.WorkKey) bool {
	s := string(k)
	return strings.HasPrefix(s, "sibling:") || strings.HasPrefix(s, "extension-check:")
}

func memoryWork(j *store.Job) contract.WorkKey {
	key := j.MemoryRecipe
	if key == "" {
		key = j.Spec.MemoryRecipe()
	}
	if j.Dependency != nil {
		return key.WithDependencies(j.Dependency.Files)
	}
	return key
}

// An incomplete run can prove what it already spent without proving why
// it ended or how much it would have needed to finish.
func (q *Queue) observeMemoryFloor(w *txn, j *store.Job, a *store.Attempt) {
	m := q.machines[a.Machine]
	if m == nil || a.StartedAt == nil {
		return
	}
	var floor map[string]uint64
	for pool, bytes := range a.PeakSamples {
		if grant := a.Expected[pool]; grant == 0 || bytes <= grant {
			continue
		}
		if floor == nil {
			floor = make(map[string]uint64, 2)
		}
		if pool != "ram" {
			// The learner quotes a balanced total for this card set.
			width := uint64(len(a.Devices))
			if width == 0 {
				continue
			}
			bytes = min(bytes, ^uint64(0)/width) * width
			pool = "card"
		}
		floor[pool] = max(floor[pool], bytes)
	}
	if len(floor) != 0 {
		w.obs = append(w.obs, contract.Observation{Job: j.ID, MemoryWork: memoryWork(j), At: w.now,
			Variant: a.VariantKey, Platform: m.rec.Inventory.KindFor(a.Target), MemoryFloor: floor})
	}
}

// A measured floor must mean the same thing on each route for the exact
// variant and layout. Use one compatible machine to cap both pools, so
// two machines cannot promise a combination neither could hold.
func applyLostMemory(j *contract.JobView, machines []contract.MachineView, policy contract.Policy) {
	type family struct{ variant, layout string }
	floors := map[family]lostMemoryFloor{}
	for _, m := range machines {
		if policy.MachineRestriction(j.Project, j.Class, m.ID) != "" {
			continue
		}
		for vi, v := range j.Variants {
			e := j.Estimates[contract.RouteKey{Variant: vi, Machine: m.ID}]
			if e.Refused != "" || e.LostHost == 0 && e.LostCard == 0 {
				continue
			}
			ram, why := pour.StaticFit(j, &v, &m)
			if why != "" {
				continue
			}
			lane, _ := m.Inventory.Lane(v.Target)
			ram -= min(ram, lane.GuestRAM)
			card := m.Inventory.DeviceMemoryCeiling(v, j.PinDevice)
			floor := lostMemoryFloor{min(e.LostHost, ram), min(e.LostCard, card)}
			priced := floor.apply(e)
			if priced.PeakHost > ram && priced.HostSource != contract.MemoryCapacity || priced.PeakCard > card {
				continue
			}
			key := family{contract.VariantKeyOn(v, lane.Kind), lane.Kind.MemoryLayout}
			best := floors[key]
			if contract.AddBytes(floor.host, floor.card) > contract.AddBytes(best.host, best.card) {
				floors[key] = floor
			}
		}
	}
	for _, m := range machines {
		for vi, v := range j.Variants {
			route := contract.RouteKey{Variant: vi, Machine: m.ID}
			e := j.Estimates[route]
			if e.LostHost == 0 && e.LostCard == 0 {
				continue
			}
			kind := m.Inventory.KindFor(v.Target)
			key := family{contract.VariantKeyOn(v, kind), kind.MemoryLayout}
			j.Estimates[route] = floors[key].apply(e)
		}
	}
}

type lostMemoryFloor struct{ host, card uint64 }

func (f lostMemoryFloor) apply(e contract.Estimate) contract.Estimate {
	if f.host > 0 && (f.host > e.PeakHost || e.HostSource == contract.MemoryCapacity) {
		e.PeakHost, e.HostSource, e.CheckoutHost, e.DeclaredHost = f.host, contract.MemoryLearned, false, false
	}
	if f.card > e.PeakCard {
		e.PeakCard, e.CardSource = f.card, contract.MemoryLearned
	}
	return e
}

func checkoutMemoryRecipe(j *store.Job) contract.WorkKey {
	if j.Parent != "" || j.Trial != nil {
		return ""
	}
	key := j.Spec.CheckoutMemoryRecipe()
	if key != "" && j.Dependency != nil {
		key = key.WithDependencies(j.Dependency.Files)
	}
	return key
}

func checkoutPeak(o contract.Observation, a *store.Attempt) bool {
	pk := o.Peaks["ram"]
	return a.Target.Platform == "cpu" && !a.PrivateData &&
		(o.Outcome == contract.OutcomeAccepted && pk.Clean && pk.Bytes > 0 || o.MemoryShort(pk))
}

// A move can teach R5 only when the current R4 rule would have ordered it.
// Keep the actual cause and peak on the attempt for status and history.
func excludeUnprovenMemoryStop(o *contract.Observation, a *store.Attempt) {
	if o.Outcome == contract.OutcomeJobFault && a.Cause != nil &&
		a.Cause.Code == contract.CauseMemoryOverExpected && !provenMemoryStop(a) {
		o.Outcome = contract.OutcomePlanned
	}
}

// An ordinary non-memory command failure (for example a script bug) must not
// double RAM E just because its peak passed the grant above reserve: R4 stops
// RAM shortages and the kernel reports OOM kills explicitly. Card OverE stays
// because discrete device OOM surfaces as a command exit.
func stripNonMemoryRAMRaise(o *contract.Observation, a *store.Attempt) {
	if o.Outcome != contract.OutcomeJobFault || a.Cause == nil {
		return
	}
	if a.Cause.Code == contract.CauseMemoryOverExpected || a.Cause.Code == "memory_killed" {
		return
	}
	pk, ok := o.Peaks["ram"]
	if !ok || !pk.OverE || pk.Killed {
		return
	}
	o.Peaks = maps.Clone(o.Peaks)
	pk.OverE = false
	o.Peaks["ram"] = pk
}

func provenMemoryStop(a *store.Attempt) bool {
	if a.StartedAt == nil || a.Cause == nil {
		return false
	}
	if a.Cause.RAMAtReserve {
		return true
	}
	if a.Cause.Reason == "" {
		return a.Stop != nil && a.Stop.Cause == contract.StopMemory && a.Stop.RAMAtReserve
	}
	// Older workers kept only a human-readable reading. The older keep
	// threshold and unqualified queue moves cannot establish a shortage.
	// Equal rounded readings cannot prove which side of the reserve it was.
	name, reading, ok := strings.Cut(a.Cause.Reason, ": footprint ")
	if !ok || (name != "host RAM" && name != "unified memory") {
		return false
	}
	_, reading, ok = strings.Cut(reading, "(free ")
	var free, reserve float64
	n, _ := fmt.Sscanf(reading, "%f GiB, reserve %f GiB,", &free, &reserve)
	return ok && n == 2 && free >= 0 && free < reserve
}

// loadObservations recovers exact and sibling execution recipes from retained
// job specs and checks old memory moves against their attempt evidence. Each
// affected job and its indexed attempts are read at most once. Imports without
// a retained job cannot teach an exact or sibling memory recipe.
func (q *Queue) loadObservations(tx *store.Tx) error {
	checkouts, err := q.loadCheckoutAttempts(tx)
	if err != nil {
		return err
	}
	return q.scanObservations(tx, checkouts)
}

func (q *Queue) scanObservations(tx *store.Tx, checkouts map[checkoutAttempt]contract.WorkKey) error {
	type recipePair struct{ memory, work contract.WorkKey }
	stops := map[string][]*store.Attempt{}
	recipes := map[string]recipePair{}
	return tx.Scan(store.Observations, "n > 0 ORDER BY n", nil, func(_ string, data []byte) error {
		var o contract.Observation
		if err := json.Unmarshal(data, &o); err != nil {
			return err
		}
		if o.Job != "" && (o.MemoryWork == "" && len(o.Peaks) > 0 || !isWorkRecipe(o.Work)) &&
			(o.Outcome == contract.OutcomeAccepted || o.Outcome == contract.OutcomeJobFault || o.Outcome == contract.OutcomeHostFault) {
			rec, seen := recipes[o.Job]
			if !seen {
				j := q.jobs[o.Job]
				if j == nil {
					var err error
					j, err = tx.Job(o.Job)
					if err != nil {
						return err
					}
				}
				if j != nil {
					var parent *store.Job
					if j.Parent != "" {
						parent = q.jobs[j.Parent]
						if parent == nil {
							var err error
							parent, err = tx.Job(j.Parent)
							if err != nil {
								return err
							}
						}
					}
					rec = recipePair{memory: memoryWork(j), work: workRecipe(j, parent)}
				}
				recipes[o.Job] = rec
			}
			if o.MemoryWork == "" && len(o.Peaks) > 0 {
				o.MemoryWork = rec.memory
			}
			if rec.work != "" {
				o.Work = rec.work
			}
		}
		if o.Outcome == contract.OutcomeJobFault && o.Job != "" && len(o.Peaks) != 0 {
			as, seen := stops[o.Job]
			if !seen {
				if err := tx.Attempts("job=?", []any{o.Job}, func(a *store.Attempt) error {
					if a.EndedAt != nil && a.Cause != nil {
						as = append(as, a)
					}
					return nil
				}); err != nil {
					return err
				}
				stops[o.Job] = as
			}
			for _, a := range as {
				if a.VariantKey == o.Variant && a.Machine == o.Machine && a.EndedAt.Equal(o.At) && maps.Equal(a.Peaks, o.Peaks) {
					stripNonMemoryRAMRaise(&o, a)
					excludeUnprovenMemoryStop(&o, a)
					break
				}
			}
		}
		if pk := o.Peaks["ram"]; o.Outcome == contract.OutcomeAccepted && pk.Clean && pk.Bytes > 0 || o.MemoryShort(pk) {
			o.CheckoutMemory = checkouts[checkoutAttempt{o.Job, o.Machine, o.Variant, o.At.UnixNano(), o.Outcome == contract.OutcomeAccepted}]
		}
		q.obs = append(q.obs, o)
		return nil
	})
}

// checkoutAttempt matches a retained observation to its attempt without
// indexing the full attempt records in memory. Some stop outcomes are recast
// for learning, so only successful observations require the same outcome.
type checkoutAttempt struct {
	job, machine, variant string
	ended                 int64
	accepted              bool
}

func (q *Queue) loadCheckoutAttempts(tx *store.Tx) (map[checkoutAttempt]contract.WorkKey, error) {
	keys := make(map[string]contract.WorkKey)
	for id, j := range q.jobs {
		if key := j.CheckoutMemoryRecipe; key != "" {
			keys[id] = key
		}
	}
	if err := tx.Jobs(`live=0 AND json_type(data, ?) IS NOT NULL`, []any{`$.spec.files."` + contract.SourceBundle + `"`}, func(j *store.Job) error {
		if key := checkoutMemoryRecipe(j); key != "" {
			keys[j.ID] = key
		}
		return nil
	}); err != nil {
		return nil, err
	}
	if len(keys) == 0 {
		return nil, nil
	}
	attempts := make(map[checkoutAttempt]contract.WorkKey)
	err := tx.Scan(store.Attempts, `json_type(data, '$.ended_at') IS NOT NULL AND json_type(data, '$.peaks.ram') IS NOT NULL`, nil, func(id string, data []byte) error {
		job, _, _ := strings.Cut(id, "/") // store.AttemptID places the job first
		key := keys[job]
		if key == "" {
			return nil
		}
		var a struct {
			Target  contract.ExecutionTarget `json:"target"`
			Machine string                   `json:"machine"`
			Variant string                   `json:"variant_key"`
			EndedAt *time.Time               `json:"ended_at"`
			Outcome contract.Outcome         `json:"outcome"`
			Private bool                     `json:"private_data"`
		}
		if err := json.Unmarshal(data, &a); err != nil {
			return err
		}
		if a.EndedAt != nil {
			match := checkoutAttempt{job, a.Machine, a.Variant, a.EndedAt.UnixNano(), a.Outcome == contract.OutcomeAccepted}
			if a.Private || a.Target.Platform != "cpu" {
				attempts[match] = ""
			} else if _, exists := attempts[match]; !exists {
				attempts[match] = key
			}
		}
		return nil
	})
	return attempts, err
}

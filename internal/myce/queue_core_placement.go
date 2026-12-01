//go:build queuecore

package myce

import (
	"context"
	"strings"
	"time"

	"mycelium/internal/planner"
	core "mycelium/internal/queue"
)

func coreReportKey(id string) core.Key { return core.Key{Kind: core.Report, ID: id} }

type coreProjection struct {
	jobs     map[string]uint64
	sessions map[string]string
	offers   map[plannerRoute]plannerOffer
	projects map[string]coreProjectUse
	hostJobs map[string]int
	hostCaps map[string]int
	totalGPU float64
}

type coreProjectUse struct {
	concurrent, experiments int
	gpu                     float64
}

func (p coreProjectUse) add(job *Job) coreProjectUse {
	p.concurrent++
	if job.Spec.Priority == "experiment" {
		p.experiments++
		p.gpu += job.Spec.Needs.MemoryGB
	}
	return p
}

func (p coreProjectUse) fits(policy ProjectPolicy, j *Job, fleetGPU float64) bool {
	if policy.MaxConcurrent > 0 && p.concurrent >= policy.MaxConcurrent {
		return false
	}
	if j.Spec.Priority != "experiment" {
		return true
	}
	return (policy.MaxConcurrentExperiments == 0 || p.experiments < policy.MaxConcurrentExperiments) &&
		(policy.MaxMemoryShare == 0 || j.Spec.Needs.cpuOnly() || fleetGPU > 0 &&
			p.gpu+j.Spec.Needs.MemoryGB <= fleetGPU*policy.MaxMemoryShare+1e-9)
}

type corePlanningConfig struct {
	models       ModelConfig
	environments EnvironmentCatalog
	memory       *memoryEvidence
	nasAvailable bool
	filesBlocked bool
}

// projectCorePlacement pins the decoded live generation for the placement
// projector. The capture gives the existing projector private machine
// readings without reinstating its old encoded tree or startup history scan.
func projectCorePlacement(config corePlanningConfig) core.Project[coreRecord] {
	return func(ctx context.Context, view *core.View[coreRecord], at time.Time) (core.PlacementInputs, error) {
		s, input := corePlacementInputs(view)
		source := &Queue{
			s: s, clock: observationClock{at}, models: config.models, environments: config.environments,
			memoryEvidence: config.memory, detachedRead: true,
			nasAvailable: config.nasAvailable, sharedFilesBlocked: config.filesBlocked,
		}
		source.contacts = make(map[string]*workerContact, len(s.Machines))
		fresh := make(map[string]readFreshness, len(s.Machines))
		for id, m := range s.Machines {
			report, _ := view.Get(coreReportKey(id))
			fresh[id] = readFreshness{m.LastSeen, report == nil || report.machine.Session != m.Session}
			record, _ := view.Get(coreMachineKey(id))
			evidence := record.contact
			contact := &workerContact{session: m.Session, processed: m.LastSeen, suspect: m.Suspect}
			if evidence.Session == m.Session {
				contact.processedArrival = evidence.Seen
				contact.allowance = evidence.Allowance
				contact.arrivalAllowance = evidence.ArrivalAllowance
			}
			source.contacts[id] = contact
		}
		source.refreshHostMemory()
		generation := new(readGeneration)
		generation.liveOnce.Do(func() { generation.liveState = source.s })
		capture := &committedReadCapture{
			generation: generation, models: &config.models, environments: &config.environments,
			runtime: &observationState{}, source: source, contactInputs: source, fresh: fresh,
			ledgers: make(map[string]observationMachineLedger, len(s.Machines)),
		}
		for id, m := range s.Machines {
			capture.ledgers[id] = observationMachineLedger{
				toolInventory: m.toolInventory, cpuLedger: m.cpuLedger,
				cpuCapacityBeforeControl: m.cpuCapacityBeforeControl, memoryShadow: m.MemoryShadow,
				ramOwners: m.ramOwners, hostRAMGateSeen: m.hostRAMGateSeen,
				modelReservationDebtGB: m.modelReservationDebtGB, hostReservationDebtGB: m.hostReservationDebtGB,
				hostMemoryIdleBurstGB: m.hostMemoryIdleBurstGB, hostMemoryAllowanceActive: m.hostMemoryAllowanceActive,
			}
		}
		snapshot, offers, err := projectPlacement(ctx, &publishedReadIndex{capture: capture}, at)
		input.offers = offers
		return core.PlacementInputs{Snapshot: snapshot, Offers: input}, err
	}
}

func corePlacementInputs(view *core.View[coreRecord]) (state, coreProjection) {
	root, _ := view.Get(coreRootKey)
	s := root.root.state
	s.Jobs, s.Machines = make(map[string]*Job), make(map[string]*Machine)
	s.Extensions, s.WorkObservations = make(map[string]Extension), make(map[string]WorkObservation)
	s.StorageObservations, s.ExternalMemory = make(map[string]StorageObservation), make(map[string]*externalMemoryRing)
	projection := coreProjection{
		jobs: make(map[string]uint64), sessions: make(map[string]string), projects: make(map[string]coreProjectUse),
		hostJobs: make(map[string]int), hostCaps: make(map[string]int),
	}
	for id, record := range view.Records(core.Job) {
		s.Jobs[id] = record.job
		_, projection.jobs[id] = view.Get(coreJobKey(id))
	}
	for id, record := range view.Records(core.Machine) {
		m := record.machine
		if report, _ := view.Get(coreReportKey(id)); report != nil && report.machine.Session == m.Session {
			copy := cloneCoreMachine(report.machine)
			copy.LastSeen, copy.Leaving, copy.Gone, copy.Recovering = m.LastSeen, m.Leaving, m.Gone, m.Recovering
			copy.Suspect, copy.Replacement = m.Suspect, m.Replacement
			m = &copy
		} else {
			copy := cloneCoreMachine(m)
			m = &copy
		}
		s.Machines[id], projection.sessions[id] = m, m.Session
		if !m.Gone && !m.Leaving {
			projection.totalGPU += m.TotalMemoryGB
		}
		if host := hostID(m); !m.Gone && m.MaxJobs > 0 && (projection.hostCaps[host] == 0 || m.MaxJobs < projection.hostCaps[host]) {
			projection.hostCaps[host] = m.MaxJobs
		}
	}
	for _, j := range s.Jobs {
		if j.State == "running" || j.State == "stopping" {
			projection.projects[j.Spec.Project] = projection.projects[j.Spec.Project].add(j)
		}
		if m := s.Machines[j.Machine]; m != nil && batchReservesCapacity(j) {
			projection.hostJobs[hostID(m)]++
		}
	}
	for key, record := range view.Records(core.Catalog) {
		_, id, _ := strings.Cut(key, "/")
		switch value := record.catalog.(type) {
		case *Extension:
			s.Extensions[id] = *value
		case *WorkObservation:
			s.WorkObservations[id] = *value
		case *StorageObservation:
			s.StorageObservations[id] = *value
		case *externalMemoryRing:
			s.ExternalMemory[id] = value
		}
	}
	return s, projection
}

// corePlannedStarts uses one planner generation for both its choices and the
// exact target-specific inputs. The caller supplies current measured room
// and tentative starts already recorded by this writer group.
func corePlannedStarts(tx *coreTx, plan *core.Plan, machine string, capacity planner.Snapshot, assign func(*Job, plannerOffer, planner.Start) (bool, error)) error {
	if !plan.CurrentFor(machine, tx.PlanRevision(machine), tx.Now()) {
		return nil
	}
	input, ok := plan.Inputs.Offers.(coreProjection)
	if !ok {
		return nil
	}
	worker, _ := tx.Get(coreMachineKey(machine))
	if worker == nil || !coreCanOffer(worker.machine) || input.sessions[machine] != worker.machine.Session {
		return nil
	}
	// Do not append into arrays owned by a published planner generation.
	capacity.Reserved = append([]planner.Start(nil), capacity.Reserved...)
	for _, start := range plan.StartsFor(machine) {
		key := coreJobKey(start.Job)
		record, revision := tx.Get(key)
		if record == nil || revision != input.jobs[start.Job] || record.job.State != "queued" ||
			cancelled(record.job) || record.job.Pause != nil || !dependencyReady(record.job) {
			tx.InvalidatePlan(machine)
			continue
		}
		offer := input.offers[plannerRoute{start.Job, start.Machine, start.Variant}]
		if offer.job == nil || offer.target == nil || offer.target.Session != worker.machine.Session || planner.Fit(capacity, start).Kind != "" {
			tx.InvalidatePlan(machine)
			continue
		}
		assigned, err := assign(record.job, offer, start)
		if err != nil {
			return err
		}
		if assigned {
			capacity.Reserved = append(capacity.Reserved, start)
		}
	}
	return nil
}

func coreCanOffer(m *Machine) bool {
	return !m.Gone && !m.Leaving && !m.Recovering && !m.Suspect && m.Replacement == nil && !availabilityBlocked(m)
}

// markCoreJobChange runs after the named row changes. Use the submitted hard
// machine pins to avoid waking machine-specific plans that could not see it.
func markCoreJobChange(tx *coreTx, job *Job) {
	if len(job.Spec.AllowedMachines) == 0 {
		tx.InvalidateAllPlans()
		return
	}
	for _, machine := range job.Spec.AllowedMachines {
		tx.InvalidatePlan(machine)
	}
}

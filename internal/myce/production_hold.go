package myce

import (
	"errors"
	"fmt"
	"io"
	"log"
	"maps"
	"os"
	"reflect"
	"slices"
	"strings"
	"time"

	"gopkg.in/yaml.v3"
)

// Policies are keyed by physical host_id (worker name when host_id is unset).
// No machine is ever reserved (MY-50): a production hold is device-scoped. It
// keeps exact release custody for the host's attempts and leaves exclusivity to
// ordinary per-resource priority preemption, so production claims only the
// devices and memory it needs while sibling cards and the CPU keep serving.
type HostPolicy struct {
	ProductionHold      bool   `json:"production_hold" yaml:"production_hold"`
	ProductionHoldScope string `json:"production_hold_scope,omitempty" yaml:"production_hold_scope,omitempty"`
}

type HostState struct {
	Policy HostPolicy `json:"policy"`
}

// Release obligations survive requeue/loss; only an execution acknowledgement or
// a fresh worker's completed cleanup can settle them.
type HostRelease struct {
	// Omitted older records retain conservative GPU-slot exclusion.
	CPUOnly                     bool    `json:"cpu_only,omitempty"`
	CPUCores                    int     `json:"cpu_cores,omitempty"`
	HostChargeGB                float64 `json:"host_charge_gb,omitempty"`
	CleanupFailed               bool    `json:"cleanup_failed,omitempty"`
	Device                      string  `json:"device,omitempty"`
	MemoryGB, HostMemoryGB      float64
	Preparation                 bool `json:"preparation,omitempty"`
	Host, Job, Machine, Session string
	Attempt                     int
	Until                       time.Time

	// Every card of a multi-card attempt; MemoryGB is then each card's share.
	Devices []string `json:"devices,omitempty"`
}

func ReadHostPolicies(path string) (policies map[string]HostPolicy, err error) {
	defer func() { err = policyFileError(path, err) }()
	if path == "" {
		return nil, nil
	}
	f, e := os.Open(path)
	if e != nil {
		return nil, e
	}
	defer f.Close()
	var v struct {
		Hosts map[string]HostPolicy `yaml:"hosts"`
	}
	d := yaml.NewDecoder(f)
	d.KnownFields(true)
	if e = d.Decode(&v); e != nil {
		return nil, e
	}
	var extra any
	if d.Decode(&extra) != io.EOF {
		return nil, errors.New("expected one host policy document")
	}
	return v.Hosts, nil
}

// Install preflight checks a startup file the way queue start reads it.
func validateHostPolicies(p map[string]HostPolicy) error {
	_, err := normalizeHostPolicies(p, true)
	return err
}

// The whole-machine scope (an omitted or "host" scope with production_hold)
// was removed (MY-50). The policy API refuses it. A startup file or saved
// state from the previous release converts to device scope with a warning, so
// an upgrade never fails to start; drop the conversion after one release (MY-42).
func normalizeHostPolicies(p map[string]HostPolicy, convert bool) (map[string]HostPolicy, error) {
	out := map[string]HostPolicy{}
	for host, v := range p {
		if strings.TrimSpace(host) == "" {
			return nil, errors.New("host name is required")
		}
		switch v.ProductionHoldScope {
		case "", "host":
			v.ProductionHoldScope = ""
			if v.ProductionHold {
				if !convert {
					return nil, fmt.Errorf("host %s: %s; set production_hold_scope: device, or production_hold: false", host, wholeMachineHoldRemoved)
				}
				log.Printf("event=host_policy_converted host=%s from=whole_machine to=device reason=%q", host, wholeMachineHoldRemoved)
				v.ProductionHoldScope = "device"
			}
		case "device":
			if !v.ProductionHold {
				return nil, fmt.Errorf("host %s: production_hold_scope requires production_hold: true", host)
			}
		default:
			return nil, fmt.Errorf("host %s: production_hold_scope must be device", host)
		}
		out[host] = v
	}
	return out, nil
}

const wholeMachineHoldRemoved = "the whole-machine production hold was removed; production priority claims only the GPU devices and memory it needs"

func (q *Queue) hostPolicies() map[string]HostPolicy {
	out := map[string]HostPolicy{}
	for h, s := range q.s.Hosts {
		out[h] = s.Policy
	}
	return out
}

// Release custody is keyed by attempt, so it survives a policy change.
func (q *Queue) replaceHostPolicies(p map[string]HostPolicy) {
	next := map[string]*HostState{}
	for h, v := range p {
		next[h] = &HostState{Policy: v}
	}
	q.s.Hosts = next
}

// The startup file seeds host policy once; afterwards `myce policy set` owns it.
// Restarting with the last accepted file keeps the live policy. A different
// file is still refused, so an edit can never silently relax a hold.
func (q *Queue) ConfigureHosts(p map[string]HostPolicy) error {
	normalized, err := normalizeHostPolicies(p, true)
	if err != nil {
		return err
	}
	return q.update(func() error {
		if err := q.validateMachineNames(slices.Collect(maps.Keys(normalized))); err != nil {
			return err
		}
		// With no live or recorded hold, a file only adds holds, so it seeds as before.
		if len(q.s.Hosts) > 0 || len(q.s.HostConfig) > 0 {
			switch {
			case reflect.DeepEqual(q.hostPolicies(), normalized):
				q.s.HostConfig = normalized
			case !reflect.DeepEqual(q.s.HostConfig, normalized):
				return errors.New("host configuration differs from saved policy; refusing to relax or replace it; change live host policy with myce policy set")
			}
			return nil
		}
		q.s.HostConfig = normalized
		q.replaceHostPolicies(normalized)
		return nil
	})
}
func releaseKey(r HostRelease) string {
	return fmt.Sprintf("%s/%s/%s/%d", r.Job, r.Machine, r.Session, r.Attempt)
}
func (q *Queue) retainRelease(j *Job) {
	if j.ReleaseConfirmed {
		return
	}
	m := allocationMachine(q.s.Machines[j.Machine], j.AllocatedDevices)
	if m == nil {
		return
	}
	policy := q.s.Hosts[hostID(m)]
	if j.Spec.Needs.CPUCores == 0 && (m.CapabilityProfile == nil || m.CapabilityProfile.LogicalCPUs == 0) && !q.maintenanceBlocked(hostID(m)) && hostNeed(m, j.Spec.Needs.MemoryGB, j.Spec.Needs.HostMemoryGB) == 0 && j.Spec.StartBy == nil && m.HostMemoryBudgetGB == 0 && m.EffectiveHostMemoryBudgetGB == 0 && q.machineJobLimit(m) == 0 && (policy == nil || !policy.Policy.ProductionHold) {
		return
	}
	if q.s.HostReleases == nil {
		q.s.HostReleases = map[string]HostRelease{}
	}
	r := HostRelease{CPUOnly: j.Spec.Needs.cpuOnly(), CPUCores: jobCPUCharge(j, m), HostChargeGB: hostNeed(m, j.Spec.Needs.MemoryGB, j.Spec.Needs.HostMemoryGB), Device: m.Device, MemoryGB: deviceShareGB(j), HostMemoryGB: j.Spec.Needs.HostMemoryGB, Host: hostID(m), Job: j.ID, Machine: j.Machine, Session: j.Session, Attempt: j.Attempt}
	if len(j.AllocatedDevices) > 1 {
		r.Device, r.Devices = j.AllocatedDevices[0], slices.Clone(j.AllocatedDevices)
	}
	if j.StopAt != nil {
		r.Until = *j.StopAt
	}
	old := q.s.HostReleases[releaseKey(r)]
	r.HostChargeGB = max(r.HostChargeGB, q.hostJobCharge(j), retainedHostCharge(j), old.HostChargeGB)
	r.CleanupFailed = old.CleanupFailed
	q.s.HostReleases[releaseKey(r)] = r
}
func (q *Queue) settleRelease(r Result, exact bool) bool {
	if j := q.retainedJob(r.ID); j != nil && j.Spec.ephemeral() && !cleanupComplete(r.WorkerDataCleanup) {
		return false
	}
	// Superseded copy custody is authoritative without an aggregate host charge.
	// Its stale payload must still commit the exact cleanup acknowledgement.
	// A current terminal result must reach complete's diagnostic publication path.
	knownSupersededCopy := false
	if j := q.retainedJob(r.ID); j != nil {
		for _, c := range j.Copies {
			if c.Attempt == r.Attempt && c.Machine == r.Machine && c.Session == r.Session {
				knownSupersededCopy = j.Attempt != r.Attempt || j.Machine != r.Machine || j.Session != r.Session
				break
			}
		}
	}
	q.confirmCopyRelease(r, exact)
	key := releaseKey(HostRelease{Job: r.ID, Machine: r.Machine, Session: r.Session, Attempt: r.Attempt})
	_, ok := q.s.HostReleases[key]
	delete(q.s.HostReleases, key)
	return ok || knownSupersededCopy
}
func (q *Queue) reconcileHostReleases(c Checkin) {
	q.confirmPreviousCopies(c)
	for key, r := range q.s.HostReleases {
		if j := q.retainedJob(r.Job); j != nil && j.Spec.ephemeral() {
			continue
		}
		if r.Machine != c.Machine.ID {
			continue
		}
		old := q.s.Machines[c.Machine.ID]
		fresh := c.Fresh && old != nil && c.PreviousSession == old.Session && c.Machine.Session != old.Session && r.Session == c.PreviousSession
		stopped := r.Preparation && r.Session == c.Machine.Session && !q.backgroundPreparing(&c.Machine)
		if fresh || stopped {
			q.confirmCopyRelease(Result{Execution: Execution{ID: r.Job, Attempt: r.Attempt}, Machine: r.Machine, Session: r.Session}, fresh)
			delete(q.s.HostReleases, key)
		}
	}
}

// New offers and work preparation share the durable route fences.
func (q *Queue) placementAllowed(j *Job, m *Machine) bool {
	return q.offerPolicyHold(j, m) == nil
}

func (q *Queue) offerPolicyHold(j *Job, m *Machine) *Hold {
	if h := q.checkpointInputHold(j); h != nil {
		return h
	}
	if j.CommandDiscovery != nil && !q.inventoryFresh(q.s.Machines[m.ID]) {
		return newHold("host_unavailable", "waiting for a fresh worker inventory")
	}
	if !q.yieldPlacementAllows(j, m) || !q.reservationAllows(j, m) {
		return newHold("reservation", "capacity is reserved for another job")
	}
	if !j.Spec.Needs.cpuOnly() && q.deviceAdmissionBlocked(m) {
		return newHold(hostMaintenanceJobHold, "device admission is closed")
	}
	if why := q.diskHeadroomReason(j, m); why != "" {
		if root := q.storageRootReason(j, m); root != "" {
			return newHold("storage_root", root)
		}
		return newHold("disk_headroom", why)
	}
	return q.executionPolicyHold(j, m)
}

// An already started preparation retains its demand across contact gaps.
func (q *Queue) placementDemandAllowed(j *Job, m *Machine) bool {
	return q.yieldPlacementAllows(j, m) && (j.Spec.Needs.cpuOnly() || !q.deviceAdmissionBlocked(m)) &&
		q.diskHeadroomReason(j, m) == "" && q.reservationAllows(j, m) && q.placementDemandPolicy(j, m)
}

func (q *Queue) placementPolicyAllowed(j *Job, m *Machine, _ bool) bool {
	return q.reservationAllows(j, m) && q.executionPolicyHold(j, m) == nil
}

func (q *Queue) placementPolicyWithoutReservation(j *Job, m *Machine) bool {
	return q.executionPolicyHold(j, m) == nil
}

func (q *Queue) executionPolicyHold(j *Job, m *Machine) *Hold {
	if q.workerSuspect(m, q.clock.Now()) && !currentExecutionOn(j, m) && !q.maintenanceBlocked(hostID(m)) {
		return newHold("host_unavailable", "worker contact is stale")
	}
	return q.demandPolicyHold(j, m)
}

func currentExecutionOn(j *Job, m *Machine) bool {
	return j.Machine == m.ID && j.Session == m.Session && (j.State == "running" || j.State == "stopping")
}

func (q *Queue) placementDemandPolicy(j *Job, m *Machine) bool {
	return q.demandPolicyHold(j, m) == nil
}

func (q *Queue) demandPolicyHold(j *Job, m *Machine) *Hold {
	if j.State != "running" && j.State != "stopping" {
		if h := workerCapabilityHold(j.Spec, m); h != nil {
			return h
		}
	}
	if j.StartedAt == nil {
		if h, _ := q.sharedHostAdmissionHold(j, m); h != nil {
			return h
		}
		if h := nativeIsolationHostHold(j, m); h != nil {
			return h
		}
	}
	if h := q.variantParityHold(j, m); h != nil {
		return h
	}
	if j.StartedAt == nil || j.State == "queued" {
		if h := q.hostCooldown(j, m); h != nil {
			return h
		}
		if why := q.storageRootReason(j, m); why != "" {
			return newHold("storage_root", why)
		}
	}
	if !dependencyReady(j) {
		return newHold("upstream", "")
	}
	if q.maintenanceBlocked(hostID(m)) {
		h := q.maintenanceHold(hostID(m))
		h.Kind = hostMaintenanceJobHold
		return h
	}
	if m.Recovering {
		return newHold(hostMaintenanceJobHold, "")
	}
	if cancelled(j) || !q.jobAllowsMachine(j, m.ID) {
		return newHold("no_eligible_host", "")
	}
	if model, ok := q.model(j.Spec.Needs.Model); ok && (!modelFenceAllows(model, m) || !q.projectAllows(model.Project, m.ID)) {
		return newHold("pinned_model", "")
	}
	if availabilityBlocked(m) {
		return newHold("host_unavailable", HyphaAvailability(m))
	}
	if why := q.machineCapacityReason(m); why != "" && !currentExecutionOn(j, m) {
		return newHold("host_unavailable", why)
	}
	if h := q.startupReleaseHold(hostID(m)); h.Kind != "" {
		return &h
	}
	if h := q.checkpointTargetAdmission(j, m); h != nil {
		return h
	}
	return q.productionAdmissionHold(j, m)
}

func (q *Queue) holdWait(j *Job) *Hold {
	for _, m := range q.plannerMachines() {
		if q.jobAllowsMachine(j, m.ID) && q.fitsWithoutHostMemory(j, m, m.TotalMemoryGB) {
			if h := q.productionAdmissionHold(j, m); h != nil {
				return h
			}
		}
	}
	return q.diskWait(j, "", q.placementScan())
}

// Host maintenance settles a preparation release only once no background
// build or non-production model copy remains on the worker.
func (q *Queue) backgroundPreparing(m *Machine) bool {
	for _, r := range m.EnvironmentReports {
		if r.State == "building" {
			return true
		}
	}
	for _, r := range m.CopyReports {
		if r.State == "copying" {
			production := false
			for _, s := range q.s.ModelSlots {
				if s.Machine == m.ID && s.Model == r.Model && s.Priority == "production" {
					production = true
				}
			}
			if !production {
				return true
			}
		}
	}
	return false
}

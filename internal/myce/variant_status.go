package myce

const variantParityAction = "MY-19 production parity approval required: compare this variant's outputs with the reference within the project's accuracy criteria in a check or experiment on a machine of this kind, then approve the kind with myce parity add --project PROJECT --work WORK --evidence JOB_ID"

// The hold kind for production outside the project's approved machine kinds.
// Previous releases called it production_parity_hosts.
const productionParityHostHold = "production_parity_kind"

// variantParityReason is the one production parity check (MY-19, MY-51): an
// explicit approval list admits only its machine kinds; an entry with more
// than one variant needs an approval before production runs on any kind.
func (q *Queue) variantParityReason(j *Job, m *Machine) string {
	if q.commandDiscoveryProduction(j) {
		return commandDiscoveryParityAction
	}
	if q.parityHostListHolds(j, m) {
		return productionParityHostHold + ": held: " + targetLabel(jobTargetOn(j, m)) + " is not a machine kind the project approved for production; " + variantParityAction
	}
	production := j.Spec.Priority == "production" || jobClass(j.Spec) == "production"
	if !production || len(j.Spec.Variants) < 2 || jobVariant(j, m) == nil {
		return ""
	}
	if approved, _ := q.parityApproved(j, m); approved {
		return ""
	}
	return "this entry has several variants and the project has not approved " + targetLabel(jobTargetOn(j, m)) + "; " + variantParityAction
}

// The owner's production approval list excludes this machine kind. Placement
// and the wait both read this one decision.
func (q *Queue) parityHostListHolds(j *Job, m *Machine) bool {
	production := j.Spec.Priority == "production" || jobClass(j.Spec) == "production"
	return !q.commandDiscoveryProduction(j) && production && !q.productionParityAllowed(j, m)
}

func (q *Queue) variantParityHold(j *Job, m *Machine) *Hold {
	why := q.variantParityReason(j, m)
	if why == "" {
		return nil
	}
	if q.parityHostListHolds(j, m) {
		return newHold(productionParityHostHold, why)
	}
	return newHold("production_parity", why)
}

// Whether the job could use this host once it has room: the host-level and
// job-level requirements of placementDemandPolicy without its momentary
// capacity and production holds. Dead-end judgements use the same view: a
// busy host is still a host.
func (q *Queue) structuralDemandPolicy(j *Job, m *Machine) bool {
	return !q.maintenanceBlocked(hostID(m)) && q.structuralDemandPolicyIgnoringMaintenance(j, m) &&
		(j.State != "queued" || q.hostCooldown(j, m) == nil && nativeIsolationHostHold(j, m) == nil)
}

func (q *Queue) structuralDemandPolicyIgnoringMaintenance(j *Job, m *Machine) bool {
	if q.sharedHostAdmissionRefusal(j, m) != "" || q.variantParityHold(j, m) != nil || !dependencyReady(j) || m.Recovering || cancelled(j) || availabilityBlocked(m) || !q.jobAllowsMachine(j, m.ID) {
		return false
	}
	if model, ok := q.model(j.Spec.Needs.Model); ok && (!modelFenceAllows(model, m) || !q.projectAllows(model.Project, m.ID)) {
		return false
	}
	return q.checkpointTargetAdmission(j, m) == nil
}

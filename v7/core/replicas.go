package core

import (
	"cmp"
	"fmt"
	"strings"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/store"
)

// The replay fingerprint records which endpoint created the parent.
const replicaPrefix = "replicas:"

func replicaSet(j *store.Job) bool {
	return strings.HasPrefix(j.Fingerprint, replicaPrefix)
}

func validateReplicas(s contract.Spec, preflight error) error {
	if preflight != nil {
		return preflight
	}
	if s.Class != "interactive" || !s.Preemptible || s.SubmissionKey == "" || s.FanOut == nil || s.After != nil {
		return apiErr(400, "job_spec_invalid", "replicas require a keyed, preemptible interactive fan-out without dependencies")
	}
	for _, p := range s.FanOut.Pieces {
		if len(p.Args) != 0 {
			return apiErr(400, "job_spec_invalid", "replicas must use the same command")
		}
	}
	for name := range s.Files {
		if strings.HasPrefix(name, piecePrefix) {
			return apiErr(400, "job_spec_invalid", "replicas must use the same inputs")
		}
	}
	return nil
}

func noRoom(available int, why string) error {
	return &contract.APIError{Status: 409, Code: "replica_capacity", Available: &available,
		Message: fmt.Sprintf("can start %d replicas now: %s", available, why)}
}

// grantReplicas runs normal placement with the proposed children in the
// snapshot. Commit the set's grants and checkpoint requests together.
// A child waiting for a save gets no attempt until normal placement sees
// release and a fresh reading. Unrelated plan actions stay out of this tx.
func (q *Queue) grantReplicas(w *txn, jobs []*store.Job, variants []contract.Variant) error {
	s := q.snapshot()
	parent := jobs[0]
	s.AdmitReplicas = parent.ID
	for _, child := range jobs[1:] {
		v := q.jobView(child, nil)
		v.Variants = variants
		v.Replica = true // the new parent is not in q.jobs until commit
		v.Group, v.GroupLimit = parent.ID, parent.Spec.FanOut.MaxConcurrency
		v.ReplicaDrain = time.Duration(child.Spec.ReplicaDrainSeconds) * time.Second
		s.Jobs = append(s.Jobs, v)
	}
	if q.estimator != nil {
		fillEstimates(&s, q.estimator)
	}
	p := q.cfg.Planner.Plan(s)
	available := 0
	for order, st := range p.Starts {
		if child := w.jobs[st.Job]; child != nil && child.Parent == parent.ID {
			w.grant(st, order, child, variants[st.Variant])
			available++
		}
	}
	for _, child := range jobs[1:] {
		if p.Reasons[child.ID].Code == contract.ReasonReleasing {
			available++
		}
	}
	for _, child := range jobs[1:] {
		if child.State != contract.StateRunning && p.Reasons[child.ID].Code != contract.ReasonReleasing {
			r := p.Reasons[child.ID]
			why := cmp.Or(r.Detail, r.Clears, r.Code, "no device available")
			for _, m := range s.Machines {
				if m.ID != r.Machine {
					continue
				}
				for _, a := range m.Running {
					if a.Class == "production" {
						why += " (production work holds resources on this machine)"
						break
					}
				}
			}
			return noRoom(available, why)
		}
	}
	for _, sp := range p.Stops {
		if child := w.jobs[sp.For]; child != nil && child.Parent == parent.ID {
			q.applyStop(w, sp)
		}
	}
	return nil
}

package myce

import (
	"context"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"time"
)

// Project-owned production parity approvals (#1341, MY-44) name kinds of
// machine, never hosts (MY-51, #1503). A project approves a kind with its own
// passing output comparison (MY-19); every host of that kind may then run its
// production.

// ParityEvidence names the comparison that approved a kind.
type ParityEvidence struct {
	Job     string `json:"job,omitempty"`
	Attempt int    `json:"attempt,omitempty"`
}

// ParityApproval approves one kind of machine for one work identity.
type ParityApproval struct {
	Kind     MachineKind    `json:"kind,omitzero"`
	Evidence ParityEvidence `json:"evidence"`
	AddedAt  time.Time      `json:"added_at,omitzero"`
}

// ProjectParity is one project's approvals, keyed by exact work identity.
type ProjectParity struct {
	Project string                      `json:"project"`
	Kinds   map[string][]ParityApproval `json:"kinds"`
}

// ParityRequest approves (with Evidence) or removes one kind for one project.
// Kind may be omitted on add: the evidence run's own kind is approved.
type ParityRequest struct {
	Project  string `json:"project"`
	Work     string `json:"work"`
	Kind     string `json:"kind,omitempty"`
	Evidence string `json:"evidence,omitempty"`
}

type parityKindStore struct {
	Projects map[string]map[string][]ParityApproval `json:"projects"`
}

func (s *parityKindStore) clone() *parityKindStore {
	out := &parityKindStore{Projects: map[string]map[string][]ParityApproval{}}
	if s != nil {
		for project, works := range s.Projects {
			out.Projects[project] = cloneParityWorks(works)
		}
	}
	return out
}

func cloneParityWorks(works map[string][]ParityApproval) map[string][]ParityApproval {
	out := make(map[string][]ParityApproval, len(works))
	for work, list := range works {
		out[work] = slices.Clone(list)
	}
	return out
}

func validParityWork(work string) bool {
	name, ok := strings.CutPrefix(work, "extension:")
	return ok && strings.TrimSpace(name) != "" && work == strings.TrimSpace(work)
}

// parityApprovals is the one read of a project's approvals for a work
// identity. configured distinguishes an explicit empty list from none.
func (q *Queue) parityApprovals(project, work string) (approvals []ParityApproval, configured bool) {
	if q.s.ParityKinds == nil {
		return nil, false
	}
	approvals, configured = q.s.ParityKinds.Projects[project][work]
	return approvals, configured
}

// A zero kind would match every target. Host approvals that were still waiting
// for their host's kind are stored without one, and they admit no machine.
func approvalAdmits(a ParityApproval, j *Job, m *Machine) bool {
	return a.Kind != (MachineKind{}) && a.Kind.Matches(jobTargetOn(j, m))
}

// parityApproved reports whether the project's approvals name the kind this
// job runs as on view m.
func (q *Queue) parityApproved(j *Job, m *Machine) (approved, configured bool) {
	approvals, configured := q.parityApprovals(j.Spec.Project, j.Spec.workType())
	return slices.ContainsFunc(approvals, func(a ParityApproval) bool { return approvalAdmits(a, j, m) }), configured
}

// An explicit approval list constrains every production placement, including
// historical registrations and variants with measured quality evidence.
func (q *Queue) productionParityAllowed(j *Job, m *Machine) bool {
	approved, configured := q.parityApproved(j, m)
	return !configured || approved
}

func (q *Queue) projectParityRecord(project string) ProjectParity {
	var works map[string][]ParityApproval
	if q.s.ParityKinds != nil {
		works = q.s.ParityKinds.Projects[project]
	}
	return ProjectParity{Project: project, Kinds: cloneParityWorks(works)}
}

func parityRequestError(message string) error {
	return &HTTPError{Status: http.StatusBadRequest, Code: "parity_request_invalid", Message: message}
}

func validateParityRequest(r ParityRequest) (MachineKind, error) {
	if r.Project == "" {
		return MachineKind{}, parityRequestError("project required; pass the project that owns this production work")
	}
	if err := validateProjectIdentifier(r.Project); err != nil {
		return MachineKind{}, parityRequestError(err.Error())
	}
	if !validParityWork(r.Work) {
		return MachineKind{}, parityRequestError("work must be an exact extension:<name> identity")
	}
	if r.Kind == "" {
		return MachineKind{}, nil
	}
	kind, err := ParseMachineKind(r.Kind)
	if err != nil {
		return MachineKind{}, parityRequestError(err.Error())
	}
	return kind, nil
}

// ProjectParity returns one project's production approvals.
func (q *Queue) ProjectParity(project string, requestContexts ...context.Context) (ProjectParity, error) {
	if err := validateProjectIdentifier(project); err != nil || project == "" {
		return ProjectParity{}, parityRequestError("project required; pass the project that owns this production work")
	}
	unlock := requestLock(requestContext(requestContexts), &q.mu)
	defer unlock()
	return q.projectParityRecord(project), nil
}

// AddParity approves a kind of machine for the request project's production
// after its own passing output comparison on a machine of that kind. Without
// a kind it approves the exact kind the comparison ran as. Only the named
// project's approvals change.
func (q *Queue) AddParity(r ParityRequest, requestContexts ...context.Context) (ProjectParity, error) {
	kind, err := validateParityRequest(r)
	if err != nil {
		return ProjectParity{}, err
	}
	var out ProjectParity
	err = q.updateRequest(requestContext(requestContexts), func() error {
		evidence, ran, err := q.parityEvidence(r)
		if err != nil {
			return err
		}
		if kind == (MachineKind{}) {
			exact, ok := exactKind(ran)
			if !ok {
				return parityRequestError(fmt.Sprintf("evidence job %s ran on a host that has not reported its OS and architecture; wait for its next check-in, or name the kind with --kind", r.Evidence))
			}
			kind = exact
		} else if !kind.Matches(ran) {
			return &HTTPError{Status: http.StatusBadRequest, Code: "parity_evidence_required", Message: fmt.Sprintf("MY-19 parity evidence required: evidence job %s ran as %s, which is not kind %s; next: run the comparison on a machine of kind %s (declare its needs so Mycelium places it there), or approve %s, then repeat myce parity add with --evidence JOB_ID", r.Evidence, targetLabel(ran), kind, kind, targetLabel(ran))}
		}
		store := q.s.ParityKinds.clone()
		works := store.Projects[r.Project]
		if works == nil {
			works = map[string][]ParityApproval{}
			store.Projects[r.Project] = works
		}
		approvals := slices.DeleteFunc(works[r.Work], func(a ParityApproval) bool { return a.Kind == kind })
		works[r.Work] = append(approvals, ParityApproval{Kind: kind, Evidence: evidence, AddedAt: q.clock.Now()})
		q.s.ParityKinds = store
		out = q.projectParityRecord(r.Project)
		return nil
	})

	return out, err
}

// RemoveParity withdraws one kind; narrowing needs no evidence. Removing the
// last kind keeps an explicit empty list, which admits no machine.
func (q *Queue) RemoveParity(r ParityRequest, requestContexts ...context.Context) (ProjectParity, error) {
	kind, err := validateParityRequest(r)
	if err != nil {
		return ProjectParity{}, err
	}
	if r.Kind == "" {
		return ProjectParity{}, parityRequestError("kind required; run myce parity list --project " + r.Project + " and remove one of its kinds")
	}
	var out ProjectParity
	err = q.updateRequest(requestContext(requestContexts), func() error {
		store := q.s.ParityKinds.clone()
		approvals, ok := store.Projects[r.Project][r.Work]
		match := func(a ParityApproval) bool { return a.Kind == kind }
		if !ok || !slices.ContainsFunc(approvals, match) {
			return parityRequestError(fmt.Sprintf("%s has no production approval for %s matching %s; run myce parity list --project %s", r.Project, r.Work, r.Kind, r.Project))
		}
		store.Projects[r.Project][r.Work] = slices.DeleteFunc(approvals, match)
		q.s.ParityKinds = store
		out = q.projectParityRecord(r.Project)
		return nil
	})

	return out, err
}

// parityEvidence accepts the project's own succeeded check or experiment for
// the exact work identity and returns the target its accepted attempt ran as.
// The project owns its comparison criteria; the job succeeds only when
// outputs match.
func (q *Queue) parityEvidence(r ParityRequest) (ParityEvidence, ExecutionTarget, error) {
	run := fmt.Sprintf("run a check or experiment of %s as project %s that compares outputs with your reference on a machine of the kind to approve (declare its needs so Mycelium places it there), then repeat myce parity add with --evidence JOB_ID", r.Work, r.Project)
	refuse := func(why string) (ParityEvidence, ExecutionTarget, error) {
		return ParityEvidence{}, ExecutionTarget{}, &HTTPError{Status: http.StatusBadRequest, Code: "parity_evidence_required", Message: "MY-19 parity evidence required: " + why + "; next: " + run}
	}
	if r.Evidence == "" {
		return refuse("no evidence job named")
	}
	j := q.evidenceJob(r.Evidence)
	switch {
	case j == nil:
		return refuse(fmt.Sprintf("evidence job %s is unknown", r.Evidence))
	case j.Spec.Project != r.Project:
		return refuse(fmt.Sprintf("evidence job %s belongs to another project", r.Evidence))
	case j.Spec.workType() != r.Work:
		return refuse(fmt.Sprintf("evidence job %s ran %s, not %s", r.Evidence, j.Spec.workType(), r.Work))
	case j.Spec.ExtensionCheck == nil && (j.Spec.Priority == "production" || jobClass(j.Spec) == "production"):
		return refuse(fmt.Sprintf("evidence job %s is production work, not a comparison check or experiment", r.Evidence))
	case j.State != "succeeded" || cancelled(j):
		return refuse(fmt.Sprintf("evidence job %s is %s; only a succeeded comparison counts", r.Evidence, JobState(j)))
	}
	m := q.s.Machines[j.Machine]
	if m == nil {
		return refuse(fmt.Sprintf("evidence job %s ran on a machine the queue no longer knows, so its kind cannot be read", r.Evidence))
	}
	view := allocationMachine(m, j.AllocatedDevices)
	if m.Devices != nil && len(j.AllocatedDevices) == 0 {
		view = cpuMachineView(m)
	}
	return ParityEvidence{Job: j.ID, Attempt: j.Attempt}, jobTargetOn(j, view), nil
}

func (q *Queue) evidenceJob(id string) *Job {
	if j := q.retainedJob(id); j != nil {
		return j
	}
	for _, record := range q.s.Submissions {
		if record.Kind == submissionBinding && record.JobID == id && record.Job != nil {
			return record.Job
		}
	}
	return nil
}

func (a API) registerProjectParity(mux *requestMux) {
	list := func(w http.ResponseWriter, r *http.Request) {
		record, err := a.Queue.ProjectParity(r.URL.Query().Get("project"), r.Context())
		respond(w, record, err)
	}
	add := func(w http.ResponseWriter, r *http.Request) {
		var request ParityRequest
		if !decode(w, r, &request) {
			return
		}
		record, err := a.Queue.AddParity(request, r.Context())
		respondOperation(w, record, err, "parity_request_invalid")
	}
	remove := func(w http.ResponseWriter, r *http.Request) {
		var request ParityRequest
		if !decode(w, r, &request) {
			return
		}
		if request.Evidence != "" {
			respond(w, nil, parityRequestError("evidence is not used when removing a kind"))
			return
		}
		record, err := a.Queue.RemoveParity(request, r.Context())
		respondOperation(w, record, err, "parity_request_invalid")
	}
	mux.HandleFunc("GET /api/parity", list)
	mux.HandleFunc("POST /api/parity", add)
	mux.HandleFunc("POST /api/parity/remove", remove)
}

package core

import (
	"cmp"
	"context"
	"fmt"
	"math"
	"slices"
	"strings"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/plan"
	"mycelium/v7/store"
)

// The replay fingerprint records which endpoint created the parent.
const replicaPrefix = "replicas:"

func replicaSet(j *store.Job) bool {
	return strings.HasPrefix(j.Fingerprint, replicaPrefix)
}

func validPlacementCost(table *contract.PlacementCost) bool {
	if (table.Version != 1 && table.Version != 2) || len(table.Rows) == 0 || len(table.Rows) > 256 {
		return false
	}
	seen := make(map[contract.PlacementTime]bool)
	for i, row := range table.Rows {
		if row.Variant < 0 || row.Machine == "" || row.Inventory == "" ||
			(row.Device == "") != (row.Fingerprint == "") || row.Device == "" && row.DevicePeers != 0 ||
			row.DevicePeers < 0 || row.HostPeers < row.DevicePeers ||
			row.LowUS <= 0 || row.HighUS < row.LowUS || row.HighUS >= math.MaxInt64/int64(time.Microsecond) {
			return false
		}
		if table.Version == 2 {
			// The same exclusive card must cover every level down to solo.
			want := table.Rows[0]
			want.HostPeers, want.LowUS, want.HighUS = i, row.LowUS, row.HighUS
			if row.Device == "" || row.DevicePeers != 0 || row.Variant != 0 || row != want {
				return false
			}
			continue
		}
		row.LowUS, row.HighUS = 0, 0
		if seen[row] {
			return false
		}
		seen[row] = true
	}
	return true
}

// WithdrawReplica lets a gateway move a waiting load. Check the original
// under the same writer admission as the cancellation so a grant always wins.
func (q *Queue) WithdrawReplica(ctx context.Context, id string) (contract.Cancellation, error) {
	q.mu.Lock()
	defer q.mu.Unlock()
	local := q.local()
	j, err := local.find(id)
	if err != nil {
		return contract.Cancellation{}, err
	}
	return local.withdrawReplica(j, id)
}

func (q decision) withdrawReplica(j *store.Job, id string) (contract.Cancellation, error) {
	// A lost reply can be retried after the parent has settled.
	if j.ID == id && j.Parent != "" && j.Attempt == 0 {
		if j.State == contract.StateCancelled {
			return q.cancellation(j), nil
		}
		if parent := q.jobs[j.Parent]; j.State == contract.StateQueued && parent != nil && replicaSet(parent) {
			return q.cancelJob(j)
		}
	}
	return contract.Cancellation{}, apiErr(409, "replica_not_queued", "withdrawal requires the full ID of a replica awaiting its first grant")
}

func validateReplicas(s contract.Spec, preflight error) error {
	if preflight != nil {
		return preflight
	}
	if s.Class != "interactive" || !s.Preemptible || s.SubmissionKey == "" || s.FanOut == nil || s.After != nil {
		return apiErr(400, "job_spec_invalid", "model jobs require a keyed, preemptible interactive fan-out without dependencies")
	}
	for _, p := range s.FanOut.Pieces {
		if len(p.Args) != 0 {
			return apiErr(400, "job_spec_invalid", "model jobs must use the same command")
		}
	}
	for name := range s.Files {
		if strings.HasPrefix(name, piecePrefix) {
			return apiErr(400, "job_spec_invalid", "model jobs must use the same inputs")
		}
	}
	return nil
}

// validateReplicas requires identical commands and inputs. Project the
// shared manifest once, even for a large set of hypothetical children.
func (q *Queue) replicaViews(parent, child *store.Job, variants []contract.Variant) []contract.JobView {
	v := q.jobView(child, nil)
	v.Variants = variants
	v.Replica = true // the new parent is not in q.jobs until commit
	v.Group, v.GroupLimit = parent.ID, parent.Spec.FanOut.MaxConcurrency
	v.ReplicaDrain = time.Duration(child.Spec.ReplicaDrainSeconds) * time.Second
	v.Spare = child.Spec.ReplicaSpare
	views := make([]contract.JobView, len(parent.Children))
	for i, id := range parent.Children {
		v.ID = id
		views[i] = v
	}
	return views
}

// PreviewReplicas uses only the proposed manifest's sizes and identities.
// The gateway need not upload weights, reserve a key or start a build.
func (q *Queue) PreviewReplicas(ctx context.Context, request contract.ReplicaPreviewRequest) (contract.ReplicaPreview, error) {
	return q.previewReplicas(ctx, request, 0)
}

func (q *Queue) previewReplicas(ctx context.Context, request contract.ReplicaPreviewRequest, sequence uint64) (contract.ReplicaPreview, error) {
	var out contract.ReplicaPreview
	// Bound the complete pass by the same fan-out as a single admission.
	pieces := 0
	for _, spec := range request.Sets {
		if spec.FanOut != nil {
			pieces += len(spec.FanOut.Pieces)
		}
	}
	if len(request.Sets) == 0 || pieces > 256 {
		return out, fieldErr(contract.CodeRequestInvalid, "sets", "preview 1 to 256 replicas across all alternatives")
	}
	var proposals []*admission
	for _, spec := range request.Sets {
		if err := ctx.Err(); err != nil {
			return out, err
		}
		a := foldSubmission(contract.SubmitRequest{Spec: spec, Replicas: !request.Queued, QueueReplicas: request.Queued})
		s, err := a.submitted.PrepareJob()
		if err := validateReplicas(s, contract.ValidationErrors(a.foldErr, a.keyErr, err)); err != nil {
			return out, err
		}
		q.mu.Lock()
		ext, err := q.resolveExtension(&s)
		q.mu.Unlock()
		if err != nil {
			return out, err
		}
		a.variants, err = q.cfg.Variants(s, ext)
		if err != nil {
			return out, err
		}
		a.spec = s
		proposals = append(proposals, a)
	}
	q.mu.Lock()
	if q.db != nil {
		sequence = q.writerSeq()
	}
	base := q.snapshot()
	est := q.estimatesAt(base.Now)
	q.mu.Unlock()

	out.Sequence = sequence
	if est != nil {
		fillEstimates(&base, est)
	}
	limit := unplaceable
	if request.Sets[0].ReplicaSpare {
		limit = waiting // an added engine is only worth an opening
	}
	held := q.standing(&base, request.Replaces, request.Sets[0].ReplicaSpare)
	if limit = min(limit, held); limit == starting {
		return out, nil
	}
	// Only the proposed children change between alternatives. Project them
	// on a private image and reuse the immutable prefix and its estimates.
	image := queueImage(Config{Clock: contract.NewFakeClock(base.Now)})
	image.policy, image.legacyPlacement = base.Policy, q.legacyPlacement
	for _, a := range proposals {
		if err := ctx.Err(); err != nil {
			return out, err
		}
		parent := submissionJob(a.spec, a.fp, "", func(i int) string { return fmt.Sprintf("preview-%03d", i) })
		child := submissionPiece(a.spec, parent.ID, parent.Children[0], 0)
		child.WorkRecipe = a.spec.SiblingRecipe()
		image.initialize(&txn{now: base.Now}, child)
		s := base
		if !request.Queued {
			s.AdmitReplicas = parent.ID
		}
		s.Jobs = image.replicaViews(parent, child, a.variants)
		if est != nil {
			fillEstimates(&s, est)
		}
		n := len(s.Jobs)
		s.Jobs = append(slices.Clip(base.Jobs), s.Jobs...)
		out.Sets = append(out.Sets, q.quoteReplicas(s, n))
	}
	choose(&out, request.LoadMS, limit)
	return out, nil
}

// quoteReplicas asks the planner in charge, so a preview says what a
// submission would meet.
func (q *Queue) quoteReplicas(s contract.Snapshot, count int) []contract.ReplicaQuote {
	if p, ok := q.cfg.Planner.(contract.Previewer); ok {
		return p.PreviewReplicas(s, count)
	}
	return plan.PreviewReplicas(s, count)
}

// How close a load is to serving, nearest first.
const (
	starting = iota
	opening  // a machine is being cleared or prepared for it
	waiting
	withheld // until someone acts
	unplaceable
)

func nearness(q contract.ReplicaQuote) int {
	switch r := q.Reason; {
	case q.Ready:
		return starting
	case r.Code == contract.ReasonReleasing || r.Code == contract.ReasonPreparing:
		return opening
	case r.Code == contract.ReasonCantRunAnywhere:
		return unplaceable
	case r.Owner != contract.OwnerMycelium:
		return withheld
	}
	return waiting
}

// standing takes the replaced replicas out of the queue and returns how near
// the best of them is.
func (q *Queue) standing(s *contract.Snapshot, ids []string, spare bool) int {
	best := unplaceable
	var queued []contract.JobView
	s.Jobs = slices.DeleteFunc(s.Jobs, func(j contract.JobView) bool {
		if !slices.Contains(ids, j.ID) {
			return false
		}
		if j.Running != nil {
			near := starting
			if slices.ContainsFunc(s.Machines, func(m contract.MachineView) bool { return m.Silent && m.ID == j.Running.Machine }) {
				near = waiting // it may never come back
			}
			best = min(best, near)
			return false
		}
		if spare || !j.Spare { // an added engine is behind all other work
			queued = append(queued, j)
		}
		return true
	})
	if len(queued) > 0 && best > starting {
		now := *s
		now.Jobs = append(slices.Clip(s.Jobs), queued...)
		for _, quote := range q.quoteReplicas(now, len(queued)) {
			best = min(best, nearness(quote))
		}
	}
	return best
}

// choose names the set that should serve first, if it is nearer than limit.
func choose(out *contract.ReplicaPreview, loadMS []int64, limit int) {
	best, near, wait := 0, unplaceable+1, 0.0
	for i, set := range out.Sets {
		n, w := nearness(set[0]), 0.0
		if us := set[0].WaitUS; n == waiting && us == nil {
			w = math.Inf(1) // no known opening
		} else if n == waiting {
			w = float64(*us) / 1000
		}
		if i < len(loadMS) {
			w += float64(loadMS[i])
		}
		if n < near || n == near && w < wait {
			best, near, wait = i, n, w
		}
	}
	if near < limit {
		out.Best = &best
	}
	if reason := out.Sets[best][0].Reason; near >= waiting && limit > opening {
		out.Blocked = cmp.Or(reason.Detail, reason.Clears, reason.Code)
	}
}

// grantReplicas runs normal placement with the proposed children in the
// snapshot. Commit the set's grants and checkpoint requests together.
// A child waiting for a save gets no attempt until normal placement sees
// release and a fresh reading. Unrelated plan actions stay out of this tx.
func (q *Queue) grantReplicas(w *txn, jobs []*store.Job, variants []contract.Variant) error {
	s := q.snapshot()
	parent := jobs[0]
	s.AdmitReplicas = parent.ID
	s.Jobs = append(s.Jobs, q.replicaViews(parent, jobs[1], variants)...)
	if q.estimator != nil {
		fillEstimates(&s, q.estimator)
	}
	p := q.decide(s)
	if p.Failed != nil {
		return apiErr(503, contract.AlertPlannerFailed, "the planner crashed, so nothing can be placed: "+p.Failed.Text)
	}
	for order, st := range p.Starts {
		if child := w.jobs[st.Job]; child != nil && child.Parent == parent.ID {
			w.grant(st, order, child, variants[st.Variant])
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
			return apiErr(409, "model_not_loaded", "model not loaded, retry later: "+why)
		}
	}
	for _, sp := range p.Stops {
		if child := w.jobs[sp.For]; child != nil && child.Parent == parent.ID {
			q.applyStop(w, sp)
		}
	}
	return nil
}

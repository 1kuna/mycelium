package api

import (
	"cmp"
	"net/http"
	"slices"
	"time"

	"mycelium/v7/contract"
)

func (s *server) pipelinePull(w http.ResponseWriter, r *http.Request) {
	var request contract.PipelinePull
	if !decodeWorker(w, r, &request) {
		return
	}
	queue := s.o.Pipeline
	if queue == nil {
		fail(w, refusal(http.StatusNotImplemented, "pipeline_unavailable"))
		return
	}
	out, err := queue.PullPipeline(r.Context(), request)
	if err != nil {
		fail(w, err)
		return
	}
	if machine := r.Header.Get(attachedHeader); machine != "" {
		if err := s.given.lease(r.Context(), s.q, machine, request.Replica, out.Tasks); err != nil {
			fail(w, err)
			return
		}
	}
	reply(w, out)
}

func (s *server) pipelineSettle(w http.ResponseWriter, r *http.Request) {
	var request contract.PipelineSettlement
	if !decodeWorker(w, r, &request) {
		return
	}
	queue := s.o.Pipeline
	if queue == nil {
		fail(w, refusal(http.StatusNotImplemented, "pipeline_unavailable"))
		return
	}
	ok(w, queue.SettlePipeline(r.Context(), request))
}

func pipelineStatus(v contract.View, project string) []contract.PipelineStageStatus {
	type key struct{ pipeline, stage string }
	groups := map[key]*contract.PipelineStageStatus{}
	for _, j := range v.Jobs {
		p := j.Pipeline
		if p == nil || project != "" && project != j.Spec.Project {
			continue
		}
		k := key{p.Pipeline, p.Stage}
		row := groups[k]
		if row == nil {
			row = &contract.PipelineStageStatus{Pipeline: p.Pipeline, Stage: p.Stage}
			groups[k] = row
		}
		if p.Task == "" {
			switch {
			case j.State == contract.StateStopping || j.State.Terminal() && j.Machine != "" && !j.ReleaseConfirmed:
				row.Draining++
			case j.State == contract.StateRunning && p.ReadyAt != nil:
				row.Workers++
			case j.State == contract.StateRunning:
				row.Starting++
			}
			continue
		}
		switch j.State {
		case contract.StateQueued:
			if j.Dependency != nil && j.Dependency.State != "ready" {
				row.Blocked++
			} else {
				row.Ready++
			}
		case contract.StateRunning, contract.StateStopping:
			row.Active++
		case contract.StateSucceeded:
			row.Accepted++
			if j.FinishedAt != nil && !j.FinishedAt.Before(v.At.Add(-time.Minute)) {
				row.PerMinute++
			}
		case contract.StateFailed, contract.StateCancelled:
			row.Failed++
		}
	}
	var out []contract.PipelineStageStatus
	for _, row := range groups {
		if row.Ready+row.Blocked+row.Active+row.Starting+row.Workers+row.Draining > 0 || row.PerMinute > 0 {
			out = append(out, *row)
		}
	}
	slices.SortFunc(out, func(a, b contract.PipelineStageStatus) int {
		return cmp.Or(cmp.Compare(a.Pipeline, b.Pipeline), cmp.Compare(a.Stage, b.Stage))
	})
	return out
}

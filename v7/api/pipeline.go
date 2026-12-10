package api

import (
	"cmp"
	"maps"
	"net/http"
	"slices"
	"strings"
	"time"

	"mycelium/v7/contract"
)

func (s *server) pipelinePull(w http.ResponseWriter, r *http.Request) {
	q, supported := s.q.(contract.PipelineControl)
	if !supported {
		fail(w, refusal(http.StatusNotImplemented, "pipeline_unsupported"))
		return
	}
	var p contract.PipelinePull
	if !decode(w, r, &p) {
		return
	}
	out, err := q.PullPipeline(r.Context(), p)
	if err != nil {
		fail(w, err)
		return
	}
	reply(w, out)
}

func (s *server) pipelineDeletion(w http.ResponseWriter, r *http.Request) {
	q, supported := s.q.(contract.PipelineControl)
	if !supported {
		fail(w, refusal(http.StatusNotImplemented, "pipeline_unsupported"))
		return
	}
	var p contract.PipelineDeletion
	if decode(w, r, &p) {
		ok(w, q.PipelineDeletion(r.Context(), p))
	}
}

func pipelineStatus(v contract.View) []contract.PipelineStageStatus {
	type stage struct{ pipeline, name string }
	rows := map[stage]contract.PipelineStageStatus{}
	running := map[string]contract.RunningAttempt{}
	for _, m := range v.Machines {
		for _, a := range m.Running {
			running[a.Ref.Job] = a
		}
	}
	for _, j := range v.Jobs {
		m := j.PipelineMember
		if m == nil {
			continue
		}
		key := stage{m.Pipeline, m.Stage}
		s := rows[key]
		s.Pipeline, s.Stage = m.Pipeline, m.Stage
		if m.Task == "" {
			if a, ok := running[j.ID]; ok {
				switch {
				case a.Stopping:
					s.Draining++
				case j.ModelReadyAt == nil:
					s.Starting++
				default:
					s.Workers++
				}
			}
		} else {
			switch j.State {
			case contract.StateQueued:
				if j.Spec.After != nil && (j.Dependency == nil || j.Dependency.State != "ready") {
					s.Blocked++
				} else {
					s.Ready++
				}
			case contract.StateRunning, contract.StateStopping:
				s.Active++
			case contract.StateSucceeded:
				s.Accepted++
				if j.FinishedAt != nil && j.FinishedAt.After(v.At.Add(-time.Minute)) {
					s.PerMinute++
				}
			case contract.StateFailed, contract.StateCancelled:
				s.Failed++
			}
		}
		rows[key] = s
	}
	out := slices.Collect(maps.Values(rows))
	slices.SortFunc(out, func(a, b contract.PipelineStageStatus) int {
		return cmp.Or(strings.Compare(a.Pipeline, b.Pipeline), strings.Compare(a.Stage, b.Stage))
	})
	return out
}

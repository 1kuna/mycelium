package core

import (
	"context"
	"net/http"

	"mycelium/v7/contract"
	"mycelium/v7/internal/command"
	"mycelium/v7/internal/paged"
)

var _ contract.PipelineControl = (*Member)(nil)

const pipelineRestriction = "resident pipelines require a single-writer queue authority"

func (m *Member) PullPipeline(ctx context.Context, r contract.PipelinePull) (contract.PipelineLeases, error) {
	var reply contract.PipelineLeases
	if !m.exec.returned {
		return reply, apiErr(http.StatusNotImplemented, "pipeline_unavailable", pipelineRestriction)
	}
	err := m.request(ctx, command.Request{Op: command.PipelinePull}, r, 0, false, publicationResult(&reply))
	return reply, err
}

func (m *Member) SettlePipeline(ctx context.Context, r contract.PipelineSettlement) error {
	if !m.exec.returned {
		return apiErr(http.StatusNotImplemented, "pipeline_unavailable", pipelineRestriction)
	}
	return m.request(ctx, command.Request{Op: command.PipelineSettle}, r, 0, false, publicationResult(nil))
}

func (m *Member) verifyPipelineSettlement(ctx context.Context, r contract.PipelineSettlement) (uint64, error) {
	if r.DeletedAt.IsZero() {
		return 0, pipelineField("deleted_at", "verify removal of the scoped task tree before settling")
	}
	var sequence uint64
	var verify bool
	err := m.readFrom(ctx, m.exec.data.ReadControl, func(v *paged.View) error {
		sequence = v.Root().Sequence
		f, err := m.choices(v.Root().Term, 0)
		if err != nil {
			return err
		}
		f.Term = v.Root().Term
		q, _, _, err := m.exec.planImage(v, f)
		if err != nil {
			return err
		}
		verify = pipelinePublishes(q.jobs[r.Ref.Job], r, q.clock.Now())
		return nil
	})
	if err != nil || !verify {
		// Generation zero cannot publish previously unverified bytes.
		return 0, err
	}
	return sequence, statAll(ctx, m.config.Blobs, "outputs", true, r.Outputs)
}

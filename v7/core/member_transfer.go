package core

import (
	"bytes"
	"context"
	"errors"
	"io"

	"mycelium/v7/contract"
	"mycelium/v7/internal/command"
	"mycelium/v7/internal/paged"
	"mycelium/v7/shared"
	"mycelium/v7/store"
)

var _ contract.WorkerTransfer = (*Member)(nil)

func (m *Member) PublishEvidence(ctx context.Context, raw []byte) (contract.WorkerVersion, error) {
	var version contract.WorkerVersion
	if len(raw) > contract.WorkerEvidenceLimit {
		return version, command.ErrLimit
	}
	req := command.Request{Op: command.WorkerInventory, Body: bytes.NewReader(raw), Length: int64(len(raw))}
	err := m.request(ctx, req, nil, 0, true, receiptValue(&version))
	return version, err
}

func (m *Member) transferBarrier(ctx context.Context) (uint64, uint64, error) {
	term := m.LeaderTerm()
	root, err := m.Barrier(ctx, term)
	return root.Index, term, err
}

func (m *Member) transferResult(term uint64, err error) error {
	if err == nil && (term == 0 || m.LeaderTerm() != term) {
		return shared.ErrUnavailable
	}
	return err
}

func (m *Member) FetchLaunch(ctx context.Context, r contract.LaunchRequest, dst io.Writer) error {
	_, term, err := m.transferBarrier(ctx)
	if err != nil {
		return err
	}
	return m.transferResult(term, m.exec.streamLaunch(ctx, r.Machine, r.Session, r.Ledger, r.Version, r.Offset, dst))
}

func (m *Member) FetchDetails(ctx context.Context, v contract.WorkerVersion, dst io.Writer) error {
	_, term, err := m.transferBarrier(ctx)
	if err != nil {
		return err
	}
	return m.transferResult(term, m.exec.streamDetails(ctx, v, dst))
}

func (m *Member) FetchDemand(ctx context.Context, v contract.DemandVersion, page int64) (contract.DemandReply, error) {
	term := m.LeaderTerm()
	reply, err := m.demand.fetch(ctx, v, page)
	return reply, m.transferResult(term, err)
}

func (m *Member) ConfirmDemand(ctx context.Context, r contract.DemandRequest) (contract.DemandAnswer, error) {
	term := m.LeaderTerm()
	reply, err := m.demand.confirm(ctx, r)
	return reply, m.transferResult(term, err)
}

// FetchPrefetch reads the exact worker plan and its authorization in one
// committed generation. The manifest stays outside the control exchange.
func (m *Member) FetchPrefetch(ctx context.Context, r contract.PrefetchRequest) (contract.PrefetchInputs, error) {
	var inputs contract.PrefetchInputs
	err := m.bulkRead(ctx, func(v *paged.View) error {
		var h planHistory
		if err := readWorkerJSON(v, workerKey(workerPlan, r.Machine), &h); err != nil {
			if errors.Is(err, paged.ErrMissing) {
				return contract.ErrStale
			}
			return err
		}
		generation, err := readParityGeneration(v)
		if err != nil {
			return err
		}
		if h.Term != v.Root().Term || h.ParityGeneration != generation {
			return contract.ErrStale
		}
		var host store.Machine
		found, err := readWorkerRow(v, store.Machines, r.Machine, &host)
		if err != nil {
			return err
		}
		q := Queue{plan: h.Plan, planPolicyRevision: h.PolicyRevision}
		if err := readPolicy(v, &q); err != nil {
			return err
		}
		if !found || !q.prefetchAllowed(r, &host) {
			return contract.ErrStale
		}
		j, err := loadJob(v, r.Job)
		if err != nil {
			return err
		}
		if !q.prefetchable(&j.Job, r.Machine) {
			return contract.ErrStale
		}
		if j.SpecRef != 0 {
			j.Spec.Files, err = planManifests{}.files(v, j)
			if err != nil {
				return err
			}
		}
		inputs = launchInputs(j.Spec, j.Dependency)
		return nil
	})
	if err != nil {
		return contract.PrefetchInputs{}, err
	}
	return inputs, nil
}

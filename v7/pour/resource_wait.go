package pour

import (
	"cmp"
	"fmt"

	"mycelium/v7/contract"
)

// ResourceWait explains a target with the same pass that places work.
func ResourceWait(view *contract.View, mv contract.MachineView, j contract.JobView, v contract.Variant, e contract.Estimate) string {
	var jobs []contract.JobView
	if view.Commitments != nil {
		jobs = view.Commitments()[mv.ID]
	}
	j.Variants = []contract.Variant{v}
	if view.Estimator != nil {
		j.Estimates = map[contract.RouteKey]contract.Estimate{{Machine: mv.ID}: e}
	}
	p := newPass(&contract.Snapshot{Now: view.At, Policy: view.Policy, Machines: []contract.MachineView{mv}, Jobs: jobs})
	r := p.price(&job{v: &j, tier: contract.BuildTier(j.Spare, j.Class, j.Priority)}, 0, p.machines[0])
	if r.never != "" {
		return r.never
	}
	// Tool preparation is reported separately and must not hide a shortage.
	if r.block != nil && r.block.Code == contract.ReasonPreparing {
		r.block = nil
	}
	if r.block == nil {
		if _, ok := p.canStart(r); ok {
			return ""
		}
	}
	why := p.whyNot(r)
	return cmp.Or(why.Detail, why.Code)
}

// ParityRequired gives previews and placement the same approval instructions.
func ParityRequired(machine string, target contract.ExecutionTarget) contract.Reason {
	return (&pass{}).reason(contract.ReasonParityRequired, machine, nil, fmt.Sprintf("missing production approval for %s/%s/%s", target.OS, target.Arch, target.Platform))
}

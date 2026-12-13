//go:build demand_release

package worker

import (
	"context"
	"time"

	"mycelium/v7/contract"
)

// RehearseDemand wires the real worker guard to the in-process queue
// in the release suite. The test drives the bulk connection separately.
func RehearseDemand(s contract.Sweeper, confirm func(context.Context, contract.DemandRequest) (contract.DemandAnswer, error)) func(contract.CheckinReply) {
	w := &worker{clock: contract.NewFakeClock(time.Unix(1, 0)), cfg: Config{ConfirmDemand: confirm}}
	s.(contract.GuardedSweeper).SetEvictionGuard(w.guardEviction)
	return func(r contract.CheckinReply) { w.acceptDemand(contract.Checkin{}, r, false) }
}

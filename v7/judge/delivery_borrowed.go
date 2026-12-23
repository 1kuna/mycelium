//go:build throng && borrowed

package main

import (
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/plan"
)

// A planner that cannot recheck its own grants has today's planner do it.
func newDelivery(_ contract.Planner, now time.Time, policy contract.Policy, m contract.MachineView, jobs []contract.JobView) interface {
	Check(contract.Start) (string, bool)
} {
	return plan.NewDelivery(now, policy, m, jobs)
}

//go:build throng && !borrowed

package main

import (
	"time"

	"mycelium/v7/contract"
)

func newDelivery(p contract.Planner, now time.Time, policy contract.Policy, m contract.MachineView, jobs []contract.JobView) interface {
	Check(contract.Start) (string, bool)
} {
	return p.(contract.Deliverer).Delivery(now, policy, m, jobs)
}

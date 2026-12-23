//go:build !throng

package main

import (
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/plan"
)

// Today's planner knows nothing of forms, trials, moves or pauses.
const separateForms = false

func newPlanner() contract.Planner                        { return plan.New() }
func seamVariant(*Job, *Form, *contract.Variant)          {}
func seamAttempt(*sim, *run, *contract.RunningAttempt)    {}
func seamMachine(*sim, int, usage, *contract.MachineView) {}
func seamEstimate(*sim, *state, int, *contract.Estimate)  {}
func seamJob(*state, *contract.JobView)                   {}
func seamStart(contract.Start, *contract.RunningAttempt)  {}
func seamStop(*sim, contract.Stop, *run)                  {}
func seamPlan(*sim, contract.Plan)                        {}

func newDelivery(_ contract.Planner, now time.Time, policy contract.Policy, m contract.MachineView, jobs []contract.JobView) interface {
	Check(contract.Start) (string, bool)
} {
	return plan.NewDelivery(now, policy, m, jobs)
}

func seamBare(*contract.MachineView) {}

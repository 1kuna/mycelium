//go:build !throng

package main

import (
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

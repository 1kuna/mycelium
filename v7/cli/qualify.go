package cli

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"slices"

	"mycelium/v7/contract"
	"mycelium/v7/env"
)

// Only --qualify authorizes repeated execution. A retry adopts each trial
// independently, including when only some submissions reached the queue.
func qualifyCommand(ctx context.Context, s stdio, a *authority, sub contract.Submission, key string, summary bool) error {
	c, err := a.client()
	if err != nil {
		return err
	}
	resolve := func() (env.ResolveReport, error) {
		var report env.ResolveReport
		err := c.Call(ctx, http.MethodPost, "/api/resolve", adviceRequest{Spec: &sub.Spec}, &report)
		if err == nil && !report.ReferenceChecked {
			err = errors.New("this queue did not check the reference, use a v8 queue")
		}
		return report, err
	}
	report, err := resolve()
	if err != nil {
		return err
	}
	ids := []string{}
	var trials []env.ResolveTarget
	for _, route := range report.Targets {
		if !route.Eligible || route.Freshness != "fresh" {
			continue
		}
		if route.Comparison != "unverified" || route.Revision == "" {
			continue
		}
		if len(ids) == 0 {
			if _, err := upload(ctx, c, &sub.Spec, sub.LocalInputs, sub.Source); err != nil {
				return err
			}
		}
		spec := sub.Spec
		spec.AllowedMachines = []string{route.Machine}
		spec.Targets = []contract.ExecutionTarget{route.Target}
		spec.RequirementReasons = map[string]string{"host": "architecture: compare this native implementation with the project reference"}
		if len(route.Devices) == 1 {
			spec.Needs.GPU = &contract.GPUSelection{Devices: route.Devices}
			spec.RequirementReasons["device"] = "architecture: compare this device with the project reference"
		}
		identity, err := json.Marshal([]any{spec.SubmissionKey, key, route.Machine, route.Target, route.Devices, route.Revision})
		if err != nil {
			return err
		}
		spec.SubmissionKey = fmt.Sprintf("trial-%x", sha256.Sum256(identity))
		job, err := c.Submit(ctx, spec, "")
		if err != nil {
			return fmt.Errorf("qualify %s/%s after jobs %v, repeat the same command to recover: %w", route.Machine, route.Target.Platform, ids, err)
		}
		ids = append(ids, job.ID)
		trials = append(trials, route)
	}
	failed := 0
	if len(ids) != 0 {
		_, err = waitJobs(ctx, c, ids, true, func(w contract.WaitState, _ bool) error {
			if w.State.Terminal() && w.State != contract.StateSucceeded {
				failed++
				fmt.Fprintln(s.err, waitFailure(w))
			}
			return nil
		})
		if err != nil {
			return fmt.Errorf("qualification jobs %v, repeat the same command to recover: %w", ids, err)
		}
		report, err = resolve()
		if err != nil {
			return fmt.Errorf("refresh qualification after jobs %v: %w", ids, err)
		}
	}
	matched, mismatched := 0, 0
	for _, target := range report.Targets {
		if target.Freshness != "fresh" {
			continue
		}
		if target.Comparison == "mismatch" {
			mismatched++
		}
		if !target.Eligible || target.Comparison != "matched" {
			continue
		}
		matched++
		// A shard trial lets the planner select the fitting set. A
		// single-card trial must have succeeded on that exact card.
		trials = slices.DeleteFunc(trials, func(trial env.ResolveTarget) bool {
			return trial.Machine == target.Machine && trial.Target == target.Target &&
				(len(trial.Devices) == 0 || slices.Equal(trial.Devices, target.Devices))
		})
	}
	qualified := failed == 0 && matched > 0 && mismatched == 0 && len(trials) == 0 && len(report.Findings) == 0
	result := map[string]any{"matched": matched, "mismatched": mismatched, "failed": failed, "jobs": ids}
	if !summary || !qualified {
		result["targets"] = report.Targets
		result["findings"] = report.Findings
	}
	if err := printJSON(s.out, result); err != nil {
		return err
	}
	if !qualified {
		return fail(1, "qualification produced %d matches, %d mismatches and %d failed jobs, %d trials lack a current match. Check targets and job diagnostics", matched, mismatched, failed, len(trials))
	}
	return nil
}

package cli

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"slices"

	"mycelium/v7/client"
	"mycelium/v7/contract"
	"mycelium/v7/env"
)

// Only --qualify authorizes repeated execution. A retry adopts each trial
// independently, including when only some submissions reached the queue.
func (opts *entryOptions) qualifyCommand(ctx context.Context, s stdio, c *client.Client, sub contract.Submission, key string) error {
	// Only the trials may run without prior evidence. Keep the original
	// spec for the planner to select among current matches after refresh.
	base := sub.Spec
	if err := base.ValidateTranslation(); err != nil {
		return err
	}
	base.VerifiedOnly = false
	// A user-supplied key deliberately starts a separate set of trials.
	// Scope live retries to that invocation without sending the key.
	preview := base
	preview.SubmissionKey = fmt.Sprintf("%x", sha256.Sum256([]byte(base.SubmissionKey+"\x00"+key)))
	resolve := func() (env.ResolveReport, error) {
		var report env.ResolveReport
		err := c.Call(ctx, http.MethodPost, "/api/resolve?check_tools=1", adviceRequest{Spec: &preview}, &report)
		if err == nil && (!report.ReferenceChecked || !report.TrialKeys) {
			err = errors.New("qualification needs a v8 queue that checks the reference and identifies each trial's tools and environment, update the queue first")
		}
		if err == nil && base.Needs.Translate != "" && !report.TranslationChecked {
			err = errors.New("update the queue before qualifying opt-in CUDA translation")
		}
		return report, err
	}
	report, err := resolve()
	if err != nil {
		return err
	}
	ids := []string{}
	trials := make(map[string]env.ResolveTarget)
	for _, route := range report.Targets {
		if !route.Eligible || route.Freshness != "fresh" {
			continue
		}
		if route.Comparison != "unverified" || route.Revision == "" {
			continue
		}
		if !contract.ValidSHA(route.Scope) || !contract.ValidSHA(route.Revision) {
			return errors.New("missing or invalid trial identity, update the queue before qualification")
		}
		if len(ids) == 0 {
			opts.uploads, err = upload(ctx, c, &base, sub.LocalInputs, sub.Source, sub.Receipt != "")
			if err != nil {
				return err
			}
		}
		spec := base
		spec.Trial = &contract.TrialIdentity{Scope: route.Scope, Revision: route.Revision}
		spec.AllowedMachines = []string{route.Machine}
		spec.Targets = []contract.ExecutionTarget{route.Target}
		spec.RequirementReasons = map[string]string{"host": "architecture: compare this native implementation with the project reference"}
		if reason := base.RequirementReasons["target"]; reason != "" {
			spec.RequirementReasons["target"] = reason
		}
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
		trials[job.ID] = route
	}
	failures := make(map[string]any)
	if len(ids) != 0 {
		_, err = waitJobs(ctx, c, ids, true, func(w contract.WaitState, _ bool) error {
			if w.State.Terminal() && w.State != contract.StateSucceeded {
				route := trials[w.ID]
				detail := map[string]any{"state": w.State, "machine": route.Machine, "target": route.Target,
					"reason": oneLine(w.Reason), "next": failureNext(w)}
				if len(route.Devices) == 1 {
					detail["devices"] = route.Devices
				}
				failures[w.ID] = detail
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
		for id, trial := range trials {
			if trial.Machine == target.Machine && trial.Target == target.Target &&
				(len(trial.Devices) == 0 || slices.Equal(trial.Devices, target.Devices)) {
				delete(trials, id)
			}
		}
	}
	failed := len(failures)
	qualified := failed == 0 && matched > 0 && mismatched == 0 && len(trials) == 0 && len(report.Findings) == 0
	if qualified && sub.Spec.VerifiedOnly {
		return nil
	}
	result := map[string]any{"matched": matched, "mismatched": mismatched, "failed": failed, "jobs": ids}
	if failed != 0 {
		result["failures"] = failures
	}
	if !opts.summary || !qualified {
		result["targets"] = report.Targets
		result["findings"] = report.Findings
	}
	if err := printJSON(s.out, result); err != nil {
		return err
	}
	if !qualified {
		if len(ids) == 0 && mismatched == 0 && matched == 0 {
			return fail(1, "no eligible target for qualification, check targets[].reason and findings before retrying")
		}
		return fail(1, "qualification produced %d matches, %d mismatches and %d failed jobs, %d trials lack a current match. Check targets and job diagnostics", matched, mismatched, failed, len(trials))
	}
	return nil
}

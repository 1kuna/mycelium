package contract

import "fmt"

// KeptFileAction names only diagnostics from the failed attempt itself.
func (j Job) KeptFileAction() string {
	if j.State != StateFailed || j.Attempt <= 0 || j.FilesExpired || len(j.KeptFiles[j.Attempt]) == 0 {
		return ""
	}
	return (AttemptRef{Job: j.ID, Attempt: j.Attempt}).KeptFileAction()
}

// KeptFileAction formats the retrieval command after a retained file is confirmed.
func (ref AttemptRef) KeptFileAction() string {
	return fmt.Sprintf("fetch retained diagnostics with myce result %s --attempt %d --out DIR", ref.Job, ref.Attempt)
}

// NoStartRecorded applies to a failed command job. Ending a parent tells
// us nothing about which pieces actually started.
func (j Job) NoStartRecorded() bool {
	return j.State == StateFailed && j.Starts == 0 && j.StartedAt == nil && j.ExitCode == nil &&
		j.FanOut == nil
}

// FailureAction is the recovery step shown in the CLI and delivered to the
// submitting agent. A failure before the first attempt has no launch log.
func (j Job) FailureAction() string {
	if next := j.FailureRecovery(); next != "" {
		return next
	}
	if j.Attempt > 0 && j.Spec.Logs != "none" {
		return "read myce logs " + j.ID + ", fix the reported cause and resubmit"
	}
	return "fix the reported cause and resubmit"
}

// FailureRecovery names a specific recovery action, when one is known.
func (j Job) FailureRecovery() string {
	if j.Next != "" {
		return j.Next
	}
	// A saved hold describes a past wait. Its action applied to a live job.
	if j.DiagnosticCode == "give_up_at_reached" || len(j.PieceHolds) > 0 {
		if j.Batch != nil {
			return "check myce status " + j.Batch.Parent + " for the parent outcome before retrying"
		}
		return "after all reported blockers clear, resubmit with a new key, a future give_up_at and --supersedes " + j.ID
	}
	switch j.DiagnosticCode {
	case "infrastructure_retries_exhausted":
		if j.ResumeFiles != nil && !j.FilesExpired {
			return "check fleet health and resume from the retained checkpoint once the infrastructure is repaired"
		}
		return "check fleet health, then resubmit once the infrastructure is repaired"
	case "upstream_failed", CodeResultExpired, CodeResultRebuilt:
		return "repair or rerun the upstream job and resubmit using its accepted outputs"
	case "upstream_cancelled":
		return "if this work is still needed, rerun the cancelled upstream job and resubmit using its accepted outputs"
	case "start_deadline_exceeded":
		return "review the time limit and resubmit with a new window"
	}
	if action := j.KeptFileAction(); action != "" {
		return action
	}
	return ""
}

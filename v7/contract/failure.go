package contract

// FailureAction is the recovery step shown in the CLI and delivered to the
// submitting agent. A failure before the first attempt has no launch log.
func (j Job) FailureAction() string {
	if j.Hold != nil {
		return j.Hold.Next
	}
	if len(j.PieceHolds) == 1 {
		return j.PieceHolds[0].Hold.Next
	}
	if len(j.PieceHolds) > 1 {
		return "resolve the reported piece holds before retrying"
	}
	switch j.DiagnosticCode {
	case "infrastructure_retries_exhausted":
		if j.ResumeFiles != nil {
			return "check fleet health and resume from the retained checkpoint once the infrastructure is repaired"
		}
		return "check fleet health, then resubmit once the infrastructure is repaired"
	case "upstream_failed", CodeResultExpired:
		return "repair or rerun the upstream job and resubmit using its accepted outputs"
	case "give_up_at_reached":
		return "check fleet health and resolve the wait before retrying"
	case "start_deadline_exceeded":
		return "review the time limit and resubmit with a new window"
	}
	if j.Attempt > 0 && j.Spec.Logs != "none" {
		return "read myce logs " + j.ID + ", fix the reported cause and resubmit"
	}
	return "fix the reported cause and resubmit"
}

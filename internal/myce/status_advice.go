package myce

import (
	"regexp"
	"strings"
)

// Adapt operator instructions sent by the previous release. Keep this at the
// consumer boundary so the queue's stored evidence and mixed-release API
// payloads retain their original wording.
var retiredStatusCommands = strings.NewReplacer(
	"myce host resume ", "myce host on ",
	"myce host device enable ", "myce host on ",
	"run myce exclude remove ", "use the owner API to remove exclusion ",
	"myce exclude remove ", "remove the exclusion via the owner API for ",
	"myce resolve to check compatibility", "myce spec check --resolve FILE to check compatibility",
)

var retiredQuarantineAdvice = regexp.MustCompile("after repair clear it on the host with `myce device clear-quarantine [^`]+`, or reboot \\(a new boot clears it\\)")

func statusAdvice(text string) string {
	text = retiredQuarantineAdvice.ReplaceAllString(text, "after repair, confirm work and cleanup have settled, then reboot the host")
	return retiredStatusCommands.Replace(text)
}

func refreshHoldAdvice(h *Hold) {
	if h != nil {
		h.Next = statusAdvice(h.Next)
		if h.TargetLimit != nil {
			h.TargetLimit.Next = statusAdvice(h.TargetLimit.Next)
		}
	}
}

func refreshFindingAdvice(f *JobFinding) {
	if f != nil {
		f.Action = statusAdvice(f.Action)
	}
}

// RefreshStatusAdvice updates a job document read for display by the CLI.
func (j *Job) RefreshStatusAdvice() {
	refreshHoldAdvice(j.Hold)
	refreshFindingAdvice(j.Finding)
	j.Reason = statusAdvice(j.Reason)
	if j.HealthRecovery != nil {
		j.HealthRecovery.NextStep = statusAdvice(j.HealthRecovery.NextStep)
	}
}

// RefreshStatusAdvice updates a compact status document read by the CLI.
func (s *CompactStatus) RefreshStatusAdvice() {
	for i := range s.Jobs {
		j := &s.Jobs[i]
		j.Next = statusAdvice(j.Next)
		refreshFindingAdvice(j.Finding)
	}
	for i := range s.Paused {
		s.Paused[i].Next = statusAdvice(s.Paused[i].Next)
	}
	for i := range s.Holds {
		refreshHoldAdvice(&s.Holds[i])
	}
	refreshStatusLines(s.Operator)
	refreshStatusLines(s.FleetUpgrade)
}

// RefreshStatusAdvice updates host health findings read by the CLI.
func (s *HostMaintenanceStatus) RefreshStatusAdvice() { refreshStatusLines(s.Findings) }

func refreshStatusLines(lines []string) {
	for i, line := range lines {
		lines[i] = statusAdvice(line)
	}
}

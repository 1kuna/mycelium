package contract

import (
	"cmp"
	"slices"
	"strings"
	"time"
)

// HostHold is an additional restriction. An exception never grants access.
type HostHold struct {
	ID              string    `json:"id,omitempty"`
	Until           time.Time `json:"until"`
	Reason          string    `json:"reason"`
	Only            []string  `json:"only,omitempty"`
	BlockProduction bool      `json:"block_production,omitempty"`
}

func (h HostHold) Blocks(project, class string) bool {
	class = cmp.Or(class, "experiment")
	if class == "production" && !h.BlockProduction {
		return false
	}
	for _, rule := range h.Only {
		name, kind, scoped := strings.Cut(rule, "/")
		if (name == project || name == "*") && (!scoped || class == kind) {
			return false
		}
	}
	return true
}

func (h HostHold) Valid() bool {
	for _, rule := range h.Only {
		name, kind, scoped := strings.Cut(rule, "/")
		if name == "" || strings.TrimSpace(name) != name || name == "*" && !scoped || scoped && !slices.Contains(JobClasses(), kind) {
			return false
		}
	}
	return strings.TrimSpace(h.Reason) != ""
}

// Holds are stored in increasing expiry order. The last applicable one
// determines when the machine will first be available to this job.
type HostHolds []HostHold

func (hs HostHolds) Active(now time.Time) HostHolds {
	for len(hs) > 0 && !now.Before(hs[0].Until) {
		hs = hs[1:]
	}
	return hs
}

func (hs HostHolds) Blocking(project, class string) *HostHold {
	for i := len(hs) - 1; i >= 0; i-- {
		if hs[i].Blocks(project, class) {
			return &hs[i]
		}
	}
	return nil
}

func (m *MachineView) HoldReason(j *JobView) *Reason {
	h := m.Holds.Blocking(j.Project, j.Class)
	if h == nil {
		return nil
	}
	until := h.Until
	return &Reason{Code: ReasonMachineOff, Owner: OwnerOperator, Machine: m.ID, By: &until,
		Detail: "hold " + h.ID + ": " + h.Reason,
		Clears: "the hold expires or is lifted", Next: "wait or run myce host on " + m.ID + " --hold " + h.ID}
}

package contract

import (
	"slices"
	"time"
)

const (
	XPUReady       = "ready"
	XPUResetting   = "resetting"
	XPUWedged      = "wedged"
	XPUQualifying  = "qualifying"
	XPUCheckFailed = "compute_check_failed"

	XPUEngineReset = "xe_engine_reset"
	XPUPageFault   = "xe_page_fault"
	XPUTLBTimeout  = "xe_tlb_timeout"
	XPUGTStart     = "xe_gt_reset_started"
	XPUGTDone      = "xe_gt_reset_done"
	XPUGTFailed    = "xe_gt_reset_failed"
	XPUWedge       = "xe_device_wedged"
)

type XPUEvent struct {
	At       time.Time    `json:"at"`
	Kind     string       `json:"kind"`
	Scope    string       `json:"scope"`
	Attempts []AttemptRef `json:"attempts,omitempty"` // present on this card at At
}

type XPUHealth struct {
	Device    string     `json:"device"`
	PCI       string     `json:"pci"`
	State     string     `json:"state"`
	CheckedAt *time.Time `json:"checked_at,omitempty"`
	Events    []XPUEvent `json:"events,omitempty"`
}

func (h XPUHealth) BlocksStart() bool {
	return h.State != "" && h.State != XPUReady
}

func (s Sample) XPUBlocked(device string) bool {
	return slices.ContainsFunc(s.XPU, func(h XPUHealth) bool { return h.Device == device && h.BlocksStart() })
}

func XPUResetFault(c *Cause) bool {
	return c != nil && c.Operation == "xe" && XPUCardEvent(c.Code)
}

func XPULocalFault(c *Cause) bool {
	return c != nil && c.Operation == "xe" && (c.Code == XPUEngineReset || c.Code == XPUPageFault)
}

func XPUCardEvent(kind string) bool {
	switch kind {
	case XPUGTStart, XPUGTDone, XPUGTFailed, XPUWedge:
		return true
	}
	return false
}

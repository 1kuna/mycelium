package contract

import (
	"errors"
	"fmt"
	"strings"
	"time"
)

// Owner is who clears a wait (design-proposal.md, "Never stuck", item 1).
type Owner string

// CauseDarwinJobAccountUnavailable reports a changed host capacity reading.
const CauseDarwinJobAccountUnavailable = "darwin_job_account_unavailable"

// CauseDarwinPlainJobIsolation reports an unsafe grant from the worker's layout.
const CauseDarwinPlainJobIsolation = "darwin_plain_job_isolation"

const (
	OwnerYou      Owner = "consumer" // the submitter
	OwnerOperator Owner = "operator" // host maintenance, off-limits switches
	OwnerMycelium Owner = "mycelium" // must clear itself by By
)

// Reason codes. Each has one fixed owner (ReasonOwner). This is the whole
// list; a planner that wants another code changes this file through the
// integration owner. It replaces r6.77's 63 hold kinds.
const (
	// Mycelium-owned: every one carries By.
	ReasonStarting        = "starting"            // placed; launch in flight. By: next check-in + launch.
	ReasonWaitingForRoom  = "waiting_for_room"    // the selected route lacks room now, with or without its own fence.
	ReasonBehindHigher    = "behind_higher"       // a higher-ranked reservation or production hold is in the way.
	ReasonFasterElsewhere = "faster_elsewhere"    // a faster route is expected to finish it first. By: that route's start, if known.
	ReasonPreparing       = "preparing"           // staging, environment build or check. By: measured setup.
	ReasonReleasing       = "releasing"           // a stop is in progress; waiting for exact release. By: save grace + check-in.
	ReasonMachineSilent   = "machine_silent"      // the only fitting machines missed check-ins. By: loss allowance.
	ReasonQueueDelayed    = "queue_delayed"       // the queue was late and still needs a fresh check-in.
	ReasonRetrying        = "retrying"            // requeued after an attempt ended; next pass places it. By: next pass.
	ReasonUpstream        = "waiting_on_upstream" // `after:` producer not accepted yet. By: producer's expected end.

	ReasonDarwinRepair  = "darwin_job_repair"
	ReasonMemoryReading = "waiting_for_memory_reading" // a fitting route needs a current memory sample. By: control window.

	// Owned by someone else: Next names their action.
	ReasonMemoryHeadroom      = "memory_headroom" // operator: a RAM allocation was refused
	ReasonDiskHeadroom        = "disk_headroom"   // operator: a disk allocation was refused
	ReasonDarwinJobCleanup    = "darwin_job_cleanup"
	ReasonPaused              = "paused"            // you: myce resume
	ReasonNeedsYou            = "needs_you"         // you: fix spec, inputs, lock or recipe (Detail says which)
	ReasonCantRunAnywhere     = "cant_run_anywhere" // you: every machine rules it out; add a variant or relax a requirement
	ReasonExtensionDeviceHold = "extension_device_hold"
	ReasonParityRequired      = "parity_required"
	ReasonMachineOff          = "machine_off"         // operator: host or device maintenance / off-limits
	ReasonCustodyUnconfirmed  = "custody_unconfirmed" // operator: a past reservation lacks exact release evidence
	ReasonOwnerBusy           = "owner_busy"          // machine_owner: lending off or owner pressure
	ReasonProjectLimit        = "project_limit"       // fan-out concurrency
	ReasonLaunchFailure       = "launch_failure"      // operator: a launch prerequisite failed on this route
	ReasonStorageDown         = "storage_unavailable" // operator: a declared NAS root is unreachable
)

var reasonOwners = map[string]Owner{
	ReasonDarwinRepair: OwnerMycelium, ReasonDarwinJobCleanup: OwnerOperator, ReasonDiskHeadroom: OwnerOperator, ReasonMemoryHeadroom: OwnerOperator,
	ReasonStarting: OwnerMycelium, ReasonWaitingForRoom: OwnerMycelium, ReasonBehindHigher: OwnerMycelium,
	ReasonFasterElsewhere: OwnerMycelium, ReasonPreparing: OwnerMycelium, ReasonReleasing: OwnerMycelium,
	ReasonMachineSilent: OwnerMycelium, ReasonQueueDelayed: OwnerMycelium, ReasonMemoryReading: OwnerMycelium, ReasonRetrying: OwnerMycelium, ReasonUpstream: OwnerMycelium,
	ReasonPaused: OwnerYou, ReasonNeedsYou: OwnerYou, ReasonCantRunAnywhere: OwnerYou, ReasonParityRequired: OwnerYou,
	ReasonExtensionDeviceHold: OwnerOperator, ReasonMachineOff: OwnerOperator, ReasonCustodyUnconfirmed: OwnerOperator, ReasonOwnerBusy: OwnerOperator,
	ReasonProjectLimit: OwnerOperator, ReasonStorageDown: OwnerOperator, ReasonLaunchFailure: OwnerOperator,
}

// ReasonOwner returns the fixed owner of a code, and false for an unknown code.
func ReasonOwner(code string) (Owner, bool) {
	o, ok := reasonOwners[code]
	return o, ok
}

// Reason is why one job is not running. Exactly one per non-running,
// non-terminal job, produced by the planner (or by core for paused and
// needs_you), rendered as Hold.
type Reason struct {
	Wait WaitEvidence `json:"-" codec:"-"`

	Code          string     `json:"code"`
	Owner         Owner      `json:"owner"`
	Clears        string     `json:"clears"`            // the clearing condition, one plain sentence
	By            *time.Time `json:"by,omitempty"`      // required when Owner is mycelium, except for room nobody can say the end of
	Machine       string     `json:"machine,omitempty"` // where the job is nearest to starting; "" = everywhere
	Next          string     `json:"next"`              // the owner's next action
	ResumeJob     string     `json:"resume_job,omitempty"`
	Detail        string     `json:"detail,omitempty"`
	VariantAdvice []string   `json:"variant_advice,omitempty"`
}

// WaitEvidence accompanies a planner reason in the queue log. Replay computes
// it from the input, so recordings and job replies omit it.
type WaitEvidence struct {
	Kind            string
	DeferredMachine string
	DeferredVariant int
	CPU             *CPUWait
	Growth          *GrowthWait
}

type CPUWait struct {
	Want, Spare, Planned float64 // route charge, admissible spare, and same-pass starts
}

type GrowthWait struct {
	Want, Spare, Incoming, Running, Shared int64 // bytes; Spare is before growth
}

// MaintenanceReason tells the operator which switch clears maintenance, or
// which device needs repair before the worker can report it as usable.
func (m *MachineView) MaintenanceReason(device *Device, detail string) Reason {
	r := Reason{Code: ReasonMachineOff, Owner: OwnerOperator, Machine: m.ID, Detail: detail,
		Clears: "the operator turns the machine or device back on", Next: "myce host on " + m.ID}
	if device == nil {
		return r
	}
	r.Next += " " + device.ID
	if device.Fault != "" {
		r.Clears = "the worker reports the device healthy and the device is enabled"
		repair := "repair the device fault on " + m.ID + " " + device.ID + " and wait for a healthy worker inventory report"
		if m.DevicesOff[device.ID] != "" {
			repair += ", then run " + r.Next
		}
		r.Next = repair
	}
	return r
}

// PlacementReason returns the plan's reason for waiting. Pauses come
// from the live job because a resume can precede the next plan.
func (p *Plan) PlacementReason(id string) *Reason {
	r, ok := p.Reasons[id]
	if !ok || r.Code == ReasonPaused || r.Code == ReasonNeedsYou {
		return nil
	}
	return &r
}

// Validate is the never-stuck invariant for one reason.
func (r Reason) Validate() error {
	owner, ok := reasonOwners[r.Code]
	switch {
	case !ok:
		return fmt.Errorf("reason code %q is not in the contract", r.Code)
	case owner != r.Owner:
		return fmt.Errorf("reason %q is owned by %s, not %s", r.Code, owner, r.Owner)
	case r.Clears == "":
		return fmt.Errorf("reason %q has no clearing condition", r.Code)
	case r.Owner == OwnerMycelium && r.By == nil && r.Code != ReasonWaitingForRoom && r.Code != ReasonBehindHigher && r.Code != ReasonFasterElsewhere:
		return fmt.Errorf("mycelium reason %q has no by time", r.Code)
	case r.Owner != OwnerMycelium && r.Next == "":
		return fmt.Errorf("reason %q owned by %s names no next action", r.Code, r.Owner)
	case r.Code == ReasonCantRunAnywhere && r.Machine != "":
		return errors.New("cant_run_anywhere is never scoped to one machine")
	}
	return nil
}

// Hold renders a Reason for the job reply.
func (r Reason) Hold() *Hold {
	detail := r.Detail
	if detail == "" {
		detail = r.Clears
	}
	text := strings.ReplaceAll(r.Code, "_", " ")
	if detail != "" {
		text += ": " + detail
	}
	return &Hold{Code: r.Code, Deadline: r.By, Kind: r.Code, Owner: r.Owner, Reason: text, Clears: r.Clears, By: r.By, Next: r.Next, ResumeJob: r.ResumeJob, Detail: detail, Scope: r.Machine}
}

// Summary includes the diagnosis and its owner. Next is rendered separately.
func (h Hold) Summary() string {
	return h.SummaryAt(time.Now())
}

// SummaryAt includes a scheduled machine return when it lies after the snapshot.
func (h Hold) SummaryAt(now time.Time) string {
	if h.Code == "" {
		return h.Reason
	}
	text := h.Code + " (owner " + string(h.Owner) + ")"
	if h.Scope != "" {
		text += " on " + h.Scope
	}
	text += ": " + h.Detail
	if h.Code == ReasonMachineOff && h.Deadline != nil && h.Deadline.After(now) {
		text += " (scheduled return " + h.Deadline.Local().Format("2006-01-02 15:04:05 MST -07:00") + ")"
	}
	return text
}

// Holder names what withholds a resource from waiting work: a live attempt,
// a fence for a named head, or a paused job and its owner.
type Holder struct {
	Kind  string `json:"kind"` // attempt | fence | paused
	Job   string `json:"job"`
	Owner Owner  `json:"owner,omitempty"`
}

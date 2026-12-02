package myce

import (
	"fmt"
	"slices"
	"strings"
	"time"
)

// Hold is the one record for every reason Mycelium keeps runnable work waiting:
// a job's current wait, or a fence on a host or device. Owner clears it, Reason
// says why in one sentence, Clears names the condition, Expires is set only
// when a known time ends it, and Next is the one action to take. Detail keeps
// the producing mechanism's evidence. A Hold is an observation; admission
// decisions stay with the placement predicates that produce it.
type Hold struct {
	Kind        string           `json:"kind"`
	Scope       string           `json:"scope,omitempty"`
	Owner       string           `json:"owner"`
	Reason      string           `json:"reason"`
	Clears      string           `json:"clears"`
	Expires     *time.Time       `json:"expires,omitempty"`
	Next        string           `json:"next"`
	Detail      string           `json:"detail,omitempty"`
	Portability *PortabilityHint `json:"portability,omitempty"`
	TargetLimit *HoldTargetLimit `json:"target_limit,omitempty"`
	// Legacy wire field. Candidate platforms are described in Reason and Next
	// because permanent resource fit alone cannot prove launch eligibility.
	RunsNowOn string `json:"runs_now_on,omitempty"`
	code      string
}

// HoldTargetLimit records the consumer action alongside the eligible route's
// existing wait and action.
type HoldTargetLimit struct {
	Reason string `json:"reason"`
	Owner  string `json:"owner"`
	Next   string `json:"next"`
}

// Current hold and any consumer-owned target restriction.
func (h *Hold) Text() string {
	if h == nil {
		return ""
	}
	text := h.Reason
	if h.Next != "" {
		text += "; next: " + h.Next
	}
	if limit := h.TargetLimit; limit != nil {
		text = limit.Reason + "; " + limit.Owner + ": " + limit.Next + "; " + text
	}
	if h.Portability != nil {
		text += "; " + h.Portability.text()
	}
	return text
}

// Full status adds the producing mechanism's evidence.
func (h *Hold) FullText() string {
	if h == nil {
		return ""
	}
	text := h.Text()
	if h.Expires != nil {
		text += "; expires " + h.Expires.UTC().Format(time.RFC3339)
	}
	if h.Detail != "" && h.Detail != h.Reason {
		text += "; " + strings.Join(strings.Fields(h.Detail), " ")
	}
	return text
}

const (
	hostMaintenanceJobHold = "host_maintenance"
	ephemeralIsolationHold = "ephemeral_isolation"

	ownerQueue    = "queue"
	ownerOperator = "operator"
	ownerConsumer = "consumer"
	ownerProducer = "producer"
	ownerBuilder  = "builder"
	ownerStorage  = "storage owner"
	ownerPolicy   = "queue owner"
)

type holdKind struct{ owner, reason, clears, next string }

// Every mechanism that holds work is one row here. A new hold adds a row; it
// does not add its own status text, owner rules or next-action wording.
var holdKinds = map[string]holdKind{
	// Job waits: the scheduler's current reason for a queued job.
	"paused":                      {ownerConsumer, "paused", "resumed, or the pause's until time passes", "myce resume JOB_ID when it should run"},
	hostMaintenanceJobHold:        {ownerOperator, "eligible hosts are in maintenance", "an eligible host resumes admission", "wait for the applicable maintenance owner to resume admission"},
	"fan_out_cap":                 {ownerConsumer, "at its declared max_concurrency", "a running piece of the same parent finishes", "wait, or resubmit with a higher max_concurrency"},
	"fan_out_dispatched":          {ownerQueue, "waiting for dispatched pieces", "the dispatched pieces settle", "wait; inspect a piece's status for its execution or hold"},
	"upstream":                    {ownerProducer, "waiting for an upstream result", "the required upstream job succeeds and publishes its result", "complete and publish the required upstream result"},
	workerMemoryReleaseReason:     {ownerOperator, "worker upgrade required", "a compatible worker is available", "upgrade the worker"},
	workerMemoryContainmentReason: {ownerOperator, "worker memory containment unavailable", "a compatible worker confirms containment", "check the worker memory slice"},
	checkpointTargetHold:          {ownerQueue, "resuming on the target that wrote its checkpoint", "a host of that target can take it, or none remains in the fleet", "wait; if its checkpoints resume correctly on other targets, declare resume_compatibility for them"},
	modelSnapshotResumeHold:       {ownerStorage, "the checkpoint model manifest is unavailable", "the exact model tree and its attempt evidence are available and the job is resumed", "ask the worker owner to restore the exact verified model snapshot on an eligible worker, then run myce resume JOB_ID; to start over, submit with a new submission key"},
	checkpointFloorMissingHold:    {ownerStorage, "the accepted NAS checkpoint is missing", "a checkpoint at or above the required generation is restored and the job is resumed", "restore a complete checkpoint at or above the required generation, then run myce resume JOB_ID; to start from scratch, submit with a new submission key"},
	hostAvoidanceHold:             {ownerQueue, "retrying after a host-local interruption", "a compatible host can take the job or the cooldown expires", "wait; Mycelium retries automatically"},
	"shared_host_pressure":        {ownerQueue, "shared host owner pressure withholds admission", "fresh observations show the owner's pressure has recovered", "wait for recovery or another eligible host"},
	nativeIsolationSetup:          {ownerOperator, "native isolation setup refused", "an eligible host is available after a successful check or operator clear", "ask the host operator to repair the reported check and, if needed, run myce host clear-isolation HOST"},
	"storage_root":                {ownerStorage, "a worker's storage root is unreachable", "the storage root is reachable again", "restore the worker's storage mount"},
	productionParityHostHold:      {ownerConsumer, "production work is held to the machine kinds its project approved", "the project approves a machine kind that can run it", "compare outputs with the reference on a machine of a kind that can run it, then myce parity add --evidence JOB_ID"},
	"production_admission":        {ownerQueue, "waiting for production to finish starting", "the production arrival or setup window passes", "wait; nothing to do"},
	"pinned_model":                {ownerOperator, "a pinned model prevents production placement", "the pin is removed or the model is unloaded", "unpin the model if production should use that host"},
	"disk_headroom":               {ownerQueue, "waiting for disk space on an eligible host", "enough local disk is free", "wait; free disk space on the host if this persists"},
	"file_store_capacity":         {ownerQueue, "waiting for file-store capacity to retry outputs", "the file store reacquires the output reservation", "wait; nothing to do"},
	"exclusive_host":              {ownerQueue, "waiting for a host to itself, or for a job that holds one alone", "the host empties, or the job holding it alone ends", "wait; nothing to do"},
	"reservation":                 {ownerQueue, "waiting for a reservation on an eligible host to end", "the reservation is released or expires", "wait; nothing to do"},
	checkpointInputExpiryDue:      {ownerConsumer, "a shared input's NAS checkpoint has reached its removal deadline", "the job is replaced with one using a durable input", checkpointInputReplacement},
	"capability":                  {ownerConsumer, "no eligible host has a required capability", "a host with the capability is eligible", "drop the capability requirement, or add a capable host"},
	"no_eligible_host":            {ownerConsumer, "no host can run this job right now", "an eligible host with enough capacity is online", "check the job's needs and allowed machines"},
	"unknown_observation":         {ownerPolicy, "a required observation is missing or stale", "fresh worker observations arrive", "restore the missing observation named in the detail"},
	"unprepared":                  {ownerQueue, "software is not prepared yet", "the queue prepares the environment", "wait; the queue prepares it before launch"},
	"deterministically_failed":    {ownerConsumer, "software preparation failed", "the recipe is fixed and resubmitted", "fix the recipe and resubmit with changed inputs"},

	// Host and device fences.
	"unclassified":         {ownerOperator, "a host fence has no known classification", "an operator resolves it", "inspect the host fence"},
	"startup_release":      {ownerQueue, "a failed production start still holds its resources", "the exact execution is released", "wait; nothing to do"},
	"host_disabled":        {ownerOperator, "the host is disabled for maintenance", "an operator resumes the host", "myce host resume HOST when maintenance is done"},
	"reservation_active":   {ownerConsumer, "components are reserved for one job", "the bound job ends and its resources are released", "wait, or myce cancel JOB to end it early; new work asks for its machine alone with advanced.exclusive"},
	"component_exclusion":  {ownerOperator, "components are excluded from placement", "an operator removes the exclusion", "myce exclude remove SELECTOR when the components should run work"},
	"device_maintenance":   {ownerOperator, "a device is disabled by an operator", "an operator enables the device", "myce host device enable HOST DEVICE when it should run work"},
	"host_unavailable":     {ownerQueue, "eligible hosts are unavailable", "an eligible host is available again", "wait; check host status if this persists"},
	"execution_coverage":   {ownerConsumer, "no registered implementation covers an eligible target", "an implementation covers a supported target", "run myce portability and add an implementation for a supported target"},
	"native_qualification": {ownerQueue, "the queue is qualifying the implementation on compatible hardware", "the native check passes, or fails the job with its action", "wait; nothing to do"},
	"production_parity":    {ownerConsumer, "production needs reference-output parity for this variant", "the project accepts parity for a machine kind that can run it", "compare outputs with the reference on an eligible host, then myce parity add --evidence JOB_ID"},
}

// reasonHold is a check's hold when it gives a reason, and nil when it passes.
func reasonHold(kind, reason string) *Hold {
	if reason == "" {
		return nil
	}
	return newHold(kind, reason)
}

// newHold fills the shared owner, sentence, clear condition and next action
// for kind. Detail carries the producing mechanism's evidence.
func newHold(kind, detail string) *Hold {
	k, ok := holdKinds[kind]
	if !ok {
		k = holdKinds["unclassified"]
	}
	return &Hold{Kind: kind, Owner: k.owner, Reason: k.reason, Clears: k.clears, Next: k.next, Detail: detail}
}

// A host or device fence: the kind's defaults, with the operator owning it
// whenever the producing mechanism says no automatic path will clear it.
func scopedHold(kind, scope, detail string, operator bool) Hold {
	h := *newHold(kind, detail)
	h.Scope = scope
	if operator {
		h.Owner = ownerOperator
	}
	return h
}

// Operator and consumer fences, from their own records, as hold rows.
func operatorHolds(reservations []Reservation, exclusions []ComponentExclusion, devices []DeviceMaintenance) []Hold {
	var out []Hold
	for _, r := range reservations {
		if r.ReleasedAt != nil || r.ExpiredAt != nil {
			continue
		}
		h := scopedHold("reservation_active", r.Selector, r.Text, false)
		if r.Owner != "" {
			h.Owner = r.Owner
		}
		expires := r.ExpiresAt
		h.Expires = &expires
		h.Next = strings.ReplaceAll(h.Next, "JOB", r.Job)
		out = append(out, h)
	}
	for _, p := range exclusions {
		if p.Active {
			h := scopedHold("component_exclusion", p.Selector, fmt.Sprintf("set by %s since %s; reason=%q", p.SetBy, p.UpdatedAt.UTC().Format(time.RFC3339), p.Reason), true)
			h.Next = strings.ReplaceAll(h.Next, "SELECTOR", p.Selector)
			out = append(out, h)
		}
	}
	for _, d := range devices {
		if d.Disabled {
			h := scopedHold("device_maintenance", d.Host+"/"+d.Identity, fmt.Sprintf("host %s device %s (%s): disabled by operator since %s; reason=%q", d.Host, d.Identity, d.Platform, d.UpdatedAt.UTC().Format(time.RFC3339), d.Reason), true)
			h.Next = strings.NewReplacer("HOST", d.Host, "DEVICE", d.Identity).Replace(h.Next)
			out = append(out, h)
		}
	}
	return out
}

func sortHolds(holds []Hold) {
	slices.SortFunc(holds, func(a, b Hold) int {
		if c := strings.Compare(a.Scope, b.Scope); c != 0 {
			return c
		}
		return strings.Compare(a.Kind, b.Kind)
	})
}

// One line per fence, as default status shows it.
func (h Hold) Line() string {
	text := "hold " + h.Scope + ": " + h.Reason
	if h.Detail != "" && h.Detail != h.Reason {
		text += " (" + strings.Join(strings.Fields(h.Detail), " ") + ")"
	}
	if h.Expires != nil {
		text += "; expires " + h.Expires.UTC().Format(time.RFC3339)
	}
	return text + "; next: " + h.Next
}

func pauseHold(j *Job) *Hold {
	if j.Pause == nil {
		return nil
	}
	h := newHold("paused", j.Pause.Reason)
	if missing := j.Pause.ModelSnapshotResumeMissing; missing != nil {
		h = newHold(modelSnapshotResumeHold, j.Pause.Reason)
		h.Reason = missing.Error()
		if missing.Identity == "" {
			h.Next = "ask the worker owner to restore the verified model snapshot and checkpoint-attempt receipt on the checkpoint writer, then run myce resume JOB_ID; to start over, submit with a new submission key"
		}
	} else if floor := j.Pause.CheckpointFloor; floor != nil {
		h = newHold(checkpointFloorMissingHold, j.Pause.Reason)
		h.Reason = floor.Error()
	} else if j.Pause.NativeIsolation {
		h = newHold(nativeIsolationSetup, j.Pause.Reason)
		h.Reason = j.Pause.Reason
	} else if j.Pause.Reason != "" {
		h.Reason = "paused: " + j.Pause.Reason
	}
	h.Next = strings.ReplaceAll(h.Next, "JOB_ID", j.ID)
	h.Expires = j.Pause.Until
	return h
}

package myce

import (
	"strings"
	"time"
)

// Hold is why runnable work waits: a queued job's plan reason, a paused job's
// lifecycle fact, or a host fence. Owner acts next, Next is that one action,
// Clears names the condition and Detail the producing mechanism's evidence.
type Hold struct {
	Kind    string     `json:"kind"`
	Scope   string     `json:"scope,omitempty"`
	Owner   string     `json:"owner"`
	Reason  string     `json:"reason"`
	Clears  string     `json:"clears"`
	Expires *time.Time `json:"expires,omitempty"`
	Next    string     `json:"next"`
	Detail  string     `json:"detail,omitempty"`
	code    string
}

// Text is the reason and its next action.
func (h *Hold) Text() string {
	if h == nil {
		return ""
	}
	if h.Next == "" {
		return h.Reason
	}
	return h.Reason + "; next: " + h.Next
}

// FullText adds the expiry and the mechanism's evidence.
func (h *Hold) FullText() string {
	text := h.Text()
	if h == nil {
		return text
	}
	if h.Expires != nil {
		text += "; expires " + h.Expires.UTC().Format(time.RFC3339)
	}
	if h.Detail != "" && h.Detail != h.Reason {
		text += "; " + strings.Join(strings.Fields(h.Detail), " ")
	}
	return text
}

// holdReason is the reason with its evidence, as every view prints it.
func holdReason(h *Hold) string {
	switch {
	case h == nil:
		return ""
	case h.Detail == "" || strings.Contains(h.Reason, h.Detail):
		return h.Reason
	}
	return h.Reason + ": " + h.Detail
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

// One row per mechanism that holds work or a host.
var holdKinds = map[string]holdKind{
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
	"reservation":                 {ownerQueue, "waiting for a reservation on an eligible host to end", "the reservation is released or expires", "wait; nothing to do"},
	checkpointInputExpiryDue:      {ownerConsumer, "a shared input's NAS checkpoint has reached its removal deadline", "the job is replaced with one using a durable input", checkpointInputReplacement},
	"capability":                  {ownerConsumer, "no eligible host has a required capability", "a host with the capability is eligible", "drop the capability requirement, or add a capable host"},
	"no_eligible_host":            {ownerConsumer, "no host can run this job right now", "an eligible host with enough capacity is online", "check the job's needs and allowed machines"},
	"unknown_observation":         {ownerPolicy, "a required observation is missing or stale", "fresh worker observations arrive", "restore the missing observation named in the detail"},
	"unprepared":                  {ownerQueue, "software is not prepared yet", "the queue prepares the environment", "wait; the queue prepares it before launch"},
	"deterministically_failed":    {ownerConsumer, "software preparation failed", "the recipe is fixed and resubmitted", "fix the recipe and resubmit with changed inputs"},
	"unclassified":                {ownerOperator, "a host fence has no known classification", "an operator resolves it", "inspect the host fence"},
	"startup_release":             {ownerQueue, "a failed production start still holds its resources", "the exact execution is released", "wait; nothing to do"},
	"host_disabled":               {ownerOperator, "the host is disabled for maintenance", "an operator resumes the host", "myce host resume HOST when maintenance is done"},
	"host_unavailable":            {ownerQueue, "eligible hosts are unavailable", "an eligible host is available again", "wait; check host status if this persists"},
	"execution_coverage":          {ownerConsumer, "no registered implementation covers an eligible target", "an implementation covers a supported target", "run myce portability and add an implementation for a supported target"},
	"native_qualification":        {ownerQueue, "the queue is qualifying the implementation on compatible hardware", "the native check passes, or fails the job with its action", "wait; nothing to do"},
	"production_parity":           {ownerConsumer, "production needs reference-output parity for this variant", "the project accepts parity for a machine kind that can run it", "compare outputs with the reference on an eligible host, then myce parity add --evidence JOB_ID"},
}

// newHold fills kind's owner, sentence, clear condition and action.
func newHold(kind, detail string) *Hold {
	k, ok := holdKinds[kind]
	if !ok {
		k = holdKinds["unclassified"]
	}
	return &Hold{Kind: kind, Owner: k.owner, Reason: k.reason, Clears: k.clears, Next: k.next, Detail: detail}
}

// reasonHold is nil when the check passed (no reason).
func reasonHold(kind, reason string) *Hold {
	if reason == "" {
		return nil
	}
	return newHold(kind, reason)
}

// scopedHold is a host or device fence; operator marks one no automatic path clears.
func scopedHold(kind, scope, detail string, operator bool) Hold {
	h := *newHold(kind, detail)
	h.Scope = scope
	if operator {
		h.Owner = ownerOperator
	}
	return h
}

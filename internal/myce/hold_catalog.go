package myce

import (
	"cmp"
	"strings"
	"time"

	"mycelium/internal/placement"
)

// Hold is why runnable work waits: a queued job's plan reason, a paused job's
// lifecycle fact, or a host fence. Owner acts next, Next is that one action,
// Clears names the condition and Detail the producing mechanism's evidence.
// By is when a Mycelium-owned wait should clear, and Defect the rule the wait
// breaks (#2847): Mycelium owns it and nothing bounds it, or By has passed.
type Hold struct {
	Kind    string     `json:"kind"`
	Scope   string     `json:"scope,omitempty"`
	Owner   string     `json:"owner"`
	Reason  string     `json:"reason"`
	Clears  string     `json:"clears"`
	Expires *time.Time `json:"expires,omitempty"`
	By      *time.Time `json:"by,omitempty"`
	Defect  string     `json:"defect,omitempty"`
	Next    string     `json:"next"`
	Detail  string     `json:"detail,omitempty"`
	code    string
}

// FullText is the reason, its action, its expiry and its evidence, as
// Resolve prints a hold.
func (h *Hold) FullText() string {
	if h == nil {
		return ""
	}
	expires := ""
	if h.Expires != nil {
		expires = "expires " + h.Expires.UTC().Format(time.RFC3339)
	}
	return clauses("; ", h.Reason, when(h.Next != "", "next: %s", h.Next), expires, when(h.Detail != h.Reason, "%s", oneLine(h.Detail)))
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

	ownerQueue    = string(placement.OwnerMycelium)
	ownerOperator = string(placement.OwnerOperator)
	ownerConsumer = string(placement.OwnerYou)
	ownerProducer = string(placement.OwnerUpstream)
	ownerStorage  = string(placement.OwnerStorage)
	ownerPolicy   = string(placement.OwnerPolicy)
)

type holdKind struct{ owner, reason, clears, next string }

// One row per mechanism that holds work or a host.
var holdKinds = map[string]holdKind{
	"paused":                      {ownerConsumer, "paused", "resumed, or the pause's until time passes", "myce resume JOB_ID when it should run"},
	"fan_out_cap":                 {ownerConsumer, "at its declared max_concurrency", "a running piece of the same parent finishes", "wait, or resubmit with a higher max_concurrency"},
	"fan_out_dispatched":          {ownerQueue, "waiting for dispatched pieces", "the dispatched pieces settle", "wait; inspect a piece's status for its execution or hold"},
	"upstream":                    {ownerProducer, "waiting for an upstream result", "the required upstream job succeeds and publishes its result", "complete and publish the required upstream result"},
	workerMemoryReleaseReason:     {ownerOperator, "worker upgrade required", "a compatible worker is available", "upgrade the worker"},
	workerMemoryContainmentReason: {ownerOperator, "worker memory containment unavailable", "a compatible worker confirms containment", "check the worker memory slice"},
	checkpointTargetHold:          {ownerConsumer, "resuming on the target that wrote its checkpoint", "a host of that target can take it, or none remains in the fleet", "wait; if its checkpoints resume correctly on other targets, declare resume_compatibility for them"},
	modelSnapshotResumeHold:       {ownerStorage, "the checkpoint model manifest is unavailable", "the exact model tree and its attempt evidence are available and the job is resumed", "ask the worker owner to restore the exact verified model snapshot on an eligible worker, then run myce resume JOB_ID; to start over, submit with a new submission key"},
	checkpointFloorMissingHold:    {ownerStorage, "the accepted NAS checkpoint is missing", "a checkpoint at or above the required generation is restored and the job is resumed", "restore a complete checkpoint at or above the required generation, then run myce resume JOB_ID; to start from scratch, submit with a new submission key"},
	hostAvoidanceHold:             {ownerQueue, "retrying after a host-local interruption", "a compatible host can take the job or the cooldown expires", "wait; Mycelium retries automatically"},
	"shared_host_pressure":        {ownerOperator, "shared host owner pressure withholds admission", "fresh observations show the owner's pressure has recovered", "wait for recovery or another eligible host"},
	nativeIsolationSetup:          {ownerOperator, "native isolation setup refused", "an eligible host is available after a successful check or operator clear", "ask the host operator to repair the reported check and, if needed, run myce host clear-isolation HOST"},
	"storage_root":                {ownerStorage, "a worker's storage root is unreachable", "the storage root is reachable again", "restore the worker's storage mount"},
	productionParityHostHold:      {ownerConsumer, "production work is held to the machine kinds its project approved", "the project approves a machine kind that can run it", "compare outputs with the reference on a machine of a kind that can run it, then myce parity add --evidence JOB_ID"},
	"production_admission":        {ownerQueue, "waiting for production to finish starting", "the production arrival or setup window passes", "wait; nothing to do"},
	"capability":                  {ownerConsumer, "no eligible host has a required capability", "a host with the capability is eligible", "drop the capability requirement, or add a capable host"},
	"no_eligible_host":            {ownerConsumer, "no host can run this job right now", "an eligible host with enough capacity is online", "check the job's needs and allowed machines"},
	"unknown_observation":         {ownerPolicy, "a required observation is missing or stale", "fresh worker observations arrive", "restore the missing observation named in the detail"},
	"unprepared":                  {ownerQueue, "software is not prepared yet", "the queue prepares the environment", "wait; the queue prepares it before launch"},
	"deterministically_failed":    {ownerConsumer, "software preparation failed", "the recipe is fixed and resubmitted", "fix the recipe and resubmit with changed inputs"},
	"unclassified":                {ownerOperator, "a host fence has no known classification", "an operator resolves it", "inspect the host fence"},
	"startup_release":             {ownerQueue, "a failed production start still holds its resources", "the exact execution is released", "wait; nothing to do"},
	"host_disabled":               {ownerOperator, "the host is disabled for maintenance", "an operator resumes the host", "myce host on HOST when maintenance is done"},
	"execution_coverage":          {ownerConsumer, "no registered implementation covers an eligible target", "an implementation covers a supported target", "run myce portability and add an implementation for a supported target"},
	"production_parity":           {ownerConsumer, "production needs reference-output parity for this variant", "the project accepts parity for a machine kind that can run it", "compare outputs with the reference on an eligible host, then myce parity add --evidence JOB_ID"},
}

// hold is this catalog row as kind's hold, with the mechanism's evidence.
func (k holdKind) hold(kind, detail string) *Hold {
	return &Hold{Kind: kind, Owner: k.owner, Reason: k.reason, Clears: k.clears, Next: k.next, Detail: detail}
}

// newHold is kind's catalog row; a kind the catalog lacks is unclassified.
func newHold(kind, detail string) *Hold {
	return cmp.Or(holdKinds[kind], holdKinds["unclassified"]).hold(kind, detail)
}

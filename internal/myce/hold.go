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
	"memory_pressure_paused":      {ownerQueue, "Mycelium paused the job after repeated memory pressure", "an eligible pool can support the retry and the job is resumed", "review the recorded pressure evidence before running myce resume JOB_ID"},
	hostMaintenanceJobHold:        {ownerOperator, "eligible hosts are in maintenance", "an eligible host resumes admission", "wait for the applicable maintenance owner to resume admission"},
	"fan_out_cap":                 {ownerConsumer, "at its declared max_concurrency", "a running piece of the same parent finishes", "wait, or resubmit with a higher max_concurrency"},
	"fan_out_dispatched":          {ownerQueue, "waiting for dispatched pieces", "the dispatched pieces settle", "wait; inspect a piece's status for its execution or hold"},
	"upstream":                    {ownerProducer, "waiting for an upstream result", "the required upstream job succeeds and publishes its result", "complete and publish the required upstream result"},
	deviceFaultRetryHold:          {ownerQueue, "waiting for healthy accelerator capacity after a driver fault", "another healthy device or host fits, or the quarantined device proves healthy", "wait; Mycelium retries on healthy capacity automatically"},
	"launch_capacity":             {ownerQueue, "waiting for launch capacity or an exact release", "exact cleanup is confirmed and capacity permits a new offer", "wait; nothing to do"},
	workerMemoryReleaseReason:     {ownerOperator, "worker upgrade required", "a compatible worker is available", "upgrade the worker"},
	workerMemoryContainmentReason: {ownerOperator, "worker memory containment unavailable", "a compatible worker confirms containment", "check the worker memory slice"},
	memoryWaitReason:              {ownerQueue, "waiting for physical memory", "enough memory is free and any earlier attempt has released", "wait; Mycelium retries admission automatically"},
	"memory_capacity":             {ownerConsumer, "estimated memory exceeds eligible pool capacity", "an eligible pool can fit the job's estimate", "check the job's memory estimate and allowed machines"},
	"checkpoint_root":             {ownerStorage, "saved progress storage is unavailable", "the queue's checkpoint root is reachable again", "restore the queue's checkpoint storage mount"},
	checkpointTargetHold:          {ownerQueue, "resuming on the target that wrote its checkpoint", "a host of that target can take it, or none remains in the fleet", "wait; if its checkpoints resume correctly on other targets, declare resume_compatibility for them"},
	modelSnapshotResumeHold:       {ownerStorage, "the checkpoint model manifest is unavailable", "the exact model tree and its attempt evidence are available and the job is resumed", "ask the worker owner to restore the exact verified model snapshot on an eligible worker, then run myce resume JOB_ID; to start over, submit with a new submission key"},
	checkpointFloorMissingHold:    {ownerStorage, "the accepted NAS checkpoint is missing", "a checkpoint at or above the required generation is restored and the job is resumed", "restore a complete checkpoint at or above the required generation, then run myce resume JOB_ID; to start from scratch, submit with a new submission key"},
	"scarce_host_yield":           {ownerQueue, "waiting for portable work to yield a scarce host", "the yielding attempt saves its checkpoint and releases the host", "wait; nothing to do"},
	"shared_host_backoff":         {ownerQueue, "backing off a shared host whose owner needed it", "the host's owner pressure stays quiet for the measured recovery span", "wait; another eligible host can still take it"},
	"shared_host_pressure":        {ownerQueue, "shared host owner pressure withholds admission", "fresh observations show the owner's pressure has recovered", "wait for recovery or another eligible host"},
	stagingHostRetryHold:          {ownerQueue, "retrying on another eligible host after input staging failed here", "another eligible host takes it, or no untried eligible host remains", "wait; nothing to do"},
	stagingStorageHold:            {ownerStorage, "input staging ran out of storage before the command started", "another eligible host becomes available, or the job owner resumes after storage repair", "ask the worker owner to restore staging space, then pause and resume this job to retry"},
	nativeIsolationSetup:          {ownerOperator, "native isolation setup refused", "an eligible host is available after a successful check or operator clear", "ask the host operator to repair the reported check and, if needed, run myce host clear-isolation HOST"},
	"storage_root":                {ownerStorage, "a worker's storage root is unreachable", "the storage root is reachable again", "restore the worker's storage mount"},
	productionParityHostHold:      {ownerConsumer, "production work is held to the machine kinds its project approved", "the project approves a machine kind that can run it", "compare outputs with the reference on a machine of a kind that can run it, then myce parity add --evidence JOB_ID"},
	"no_matching_device":          {ownerConsumer, "no selected device is online and compatible", "a selected device is online and compatible", "check the device selector, or bring a selected device online"},
	"log_policy":                  {ownerConsumer, "no eligible host supports this log policy", "a host that supports logs: none is eligible", "use the default log policy, or add a host that supports logs: none"},
	"project_cap":                 {ownerQueue, "waiting under the project's concurrency limit", "the project's running work drops below its limit", "wait; nothing to do"},
	"production_admission":        {ownerQueue, "waiting for production to finish starting", "the production arrival or setup window passes", "wait; nothing to do"},
	"unified_cuda_headroom":       {ownerQueue, "a unified-memory host's headroom is kept for expected production", "the expected production starts, or another host can take it", "wait; nothing to do"},
	"pinned_model":                {ownerOperator, "a pinned model prevents production placement", "the pin is removed or the model is unloaded", "unpin the model if production should use that host"},
	"disk_headroom":               {ownerQueue, "waiting for disk space on an eligible host", "enough local disk is free", "wait; free disk space on the host if this persists"},
	"file_store_capacity":         {ownerQueue, "waiting for file-store capacity to retry outputs", "the file store reacquires the output reservation", "wait; nothing to do"},
	"storage_parked":              {ownerConsumer, "this job's storage protection is parked", "the job uses file-store outputs or async_nas", "resubmit with file-store outputs or async_nas"},
	"reservation":                 {ownerQueue, "waiting for a reservation on an eligible host to end", "the reservation is released or expires", "wait; nothing to do"},
	"capacity":                    {ownerQueue, "waiting for capacity on an eligible host", "the named capacity is released", "wait; keep other work moving"},
	"memory":                      {ownerQueue, "waiting for memory on an eligible host", "enough measured memory is free", "wait; keep other work moving"},
	"host_memory_headroom":        {ownerQueue, "waiting for host memory on an eligible host", "enough measured host memory is free", "wait; keep other work moving"},
	"host_backfill":               {ownerQueue, "host RAM or cores are accumulating for queued work", "the queued demand starts or no longer withholds capacity", "wait; keep other work moving"},
	"cpu_isolation":               {ownerOperator, "an eligible host cannot keep CPU work off its accelerators", "the host qualifies accelerator isolation, or another host fits", "check the host's installed CUDA/XPU runtimes"},
	"shared_input":                {ownerQueue, "waiting for a shared input to stage", "the shared input is staged on an eligible host", "wait; nothing to do"},
	checkpointInputExpiryDue:      {ownerConsumer, "a shared input's NAS checkpoint has reached its removal deadline", "the job is replaced with one using a durable input", checkpointInputReplacement},
	"shared_input_unreported":     {ownerQueue, "waiting for workers to report shared-input cache capacity", "an eligible worker reports its cache capacity", "wait; nothing to do"},
	"extension":                   {ownerConsumer, "no eligible host has a qualified extension for this work", "an extension is installed and qualified on an eligible host", "register an implementation that covers an eligible host (myce portability); the queue runs the native check to qualify it"},
	"capability":                  {ownerConsumer, "no eligible host has a required capability", "a host with the capability is eligible", "drop the capability requirement, or add a capable host"},
	ephemeralIsolationHold:        {ownerOperator, "no eligible host qualifies for ephemeral worker data", "an eligible worker reports qualified ephemeral isolation", "ask the worker operator to qualify an eligible host"},
	"no_eligible_host":            {ownerConsumer, "no host can run this job right now", "an eligible host with enough capacity is online", "check the job's needs and allowed machines"},
	"waiting_for_worker":          {ownerQueue, "waiting for a worker to take this job", "an eligible worker checks in", "wait; nothing to do"},
	"model_engine":                {ownerQueue, "waiting for a model engine to recover", "the model engine on an eligible worker is ready", "wait; check the named worker if this persists"},
	"unknown_observation":         {ownerPolicy, "a required observation is missing or stale", "fresh worker observations arrive", "restore the missing observation named in the detail"},
	"unprepared":                  {ownerQueue, "software is not prepared yet", "the queue prepares the environment", "wait; the queue prepares it before launch"},
	"waiting_for_builder":         {ownerQueue, "waiting for software preparation", "the named preparation finishes", "wait; ask the queue owner if preparation makes no progress"},
	"building":                    {ownerBuilder, "software is being prepared", "preparation finishes", "wait; inspect environment logs if progress stalls"},
	"no_buildable_worker":         {ownerConsumer, "no buildable worker for this environment", "a worker is repaired and its build retried, or new compatible capacity arrives", "repair a worker and run myce env retry WORKER HASH OS ARCH PLATFORM; keep the same queued job"},
	"deterministically_failed":    {ownerConsumer, "software preparation failed", "the recipe is fixed and resubmitted", "fix the recipe and resubmit with changed inputs"},

	// Host and device fences.
	"unclassified":         {ownerOperator, "a host fence has no known classification", "an operator resolves it", "inspect the host fence"},
	"startup_release":      {ownerQueue, "a failed production start still holds its resources", "the exact execution is released", "wait; nothing to do"},
	"host_disabled":        {ownerOperator, "the host is disabled for maintenance", "an operator resumes the host", "myce host resume HOST when maintenance is done"},
	"reservation_active":   {ownerConsumer, "components are reserved for one job", "the reservation is released or expires", "myce reserve release ID when the reserved work is done"},
	"component_exclusion":  {ownerOperator, "components are excluded from placement", "an operator removes the exclusion", "myce exclude remove SELECTOR when the components should run work"},
	"device_maintenance":   {ownerOperator, "a device is disabled by an operator", "an operator enables the device", "myce host device enable HOST DEVICE when it should run work"},
	"host_unavailable":     {ownerQueue, "eligible hosts are unavailable", "an eligible host is available again", "wait; check host status if this persists"},
	"missing_extension":    {ownerConsumer, "no implementation is registered for this work", "an implementation is registered", "register an implementation with its targets, environment and native check"},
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

// heldBy is a host fence's hold when one is set.
func heldBy(h Hold) *Hold {
	if h.Kind == "" {
		return nil
	}
	return &h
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

// The job diagnostic code a scheduler wait kind reports, where it has one.
var holdDiagnosticCodes = map[string]string{
	workerMemoryReleaseReason:     workerMemoryReleaseReason,
	workerMemoryContainmentReason: workerMemoryContainmentReason,
	memoryWaitReason:              memoryWaitReason,
	"host_memory_headroom":        "host_memory_headroom",
	"shared_input":                "shared_input_cache",
	checkpointInputExpiryDue:      checkpointInputExpiryDue,
	"shared_input_unreported":     "shared_input_cache_unreported",
	"disk_headroom":               "disk_headroom",
	stagingStorageHold:            stagingStorageHold,
	"host_backfill":               "host_capacity_accumulation",
	"cpu_isolation":               cpuIsolationUnavailable,
	"no_matching_device":          "no_matching_device",
}

// The efficiency report's wait category for every hold kind. Each kind names
// its category here; a kind missing from the table reports "unknown" rather
// than passing for capacity (#2184).
var holdEfficiencyCategories = map[string]string{
	"paused": "holds", "memory_pressure_paused": "holds", "production_admission": "holds", hostMaintenanceJobHold: "holds", "fan_out_cap": "holds",
	"pinned_model": "holds", checkpointTargetHold: "holds", checkpointFloorMissingHold: "holds", modelSnapshotResumeHold: "holds", "reservation": "holds", "unified_cuda_headroom": "holds",
	"shared_host_backoff": "holds", "shared_host_pressure": "holds", "host_disabled": "holds", "reservation_active": "holds", "component_exclusion": "holds", "device_maintenance": "holds",
	"waiting_for_builder": "preparation", "building": "preparation", "unprepared": "preparation", stagingHostRetryHold: "preparation",
	"shared_input": "preparation", "shared_input_unreported": "preparation", stagingStorageHold: "preparation", nativeIsolationSetup: "environment",
	"no_buildable_worker": "environment", "deterministically_failed": "environment", "extension": "environment",
	"missing_extension": "environment", "execution_coverage": "environment", "native_qualification": "environment",
	"production_parity": "environment", productionParityHostHold: "environment", "capability": "environment", "log_policy": "environment",
	workerMemoryReleaseReason: "environment", workerMemoryContainmentReason: "environment", "cpu_isolation": "environment", ephemeralIsolationHold: "environment",
	"checkpoint_root": "environment", "storage_root": "environment", "storage_parked": "environment", checkpointInputExpiryDue: "environment",
	// Ledger, pool and headroom refusals are memory waits, not generic capacity.
	memoryWaitReason: "memory_reservation", "memory": "memory_reservation", "host_memory_headroom": "memory_reservation",
	"memory_capacity": "memory_reservation", "host_backfill": "memory_reservation",
	"no_matching_device": "authored_platform_targets", "no_eligible_host": "authored_platform_targets",
	"project_cap": "priority_fairness",
	"upstream":    "dependency", "fan_out_dispatched": "dependency",
	"capacity": "capacity", "launch_capacity": "capacity", deviceFaultRetryHold: "capacity", "scarce_host_yield": "capacity",
	"disk_headroom": "capacity", "file_store_capacity": "capacity", "waiting_for_worker": "capacity", "model_engine": "capacity",
	"startup_release": "capacity", "host_unavailable": "capacity",
	"unknown_observation": "unknown", "unclassified": "unknown",
}

func (h *Hold) efficiencyCategory() string {
	if c := holdEfficiencyCategories[h.Kind]; c != "" {
		return c
	}
	return "unknown"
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
		h.Next = strings.ReplaceAll(h.Next, "ID", r.ID)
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
	} else if j.Pause.MemoryPressure || legacyMemoryPressurePause(j) {
		h = newHold("memory_pressure_paused", j.Pause.Reason)
	} else if j.Pause.Reason != "" {
		h.Reason = "paused: " + j.Pause.Reason
	}
	h.Next = strings.ReplaceAll(h.Next, "JOB_ID", j.ID)
	h.Expires = j.Pause.Until
	return h
}

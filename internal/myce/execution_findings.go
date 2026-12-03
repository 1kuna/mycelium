package myce

import (
	"fmt"
	"regexp"
	"strconv"
	"strings"
)

// JobFinding is one plain-language explanation of a failed or interrupted job
// for its owner: what happened (with the measured evidence Mycelium holds),
// whose problem it is, and the single action to take. It is derived on every
// read from typed causes and queue-owned reasons; it is never persisted, never
// scraped from worker text, and never states a cause Mycelium did not record.
type JobFinding struct {
	// Code is a stable machine-readable class, e.g. "output_not_regular".
	Code string `json:"code"`
	// Owner is "job" (the command or its declaration), "mycelium" (host or
	// queue infrastructure; not the job's fault) or "unknown" (no typed cause).
	Owner string `json:"owner"`
	// What is one sentence: what happened, how Mycelium knows, what it did.
	What string `json:"what"`
	// Action is the one thing to change or do next.
	Action string `json:"action"`
}

const (
	findingOwnerJob      = "job"
	findingOwnerMycelium = "mycelium"
	findingOwnerUnknown  = "unknown"
)

// Text is the compact CLI form shared by status, wait, run and result.
func (f *JobFinding) Text() string {
	if f == nil {
		return ""
	}
	who := map[string]string{findingOwnerJob: "your job", findingOwnerMycelium: "Mycelium, not your job", findingOwnerUnknown: "cause unknown"}[f.Owner]
	return fmt.Sprintf("finding (%s): %s Next: %s", who, f.What, f.Action)
}

// jobFinding runs inside statusJobValue on a detached copy, after runtime
// causes are sanitized but before the public reason is redacted. The reason is
// matched only against fixed queue-owned strings; no worker text is copied.
func jobFinding(j *Job) *JobFinding {
	if f := completionDeliveryFinding(j); f != nil {
		return f
	}
	switch j.State {
	case "failed":
		return failedJobFinding(j, j.Reason)
	case "queued", "running", "stopping", "paused":
		if driver := startupDeviceOOMDriver(j.ExecutionCause); driver != "" {
			return &JobFinding{startupDeviceOOM, findingOwnerMycelium,
				"The startup log recorded a " + driver + " device out-of-memory error after admission. Mycelium requeued the job without charging an infrastructure loss.",
				"keep the same job and key. Mycelium retries automatically."}
		}
		if j.Hold != nil && j.DiagnosticCode == hostAvoidanceHold {
			return &JobFinding{hostAvoidanceHold, findingOwnerMycelium, j.Hold.Reason + ".", j.Hold.Next + "."}
		}
		if c := j.ExecutionCause; c != nil && c.Operation == "launch" && c.Predicate == "preparation_cancelled" {
			return &JobFinding{"launch_interrupted", findingOwnerMycelium,
				"Mycelium cancelled preparation before your command started; the job requeued without charging a command failure or infrastructure loss.",
				"keep the same job and key; report a persistent interruption to the queue owner."}
		}
		if f := checkpointStorageFinding(j); f != nil {
			return f
		}
		if j.Losses == 0 && j.InfrastructureRetries == 0 && j.ExecutionCause != nil && j.ExecutionCause.Operation == "input_staging" && j.ExecutionCause.Predicate == "" {
			return stagingInfrastructureFinding(j.ExecutionCause, true)
		}
		if j.Losses > 0 {
			return &JobFinding{"infrastructure_retry", findingOwnerMycelium,
				fmt.Sprintf("Mycelium lost %s to a host or worker interruption, not to your command, and requeued the job automatically.", plural(j.Losses, "attempt")),
				"none needed; Mycelium retries on its own (resumable jobs continue from saved progress)."}
		}
		if j.AdmissionRequeues > 0 {
			return &JobFinding{"queue_admission", findingOwnerMycelium,
				fmt.Sprintf("Mycelium's queue withdrew launch authorization before your command started and placed the job again (%s); this is a queue admission event, not an execution start or a lost attempt.", plural(j.AdmissionRequeues, "admission requeue")),
				"none needed; Mycelium places the job again on its own."}
		}
	}
	return nil
}

func completionDeliveryFinding(j *Job) *JobFinding {
	c := j.Completion
	if c == nil || c.WebhookTarget == "" || c.DeliveredAt != nil || c.WebhookFailures == 0 || !terminal(j.State) {
		return nil
	}
	if c.WebhookFailures >= completionWebhookAttempts {
		return &JobFinding{"completion_notification_exhausted", findingOwnerMycelium,
			fmt.Sprintf("Mycelium completed the job, but its notification receiver rejected delivery after %d attempts.", c.WebhookFailures),
			"fetch the result with the job ID, then repair the registered receiver before the next submission."}
	}
	suffix := "attempt"
	if c.WebhookFailures != 1 {
		suffix += "s"
	}
	return &JobFinding{"completion_notification_retrying", findingOwnerMycelium,
		fmt.Sprintf("Mycelium completed the job, but its notification receiver has rejected delivery (%d %s).", c.WebhookFailures, suffix),
		"none needed; Mycelium retries the notification automatically."}
}

// terminalJobFinding serves the wait index, which publishes scalar states under
// q.mu without the full status projection. Only the two runtime causes need
// sanitizing; the result is computed once when a job first becomes failed.
func terminalJobFinding(stored *Job) *JobFinding {
	j := *stored
	j.ExecutionCause, j.CleanupCause = safeRuntimeCause(j.ExecutionCause), safeRuntimeCause(j.CleanupCause)
	return jobFinding(&j)
}

func failedJobFinding(j *Job, raw string) *JobFinding {
	if j.DiagnosticCode == checkpointInputExpired {
		for _, expiry := range j.CheckpointInputExpiries {
			if !expiry.ExpiredAt.IsZero() {
				return &JobFinding{checkpointInputExpired, findingOwnerJob, expiry.removedMessage() + ".", checkpointInputReplacement + "."}
			}
		}
	}
	if j.DiagnosticCode == deadEndWait {
		if len(j.NativeCheckFailures) != 0 {
			evidence, action := nativeCheckFailureText(j.NativeCheckFailures)
			return &JobFinding{deadEndWait, findingOwnerJob, "The implementation's native qualification check failed: " + evidence + "; source: " + nativeFailureSource, action}
		}
		return deadEndFinding(raw)
	}
	cause := j.ExecutionCause
	if f := checkpointStorageFinding(j); f != nil {
		return f
	}
	if f := infrastructureExhaustedFinding(j, raw); f != nil {
		return f
	}
	if cause != nil {
		if f := recordedExecutionFinding(j, cause); f != nil {
			return f
		}
	}
	if f := memoryExhaustedFinding(j, raw); f != nil {
		return f
	}
	if n := len(j.AttemptHistory); n > 0 && j.AttemptHistory[n-1].OutOfMemory && j.AttemptHistory[n-1].Attempt == j.Attempt {
		return &JobFinding{"out_of_memory", findingOwnerJob,
			"Your command ran out of memory on this attempt, and this job's class is not retried automatically.",
			"declare more memory (`needs.host_memory_gb`, or `needs.memory: auto`) or reduce the job's memory use."}
	}
	if f := dependencyFinding(j); f != nil {
		return f
	}
	if strings.HasPrefix(raw, "environment failed:") {
		return &JobFinding{"environment_failed", findingOwnerJob,
			"Preparing the job's declared environment failed before your command ran; the preparation log has the details.",
			"fix the environment recipe (see `myce logs`), then resubmit."}
	}
	if j.CleanupCause != nil && cause == nil {
		return &JobFinding{"finalization_failed", findingOwnerMycelium,
			fmt.Sprintf("Your command finished, but Mycelium failed while cleaning up or saving the attempt (%s).", j.CleanupCause.String()),
			"resubmit; if it repeats, report the job ID to the queue owner."}
	}
	if cause != nil && cause.Class == "command_exit" && cause.ExitCode != nil {
		return &JobFinding{"command_exit", findingOwnerJob, fmt.Sprintf("Your command exited with code %d.", *cause.ExitCode),
			"read the job's log (`myce logs`) and fix the command."}
	}
	if f := signalFinding(j); f != nil {
		return f
	}
	if cause != nil {
		boundary := ""
		if e := safeExecutionEvidence(j.ExecutionEvidence, j.Attempt); e != nil && e.Main == executionNotStarted {
			boundary = " before the main command started"
		}
		return &JobFinding{"recorded_failure", findingOwnerUnknown, "Mycelium recorded a failure at " + cause.String() + boundary + ".", reportExecution}
	}
	if !strings.HasPrefix(raw, "command failed: ") && !strings.HasPrefix(raw, "execution failed") {
		return nil // Lifecycle decisions with their own plain reason (deadlines, checks).
	}
	if e := safeExecutionEvidence(j.ExecutionEvidence, j.Attempt); e != nil && e.Main == executionNotStarted {
		return &JobFinding{"prelaunch_cause_missing", findingOwnerMycelium,
			"The attempt failed before your main command started, but Mycelium did not retain the startup failure cause; this is missing infrastructure evidence, not a recorded payload exit.",
			"report the job ID and attempt to the queue owner to inspect worker lifecycle logs and the saved result; optional diagnostics are not required for startup causes."}
	}
	return &JobFinding{"cause_unknown", findingOwnerUnknown,
		"The attempt failed, but Mycelium recorded no exit code, signal, guard stop or infrastructure fault for it.",
		"read the job's log (`myce logs`); to keep reports from the next failure, resubmit with `diagnostics` declared."}
}

// Match only queue-owned categories: raw reasons may include authored names,
// worker errors and paths. Neither those bytes nor arbitrary remedies escape.
func deadEndFinding(raw string) *JobFinding {
	raw = strings.ToLower(raw)
	what, action := "No known host can run the job's required preparation.", "provide a compatible builder or change the environment recipe, then resubmit."
	switch {
	case strings.HasPrefix(raw, "dead end: "+strings.ToLower(darwinToolsReason)), strings.HasPrefix(raw, strings.ToLower(darwinToolsReason)):
		what, action = darwinToolsReason+"; source: "+darwinToolsSource, darwinToolsAction
	case strings.Contains(raw, "no registered implementation"):
		what, action = "No registered implementation matches a known host.", "register a variant for a compatible target, then resubmit."
	case strings.Contains(raw, "declares no native check"), strings.Contains(raw, "declares no native qualification check"):
		what, action = "The implementation declares no native qualification check.", "add a check command and baseline, register a new version, then resubmit."
	case strings.Contains(raw, "declares no native baseline"), strings.Contains(raw, "declares no native qualification baseline"):
		what, action = "The implementation declares no native qualification baseline.", "add the required baseline, register a new version, then resubmit."
	case strings.Contains(raw, "no known host can fit the native check"):
		what, action = "No known host can fit the native check's resource requirements.", "reduce its resource requirements or provide a capable host, then resubmit."
	case strings.Contains(raw, "the native check"), strings.Contains(raw, "native qualification check failed"), strings.HasPrefix(raw, nativeFailureReason):
		what, action = nativeFailureReason+"; source: "+nativeFailureSource, nativeFailureAction
	case strings.Contains(raw, "environment preparation failed"):
		what, action = "Environment preparation failed on every compatible builder.", "fix the environment recipe or repair a builder, then resubmit."
	case strings.Contains(raw, "no host can size"), strings.Contains(raw, "out of memory"), strings.Contains(raw, "no known host can fit"):
		what, action = "No known host can fit the job's memory requirement.", "reduce the workload's memory use or provide a host with enough memory, then resubmit."
	}
	return &JobFinding{deadEndWait, findingOwnerJob, what, action}
}

func checkpointStorageFinding(j *Job) *JobFinding {
	c := j.ExecutionCause
	if !checkpointStorageInterruption(c) {
		return nil
	}
	what := "The command failed while Mycelium recorded " + safeCheckpointStorage(c.CheckpointStorage).String() + "."
	action := "resubmit; if it repeats, report the job ID to the queue owner."
	if j.State != "failed" {
		what += " The attempt was requeued without spending its loss budget."
		action = "none needed; Mycelium retries automatically, preferring another eligible host."
	}
	return &JobFinding{"checkpoint_storage_interrupted", findingOwnerMycelium, what, action}
}

func infrastructureExhaustedFinding(j *Job, raw string) *JobFinding {
	if !strings.HasPrefix(raw, "failed after 3 infrastructure losses:") && raw != "infrastructure_retries_exhausted" {
		return nil
	}
	what := fmt.Sprintf("Mycelium lost %s to host or worker interruptions, not to your command, and stopped retrying.", plural(max(j.Losses, 1), "attempt"))
	if j.ExecutionCause != nil {
		what = strings.TrimSuffix(what, ".") + fmt.Sprintf(" (last: %s).", j.ExecutionCause.String())
	}
	return &JobFinding{"infrastructure_retries_exhausted", findingOwnerMycelium, what,
		"resubmit with a new submission key; reusing this key returns this failed job."}
}

// Output-contract errors that only the job can fix. Every other finalization
// error is publication infrastructure (storage, network, spool, timeouts).
var outputFindingActions = map[string]string{
	"not_found":              "write %s before the command exits, or remove it from `outputs`.",
	"not_regular":            "write %s as one regular file (for example, archive a directory), or declare the files inside it.",
	"unsafe_path":            "declare %s as a relative path inside the job's working directory.",
	"wrong_type":             "make every parent of %s a real directory (no symlinked or file parents).",
	"permission_denied":      "make %s readable by the job's user.",
	"changed":                "finish writing %s (and stop background writers) before the command exits.",
	"baseline_mismatch":      "compare %s with the native baseline and fix the program or its declared tolerance.",
	"variation_exceeded":     "compare %s with the native baseline and fix the program or its declared variation.",
	"invalid_numeric_output": "write %s as matching, nonempty JSON numeric arrays.",
	"check_output_too_large": "reduce the size of %s.",
}

const (
	reportExecution = "report the job ID and attempt to the queue owner to inspect worker lifecycle evidence."
	retryExecution  = "resubmit; if it repeats, report the job ID to the queue owner."
	memoryAction    = "declare more memory (`needs.host_memory_gb`, or `needs.memory: auto`) or reduce the job's memory use."
)

// The attempt's sanitized cause supplies the evidence. Status and wait attach
// the same code, owner and action without rebuilding the diagnosis from text.
func recordedExecutionFinding(j *Job, c *RuntimeCause) *JobFinding {
	f := JobFinding{Owner: findingOwnerJob}
	switch {
	case c.Operation == "outputs" && c.Finalization != nil:
		d := c.Finalization
		if action, ok := outputFindingActions[d.Error]; ok {
			output := "the declared output"
			if d.Output != "" {
				output = strconv.Quote(d.Output)
			}
			return &JobFinding{"output_" + d.Error, findingOwnerJob, d.String() + ".", fmt.Sprintf(action, output)}
		}
		return &JobFinding{"output_publication", findingOwnerMycelium, d.String() + ".", retryExecution}
	case c.Class == rssLimitExceeded:
		f.Code, f.Action = "memory_limit", memoryAction
		f.What = "Mycelium stopped your command at the resolved memory limit"
		if e := c.RSSLimit; e != nil {
			f.What += ": " + e.String()
			if e.MemoryRoom != nil {
				f.Code, f.Owner = "memory_capacity", findingOwnerMycelium
				f.Action = "keep the same job and key; Mycelium retries with the measured demand when capacity is available."
			}
		}
	case c.Class == wallTimeLimit:
		f.Code, f.What = "wall_time_limit", "Mycelium stopped your command at its declared wall_time"
		if j.Spec.WallTime != "" {
			f.What += " of " + j.Spec.WallTime
		}
		f.Action = "raise `wall_time`, or checkpoint and mark the job resumable so a retry continues."
	case c.Class == diskLimitExceeded:
		f.Code, f.What = "disk_limit", "The attempt reached its declared disk bound"
		f.Action = "raise `disk` (input, output or checkpoint bytes) to what the job writes, or write less."
	case c.Class == "oom":
		f.Code, f.Action, f.What = "out_of_memory", memoryAction, "The host's memory guard stopped the command for running out of memory"
		if c.Operation == "launch" {
			f.What = "The attempt hit its enforced memory ceiling while starting"
			f.Action = "declare more host memory (`needs.host_memory_gb`) or reduce the job's memory use."
			if j.Spec.Needs.cpuOnly() {
				f.Action = "raise `needs.memory_gb` for this CPU job or reduce its memory use, then resubmit."
			}
		}
	case c.Operation == "input_staging" && modelSnapshotMessages[c.Predicate] != "":
		f.Code, f.What = c.Predicate, "Your command never started: "+modelSnapshotMessages[c.Predicate]
		f.Action = "correct the snapshot declaration or source access, then resubmit."
	case c.Operation == "input_staging" && c.Predicate == "" &&
		(c.Class == "io_error" || c.Class == "timeout" || c.Class == "storage_full" || c.Class == "connection_refused"):
		return stagingInfrastructureFinding(c, false)
	case c.Operation == "input_staging" && (c.Class == "input_unavailable" || c.Class == "invalid_input"):
		f.Code, f.What = "input_unavailable", "Mycelium could not stage a declared input before running ("+c.String()+")"
		f.Action = "check that every declared input exists, is readable and is unchanged, then resubmit."
	case c.Class == machoLibraryMissing:
		f.Code, f.What = "library_missing", "Your command could not start because a non-system library is missing ("+c.String()+")"
		f.Action = "bundle and relink the library, or build a self-contained binary."
	case c.Class == "tools_missing" && len(c.MissingTools) > 0:
		f.Code, f.What = "tools_missing", "Your command could not start: "+missingToolsReason(c.Host, c.MissingTools)
		f.Action = "declare the tools in `needs.tools` so placement picks a host that has them, or bundle them."
	case c.Predicate == "command_start" || c.Predicate == "environment_prepare" || c.Predicate == "native_workdir_containment":
		f.Code, f.What = "launch_"+c.Predicate, "Your command never started: "+c.Reason
		f.Action = "fix the command or environment declaration, then resubmit."
	case c.Operation == "launch":
		f = JobFinding{"launch_failed", findingOwnerUnknown, "Mycelium recorded a startup failure before the main command started (" + c.String() + ")", reportExecution}
	default:
		return nil
	}
	f.What += "."
	return &f
}

var ceilingReason = regexp.MustCompile(`^command failed: exceeded its ([0-9.]+) GiB memory ceiling$`)

func memoryExhaustedFinding(j *Job, raw string) *JobFinding {
	reduce := "reduce the job's memory use or split the work into smaller jobs."
	switch {
	case raw == "out of memory after one retry on a larger hypha", raw == "out of memory after one retry above the OOM envelope":
		return &JobFinding{"out_of_memory", findingOwnerJob,
			"Your command ran out of memory, and again after Mycelium retried it once with more memory.", reduce}
	case raw == "out of memory; previous capability unavailable":
		return &JobFinding{"out_of_memory", findingOwnerJob,
			"Your command ran out of memory, and no host with more memory is available to retry it.", reduce}
	case strings.HasPrefix(raw, "needs more memory than any eligible host allows"):
		return &JobFinding{"memory_exceeds_hosts", findingOwnerJob,
			"Your command ran out of memory, and its inferred memory demand exceeds every eligible host.",
			"reduce the job's memory use, or allow it on hosts with more memory."}
	}
	if m := ceilingReason.FindStringSubmatch(raw); m != nil {
		return &JobFinding{"memory_limit", findingOwnerJob,
			fmt.Sprintf("The host's memory ceiling stopped your command at its %s GiB declaration.", m[1]),
			"declare more memory (`needs.host_memory_gb`, or `needs.memory: auto`) or reduce the job's memory use."}
	}
	return nil
}

func stagingInfrastructureFinding(c *RuntimeCause, retrying bool) *JobFinding {
	what := fmt.Sprintf("Mycelium could not prepare an input because storage or transfer infrastructure failed before your command started (%s).", c.String())
	action := "resubmit; if it repeats, report the job ID to the queue owner."
	if retrying {
		what += " The job requeued automatically without charging a command failure or infrastructure loss."
		action = "none needed; Mycelium retries on its own, preferring another eligible host."
	}
	return &JobFinding{"input_staging_infrastructure", findingOwnerMycelium, what, action}
}

func dependencyFinding(j *Job) *JobFinding {
	switch j.DiagnosticCode {
	case "upstream_failed":
		return &JobFinding{"upstream_failed", findingOwnerJob,
			"An upstream job this one depends on produced no accepted output, so this job never ran.",
			"fix and resubmit the upstream job, then resubmit this one."}
	case "result_expired":
		return &JobFinding{"upstream_expired", findingOwnerJob,
			"The upstream outputs this job depends on expired before it could run.",
			"resubmit the upstream job, then this one."}
	}
	return nil
}

var signalName = regexp.MustCompile(`^SIG[A-Z0-9]{2,8}$`)

func signalFinding(j *Job) *JobFinding {
	if len(j.AttemptHistory) == 0 {
		return nil
	}
	last := j.AttemptHistory[len(j.AttemptHistory)-1]
	e := last.SignalEvidence
	if e == nil || last.Attempt != j.Attempt || !signalName.MatchString(e.Signal) {
		return nil
	}
	switch e.Signal {
	case "SIGSEGV", "SIGBUS", "SIGILL", "SIGFPE", "SIGABRT", "SIGTRAP", "SIGSYS":
		return &JobFinding{"signal_crash", findingOwnerJob,
			fmt.Sprintf("Your command crashed with %s; Mycelium did not stop it.", e.Signal),
			"reproduce the crash locally or read the job's log (`myce logs`) and fix the program."}
	}
	return &JobFinding{"signal_unknown_sender", findingOwnerUnknown,
		fmt.Sprintf("Your command ended on %s; Mycelium recorded no stop of its own, so the sender is unknown.", e.Signal),
		"check the job's log and memory use (`myce logs`), then resubmit."}
}

func plural(n int, word string) string {
	if n == 1 {
		return "1 " + word
	}
	return fmt.Sprintf("%d %ss", n, word)
}

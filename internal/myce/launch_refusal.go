package myce

import (
	"errors"
	"fmt"
	"log"
	"net/http"
	"strconv"
)

const (
	custodianStartupFailed = "custodian_startup_failed"
	assignmentWithdrawn    = "assignment_withdrawn"
	launchRPCStale         = "launch_rpc_stale"
	queueLaunchRefused     = "queue_launch_refused"
	launchRPCConflict      = "launch_rpc_conflict"
	launchRPCFailed        = "launch_rpc_failed"
	localLaunchRefused     = "local_launch_refused"
)

var launchRefusalMessages = map[string]string{
	custodianStartupFailed: "detached custodian exited before startup",
	assignmentWithdrawn:    "worker received a stop directive before starting the assignment",
	launchRPCStale:         "queue launch RPC rejected stale attempt custody (HTTP 409)",
	queueLaunchRefused:     "queue launch RPC refused the current assignment (HTTP 409)",
	launchRPCConflict:      "queue launch RPC returned HTTP 409 without a refusal boundary",
	launchRPCFailed:        "queue launch RPC did not return usable authorization",
	localLaunchRefused:     "unclassified local refusal before execution",
}

var errAssignmentWithdrawn = errors.New("assignment withdrawn before command started")

// Preserve request_stale and HTTP 409 for existing callers.
type launchConflict struct {
	kind, job, attempt string
	fence, reason      string
	batchBoundary      string
}

func (e *launchConflict) Error() string { return "launch authorization refused: " + e.attribution() }
func (e *launchConflict) Unwrap() error { return ErrStale }

// Launch identities come from request data. Only queue-generated opaque IDs
// and normalized batch attempt numbers are included in the attribution.
func newLaunchConflict(l HostLaunch, fence, reason, batchBoundary string) *launchConflict {
	kind, job, attempt := l.Kind, "", safeLogID(l.Attempt)
	switch kind {
	case "batch":
		job, attempt = safeLogID(l.Key), ""
		if n, err := strconv.Atoi(l.Attempt); err == nil && n > 0 {
			attempt = strconv.Itoa(n)
		}
	case "engine", "environment", "copy", "benchmark":
	default:
		kind = "unknown"
	}
	if reason == "" {
		reason = fence
	}
	return &launchConflict{kind: kind, job: job, attempt: attempt, fence: fence, reason: reason, batchBoundary: batchBoundary}
}

func (e *launchConflict) attribution() string {
	return fmt.Sprintf("job=%q attempt=%q reason=%s", e.job, e.attempt, e.reason)
}

func (e *launchConflict) log() {
	log.Printf("event=launch_rejected fence=%s status=409 kind=%s %s", e.fence, e.kind, e.attribution())
}

// Only /api/workers/launch supplies this wrapper. Started and custody reports
// share errWorkerStartAuthorization but cannot supply launch RPC evidence.
type launchRPCError struct{ error }

func (e *launchRPCError) Unwrap() error { return e.error }

func launchRefusalBoundary(err error) string {
	var rpc *launchRPCError
	var reply *HTTPError
	switch {
	case errors.Is(err, errCustodianStartup):
		return custodianStartupFailed
	case errors.Is(err, errAssignmentWithdrawn):
		return assignmentWithdrawn
	case !errors.As(err, &rpc):
		return localLaunchRefused
	case errors.As(rpc, &reply) && reply.Status == http.StatusConflict:
		if c := reply.Cause; c != nil && c.Operation == "start_authorization" && c.Class == "admission_changed" {
			switch c.LaunchRefusal {
			case launchRPCStale, queueLaunchRefused:
				return c.LaunchRefusal
			}
		}
		return launchRPCConflict
	default:
		return launchRPCFailed
	}
}

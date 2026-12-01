package myce

import (
	"errors"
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

// Preserve request_stale and HTTP 409 for existing callers. Only batch
// launch reports whether the request passed the exact custody check.
type batchLaunchConflict struct{ boundary string }

func (e *batchLaunchConflict) Error() string { return ErrStale.Error() }
func (e *batchLaunchConflict) Unwrap() error { return ErrStale }

// Launch identities come from request data. Only queue-generated opaque IDs
// and normalized batch attempt numbers belong in the journal.
func logLaunchConflict(l HostLaunch, fence, reason string) {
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
	if fence == "" {
		fence = "conflict"
	}
	if reason == "" {
		reason = fence
	}
	log.Printf("event=launch_rejected fence=%s status=409 kind=%s job=%q attempt=%q reason=%s",
		fence, kind, job, attempt, reason)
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

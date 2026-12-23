package runtime

import (
	"cmp"
	"context"
	"errors"
	"syscall"
	"time"

	"mycelium/v7/contract"
)

const launchUnavailable = "launch_unavailable"

// Version is the running binary's release, set by main before RunChild.
var Version = "dev"

// Start reports worker resource failures separately from a deterministic
// launch refusal. Preserve the original error for local setup and cleanup.
func (r *Runner) Start(ctx context.Context, s contract.ProcessSpec) (contract.Process, error) {
	if s.Typed != nil {
		return nil, errors.New("this machine does not take part in typed commands")
	}
	p, err := r.start(ctx, s)
	return p, launchError(err, "")
}

func launchError(err error, facility string) error {
	var typed *contract.CauseError
	if err == nil || errors.As(err, &typed) {
		return err
	}
	if cause := launchCause(cmp.Or(launchResource(err), facility)); cause != nil {
		annotateLaunchBusy(cause, launchErrno(err))
		return &contract.CauseError{Cause: *cause, Err: err}
	}
	return err
}

func launchErrno(err error) syscall.Errno {
	var errno syscall.Errno
	if busyResource(err) {
		errors.As(err, &errno)
	}
	return errno
}

// Include the kernel error without forwarding paths, arguments or logs.
func annotateLaunchBusy(cause *contract.Cause, errno syscall.Errno) {
	if cause.Code == contract.CauseLaunchBusy && errno != 0 && busyResource(errno) {
		cause.Reason += ": " + errno.Error()
	}
}

func processStartError(err error) error {
	if descriptorCapacityError(err) {
		return supervisorDescriptorError(err)
	}
	if processCapacityError(err) {
		return &contract.CauseError{Cause: contract.Cause{
			Operation: "launch", Class: "host", Code: contract.CauseProcessCapacity,
			Reason: "waiting for the operating system to make room for a new process",
		}, Err: err}
	}
	if executableSharingError(err) {
		return &contract.CauseError{Cause: contract.Cause{
			Operation: "launch", Class: "host", Code: contract.CauseSupervisorExecutableBusy,
			Reason: "waiting for the operating system to release the supervisor executable",
		}, Err: err}
	}
	return launchError(err, launchUnavailable)
}

func supervisorDescriptorError(err error) error {
	if !descriptorCapacityError(err) {
		return err
	}
	return &contract.CauseError{Cause: contract.Cause{
		Operation: "launch", Class: "host", Code: contract.CauseDescriptorCapacity,
		Reason: "waiting for the operating system to make room for supervisor file handles",
	}, Err: err}
}

var errContactLost = errors.New("the worker's contact with the queue ran out before the command could begin")

func mayBegin(before *time.Duration) bool {
	return before == nil || contract.SinceBoot(contract.SystemClock{}) < *before
}

func launchResource(err error) string {
	if errors.Is(err, errContactLost) {
		return contract.CauseContactLost
	}
	if code := contract.HeadroomCode(err); code != "" {
		return code
	}
	if busyResource(err) {
		return contract.CauseLaunchBusy
	}
	return ""
}

// Only these codes cross from private OS errors or a launcher's exit
// record to a public reason. Never copy an error string from either.
func launchCause(code string) *contract.Cause {
	c := &contract.Cause{Operation: "launch", Class: "host", Code: code}
	switch code {
	case contract.CauseDiskHeadroom:
		c.Reason = "the worker ran out of disk space during launch"
	case contract.CauseMemoryHeadroom:
		c.Reason = "the worker ran out of memory during launch"
	case contract.CauseLaunchBusy:
		c.Reason = "the worker could not acquire a file or process resource during launch"
	case contract.CauseContactLost:
		c.Reason = "the worker lost contact with the queue before the command could begin"
	case launchUnavailable:
		c.Reason = "the worker's required launch or isolation facility is unavailable"
	default:
		return nil
	}
	return c
}

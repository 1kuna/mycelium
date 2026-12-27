package contract

import (
	"errors"
	"syscall"
)

// ErrLaunchRAM is an allocation refused by local admission before a
// process runs. Installers must preserve it just like a kernel refusal.
var ErrLaunchRAM = &CauseError{Cause: Cause{
	Operation: "launch", Class: "host", Code: CauseMemoryHeadroom,
	DetailCode: "reservation_superseded",
	Reason:     "current RAM readings do not confirm room for the reservation",
}}

// NoGPUServerDetail is what a GPU job waits for on a machine with NoGPUServer.
const NoGPUServerDetail = "the GPU can't start more work: the driver finds no piece of RAM large enough, and the worker keeps trying"

// ErrNoGPUServer hands back a launch, or a check before it, that found none.
var ErrNoGPUServer = &CauseError{Cause: Cause{
	Operation: "launch", Class: "host", Code: CauseMemoryHeadroom,
	DetailCode: ErrLaunchRAM.Cause.DetailCode,
	Reason:     NoGPUServerDetail,
}, Err: ErrLaunchRAM}

// UsesGPUServer says whether an attempt on a unified CUDA device starts on the
// GPU server its worker keeps ready. Work that serves others or has the GPU to
// itself opens its own context.
func UsesGPUServer(class string, wholeDevices bool) bool {
	return class != "interactive" && !wholeDevices
}

// DetailCacheNotFreed marks a reservation that still lacked RAM after the
// worker had file cache dropped for it.
const DetailCacheNotFreed = "cache_not_freed"

// ReservationSuperseded distinguishes a changed sample from an allocation
// failure. Only the former can be retried on a new reading.
func (c *Cause) ReservationSuperseded() bool {
	return c != nil && c.Code == CauseMemoryHeadroom && (c.DetailCode == ErrLaunchRAM.Cause.DetailCode || c.DetailCode == DetailCacheNotFreed)
}

// BuildDiskReservationGrew reports that the worker recorded a larger disk
// requirement after the installer exhausted its build volume.
func (c *Cause) BuildDiskReservationGrew() bool {
	return c != nil && c.Code == CauseEnvironmentBuildFailed &&
		c.DetailCode == BuildDiagnosticDiskLimit && c.Class == BuildReservationGrew
}

// HeadroomCode classifies an allocation refusal without inspecting private
// error text. The same error can cross the runner, file and installer ports.
func HeadroomCode(err error) string {
	if errors.Is(err, ErrLaunchRAM) {
		return CauseMemoryHeadroom
	}
	for _, target := range diskExhausted {
		if errors.Is(err, target) {
			return CauseDiskHeadroom
		}
	}
	for _, target := range memoryExhausted {
		if errors.Is(err, target) {
			return CauseMemoryHeadroom
		}
	}
	return ""
}

// Headroom returns the public worker condition behind a failure, or nil.
// A classified environment wait or job finding takes priority over its underlying error.
func (c Cause) Headroom(err error) *Cause {
	if c.LaunchFaultCode() != "" || c.Code == CauseEnvironmentNotReady || c.Code == CauseEnvironmentBuildFailed && c.DetailCode != "" {
		return nil
	}
	if c.Code == CauseDiskHeadroom || c.Code == CauseMemoryHeadroom {
		return &c
	}
	code := HeadroomCode(err)
	switch {
	case code == CauseMemoryHeadroom:
		return &Cause{Operation: c.Operation, Class: "host", Code: code, Reason: "the worker needs more RAM"}
	case code == CauseDiskHeadroom || c.Class == "storage_full":
		class := "host"
		if c.Class == "storage_full" {
			class = c.Class
		}
		return &Cause{Operation: c.Operation, Class: class, Code: CauseDiskHeadroom, Reason: "the worker needs more disk space"}
	}
	return nil
}

// ResourceError carries the supervisor's allocation evidence through the
// same error path as a synchronous setup failure. Callers distinguish a
// job's own memory-limit kill from a launcher or installer running out.
func (e Exit) ResourceError() error {
	switch {
	case e.DiskFull || e.Cause != nil && e.Cause.Code == CauseDiskHeadroom:
		return syscall.ENOSPC
	case e.OOM || e.Cause != nil && e.Cause.Code == CauseMemoryHeadroom:
		return syscall.ENOMEM
	case e.Cause != nil && e.Cause.Code == CauseContactLost:
		return &CauseError{Cause: *e.Cause}
	}
	return nil
}

package contract

import (
	"cmp"
	"errors"
	"syscall"
	"time"
)

// ErrLaunchRAM is an allocation refused by local admission before a
// process runs. Installers must preserve it just like a kernel refusal.
var ErrLaunchRAM = &CauseError{Cause: Cause{
	Operation: "launch", Class: "host", Code: CauseMemoryHeadroom,
	DetailCode: "reservation_superseded",
	Reason:     "current RAM readings do not confirm room for the reservation",
}}

// ReservationSuperseded distinguishes a changed sample from an allocation
// failure. Only the former can be retried on the very next reading.
func (c *Cause) ReservationSuperseded() bool {
	return c != nil && c.Code == CauseMemoryHeadroom && c.DetailCode == ErrLaunchRAM.Cause.DetailCode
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
	}
	return nil
}

// DiskRetry waits for fresh volume evidence after an allocation refusal.
// Route admission then checks the reservation against current capacity.
type DiskRetry struct {
	At     time.Time `json:"at"`
	Reason string    `json:"reason"`
}

func (s Sample) DiskRetry(reason string) DiskRetry {
	return DiskRetry{At: cmp.Or(s.DiskAt, s.At), Reason: reason}
}

func (r DiskRetry) Waiting(sample Sample) bool {
	if sample.DiskStale || !cmp.Or(sample.DiskAt, sample.At).After(r.At) {
		return true
	}
	legacy := !sample.HasVolumeLedger()
	for _, volume := range sample.Disk {
		if (volume.StateRoot || volume.CacheRoot || legacy) && volume.RoomBytes > 0 {
			return false
		}
	}
	return true
}

// RAMRetry waits for fresh memory evidence after an allocation refusal.
// Route admission then checks the grant against current usable memory.
type RAMRetry struct {
	At     time.Time `json:"at"`
	Reason string    `json:"reason"`
}

func (s Sample) RAMRetry(reason string) RAMRetry {
	return RAMRetry{At: s.At, Reason: reason}
}

func (r RAMRetry) Waiting(sample Sample) bool {
	if sample.MemoryStale || !sample.At.After(r.At) {
		return true
	}
	for _, pool := range sample.Pools {
		if pool.Name == "ram" && pool.CapacityBytes > 0 {
			return pool.BlocksStart() || pool.Ceiling() == 0 || pool.FreeBytes <= pool.AdmissionReserve()
		}
	}
	return true
}

package probe

import (
	"context"
	"fmt"
	"time"
	"unsafe"

	"golang.org/x/sys/windows"
	"mycelium/v7/contract"
)

var kernel = windows.NewLazySystemDLL("kernel32.dll")
var globalMemoryStatus = kernel.NewProc("GlobalMemoryStatusEx")
var getSystemTimes = kernel.NewProc("GetSystemTimes")

type memoryStatus struct {
	Length, Load                                                                                                    uint32
	TotalPhysical, AvailablePhysical, TotalCommit, AvailableCommit, TotalVirtual, AvailableVirtual, ExtendedVirtual uint64
}

func hostMemory() (contract.Pool, error) {
	m := memoryStatus{Length: uint32(unsafe.Sizeof(memoryStatus{}))}
	r, _, err := globalMemoryStatus.Call(uintptr(unsafe.Pointer(&m)))
	if r == 0 {
		return contract.Pool{}, err
	}
	// Windows Job Objects charge committed bytes. Either physical RAM or the
	// commit budget can run out before the other.
	return contract.Pool{CapacityBytes: m.TotalPhysical, FreeBytes: min(m.AvailablePhysical, m.AvailableCommit)}, nil
}

func totalRAM() (uint64, error) {
	ram, err := hostMemory()
	return ram.CapacityBytes, err
}

func readCPU() (uint64, uint64, error) {
	var idle, privileged, user windows.Filetime
	ok, _, err := getSystemTimes.Call(uintptr(unsafe.Pointer(&idle)), uintptr(unsafe.Pointer(&privileged)), uintptr(unsafe.Pointer(&user)))
	if ok == 0 {
		return 0, 0, err
	}
	ticks := func(t windows.Filetime) uint64 { return uint64(t.HighDateTime)<<32 | uint64(t.LowDateTime) }
	total := ticks(privileged) + ticks(user)
	return total - min(total, ticks(idle)), total, nil
}

func diskBytes() uint64 { return 0 } // not counted

func osVersion() string {
	v := windows.RtlGetVersion()
	return fmt.Sprintf("%d.%d.%d", v.MajorVersion, v.MinorVersion, v.BuildNumber)
}

func chassis() string                                                          { return "desktop" } // the app always enrolls as personal
func containment(string) string                                                { return "job-object" }
func devices(context.Context) ([]contract.Device, error)                       { return nil, nil }
func deviceFree(context.Context, []contract.Device) (map[string]uint64, error) { return nil, nil }

type owner struct {
	idle     time.Duration
	ac, cool bool
}

func ownerSignals() owner { return owner{ac: true, cool: true} }

type pressureReading struct{}

func readStalls() waits                      { return waits{} }
func waitedForCPU() *float64                 { return nil }
func swappedOut() uint64                     { return 0 }
func openPressure() pressureReading          { return pressureReading{} }
func (pressureReading) read(time.Time) bool  { return false }
func allowSleep()                            {}
func sleepNotices() <-chan struct{}          { return nil }
func clocks() (time.Duration, time.Duration) { return 0, 0 }

// Owner process advice uses the Unix process sampler. Windows still reports
// host totals and the Job Object reports each native attempt's memory.
func ownerProcesses(context.Context, []contract.Process) []contract.ProcessMemory {
	return nil
}

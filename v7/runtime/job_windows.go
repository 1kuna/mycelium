package runtime

import (
	"encoding/hex"
	"errors"
	"fmt"
	"math"
	goruntime "runtime"
	"strings"
	"time"
	"unsafe"

	"golang.org/x/sys/windows"
)

const jobPrefix = `Local\Mycelium.Attempt.`

var kernel = windows.NewLazySystemDLL("kernel32.dll")
var openJobObject = kernel.NewProc("OpenJobObjectW")
var isProcessInJob = kernel.NewProc("IsProcessInJob")
var getProcessMemoryInfo = kernel.NewProc("K32GetProcessMemoryInfo")

type jobAccounting struct {
	User, Kernel, PeriodUser, PeriodKernel    int64
	PageFaults, Processes, Active, Terminated uint32
}

type processMemory struct {
	Size, PageFaults                                                                                                      uint32
	PeakWorkingSet, WorkingSet, PeakPagedPool, PagedPool, PeakNonPagedPool, NonPagedPool, Pagefile, PeakPagefile, Private uintptr
}

func newJob(name string, memory uint64, cores float64, background bool) (windows.Handle, error) {
	h, err := windows.CreateJobObject(nil, windows.StringToUTF16Ptr(name))
	if err != nil {
		if h != 0 {
			windows.CloseHandle(h)
		}
		return 0, err
	}
	limits := windows.JOBOBJECT_EXTENDED_LIMIT_INFORMATION{}
	limits.BasicLimitInformation.LimitFlags = windows.JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE
	if memory != 0 {
		limits.BasicLimitInformation.LimitFlags |= windows.JOB_OBJECT_LIMIT_JOB_MEMORY
		limits.JobMemoryLimit = uintptr(memory)
	}
	if background {
		limits.BasicLimitInformation.LimitFlags |= windows.JOB_OBJECT_LIMIT_PRIORITY_CLASS
		limits.BasicLimitInformation.PriorityClass = windows.BELOW_NORMAL_PRIORITY_CLASS
	}
	_, err = windows.SetInformationJobObject(h, windows.JobObjectExtendedLimitInformation, uintptr(unsafe.Pointer(&limits)), uint32(unsafe.Sizeof(limits)))
	if err == nil && cores > 0 {
		// Windows expresses a hard cap as a percentage of the whole host
		// in hundredths. A full machine allocation needs no cap.
		rate := max(1, uint32(math.Ceil(cores*10000/float64(goruntime.NumCPU()))))
		if rate < 10000 {
			cpu := [2]uint32{1 | 4, rate} // ENABLE | HARD_CAP
			_, err = windows.SetInformationJobObject(h, windows.JobObjectCpuRateControlInformation, uintptr(unsafe.Pointer(&cpu)), uint32(unsafe.Sizeof(cpu)))
		}
	}
	if err != nil {
		windows.CloseHandle(h)
		return 0, err
	}
	return h, nil
}

func inspectJob(group string) (windows.Handle, error) {
	id, ok := strings.CutPrefix(group, jobPrefix)
	if !ok || len(id) != 32 {
		return 0, errors.New("invalid Windows Job Object identity")
	}
	if _, err := hex.DecodeString(id); err != nil {
		return 0, errors.New("invalid Windows Job Object identity")
	}
	const query = 4
	h, _, err := openJobObject.Call(query, 0, uintptr(unsafe.Pointer(windows.StringToUTF16Ptr(group))))
	if h == 0 {
		if errors.Is(err, windows.ERROR_FILE_NOT_FOUND) {
			return 0, nil
		}
		return 0, err
	}
	return windows.Handle(h), nil
}

func jobStats(h windows.Handle) (jobAccounting, error) {
	var info jobAccounting
	err := windows.QueryInformationJobObject(h, windows.JobObjectBasicAccountingInformation,
		uintptr(unsafe.Pointer(&info)), uint32(unsafe.Sizeof(info)), nil)
	return info, err
}

func jobPeak(h windows.Handle) uint64 {
	var usage windows.JOBOBJECT_EXTENDED_LIMIT_INFORMATION
	if windows.QueryInformationJobObject(h, windows.JobObjectExtendedLimitInformation,
		uintptr(unsafe.Pointer(&usage)), uint32(unsafe.Sizeof(usage)), nil) != nil {
		return 0
	}
	return uint64(usage.PeakJobMemoryUsed)
}

func jobPrivateBytes(h windows.Handle, active uint32) (uint64, error) {
	for n := max(4, int(active)); ; n *= 2 {
		if n > 65536 {
			return 0, errors.New("Windows Job Object process list is too large")
		}
		// The two DWORD counts occupy the first pointer-sized slot on amd64.
		data := make([]uintptr, n+1)
		err := windows.QueryInformationJobObject(h, windows.JobObjectBasicProcessIdList,
			uintptr(unsafe.Pointer(&data[0])), uint32(len(data)*8), nil)
		if errors.Is(err, windows.ERROR_MORE_DATA) {
			continue
		}
		if err != nil {
			return 0, err
		}
		count := int(data[0] >> 32)
		var total uint64
		for _, pid := range data[1 : 1+count] {
			handle, err := windows.OpenProcess(windows.PROCESS_QUERY_LIMITED_INFORMATION, false, uint32(pid))
			if errors.Is(err, windows.ERROR_INVALID_PARAMETER) {
				continue // exited after the process list was read
			}
			if err != nil {
				return 0, err
			}
			ram, err := memberPrivateBytes(handle, h)
			windows.CloseHandle(handle)
			if err != nil {
				return 0, err
			}
			total += ram
		}
		return total, nil
	}
}

func memberPrivateBytes(process, job windows.Handle) (uint64, error) {
	var belongs int32
	ok, _, err := isProcessInJob.Call(uintptr(process), uintptr(job), uintptr(unsafe.Pointer(&belongs)))
	if ok == 0 {
		return 0, err
	}
	if belongs == 0 {
		return 0, nil // a reused PID belongs to another tree
	}
	info := processMemory{Size: uint32(unsafe.Sizeof(processMemory{}))}
	ok, _, err = getProcessMemoryInfo.Call(uintptr(process), uintptr(unsafe.Pointer(&info)), uintptr(info.Size))
	if ok == 0 {
		return 0, err
	}
	return uint64(info.Private), nil
}

// A terminated process may still be accounted to its job while Windows
// completes I/O cancellation. Release is proven by ActiveProcesses == 0.
func waitJobEmpty(h windows.Handle) {
	for {
		if a, err := jobStats(h); err == nil && a.Active == 0 {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func terminateJob(h windows.Handle) error {
	if h == 0 {
		return nil
	}
	if a, err := jobStats(h); err == nil && a.Active == 0 {
		return nil
	}
	if err := windows.TerminateJobObject(h, 1); err != nil {
		return fmt.Errorf("terminate Windows Job Object: %w", err)
	}
	return nil
}

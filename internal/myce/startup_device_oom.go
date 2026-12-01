package myce

import (
	"io"
	"os"
	"strings"
	"syscall"
	"time"
)

const (
	startupDeviceOOM = "startup_device_oom"
	cudaStartupOOM   = "cuda_startup_oom_log"
	xpuStartupOOM    = "xpu_startup_oom_log"
)

func startupDeviceOOMDriver(c *RuntimeCause) string {
	if c == nil || c.Operation != "command" || c.Class != startupDeviceOOM {
		return ""
	}
	switch c.Predicate {
	case cudaStartupOOM:
		return "CUDA"
	case xpuStartupOOM:
		return "XPU"
	}
	return ""
}

func startupDeviceBackend(w Worker, j Job) string {
	if j.Spec.Needs.cpuOnly() {
		return "cpu"
	}
	return localJobMachine(w, j).GPU
}

func startupLogOffset(output *os.File, backend string) int64 {
	if (backend == "cuda" || backend == "xpu") && output.Name() != os.DevNull {
		if info, err := output.Stat(); err == nil {
			return info.Size()
		}
	}
	return -1
}

// Read at most the first replay record of this launch. Only fixed evidence
// codes cross the worker boundary. A short-lived failed process bounds the
// age of an unstructured log, and a named initializer can identify startup
// directly even if a wrapper took longer to report the failure.
func startupDeviceOOMLog(output *os.File, offset int64, backend string, started time.Time, exit *memberExit) string {
	if offset < 0 || started.IsZero() || exit == nil || exit.Status == 0 || exit.ObservedAt.Before(started) {
		return ""
	}
	f, err := os.OpenFile(output.Name(), os.O_RDONLY|syscall.O_NOFOLLOW|syscall.O_NONBLOCK, 0)
	if err != nil {
		return ""
	}
	defer f.Close()
	info, err := f.Stat()
	written, writeErr := output.Stat()
	if err != nil || writeErr != nil || !info.Mode().IsRegular() || !os.SameFile(info, written) {
		return ""
	}
	raw, err := io.ReadAll(io.NewSectionReader(f, offset, logReplayRecordSize))
	if err != nil {
		return ""
	}
	if info.Size()-offset > int64(len(raw)) {
		// Ignore a partial line at the read boundary.
		raw = raw[:strings.LastIndexByte(string(raw), '\n')+1]
	}
	return startupDeviceOOMPredicate(string(raw), backend, exit.ObservedAt.Sub(started) <= ProductionStartTimeout)
}

func startupDeviceOOMPredicate(log, backend string, duringStartup bool) string {
	log = strings.ToLower(log)
	switch backend {
	case "cuda":
		previousOOM := false
		for line := range strings.SplitSeq(log, "\n") {
			if previousOOM && strings.Contains(line, "in function ggml_cuda_init at ") {
				return cudaStartupOOM
			}
			previousOOM = strings.Contains(line, "cuda error: out of memory")
			if duringStartup && previousOOM {
				return cudaStartupOOM
			}
		}
		if duringStartup && (strings.Contains(log, "cuda out of memory") || strings.Contains(log, "cuda_error_out_of_memory") || strings.Contains(log, "cudaerrormemoryallocation")) {
			return cudaStartupOOM
		}
	case "xpu":
		if duringStartup && (strings.Contains(log, "xpu out of memory") || strings.Contains(log, "ze_result_error_out_of_device_memory") || strings.Contains(log, "ur_result_error_out_of_device_memory")) {
			return xpuStartupOOM
		}
	}
	return ""
}

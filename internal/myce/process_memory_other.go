//go:build !darwin

package myce

import (
	"syscall"
	"time"
)

// The cgroup sampler has its own cadence; this paces learned-guard windows.
const processMemorySamplePeriod = time.Second

// Linux attempts use cgroup accounting; other hosts have no sampler.
func localProcessMemory() *processMemoryProbe { return nil }

func darwinAvailableRAM() (float64, uint64, bool) { return 0, 0, false }

// Linux and the BSDs report ru_maxrss in KiB.
func rusageMaxRSSBytes(ru *syscall.Rusage) float64 { return float64(ru.Maxrss) * 1024 }

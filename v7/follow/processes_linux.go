package follow

import (
	"bytes"
	"os"
	"path/filepath"
	"strconv"
)

// Process is what one uses, and which one started it.
type Process struct {
	Up    int
	RAM   uint64
	CPU   float64
	State byte // as /proc has it: 'T' stands still
	Lost  bool // processes it started have ended
}

// Processes is everything that runs on this machine.
func Processes() map[int]Process {
	out := map[int]Process{}
	all, _ := filepath.Glob("/proc/[0-9]*/stat")
	for _, at := range all {
		b, err := os.ReadFile(at)
		if err != nil {
			continue // it has just ended
		}
		pid, _ := strconv.Atoi(filepath.Base(filepath.Dir(at)))
		f := bytes.Fields(b[bytes.LastIndexByte(b, ')')+1:]) // from field 3 on
		if len(f) < 22 {
			continue
		}
		n := func(i int) uint64 { v, _ := strconv.ParseUint(string(f[i-3]), 10, 64); return v }
		out[pid] = Process{Up: int(n(4)), CPU: float64(n(14)+n(15)) / 100, RAM: n(24) * uint64(os.Getpagesize()), State: f[0][0], Lost: n(11)+n(13) > 0}
	}
	return out
}

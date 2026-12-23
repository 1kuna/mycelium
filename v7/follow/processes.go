//go:build !windows

package follow

import (
	"os"
	"os/exec"
	"strconv"
	"strings"
)

// Process is what one uses, and which one started it.
type Process struct {
	Up   int
	RAM  uint64
	CPU  float64
	Card uint64 // memory of an NVIDIA GPU
}

// Processes is everything that runs on this machine.
func Processes() map[int]Process {
	out := map[int]Process{}
	b, _ := exec.Command("ps", "-A", "-o", "pid=,ppid=,rss=,time=").Output()
	for l := range strings.Lines(string(b)) {
		f := strings.Fields(l)
		if len(f) != 4 {
			continue
		}
		pid, _ := strconv.Atoi(f[0])
		up, _ := strconv.Atoi(f[1])
		kb, _ := strconv.ParseUint(f[2], 10, 64)
		days, rest, ok := strings.Cut(f[3], "-")
		if !ok {
			days, rest = "0", f[3]
		}
		s := 0.0
		for _, x := range strings.Split(rest, ":") {
			v, _ := strconv.ParseFloat(x, 64)
			s = s*60 + v
		}
		d, _ := strconv.ParseFloat(days, 64)
		out[pid] = Process{Up: up, RAM: kb << 10, CPU: s + d*86400}
	}
	if _, err := os.Stat("/dev/nvidiactl"); err == nil {
		b, _ := exec.Command("nvidia-smi", "--query-compute-apps=pid,used_memory", "--format=csv,noheader,nounits").Output()
		for l := range strings.Lines(string(b)) {
			id, mib, _ := strings.Cut(strings.TrimSpace(l), ", ")
			pid, _ := strconv.Atoi(id)
			n, _ := strconv.ParseUint(mib, 10, 64)
			if p, ok := out[pid]; ok {
				p.Card += n << 20
				out[pid] = p
			}
		}
	}
	return out
}

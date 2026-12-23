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
	out := processes()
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

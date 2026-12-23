package follow

import (
	"os/exec"
	"strconv"
	"strings"
)

func processes() map[int]Process {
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
	return out
}

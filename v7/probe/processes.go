package probe

import (
	"bufio"
	"bytes"
	"cmp"
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"unicode"

	"mycelium/v7/contract"
	"mycelium/v7/runtime"
)

// Read only the worker user's process names and resident memory. PIDs and
// parent IDs are used locally to exclude Mycelium's own processes.
func ownerProcesses(ctx context.Context, attempts []contract.Process) []contract.ProcessMemory {
	excluded, ok := runtime.ManagedPIDs(attempts)
	if !ok {
		return nil
	}
	excluded[os.Getpid()] = true
	raw, err := exec.CommandContext(ctx, "/bin/ps", "-x", "-o", "pid=,ppid=,rss=,comm=").Output()
	if err != nil {
		return nil
	}
	return topProcesses(raw, excluded)
}

func topProcesses(raw []byte, excluded map[int]bool) []contract.ProcessMemory {
	type process struct {
		pid, parent int
		memory      contract.ProcessMemory
	}
	var rows []process
	scan := bufio.NewScanner(bytes.NewReader(raw))
	for scan.Scan() {
		var values [3]int
		rest := strings.TrimSpace(scan.Text())
		for i := range values {
			var field string
			field, rest, _ = strings.Cut(rest, " ")
			values[i], _ = strconv.Atoi(field)
			rest = strings.TrimSpace(rest)
		}
		name := filepath.Base(rest)
		if values[0] <= 0 || values[2] <= 0 || rest == "" || strings.ContainsFunc(name, unicode.IsControl) {
			continue
		}
		if name == "myce" || name == "ps" {
			excluded[values[0]] = true
		}
		rows = append(rows, process{values[0], values[1], contract.ProcessMemory{Name: name, Bytes: uint64(values[2]) * 1024}})
	}
	// Include descendants of the worker and known attempt leaders even if
	// they were created after the runtime reported its managed PIDs.
	for changed := true; changed; {
		changed = false
		for _, row := range rows {
			if !excluded[row.pid] && excluded[row.parent] {
				excluded[row.pid], changed = true, true
			}
		}
	}
	var out []contract.ProcessMemory
	for _, row := range rows {
		if !excluded[row.pid] {
			out = append(out, row.memory)
		}
	}
	slices.SortFunc(out, func(a, b contract.ProcessMemory) int {
		return cmp.Or(cmp.Compare(b.Bytes, a.Bytes), cmp.Compare(a.Name, b.Name))
	})
	return out[:min(5, len(out))]
}

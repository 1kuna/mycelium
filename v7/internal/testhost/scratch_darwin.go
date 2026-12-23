package testhost

import (
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"time"
)

var detach = []string{"/usr/bin/hdiutil", "detach", "-quiet"}

// sweepBuilds removes build folders a killed go command left behind. Go does
// not lock them, but each belongs to a go process at least as old as it is.
func sweepBuilds(temp string) {
	folders, _ := filepath.Glob(filepath.Join(temp, "go-build[0-9]*"))
	if len(folders) == 0 {
		return
	}
	modified := make(map[string]time.Time)
	for _, folder := range folders {
		if info, err := os.Lstat(folder); err == nil && info.IsDir() {
			modified[folder] = info.ModTime()
		}
	}
	listing := exec.Command("/bin/ps", "-axo", "lstart=,comm=")
	listing.Env = append(os.Environ(), "LC_ALL=C")
	out, err := listing.Output()
	if err != nil {
		return
	}
	oldest := time.Now()
	for line := range strings.Lines(string(out)) {
		fields := strings.Fields(line)
		if len(fields) < 6 || filepath.Base(strings.Join(fields[5:], " ")) != "go" {
			continue
		}
		started, err := time.ParseInLocation("Mon Jan 2 15:04:05 2006", strings.Join(fields[:5], " "), time.Local)
		if err != nil {
			return
		}
		if started.Before(oldest) {
			oldest = started
		}
	}
	for folder, at := range modified {
		if at.Before(oldest) {
			os.RemoveAll(folder)
		}
	}
}

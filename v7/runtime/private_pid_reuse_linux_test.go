//go:build pidreuse

package runtime

import (
	"errors"
	"fmt"
	"os"
	"os/exec"
	"slices"
	"strconv"
	"syscall"
	"testing"
	"time"

	"golang.org/x/sys/unix"
)

// Run with unshare --user --map-root-user --pid --fork --mount-proc.
// The namespace itself cleans up even the orphan if the test fails.
func TestPrivateNamespacePIDReuse(t *testing.T) {
	mountedPID, err := os.Readlink("/proc/self")
	if os.Getpid() != 1 || err != nil || mountedPID != "1" {
		t.Fatal("refusing to set the next PID outside the private test namespace")
	}
	if sid, err := unix.Getsid(0); err != nil {
		t.Fatal(err)
	} else if sid != 1 {
		if _, err := unix.Setsid(); err != nil {
			t.Fatal(err)
		}
	}
	original := exec.Command("/bin/sh", "-c", "setsid /bin/sleep 30 & echo $!; wait")
	original.SysProcAttr = &syscall.SysProcAttr{Setsid: true}
	out, err := original.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := original.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = original.Process.Kill(); _ = original.Wait() })
	pid := original.Process.Pid
	var child int
	if _, err := fmt.Fscan(out, &child); err != nil {
		t.Fatal(err)
	}
	var stale procInfo
	waitFor(t, "child leaves its original session", func() bool {
		table, err := procTable()
		if err != nil {
			t.Fatal(err)
		}
		for _, p := range table {
			if p.pid == child && p.ppid == pid && p.sid == child {
				stale = p
				return true
			}
		}
		return false
	})
	originalBirth, err := birthOf(pid)
	if err != nil {
		t.Fatal(err)
	}
	if err := original.Process.Kill(); err != nil {
		t.Fatal(err)
	}
	_ = original.Wait()
	time.Sleep(processCensusRetry)
	if err := os.WriteFile("/proc/sys/kernel/ns_last_pid", []byte(strconv.Itoa(pid-1)), 0600); err != nil {
		t.Fatal(err)
	}
	replacement := exec.Command("/bin/sleep", "30")
	if err := replacement.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = replacement.Process.Kill(); _ = replacement.Wait() })
	if replacement.Process.Pid != pid {
		t.Fatalf("kernel allocated PID %d, want reuse of %d", replacement.Process.Pid, pid)
	}
	if use, err := sessionUsage(pid, originalBirth); !errors.Is(err, syscall.ESRCH) || use.ram != 0 {
		t.Fatalf("read a replacement process: %+v, %v", use, err)
	}
	if err := signalProcess(pid, originalBirth, syscall.SIGKILL); err != nil {
		t.Fatal(err)
	}
	newBirth, err := birthOf(pid)
	if err != nil || newBirth == originalBirth {
		t.Fatalf("replacement PID %d: new birth %s, old birth %s, error %v", pid, newBirth, originalBirth, err)
	}
	table, err := procTable()
	if err != nil {
		t.Fatal(err)
	}
	g := newSessionGroup(1, nil)
	g.birth, err = birthOf(1)
	if err != nil {
		t.Fatal(err)
	}
	// Replay the old child row followed by the new parent row, the two
	// observations a census straddling PID reuse could have made.
	census := []procInfo{stale}
	for _, p := range table {
		if p.pid == 1 || p.pid == pid {
			p.recent = p.pid == pid
			census = append(census, p)
		}
	}
	pids, err := g.matchMembers(census, sameProcess, false)
	if !errors.Is(err, errUnprovenMember) || slices.Contains(pids, child) {
		t.Fatalf("mixed-generation census accepted unrelated child %d: %v, %v", child, pids, err)
	}
}

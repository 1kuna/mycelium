package runtime

import (
	"bufio"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"syscall"
	"testing"
)

func TestDarwinUtilitySupervisor(t *testing.T) {
	for _, test := range []struct {
		name, service, tool string
		clamped, signal     bool
	}{
		{"managed exit code", "local.mycelium.worker", "/usr/sbin/taskpolicy", true, false},
		{"managed signal", "local.mycelium.worker", "/usr/sbin/taskpolicy", true, true},
		{"missing tool", "local.mycelium.worker", filepath.Join(t.TempDir(), "missing"), false, false},
		{"manual worker", "", "/usr/sbin/taskpolicy", false, false},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Setenv("XPC_SERVICE_NAME", test.service)
			cmd := exec.Command("/bin/bash", "-c", `
				test -z "${XPC_SERVICE_NAME:-}" || exit 1
				trap 'exit 23' TERM
				printf '%s\n' "$$"
				# Darwin's Bash can leave a TERM trap pending if the signal
				# arrives as read starts. Keep the signal case out of read.
				if [ "$1" = true ]; then
					while :; do /bin/sleep 0.01; done
				fi
				read -r code
				exit "$code"
			`, "utility-supervisor", strconv.FormatBool(test.signal))
			cmd.Env = []string{}
			cmd.SysProcAttr = &syscall.SysProcAttr{Setsid: true}
			clampJobSupervisor(cmd, test.tool)
			if got := cmd.Path == test.tool; got != test.clamped {
				t.Fatalf("clamped = %v, want %v", got, test.clamped)
			}
			out, hold, receipt, diagnostics, err := startSupervisorCommand(cmd, nil, nil, os.Pipe)
			if err != nil {
				t.Fatal(err)
			}
			defer out.Close()
			defer hold.Close()
			defer receipt.Close()
			defer diagnostics.Close()
			defer func() {
				if cmd.ProcessState == nil {
					cmd.Process.Kill()
					cmd.Wait()
				}
			}()
			pid, err := bufio.NewReader(out).ReadString('\n')
			if err != nil || pid != strconv.Itoa(cmd.Process.Pid)+"\n" {
				t.Fatalf("supervisor PID %q, want %d: %v", pid, cmd.Process.Pid, err)
			}
			want := 17
			if test.signal {
				want = 23
				if err := cmd.Process.Signal(syscall.SIGTERM); err != nil {
					t.Fatal(err)
				}
			} else if _, err := fmt.Fprintln(hold, want); err != nil {
				t.Fatal(err)
			}
			if err := cmd.Wait(); err == nil || cmd.ProcessState.ExitCode() != want {
				t.Fatalf("supervisor exit = %v, want status %d", err, want)
			}
		})
	}
}

func TestDarwinSessionCensusRetainsUnreadableProcess(t *testing.T) {
	for _, failed := range []string{"birth", "session"} {
		t.Run(failed, func(t *testing.T) {
			const child = 42
			table := scanDarwinProcesses([]int{child},
				func(int) (bsdShortInfo, error) { return bsdShortInfo{PID: child}, nil },
				func(int) (uniqueInfo, error) {
					if failed == "birth" {
						return uniqueInfo{}, syscall.EIO
					}
					return uniqueInfo{Unique: 3}, nil
				},
				func(int) (int, error) { return 0, syscall.EIO },
			)
			g := newSessionGroup(41, nil)
			g.birth = "2"
			pids, err := g.matchMembers(table, func(int, string) (bool, error) { return true, nil }, nil)
			if err != nil || len(pids) != 0 || g.unsure != 1 {
				t.Fatalf("unreadable process must keep custody unresolved: pids=%v unsure=%d err=%v", pids, g.unsure, err)
			}
		})
	}
}

func TestDarwinUnreadableUnrelatedProcessDoesNotHoldEverySession(t *testing.T) {
	const leader, other = 41, 42
	for _, tc := range []struct {
		name               string
		sid, parent        int
		marked, sure, seen bool
		wantUnsure         int
	}{
		{name: "unrelated", sid: other, parent: 1, sure: true},
		{name: "same session", sid: leader, parent: 1, sure: true, wantUnsure: 1},
		{name: "child", sid: other, parent: leader, sure: true, wantUnsure: 1},
		{name: "uncertain session", parent: 1, sure: true, wantUnsure: 1},
		{name: "escaped from attempt", sid: other, parent: 1, marked: true, sure: true, wantUnsure: 1},
		{name: "unreadable mark", sid: other, parent: 1, wantUnsure: 1},
		{name: "previously seen", sid: other, parent: 1, sure: true, seen: true, wantUnsure: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			table := scanDarwinProcesses([]int{other},
				func(pid int) (bsdShortInfo, error) {
					return bsdShortInfo{PID: uint32(pid), PPID: uint32(tc.parent)}, nil
				},
				func(int) (uniqueInfo, error) { return uniqueInfo{}, syscall.EPERM },
				func(int) (int, error) { return tc.sid, nil },
			)
			g := newSessionGroup(leader, func(int) (bool, bool) { return tc.marked, tc.sure })
			g.birth = "2"
			if tc.seen {
				g.known[other] = "3"
			}
			for range 4 {
				pids, err := g.matchMembers(table, func(int, string) (bool, error) { return true, nil }, nil)
				if err != nil || len(pids) != 0 || g.unsure != tc.wantUnsure {
					t.Fatalf("pids = %v, unresolved = %d, err = %v, want unresolved = %d", pids, g.unsure, err, tc.wantUnsure)
				}
			}
		})
	}
}

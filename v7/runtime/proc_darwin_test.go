package runtime

import (
	"syscall"
	"testing"
)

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
			pids, err := g.matchMembers(table, func(int, string) (bool, error) { return true, nil }, false)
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
				pids, err := g.matchMembers(table, func(int, string) (bool, error) { return true, nil }, false)
				if err != nil || len(pids) != 0 || g.unsure != tc.wantUnsure {
					t.Fatalf("pids = %v, unresolved = %d, err = %v, want unresolved = %d", pids, g.unsure, err, tc.wantUnsure)
				}
			}
		})
	}
}

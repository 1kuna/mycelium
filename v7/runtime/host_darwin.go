package runtime

import (
	"fmt"

	"golang.org/x/sys/unix"
	"os"
	"strconv"
	"strings"
	"syscall"

	"mycelium/v7/contract"
)

const sandboxExec = "/usr/bin/sandbox-exec"

// darwinHost groups attempts by session and confines them with Seatbelt.
// macOS has no kernel memory containment: the RAM pool is uncontained and
// the opt-in cap is enforced from readings.
type darwinHost struct{}

func newHost(Config) (host, error) {
	if _, err := os.Stat(sandboxExec); err != nil {
		return nil, fmt.Errorf("runtime: Seatbelt unavailable: %w", err)
	}
	return darwinHost{}, nil
}

// WorkerSlice: macOS has no cgroups.
func WorkerSlice(string) string { return "" }

func detectSandboxes() []string {
	if _, err := os.Stat(sandboxExec); err != nil {
		return nil
	}
	return []string{"seatbelt"}
}

func (darwinHost) admit(p *plan) error {
	p.Policy.Enforcer, p.Policy.Tool = "seatbelt", sandboxExec
	if p.Policy.Sandbox {
		home, err := os.UserHomeDir()
		if err != nil {
			return fmt.Errorf("runtime: the home folder Seatbelt protects: %w", err)
		}
		p.Policy.Home = canonical(home)
	}
	return nil
}

func (darwinHost) renumbers(bool) bool { return false }
func (darwinHost) devices(*plan, []int) (map[string]uint64, error) {
	return nil, nil // unified: phys_footprint already counts Metal memory
}

func (darwinHost) newGroup(p *plan) (group, *syscall.SysProcAttr, error) {
	return newSessionGroup(0, trackPath(p.Dirs.Root)), &syscall.SysProcAttr{Setsid: true}, nil
}

func (darwinHost) openGroup(c contract.Custody, p *plan) (group, error) {
	sid, ok := strings.CutPrefix(c.Group, "session:")
	n, err := strconv.Atoi(sid)
	if !ok || err != nil || n != c.Leader {
		return nil, fmt.Errorf("runtime: custody group %q is not this attempt's session", c.Group)
	}
	return newSessionGroup(n, trackPath(c.Dirs.Root)), nil
}

func systemRoots(bool) []string { return nil } // Seatbelt starts from allow-default

// confineArgv wraps the launcher in Seatbelt. The profile survives fork and
// exec and applies to same-user processes.
func confineArgv(p *plan, launcher []string) ([]string, error) {
	return append([]string{p.Policy.Tool, "-p", seatbeltProfile(p.Policy)}, launcher...), nil
}

// seatbeltProfile renders the policy. Plain commands keep the default allow
// and lose only the hidden paths. Sandboxed work also loses writes outside
// its folders in the system and user roots, reads of user data it was not
// granted, signals outside its sandbox, Unix sockets, and the network except
// its own loopback sidecar ports unless it needs the network.
func seatbeltProfile(pol policy) string {
	var b strings.Builder
	b.WriteString("(version 1)\n(allow default)\n")
	any := func(op string, paths []string) string {
		var s strings.Builder
		s.WriteString("(require-any")
		for _, p := range paths {
			fmt.Fprintf(&s, " (%s %s)", op, strconv.Quote(p))
		}
		s.WriteString(")")
		return s.String()
	}
	if pol.Sandbox {
		home := pol.Home
		granted := append(append([]string{}, pol.Write...), pol.Read...)
		protected := []string{home, "/Users", "/Volumes", "/System", "/Library", "/Applications", "/usr", "/bin", "/sbin", "/opt", "/private/etc"}
		fmt.Fprintf(&b, "(deny file-write* (require-all %s (require-not %s)))\n", any("subpath", protected), any("subpath", pol.Write))
		fmt.Fprintf(&b, "(deny file-read-data (require-all %s (require-not %s)))\n", any("subpath", []string{home, "/Users", "/Volumes"}), any("subpath", granted))
		b.WriteString("(deny signal (require-not (target same-sandbox)))\n")
		b.WriteString("(deny network-outbound (remote unix-socket))\n")
		if !pol.Network {
			var ports []string
			for _, p := range pol.Ports {
				ports = append(ports, "localhost:"+strconv.Itoa(p))
			}
			if len(ports) == 0 {
				b.WriteString("(deny network*)\n")
			} else {
				fmt.Fprintf(&b, "(deny network-outbound (require-not %s))\n", any("remote tcp", ports))
				fmt.Fprintf(&b, "(deny network-inbound (require-not %s))\n", any("local tcp", ports))
				fmt.Fprintf(&b, "(deny network-bind (require-not %s))\n", any("local tcp", ports))
			}
		}
	}
	for _, h := range pol.Hide {
		fmt.Fprintf(&b, "(deny file-read* file-write* (subpath %s))\n", strconv.Quote(h))
	}
	return b.String()
}

// track starts, in the supervisor before the launcher, a tracker for the
// attempt's life. macOS has no subreaper, so an orphan that left the session
// would be lost to a later scan. The tracker watches every member for forks
// and rescans on each, so a child is recorded while it is still a descendant.
func track(p *plan) { go trackForks(p) }

func trackForks(p *plan) {
	g := newSessionGroup(os.Getpid(), "")
	kq, err := unix.Kqueue()
	if err != nil {
		return
	}
	watched := map[int]bool{}
	events := make([]unix.Kevent_t, 64)
	last := ""
	for {
		// Rescan until a pass watches nothing new: a member that forked
		// before it was watched is caught while its child is a descendant.
		for fresh := true; fresh; {
			fresh = false
			g.mu.Lock()
			pids, err := g.scan()
			rec := g.record()
			g.mu.Unlock()
			if err != nil {
				break
			}
			for _, pid := range pids {
				if !watched[pid] {
					ev := unix.Kevent_t{Ident: uint64(pid), Filter: unix.EVFILT_PROC, Flags: unix.EV_ADD | unix.EV_CLEAR, Fflags: unix.NOTE_FORK | unix.NOTE_EXIT}
					if _, err := unix.Kevent(kq, []unix.Kevent_t{ev}, nil, nil); err == nil {
						watched[pid], fresh = true, true
					}
				}
			}
			if rec != last {
				writeFileAtomic(trackPath(p.Dirs.Root), []byte(rec))
				last = rec
			}
		}
		n, err := unix.Kevent(kq, nil, events, nil)
		for _, ev := range events[:max(n, 0)] {
			if ev.Fflags&unix.NOTE_EXIT != 0 {
				delete(watched, int(ev.Ident))
			}
		}
		if err != nil && err != syscall.EINTR {
			return
		}
	}
}

// confine is the Linux Landlock path; Seatbelt confines through sandbox-exec.
func confine(string, []string) error { return fmt.Errorf("runtime: no Landlock confiner on macOS") }

func ownCgroup() (string, error) { return "", nil } // no cgroups on macOS

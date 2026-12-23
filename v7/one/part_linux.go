package one

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"syscall"

	"mycelium/v7/body"
)

// quiet is the program of the command that has only computed so far: all of
// it, or the one program that everything above it waits for, as uv waits for
// the Python it has made ready. It is 0 when there is none.
func quiet(root int) int {
	if untouched(root) {
		return root
	}
	kids := map[int][]int{}
	for p, x := range family(root) {
		kids[x.Up] = append(kids[x.Up], p)
	}
	if len(kids[os.Getpid()]) != 1 {
		return 0 // something was left behind
	}
	for up := root; len(kids[up]) == 1; {
		p := kids[up][0]
		if apart(p, up) && untouched(p) {
			return p
		}
		up = p
	}
	return 0
}

// apart says that nothing but its end ties p to the program that started it:
// it has this one's input and output, and no other file of the one above.
func apart(p, up int) bool {
	at := func(p int, name string) string {
		to, _ := os.Readlink(fmt.Sprintf("/proc/%d/%s", p, name))
		return to
	}
	fds, err := os.ReadDir(fmt.Sprintf("/proc/%d/fd", p))
	if err != nil || at(p, "cwd") == "" || at(p, "cwd") != at(up, "cwd") {
		return false
	}
	for fd := range 3 {
		if name := fmt.Sprint("fd/", fd); at(p, name) != at(os.Getpid(), name) {
			return false
		}
	}
	for _, fd := range fds {
		if name := "fd/" + fd.Name(); !slices.Contains([]string{"0", "1", "2"}, fd.Name()) && at(p, name) == at(up, name) {
			return false
		}
	}
	return true
}

// started is the command that p was started as, given what it shares with all.
func started(p int, all body.Child) (body.Child, bool) {
	at := fmt.Sprintf("/proc/%d/", p)
	line, err1 := os.ReadFile(at + "cmdline")
	env, err2 := os.ReadFile(at + "environ")
	cwd, err3 := os.Readlink(at + "cwd")
	status, err4 := os.ReadFile(at + "status")
	split := func(b []byte) []string { return strings.Split(strings.TrimSuffix(string(b), "\x00"), "\x00") }
	c := all
	c.Argv, c.Env, c.Cwd, c.Umask = split(line), split(env), cwd, field(status, "Umask:", 8)
	// One that names itself anew writes over these.
	if err1 != nil || err2 != nil || err3 != nil || err4 != nil || !bytes.HasSuffix(line, []byte{0}) || c.Argv[len(c.Argv)-1] == "" || !slices.Contains(c.Env, inside+"=1") {
		return c, false
	}
	// A program may look at the name it was started by, so a link stays one.
	is, err := os.Stat(at + "exe")
	for _, name := range []string{calledAs(p), c.Argv[0]} {
		if !strings.Contains(name, "/") {
			continue
		}
		if !filepath.IsAbs(name) {
			name = filepath.Join(cwd, name)
		}
		if st, serr := os.Stat(name); err == nil && serr == nil && os.SameFile(is, st) {
			c.Path = name
			return c, true
		}
	}
	return c, false
}

const atExecfn = 31

// calledAs is the path p was started by.
func calledAs(p int) string {
	b, _ := os.ReadFile(fmt.Sprintf("/proc/%d/auxv", p))
	for ; len(b) >= 16; b = b[16:] {
		if binary.LittleEndian.Uint64(b) == atExecfn {
			return str(p, binary.LittleEndian.Uint64(b[8:]))
		}
	}
	return ""
}

// seize takes hold of a program that stands still, and says how to let go of
// it: to go on, or to end well at once as far as whoever started it can tell.
func seize(p int) (let func(end bool), ok bool) {
	ready, how, done := make(chan bool), make(chan bool), make(chan struct{})
	go func() { // only the thread that took it may let it go
		runtime.LockOSThread()
		defer runtime.UnlockOSThread()
		defer close(done)
		if syscall.PtraceAttach(p) != nil {
			ready <- false
			return
		}
		var ws syscall.WaitStatus
		_, err := syscall.Wait4(p, &ws, syscall.WALL, nil)
		r, rerr := getregs(p)
		at, was := r.pc()&^15, make([]byte, len(standInCode))
		good := err == nil && ws.Stopped() && rerr == nil && peek(p, at, was) == len(was)
		if good {
			_, err = syscall.PtracePokeData(p, uintptr(at), standInCode)
			good = err == nil
		}
		if ready <- good; good {
			if <-how {
				r.call(at, nrExitGroup, 0, 0, 0)
				_ = r.set(p)
			} else {
				_, _ = syscall.PtracePokeData(p, uintptr(at), was)
			}
		}
		_ = syscall.Kill(p, syscall.SIGCONT)
		_ = syscall.PtraceDetach(p)
	}()
	if !<-ready {
		return nil, false
	}
	return func(end bool) { how <- end; <-done }, true
}

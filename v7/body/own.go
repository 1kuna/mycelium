package body

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"time"
)

// Share is one of this machine's folders that a guest sees as its own.
type Share struct {
	Path     string
	ReadOnly bool
}

// Own is a guest that belongs to one job and ends with the process that
// started it.
type Own struct{ g guest }

type guest interface {
	dial(port uint32) (*os.File, error)
	wait()
	close()
	pause(on bool) error
	yield(on bool) error
	memory() uint64
}

// port is where a guest's program answers.
const port = 5001

// Kernel is the guest kernel's name in the folder guests start from.
const Kernel = "kernel-" + runtime.GOARCH

// Freezer is the archive beside it with what freezes a job (deploy/guest-freezer.sh).
const Freezer = "criu.cpio"

// Firecracker starts guests on Linux. It has no folders to share and, without
// the owner's help, no network, so a guest there gets its files over its socket.
const Firecracker = "firecracker"

// options hide from guests what only some machines' processors have and a
// program could not do without once it had found it.
const options = "id_aa64isar1.bf16=1 arm64.nopauth arm64.nosve arm64.nosme arm64.nomte random.trust_cpu=on"

// Machine is what a guest gets of the machine it runs on.
type Machine struct {
	CPUs    int
	Memory  uint64
	Shares  []Share
	Disk    string // the file behind its /dev/vda, for this one life
	Network bool   // it reaches what this machine does
}

// Boot starts a guest from the kernel in dir. program becomes all there is in it.
func Boot(dir string, program []byte, m Machine) (*Own, error) {
	sum := sha256.Sum256(program)
	id := hex.EncodeToString(sum[:])
	freezer, err := os.ReadFile(filepath.Join(dir, Freezer))
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return nil, err
	}
	sum = sha256.Sum256(freezer)
	initrd := filepath.Join(dir, id+"-"+hex.EncodeToString(sum[:4])+".initrd")
	if st, err := os.Stat(initrd); err != nil || st.Size() != int64(len(cpio("init", nil))+(len(program)+3)&^3+len(freezer)) {
		if err := saveInit(initrd, program, freezer); err != nil {
			return nil, err
		}
	}
	r, console, err := os.Pipe()
	if err != nil {
		return nil, err
	}
	last := make(chan string, 1)
	go func() { // what the kernel says matters only when it fails
		defer r.Close()
		var tail []byte
		b := make([]byte, 4096)
		for {
			n, err := r.Read(b)
			tail = append(tail, b[:n]...)
			tail = tail[max(len(tail)-2000, 0):]
			if err != nil {
				last <- string(tail)
				return
			}
		}
	}()
	g, err := startGuest(filepath.Join(dir, Kernel), initrd, m, console)
	console.Close()
	if err != nil {
		return nil, err
	}
	if err = answers(g); err == nil {
		return &Own{g}, nil
	}
	g.close()
	select {
	case s := <-last:
		return nil, fmt.Errorf("the guest did not start: %w: %s", err, s)
	case <-time.After(time.Second):
		return nil, fmt.Errorf("the guest did not start: %w", err)
	}
}

// answers waits for a guest that has just started. One whose program can't run
// starts over without end, and a connection to it neither succeeds nor fails.
func answers(g guest) error {
	up := make(chan bool, 1)
	last := make(chan error, 1)
	stop := time.Now().Add(20 * time.Second)
	go func() {
		for time.Now().Before(stop) {
			c, err := g.dial(port)
			if err == nil {
				c.Close()
				up <- true
				return
			}
			select {
			case <-last:
			default:
			}
			last <- err
			time.Sleep(25 * time.Millisecond)
		}
	}()
	select {
	case <-up:
		return nil
	case <-time.After(time.Until(stop)):
	}
	select {
	case err := <-last:
		return err
	default:
		return errors.New("no answer")
	}
}

// Dial opens another connection to the guest's program.
func (o *Own) Dial() (io.ReadWriteCloser, error) { return o.g.dial(port) }

func (o *Own) Wait()  { o.g.wait() }
func (o *Own) Close() { o.g.close() }

// Pause stops or restarts the guest's processors.
func (o *Own) Pause(on bool) error { return o.g.pause(on) }

// Yield makes the guest's processors give way to all else here, or not.
func (o *Own) Yield(on bool) error { return o.g.yield(on) }

// Memory is what the guest takes of this machine's, 0 when that is not known
// apart from what the guest says.
func (o *Own) Memory() uint64 { return o.g.memory() }

// saveInit wraps a program as a guest's whole system, with another archive beside it.
func saveInit(to string, program, more []byte) error {
	f, err := os.CreateTemp(filepath.Dir(to), ".initrd-*")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	_, err = f.Write(append(cpio("init", program), more...))
	if err = errors.Join(err, f.Sync(), f.Close()); err != nil {
		return err
	}
	return os.Rename(f.Name(), to)
}

// cpio is an archive in the kernel's "newc" form holding one program.
func cpio(name string, data []byte) []byte {
	var out bytes.Buffer
	entry := func(name string, mode int, data []byte) {
		fmt.Fprintf(&out, "070701%08x%08x%08x%08x%08x%08x%08x%08x%08x%08x%08x%08x%08x", 0, mode, 0, 0, 1, 0, len(data), 0, 0, 0, 0, len(name)+1, 0)
		out.WriteString(name + "\x00")
		out.Write(make([]byte, -out.Len()&3))
		out.Write(data)
		out.Write(make([]byte, -out.Len()&3))
	}
	entry(name, 0o100755, data)
	entry("TRAILER!!!", 0, nil)
	return out.Bytes()
}

// LockNames says why a job that locks a file can't run in this machine's guests,
// or "". It takes deploy/guest-kernel.patch, which leaves this mark.
func LockNames(dir string) string {
	b, err := os.ReadFile(filepath.Join(dir, Kernel))
	if err != nil {
		return "no guest can start, as " + Kernel + " is missing"
	}
	if !bytes.Contains(b, []byte("mycelium: a lock names its file")) {
		return "jobs that lock files start over on a real machine, as " + Kernel + " was built without Mycelium's patch"
	}
	return ""
}

// CanGuest says why no guest can start on this Linux machine from what is in
// dir, or "".
func CanGuest(dir string) string {
	for _, f := range []string{Kernel, Freezer, Firecracker} {
		if _, err := os.Stat(filepath.Join(dir, f)); err != nil {
			return "the guest's " + f + " is missing"
		}
	}
	f, err := os.OpenFile("/dev/kvm", os.O_RDWR, 0)
	if err != nil {
		return "this account can't open /dev/kvm"
	}
	f.Close()
	return ""
}

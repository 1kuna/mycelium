package body

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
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

// Machine is what a guest gets of the machine it runs on.
type Machine struct {
	CPUs    int
	Memory  uint64
	Shares  []Share
	Disk    string // the file behind its /dev/vda, for this one life
	Network bool   // it reaches what this machine does
	Intel   bool   // it can run Intel programs, translated
}

// Boot starts a guest of its own from the program home sent.
func Boot(dir string, program []byte, m Machine) (*Own, error) {
	sum := sha256.Sum256(program)
	id := hex.EncodeToString(sum[:])
	freezer, err := os.ReadFile(filepath.Join(dir, Freezer))
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return nil, err
	}
	fsum := sha256.Sum256(freezer)
	initrd := filepath.Join(dir, id+"-"+hex.EncodeToString(fsum[:4])+".initrd")
	if _, err := os.Stat(initrd); err != nil {
		if err := saveInit(initrd, id, program, freezer); err != nil {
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
			c, err := g.dial(controlPort)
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
func (o *Own) Dial() (io.ReadWriteCloser, error) { return o.g.dial(homePort) }

func (o *Own) Wait()  { o.g.wait() }
func (o *Own) Close() { o.g.close() }

// Pause stops or restarts the guest's processors.
func (o *Own) Pause(on bool) error { return o.g.pause(on) }

// Yield makes the guest's processors give way to all else here, or not.
func (o *Own) Yield(on bool) error { return o.g.yield(on) }

// Firecracker starts guests on Linux. It has no folders to share and, without
// the owner's help, no network, so a guest there gets its files over its socket.
const Firecracker = "firecracker"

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

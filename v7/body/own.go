package body

import (
	"crypto/sha256"
	"encoding/hex"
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
	initrd := filepath.Join(dir, id+".initrd")
	if _, err := os.Stat(initrd); err != nil {
		if err := saveInit(initrd, id, program); err != nil {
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
	for range 200 {
		var c *os.File
		if c, err = g.dial(controlPort); err == nil {
			c.Close()
			return &Own{g}, nil
		}
		time.Sleep(25 * time.Millisecond)
	}
	g.close()
	select {
	case s := <-last:
		return nil, fmt.Errorf("the guest did not start: %w: %s", err, s)
	case <-time.After(time.Second):
		return nil, fmt.Errorf("the guest did not start: %w", err)
	}
}

// Dial opens another connection to the guest's program.
func (o *Own) Dial() (io.ReadWriteCloser, error) { return o.g.dial(homePort) }

func (o *Own) Wait()  { o.g.wait() }
func (o *Own) Close() { o.g.close() }

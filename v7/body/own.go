package body

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"time"
)

// Share is one of this machine's folders that a guest sees as its own.
type Share struct {
	Path     string
	ReadOnly bool
}

// Own is a guest that belongs to one job and ends with the process that
// started it.
type Own struct {
	g    guest
	last chan string // the end of what it said, once it has stopped
}

// Machine is what a guest gets of the machine it runs on.
type Machine struct {
	CPUs    int
	Memory  uint64
	Shares  []Share
	Disk    string // the file behind its /dev/vda, for this one life; a folder where a guest is not virtual
	Network bool   // it reaches what this machine does
	Intel   bool   // it can run Intel programs, translated
	// Translator is a folder with what does that where the system has nothing
	// of its own, and Kept where it keeps what it has translated.
	Translator, Kept string
}

// Translator is where the programs of a job find such a translator, and with
// "-cache" after it what that has translated before.
const Translator = "/.translator"

// Boot starts a guest of its own from the program home sent.
func Boot(dir string, program []byte, m Machine) (*Own, error) {
	var initrd string
	if Virtual {
		sum := sha256.Sum256(program)
		id := hex.EncodeToString(sum[:])
		initrd = filepath.Join(dir, id+".initrd")
		if _, err := os.Stat(initrd); err != nil {
			if err := saveInit(initrd, id, program); err != nil {
				return nil, err
			}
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
			return &Own{g, last}, nil
		}
		time.Sleep(25 * time.Millisecond)
	}
	g.close()
	o := Own{g, last}
	return nil, fmt.Errorf("the guest did not start: %w: %s", err, o.Said())
}

// Said is the end of what a guest that has stopped had to say.
func (o *Own) Said() string {
	select {
	case s := <-o.last:
		return strings.TrimSpace(s)
	case <-time.After(time.Second):
		return ""
	}
}

// Dial opens another connection to the guest's program.
func (o *Own) Dial() (io.ReadWriteCloser, error) { return o.g.dial(homePort) }

func (o *Own) Wait()  { o.g.wait() }
func (o *Own) Close() { o.g.close() }

package files

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"time"

	"mycelium/v7/localfs"
)

// Quiet limits what people and programs of this account submit from this
// computer, taken together, until a set time. A worker's results and saves
// are never slowed: a finished job would hold its room meanwhile, and a save
// can be dropped for taking too long. It is a plain file, so uploads
// already running follow it, and it ends by itself whatever became of the
// program that asked for it. The Python client's quiet.py keeps to the same
// two files.
type Quiet struct {
	Until          int64 `json:"until"` // Unix seconds
	BytesPerSecond int64 `json:"bytes_per_second"`
}

// quietHeader marks a file's holder whose network is to stay quiet.
const quietHeader = "X-Myce-Quiet"

// MaxQuiet bounds how long a forgotten request can slow anyone.
const MaxQuiet = time.Hour

const (
	quietRecheck = 100 * time.Millisecond // how often a running upload looks for a change
	quietNotice  = time.Second            // the delay worth telling someone about
	quietBacklog = 10 * time.Second       // a turn further off than this is from another clock
	quietLock    = 200 * time.Millisecond // how long to wait for a process that froze holding the lock
)

func quietPath(name string) (string, error) {
	home, err := os.UserHomeDir()
	return filepath.Join(home, ".local", "share", "mycelium", name), err
}

// Active reports whether q limits anything now. A date beyond the longest
// allowed request came from another clock, so it does not count.
func (q Quiet) Active() bool {
	left := time.Until(time.Unix(q.Until, 0))
	return q.BytesPerSecond > 0 && left > 0 && left <= MaxQuiet+time.Second
}

func (q Quiet) String() string {
	return fmt.Sprintf("until %s, submissions from this computer share %g MB/s",
		time.Unix(q.Until, 0).Format("3:04:05 PM"), float64(q.BytesPerSecond)/1e6)
}

// ReadQuiet returns the current request, or the zero Quiet. A file that
// can't be read limits nothing.
func ReadQuiet() Quiet {
	q, _ := ReadQuietStatus()
	return q
}

// ReadQuietStatus distinguishes unreadable state from an inactive limit.
func ReadQuietStatus() (Quiet, error) {
	var q Quiet
	path, err := quietPath("quiet.json")
	if err != nil {
		return Quiet{}, err
	}
	data, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return Quiet{}, nil
	}
	if err != nil {
		return Quiet{}, err
	}
	if err := json.Unmarshal(data, &q); err != nil {
		return Quiet{}, err
	}
	if !q.Active() {
		return Quiet{}, nil
	}
	return q, nil
}

// SetQuiet replaces the current request. The zero Quiet ends it.
func SetQuiet(q Quiet) error {
	path, err := quietPath("quiet.json")
	if err != nil {
		return err
	}
	if q == (Quiet{}) {
		if err := os.Remove(path); !errors.Is(err, os.ErrNotExist) {
			return err
		}
		return nil
	}
	data, err := json.Marshal(q)
	if err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		return err
	}
	return localfs.WriteDurable(path, data)
}

// quietNow is this process's recent reading of the file.
var quietNow struct {
	sync.Mutex
	q       Quiet
	checked time.Time
	said    Quiet
}

func currentQuiet() Quiet {
	quietNow.Lock()
	defer quietNow.Unlock()
	if since := time.Since(quietNow.checked); since < 0 || since >= quietRecheck {
		quietNow.q, quietNow.checked = ReadQuiet(), time.Now()
	}
	return quietNow.q
}

// sayQuiet explains q once per process, however many files it is sending.
func sayQuiet(say func(string), q Quiet) {
	quietNow.Lock()
	first := quietNow.said != q
	quietNow.said = q
	quietNow.Unlock()
	if first {
		say("myce: sending slowly because something here needs a quiet network: " + q.String() + ". myce quiet off ends it")
	}
}

// takeTurn books the next free stretch of the network, of length cost, for
// this process and returns how long until it starts. The file holds the time
// the last booking ends. The lock is held only to book, so a process that
// dies keeps nobody waiting. Without the file a sender still keeps its own
// pace.
func takeTurn(cost time.Duration) time.Duration {
	path, err := quietPath("quiet.next")
	if err != nil {
		return cost
	}
	f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE, 0o600)
	if err != nil {
		return cost
	}
	lock := &localfs.HeldLock{File: f}
	defer lock.Close()
	for deadline := time.Now().Add(quietLock); ; time.Sleep(time.Millisecond) {
		if err := localfs.TryLock(f); err == nil {
			break
		} else if !localfs.LockBusy(err) || time.Now().After(deadline) {
			return cost
		}
	}
	now := time.Now().UnixNano()
	data := make([]byte, 19) // the width of a present-day time in nanoseconds
	_, _ = f.ReadAt(data, 0)
	next, _ := strconv.ParseInt(string(data), 10, 64)
	if next < now || next > now+int64(quietBacklog) {
		next = now
	}
	if _, err := f.WriteAt(fmt.Appendf(nil, "%019d", next+int64(cost)), 0); err != nil {
		return cost
	}
	return time.Duration(next - now)
}

// quietReader is an upload's body.
type quietReader struct {
	ctx    context.Context
	r      io.Reader
	say    func(string) // may be nil
	waited time.Duration
}

// Read waits for this sender's turn and sends about a hundredth of a second's
// worth, so that senders take turns well within any stall window and none of
// them sends a burst.
func (r *quietReader) Read(p []byte) (int, error) {
	q := currentQuiet()
	if q == (Quiet{}) || len(p) == 0 {
		return r.r.Read(p)
	}
	p = p[:max(1, min(int64(len(p)), 64<<10, q.BytesPerSecond/100))]
	wait := takeTurn(time.Duration(int64(len(p)) * int64(time.Second) / q.BytesPerSecond))
	select {
	case <-time.After(wait):
	case <-r.ctx.Done():
		return 0, r.ctx.Err()
	}
	if r.waited += wait; r.waited >= quietNotice && r.say != nil {
		sayQuiet(r.say, q)
	}
	return r.r.Read(p)
}

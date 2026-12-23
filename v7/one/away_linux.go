package one

import (
	"encoding/gob"
	"errors"
	"fmt"
	"io"
	"net/rpc"
	"os"
	"path/filepath"
	"runtime"
	"sync"
	"time"

	"golang.org/x/sys/unix"

	"mycelium/v7/body"
	"mycelium/v7/follow"
)

// away is a guest's side of one command.
type away struct {
	ctl, bulk *rpc.Client
	wel       Welcome
	cache     *body.Cache
	gate      *body.Gate
	dir       string
}

var guest struct {
	sync.Mutex
	store   *body.Store
	waiting map[string]io.ReadWriteCloser
	runs    int
}

// Guest is a guest's whole life.
func Guest() { body.Guest(serve) }

// serve takes one connection from a home; the second of a pair starts work.
func serve(c io.ReadWriteCloser, gate *body.Gate) {
	var m AttachMsg
	if gob.NewDecoder(oneByte{c}).Decode(&m) != nil {
		c.Close()
		return
	}
	if m.Job {
		follow.InGuest(c, m.Files)
		return
	}
	guest.Lock()
	if guest.store == nil {
		s, err := body.NewStore(body.Room + "/store")
		if err != nil {
			guest.Unlock()
			c.Close()
			return
		}
		guest.store, guest.waiting = s, map[string]io.ReadWriteCloser{}
	}
	other := guest.waiting[m.Run]
	if other == nil {
		guest.waiting[m.Run] = c
		guest.Unlock()
		return
	}
	delete(guest.waiting, m.Run)
	guest.runs++
	dir := fmt.Sprintf("%s/t/%d", body.Room, guest.runs)
	guest.Unlock()
	ctl, bulk := other, c
	if !m.Bulk {
		ctl, bulk = c, other
	}
	defer ctl.Close()
	defer bulk.Close()
	z, err := squeeze(bulk)
	if err != nil {
		return
	}
	a := &away{ctl: rpc.NewClient(ctl), bulk: rpc.NewClient(z), gate: gate, dir: dir}
	if err := a.run(); err != nil {
		fmt.Println("run over:", err)
	}
	os.Remove(dir) // its views clear themselves
}

// oneByte keeps the decoder from reading past the first message.
type oneByte struct{ r io.Reader }

func (o oneByte) Read(b []byte) (int, error) { return o.r.Read(b[:min(len(b), 1)]) }
func (o oneByte) ReadByte() (byte, error) {
	var b [1]byte
	_, err := io.ReadFull(o.r, b[:])
	return b[0], err
}

func (a *away) List(d string) (*body.Listing, error) {
	l := &body.Listing{}
	return l, a.bulk.Call("H.List", d, l)
}

func (a *away) Fetch(p string, off int64) (b body.Blob, err error) {
	return b, a.bulk.Call("H.Fetch", FetchMsg{p, off}, &b)
}

// setClock takes home's time from the fastest of a few answers. It errs
// ahead, never behind: what home just wrote must not lie in the future.
func (a *away) setClock() {
	best, ahead := time.Hour, time.Duration(0)
	for range 8 {
		t0 := time.Now()
		var now int64
		if a.ctl.Call("H.Ping", 0, &now) != nil {
			return
		}
		if rtt := time.Since(t0); rtt < best {
			best, ahead = rtt, time.Unix(0, now).Add(rtt).Sub(t0.Add(rtt).Round(0))
		}
	}
	if ahead > 0 || ahead < -2*best {
		ts := unix.NsecToTimeval(time.Now().Add(ahead).UnixNano())
		_ = unix.Settimeofday(&ts)
	}
}

func (a *away) run() error {
	places := runtime.NumCPU()
	if err := a.ctl.Call("H.Join", Hello{places}, &a.wel); err != nil {
		return err
	}
	a.setClock()
	a.cache = body.NewCache(a, a.wel.Name, guest.store)
	bad := make(chan error, 3*places+1)
	up := make(chan bool, places) // answers under way
	go func() {
		for {
			if err := a.ctl.Call("H.Ping", 0, new(int64)); err != nil {
				bad <- err
				return
			}
			time.Sleep(500 * time.Millisecond)
		}
	}()
	a.warm()
	for range places {
		go func() {
			for {
				a.gate.Enter()
				var t Task
				if err := a.ctl.Call("H.Next", 0, &t); err != nil {
					a.gate.Leave()
					bad <- err
					return
				}
				r, kept := a.work(&t)
				a.gate.Leave()
				up <- true // the next child starts while this answer travels
				go func() {
					defer func() { <-up }()
					var ap Applied
					if err := a.bulk.Call("H.Done", *r, &ap); err != nil && err.Error() != errNotYours.Error() {
						bad <- err
						return
					}
					kept(ap)
				}()
			}
		}()
	}
	return <-bad
}

var errNotYours = errors.New("not yours")

// warm fetches what earlier children needed, several files at a time.
func (a *away) warm() {
	var h Hot
	if a.bulk.Call("H.Warm", 0, &h) != nil {
		return
	}
	for d, l := range h.Dirs {
		a.cache.Learn(d, l)
	}
	var wg sync.WaitGroup
	gate := make(chan bool, 16)
	for _, p := range h.Files {
		l := h.Dirs[filepath.Dir(p)]
		if l == nil || l.Ents[filepath.Base(p)] == nil {
			continue
		}
		wg.Add(1)
		gate <- true
		go func() {
			defer func() { <-gate; wg.Done() }()
			a.cache.Warm(p, l.Ents[filepath.Base(p)])
		}()
	}
	wg.Wait()
}

func (a *away) work(t *Task) (*Result, func(Applied)) {
	r := &Result{Task: t.ID}
	none := func(Applied) {}
	t0 := time.Now()
	fail := func(err error) (*Result, func(Applied)) { r.Ending.Why = "here: " + err.Error(); return r, none }
	for d, l := range t.Dirs {
		if !a.cache.Learn(d, l) {
			// The version these changes build on is still on its way.
			for i := 0; i < 5000 && !a.cache.Learn(d, l); i++ {
				time.Sleep(time.Millisecond)
			}
		}
	}
	for d, n := range t.Seqs {
		for i := 0; !a.cache.Has(d, n); i++ {
			if i == 5000 {
				return fail(fmt.Errorf("home's news about %s never came", d))
			}
			time.Sleep(time.Millisecond)
		}
	}
	dir := fmt.Sprintf("%s/%d", a.dir, t.ID)
	v, err := body.Mount(dir, dir+"/u", dir+"/w", a.cache, false)
	if err != nil {
		return fail(err)
	}
	v.Cards = true
	defer func() { // the answer goes home first; tidying waits
		go v.Close(dir)
	}()
	r.SetupNS = time.Since(t0).Nanoseconds()
	c := t.Child
	c.UID, c.GID, c.Groups, c.Uname = a.wel.UID, a.wel.GID, a.wel.Groups, a.wel.Uname
	r.Ending = v.Run(dir, c)
	r.Out, r.Ending.Out = r.Ending.Out, nil
	if r.Ending.Why == "" && r.Ending.Code == 0 {
		t1 := time.Now()
		if r.Writes, err = body.Harvest(dir+"/u", r.Ending.Began, r.Ending.Ended); err != nil {
			return fail(err)
		}
		r.SaveNS = time.Since(t1).Nanoseconds()
	}
	r.Reads, r.Opened, r.Moved, _ = v.Seen()
	return r, func(ap Applied) {
		for _, w := range r.Writes {
			if s := ap.Sigs[w.Path]; s != "" {
				a.cache.Keep(w.Path, s, w.Data)
			}
		}
	}
}

//go:build !windows

package follow

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"time"

	"mycelium/v7/contract"
)

// A job that may move is copied while it runs, so that one whose machine is
// gone goes on from its last copy. It stands still only while its guest saves
// the pages it wrote since the copy before and this machine clones the
// guest's disk. What changed on the disk is then sent while it runs on.

// copyShare is how much longer a job runs between copies than it stands still
// for one, so that they cost it about 2%. That is also the most work it loses
// with its machine.
const copyShare = 50

// copies are those of one job's guest.
type copies struct {
	k     *keeper
	at    string // a name for clones, for as long as they need one
	about saved
	last  *os.File // the disk as the newest save has it, nil when that isn't known
	was   []lies
	done  chan struct{} // closed when the copy asked for is done with
	saves chan struct{} // the same, once its job stands still for it
	asked time.Time
	still time.Duration // how long the last one held the job up
	fails int
	mark  int64 // of what it had written at the newest copy
}

// since makes disk what the newest save holds.
func (c *copies) since(disk *os.File) error {
	last, err := cloneOpen(disk, c.at)
	if err != nil {
		return err
	}
	was, err := whereItLies(last)
	if err != nil {
		last.Close()
		return err
	}
	if c.last != nil {
		c.last.Close()
	}
	c.last, c.was = last, was
	return nil
}

// ask has a job copied whenever that is worth it.
func (c *copies) ask(over <-chan struct{}) {
	for began := time.Now(); c.fails < 3; {
		wait := max(c.still*copyShare, 5*time.Second) - time.Since(began)
		select {
		case <-over:
			return
		case <-time.After(min(max(wait, 0)+50*time.Millisecond, time.Second)):
		}
		if !c.sent() {
			continue
		}
		if err := errors.Join(c.k.out.show(c.mark), c.k.out.tidy()); err != nil {
			c.k.note("its output:", err)
			return
		}
		c.mark = 0
		if wait > 0 {
			continue
		}
		c.k.mu.Lock()
		if c.k.leaving || c.k.send == nil {
			c.k.mu.Unlock()
			return
		}
		c.asked, c.done = time.Now(), make(chan struct{})
		done := c.done
		c.k.send(order{Copy: true})
		c.k.mu.Unlock()
		select {
		case <-over:
			return
		case <-done:
		}
		began = time.Now()
	}
	if c.last != nil {
		c.k.note("no more copies are made: if this machine is lost, the job goes on from the last one and prints again what follows here")
	}
	if err := c.k.out.all(); err != nil {
		c.k.note("its output:", err)
	}
}

// sent says whether the queue has the newest save.
func (c *copies) sent() bool {
	_, n, err := savedProgram(c.k.p.Save)
	if err != nil || n == 0 {
		return err == nil
	}
	var a struct {
		Generation int64 `json:"generation"`
	}
	b, err := os.ReadFile(filepath.Join(c.k.p.Save, contract.CheckpointAccepted))
	return err == nil && json.Unmarshal(b, &a) == nil && a.Generation >= n
}

// held is called while the job stands still, and lets it run on.
func (c *copies) held(disk *os.File, m said, goOn func()) {
	c.saves = c.done
	mark := c.k.out.at()
	fail := func(why string) {
		c.fails++
		c.k.note("it could not be copied:", why)
		c.finish()
	}
	if m.NoCopy != "" {
		if m.Held {
			goOn()
		}
		fail(m.NoCopy)
		return
	}
	now, err := cloneOpen(disk, c.at)
	goOn()
	c.still = time.Since(c.asked)
	if err != nil {
		fail(err.Error())
		return
	}
	go func() {
		if err := c.write(now, m.Free, mark); err != nil {
			fail(err.Error())
			return
		}
		c.fails, c.mark = 0, mark
		c.finish()
	}()
}

func (c *copies) finish() {
	close(c.done)
}

// wait returns once no save is being written.
func (c *copies) wait() {
	if c.saves != nil {
		<-c.saves
	}
}

// write makes now the newest save, with only what the last one lacks where
// that is known, and what the job printed until mark. It keeps now.
func (c *copies) write(now *os.File, free []span, mark int64) error {
	is, err := whereItLies(now)
	var only []span
	if err == nil && c.last != nil {
		only = changed(c.was, is)
	}
	if err := keep(c.k.p.Save, now, c.about, free, only, c.k.out.upTo(mark), c.asked); err != nil {
		now.Close()
		return err
	}
	if c.last != nil {
		c.last.Close()
	}
	if c.last, c.was = now, is; err != nil {
		c.last = nil
		now.Close()
	}
	return nil
}

// changed is the parts of a file that don't lie where they did, in whole
// pieces. It is never nil.
func changed(was, is []lies) []span {
	out := []span{}
	add := func(from, to int64) {
		from, to = from/piece*piece, (to+piece-1)/piece*piece
		if n := len(out); n > 0 && from <= out[n-1].Off+out[n-1].Len {
			out[n-1].Len = max(out[n-1].Len, to-out[n-1].Off)
			return
		}
		out = append(out, span{from, to - from})
	}
	const nowhere = 1 << 62
	next := func(ls *[]lies) lies {
		if len(*ls) == 0 {
			return lies{nowhere, nowhere, 0}
		}
		l := (*ls)[0]
		*ls = (*ls)[1:]
		return l
	}
	a, b := next(&was), next(&is)
	for a.off != nowhere || b.off != nowhere {
		n := min(a.n, b.n)
		switch {
		case a.off < b.off: // nothing is there now
			n = min(a.n, b.off-a.off)
			add(a.off, a.off+n)
		case b.off < a.off:
			n = min(b.n, a.off-b.off)
			add(b.off, b.off+n)
		case a.at != b.at:
			add(b.off, b.off+n)
		}
		off := min(a.off, b.off)
		for l, ls := range map[*lies]*[]lies{&a: &was, &b: &is} {
			if l.off != off {
				continue
			}
			if l.n == n {
				*l = next(ls)
			} else {
				*l = lies{l.off + n, l.n - n, l.at + n}
			}
		}
	}
	return out
}

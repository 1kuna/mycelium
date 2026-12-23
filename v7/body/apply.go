//go:build !windows

package body

import (
	"bytes"
	"crypto/rand"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"time"
)

// Stale names something a child read that is not what it was.
func Stale(rs []Read) string {
	for _, r := range rs {
		if strings.HasPrefix(r.Sig, "n") {
			es, _ := os.ReadDir(r.Path)
			var ns []string
			for _, e := range es {
				ns = append(ns, e.Name())
			}
			if NamesSig(ns) != r.Sig {
				return "folder changed: " + r.Path
			}
		} else if Lstat(r.Path).Sig() != r.Sig {
			return "changed: " + r.Path
		}
	}
	return ""
}

// Apply makes a child's changes here, all of them or, when it gives an error,
// none, and returns the date each file got. saw is what the child knew was
// here. A folder it removed or replaced may hold nothing else: a file someone
// saved there meanwhile would have outlived that at home.
func Apply(ws []Write, saw []Read) (dates map[string]int64, err error) {
	dates = map[string]int64{}
	slices.SortStableFunc(ws, func(a, b Write) int {
		if a, b := a.Kind == 'h', b.Kind == 'h'; a != b { // what it is a link to comes first
			if b {
				return -1
			}
			return 1
		}
		return strings.Compare(a.Path, b.Path)
	})
	c := &changes{name: ".myce-" + strings.ToLower(rand.Text()[:12]) + "-", knew: map[string]string{}}
	for _, r := range saw {
		if !strings.HasPrefix(r.Sig, "n") {
			c.knew[r.Path] = r.Sig
		}
	}
	now := time.Now().UnixNano()
	var modes []Write // of folders come last: some may not be written in
	for _, w := range ws {
		switch w.Kind {
		case 'x':
			err = c.away(w.Path)
		case 'o', 'd':
			m := Lstat(w.Path)
			if w.Kind == 'o' || m != nil && !m.Dir() {
				err, m = c.away(w.Path), nil
			}
			if err == nil && m == nil {
				if err = os.Mkdir(w.Path, 0o700); err == nil {
					c.undo(func() error { return os.Remove(w.Path) })
					m = Lstat(w.Path)
				}
			}
			if err == nil && (m.Mode&0o7777 != w.Mode&0o7777 || m.Mode&0o200 == 0) {
				modes = append(modes, w)
				c.undo(func() error { return syscall.Chmod(w.Path, m.Mode&0o7777) })
				err = syscall.Chmod(w.Path, w.Mode&0o7777|0o700)
			}
		case 'l', 'h':
			if err = c.away(w.Path); err == nil {
				if w.Kind == 'l' {
					err = os.Symlink(w.Link, w.Path)
				} else {
					err = os.Link(w.Link, w.Path)
				}
				if err == nil {
					c.undo(func() error { return os.Remove(w.Path) })
				}
			}
		case 'f':
			dates[w.Path] = w.Mtime
			if w.Age >= 0 {
				dates[w.Path] = now - w.Age
			}
			err = c.put(w, dates[w.Path])
		}
		if err != nil {
			break
		}
	}
	for _, w := range slices.Backward(modes) {
		if err == nil {
			err = syscall.Chmod(w.Path, w.Mode&0o7777)
		}
	}
	if err != nil {
		for _, back := range slices.Backward(c.back) {
			if e := back(); e != nil {
				err = fmt.Errorf("%w, and what was here could not all be put back: %w", err, e)
			}
		}
		return nil, err
	}
	for _, p := range c.old {
		if os.RemoveAll(p) != nil { // it holds folders that may not be written in
			_ = filepath.WalkDir(p, func(p string, d os.DirEntry, _ error) error {
				if d != nil && d.IsDir() {
					_ = os.Chmod(p, 0o700)
				}
				return nil
			})
			_ = os.RemoveAll(p)
		}
	}
	return dates, nil
}

// changes are those made so far, and how to take them back.
type changes struct {
	name string
	n    int
	knew map[string]string
	back []func() error
	old  []string // what was here, under other names until all is done
}

func (c *changes) undo(f func() error) { c.back = append(c.back, f) }

// beside is an unused name in the folder of p.
func (c *changes) beside(p string) string {
	c.n++
	return filepath.Join(filepath.Dir(p), c.name+strconv.Itoa(c.n))
}

// away takes what is at p out of the way.
func (c *changes) away(p string) error {
	m := Lstat(p)
	if m == nil {
		return nil
	}
	to := c.beside(p)
	if err := os.Rename(p, to); err != nil {
		return err
	}
	c.undo(func() error { return os.Rename(to, p) })
	c.old = append(c.old, to)
	if !m.Dir() {
		return nil
	}
	// Under its other name nobody adds to it any more.
	return filepath.WalkDir(to, func(at string, _ os.DirEntry, err error) error {
		if err != nil || at == to {
			return err
		}
		if was := p + strings.TrimPrefix(at, to); c.knew[was] != Lstat(at).Sig() {
			return errors.New("something else changed " + was + " meanwhile")
		}
		return nil
	})
}

func (c *changes) put(w Write, date int64) error {
	at := time.Unix(0, date)
	m := Lstat(w.Path)
	tmp := c.beside(w.Path)
	if m != nil && m.Regular() && m.Nlink > 1 && !w.New {
		// The file has another name, which must keep showing the same file.
		if err := (Write{Kept: w.Path}).fill(tmp, os.O_EXCL); err != nil {
			os.Remove(tmp)
			return err
		}
		set := func(from Write, mode uint32, at time.Time) error {
			return errors.Join(from.fill(w.Path, os.O_TRUNC), syscall.Chmod(w.Path, mode&0o7777), os.Chtimes(w.Path, at, at))
		}
		c.old = append(c.old, tmp)
		c.undo(func() error {
			return errors.Join(set(Write{Kept: tmp}, m.Mode, time.Unix(0, m.Mtime)), os.Remove(tmp))
		})
		return set(w, w.Mode, at)
	}
	err := errors.Join(w.fill(tmp, os.O_EXCL), syscall.Chmod(tmp, w.Mode&0o7777), os.Chtimes(tmp, at, at))
	if err == nil && m != nil {
		if !m.Regular() {
			err = c.away(w.Path)
		} else {
			was := c.beside(w.Path) // the name itself is never missing
			if err = os.Link(w.Path, was); err == nil {
				c.undo(func() error { return errors.Join(os.Rename(was, w.Path), os.RemoveAll(was)) }) // two names of one file both stay
				c.old = append(c.old, was)
			}
		}
	}
	if err == nil {
		err = os.Rename(tmp, w.Path)
	}
	if err != nil {
		os.Remove(tmp)
	} else if m == nil || !m.Regular() {
		c.undo(func() error { return os.Remove(w.Path) })
	}
	return err
}

// fill writes what the file holds, from memory or from where it was kept.
func (w Write) fill(p string, how int) error {
	var r io.Reader = bytes.NewReader(w.Data)
	if w.Kept != "" {
		k, err := os.Open(w.Kept)
		if err != nil {
			return err
		}
		defer k.Close()
		r = k
	}
	f, err := os.OpenFile(p, os.O_CREATE|os.O_WRONLY|how, 0o600)
	if err != nil {
		return err
	}
	_, err = io.Copy(f, r)
	return errors.Join(err, f.Close())
}

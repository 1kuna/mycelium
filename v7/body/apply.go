//go:build !windows

package body

import (
	"errors"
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

// Apply makes a child's changes here and returns the date each file got.
func Apply(ws []Write) (map[string]int64, error) {
	dates := map[string]int64{}
	slices.SortStableFunc(ws, func(a, b Write) int {
		if a, b := a.Kind == 'h', b.Kind == 'h'; a != b { // what it is a link to comes first
			if b {
				return -1
			}
			return 1
		}
		return strings.Compare(a.Path, b.Path)
	})
	now := time.Now().UnixNano()
	var dirs []Write // their modes come last: some may not be written in
	defer func() {
		for _, w := range slices.Backward(dirs) {
			_ = syscall.Chmod(w.Path, w.Mode&0o7777)
		}
	}()
	for _, w := range ws {
		var err error
		switch w.Kind {
		case 'x':
			err = os.RemoveAll(w.Path)
		case 'o', 'd':
			if w.Kind == 'o' {
				err = os.RemoveAll(w.Path)
			}
			if m := Lstat(w.Path); err == nil && (m == nil || !m.Dir()) {
				if m != nil {
					os.Remove(w.Path)
				}
				err = os.Mkdir(w.Path, 0o700)
			}
			if m := Lstat(w.Path); err == nil && m != nil && (m.Mode&0o7777 != w.Mode&0o7777 || m.Mode&0o200 == 0) {
				dirs = append(dirs, w)
				err = syscall.Chmod(w.Path, w.Mode&0o7777|0o700)
			}
		case 'l':
			os.Remove(w.Path)
			err = os.Symlink(w.Link, w.Path)
		case 'h':
			os.Remove(w.Path)
			err = os.Link(w.Link, w.Path)
		case 'f':
			dates[w.Path] = w.Mtime
			if w.Age >= 0 {
				dates[w.Path] = now - w.Age
			}
			err = put(w, dates[w.Path])
		}
		if err != nil {
			return nil, err
		}
	}
	return dates, nil
}

func put(w Write, date int64) error {
	at := time.Unix(0, date)
	if m := Lstat(w.Path); m != nil && m.Regular() && m.Nlink > 1 && !w.New {
		// The file has another name, which must keep showing the same file.
		if err := w.fill(w.Path, os.O_TRUNC); err != nil {
			return err
		}
		return errors.Join(syscall.Chmod(w.Path, w.Mode&0o7777), os.Chtimes(w.Path, at, at))
	}
	tmp := filepath.Join(filepath.Dir(w.Path), ".myce-"+strconv.Itoa(os.Getpid())+"-"+strconv.FormatInt(date, 36))
	err := w.fill(tmp, os.O_EXCL)
	if err == nil {
		err = syscall.Chmod(tmp, w.Mode&0o7777)
	}
	if err == nil {
		err = os.Chtimes(tmp, at, at)
	}
	if err == nil {
		err = os.Rename(tmp, w.Path)
	}
	if err != nil {
		os.Remove(tmp)
	}
	return err
}

// fill writes what the file holds, from memory or from where it was kept.
func (w Write) fill(p string, how int) error {
	if w.Kept == "" {
		return os.WriteFile(p, w.Data, 0o600)
	}
	r, err := os.Open(w.Kept)
	if err != nil {
		return err
	}
	defer r.Close()
	f, err := os.OpenFile(p, os.O_CREATE|os.O_WRONLY|how, 0o600)
	if err != nil {
		return err
	}
	_, err = io.Copy(f, r)
	return errors.Join(err, f.Close())
}

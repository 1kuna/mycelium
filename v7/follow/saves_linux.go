package follow

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path"
	"strconv"
	"strings"
	"time"

	"mycelium/v7/body"
	"mycelium/v7/contract"
	"mycelium/v7/localfs"
)

// saves keeps the folder a job saves in on the guest's own disk, where every
// name is what the job made it, and stands between that and the machine's:
// finished saves go out, and what the worker says of them comes in.
type saves struct {
	mine, theirs *os.Root
	uid, gid     int
	known        map[string][]byte // small files as they were last passed on
	sent         int64             // the newest save the machine has
	copied       int64             // of the one on its way
	told         time.Time
}

const (
	savesProgress = ".myce-checkpoint-progress.json"
	savesFresh    = ".myce-copying"
)

func newSaves(mine, theirs string, uid, gid int) (_ *saves, err error) {
	s := &saves{uid: uid, gid: gid, known: map[string][]byte{}}
	if err := os.Mkdir(mine, 0o700); err != nil {
		return nil, err
	}
	defer func() {
		if err == nil {
			return
		}
		if s.theirs != nil {
			err = errors.Join(err, s.theirs.Close())
		}
		if s.mine != nil {
			err = errors.Join(err, s.mine.Close())
		}
		err = errors.Join(err, os.RemoveAll(mine))
	}()
	if s.mine, err = os.OpenRoot(mine); err != nil {
		return nil, err
	}
	if s.theirs, err = os.OpenRoot(theirs); err != nil {
		return nil, err
	}
	if err := s.copy(s.theirs, ".", s.mine, "."); err != nil {
		return nil, err
	}
	for _, n := range []string{contract.CheckpointMarker, contract.CheckpointAccepted, contract.CheckpointSending, contract.CheckpointAwaiting} {
		if s.known[n], err = read(s.mine, n); err != nil {
			return nil, err
		}
	}
	s.sent, s.copied = generation(s.known[contract.CheckpointMarker]), 0
	return s, nil
}

// copy makes at in to what p is in from, which nothing was there before.
func (s *saves) copy(from *os.Root, p string, to *os.Root, at string) error {
	st, err := from.Lstat(p)
	if err != nil {
		return err
	}
	if !st.IsDir() {
		err = put(from, p, to, at, func(n int64) { s.copied += n; s.progress() })
	} else {
		if at != "." {
			if err := named(p, to.Mkdir(at, 0o700|st.Mode().Perm())); err != nil {
				return err
			}
		}
		var es []fs.DirEntry
		if es, err = fs.ReadDir(from.FS(), p); err != nil {
			return err
		}
		for _, e := range es {
			if err := s.copy(from, path.Join(p, e.Name()), to, path.Join(at, e.Name())); err != nil {
				return err
			}
		}
	}
	if err == nil && to == s.mine {
		err = to.Lchown(at, s.uid, s.gid)
	}
	return err
}

// read is a small file's contents, nil without one.
func read(r *os.Root, name string) ([]byte, error) {
	st, err := r.Lstat(name)
	if localfs.Gone(err) {
		return nil, nil
	}
	if err != nil || !st.Mode().IsRegular() || st.Size() > 1<<20 {
		return nil, err
	}
	b, err := r.ReadFile(name)
	if localfs.Gone(err) { // another took its place just now
		return nil, nil
	}
	return b, err
}

func generation(marker []byte) int64 {
	var m struct {
		Myce struct {
			Generation int64 `json:"generation"`
		} `json:"myce_checkpoint"`
	}
	_ = json.Unmarshal(marker, &m)
	return m.Myce.Generation
}

// pass gives a small file to the other side if it says something new.
func (s *saves) pass(from, to *os.Root, name string) (bool, error) {
	b, err := read(from, name)
	if err != nil {
		return false, err
	}
	if b == nil || bytes.Equal(b, s.known[name]) {
		return false, nil
	}
	if err := s.write(to, name, b); err != nil {
		return false, err
	}
	s.known[name] = b
	return true, nil
}

// write puts a small file in place whole.
func (s *saves) write(to *os.Root, name string, b []byte) error {
	tmp := name + ".tmp"
	err := to.WriteFile(tmp, b, 0o644)
	if err == nil && to == s.mine {
		err = to.Lchown(tmp, s.uid, s.gid)
	}
	if err != nil {
		return err
	}
	return to.Rename(tmp, name)
}

// each shows the saves in a folder.
func each(r *os.Root, f func(name string, n int64)) {
	es, _ := fs.ReadDir(r.FS(), ".")
	for _, e := range es {
		if digits, ok := strings.CutPrefix(e.Name(), contract.CheckpointGenerationDir); ok && e.IsDir() {
			if n, err := strconv.ParseInt(digits, 10, 64); err == nil {
				f(e.Name(), n)
			}
		}
	}
}

// round passes on what is new on either side.
func (s *saves) round() error {
	if _, err := s.pass(s.theirs, s.mine, contract.CheckpointSending); err != nil {
		return err
	}
	accepted, err := s.pass(s.theirs, s.mine, contract.CheckpointAccepted)
	if err != nil {
		return err
	}
	var last struct {
		Generation int64 `json:"generation"`
	}
	_ = json.Unmarshal(s.known[contract.CheckpointAccepted], &last)
	if accepted { // the worker does the same with those it sees
		each(s.mine, func(name string, n int64) {
			if n < last.Generation {
				_ = s.mine.RemoveAll(name)
			}
		})
	}
	if err := s.newest(); err != nil {
		return err
	}
	if sending := generation(s.known[contract.CheckpointSending]); sending != 0 { // it says which one it still needs
		each(s.theirs, func(name string, n int64) {
			if n != last.Generation && n != sending && n < s.sent {
				_ = s.theirs.RemoveAll(name)
			}
		})
	}
	s.progress()
	_, err = s.pass(s.mine, s.theirs, contract.CheckpointAwaiting)
	return err
}

// newest gives the machine the newest finished save, its marker last.
func (s *saves) newest() error {
	marker, err := read(s.mine, contract.CheckpointMarker)
	if err != nil {
		return err
	}
	if marker == nil || bytes.Equal(marker, s.known[contract.CheckpointMarker]) {
		return nil
	}
	if n := generation(marker); n > 0 {
		name := contract.CheckpointGenerationDir + strconv.FormatInt(n, 10)
		if err := s.theirs.RemoveAll(savesFresh); err != nil {
			return err
		}
		s.copied = 0
		err := s.copy(s.mine, name, s.theirs, savesFresh)
		s.copied = 0
		if errors.Is(err, fs.ErrNotExist) {
			now, rerr := read(s.mine, contract.CheckpointMarker)
			if rerr == nil && !bytes.Equal(now, marker) {
				return nil // the job made another and took this one away
			}
			err = rerr // it is as incomplete there, which the worker says
		}
		if err != nil {
			return err
		}
		if _, err := s.theirs.Lstat(savesFresh); err == nil {
			if err := errors.Join(s.theirs.RemoveAll(name), s.theirs.Rename(savesFresh, name)); err != nil {
				return err
			}
		}
	}
	if err := s.write(s.theirs, contract.CheckpointMarker, marker); err != nil {
		return err
	}
	s.known[contract.CheckpointMarker], s.sent = marker, generation(marker)
	return nil
}

// progress says how far the save after the last one is, which decides how
// long a job that is being stopped may take over it.
func (s *saves) progress() {
	if time.Since(s.told) < time.Second {
		return
	}
	s.told = time.Now()
	var p struct {
		Generation int64 `json:"generation"`
		Hashed     int64 `json:"hashed"`
		Written    int64 `json:"written"`
	}
	b, _ := read(s.mine, savesProgress)
	_ = json.Unmarshal(b, &p)
	if p.Generation != s.sent+1 {
		p.Generation, p.Hashed = s.sent+1, 0
	}
	p.Written = s.copied
	_ = fs.WalkDir(s.mine.FS(), contract.CheckpointGenerationDir+strconv.FormatInt(p.Generation, 10), func(_ string, e fs.DirEntry, err error) error {
		if err == nil && e.Type().IsRegular() {
			if st, err := e.Info(); err == nil {
				p.Written += st.Size()
			}
		}
		return nil
	})
	if b, _ = json.Marshal(p); p.Written > 0 && !bytes.Equal(b, s.known[savesProgress]) && s.write(s.theirs, savesProgress, b) == nil {
		s.known[savesProgress] = b
	}
}

// keep passes saves on until over is closed, and then what is left. A save
// that this machine's disk can't hold as it is ends the job.
func (s *saves) keep(over chan struct{}, v *body.View) error {
	for {
		select {
		case <-over:
			err := s.round()
			return errors.Join(err, s.mine.Close(), s.theirs.Close())
		case <-time.After(200 * time.Millisecond):
		}
		if err := s.round(); errors.Is(err, errNames) {
			v.Distrust(fmt.Sprint("its save: ", err))
			<-over
			return err
		}
	}
}

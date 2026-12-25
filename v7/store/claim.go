package store

import (
	"cmp"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"

	"mycelium/v7/localfs"
)

// StandbyDir is the folder beside queue.db that holds a shipped queue: its
// log, the copy the log writes, and the database of the current run.
const StandbyDir = "standby"

// shippedLink then stands where the database was. It leads nowhere, so a
// release that doesn't know the log refuses to start. One that opened the
// database would decide things the log never heard of, and the log would
// overwrite them later.
const shippedLink = StandbyDir + "/needs-a-newer-myce/queue.db"

var errShipped = errors.New("store: this queue is copied to other machines, and its last decisions are in the " + StandbyDir + " folder beside it; start the queue instead")

// Claim makes this process the only one to touch a queue's files. Everything
// that changes them takes one first.
type Claim struct {
	path string // of the database, or of the link in its place
	lock *localfs.HeldLock
}

// Take claims the queue database at path, which need not exist yet.
func Take(path string) (*Claim, error) {
	// SQLite keeps its files beside the real database, and a rebuild replaces
	// it: neither may meet a symlink instead.
	real, followed := path, false
	for range 40 {
		// Split and the plain join below keep a "..", which means the folder
		// above where the links before it lead.
		dir, name := filepath.Split(real)
		dir, err := filepath.EvalSymlinks(cmp.Or(dir, "."))
		if err != nil {
			return nil, fmt.Errorf("store: open %s: %w", path, err)
		}
		real = filepath.Join(dir, name)
		to, err := os.Readlink(real)
		if err != nil || filepath.ToSlash(to) == shippedLink {
			break
		}
		if !filepath.IsAbs(to) {
			to = dir + string(filepath.Separator) + to
		}
		real, followed = to, true
	}
	c := &Claim{path: real}
	shipped, err := c.Shipped()
	if err != nil {
		return nil, err
	}
	if !shipped {
		if _, err := os.Stat(real); err != nil && (followed || !errors.Is(err, os.ErrNotExist)) {
			return nil, fmt.Errorf("store: open %s: %w", path, err)
		}
	}
	c.lock, err = lockDatabase(real)
	if err != nil {
		return nil, err
	}
	return c, nil
}

func (c *Claim) Close() error { return c.lock.Close() }

// File is a plain queue's database.
func (c *Claim) File() string { return c.path }

// Dir is the folder of a shipped queue.
func (c *Claim) Dir() string { return filepath.Join(filepath.Dir(c.path), StandbyDir) }

// Copy names a copy of the queue there that only the log writes. SQLite never
// opens it. A copy from another machine arrives under another id.
func (c *Claim) Copy(id string) string { return filepath.Join(c.Dir(), "copy-"+id+".db") }

// Copies lists them. More than one is there while a newer one takes over.
func (c *Claim) Copies() ([]string, error) {
	names, err := fs.Glob(os.DirFS(c.Dir()), "copy-*.db")
	for i, name := range names {
		names[i] = filepath.Join(c.Dir(), name)
	}
	return names, err
}

// Reading is a link to the database of the current or last run, for programs
// that look into it.
func (c *Claim) Reading() string { return filepath.Join(c.Dir(), "queue.db") }

func (c *Claim) showReaders(file string) error {
	to, err := filepath.Rel(c.Dir(), file)
	if err != nil {
		return err
	}
	return c.link(to, c.Reading())
}

// StandbyMark is in every folder of ours, so that nothing is done to another one
// that has its name.
const StandbyMark = "mycelium-queue"

func (c *Claim) mark() string { return filepath.Join(c.Dir(), StandbyMark) }

// MakeDir makes Dir. One that a start left when it was cut short will do.
func (c *Claim) MakeDir() error {
	if err := os.MkdirAll(c.Dir(), 0o700); err != nil {
		return err
	}
	if ours, err := exists(c.mark()); err != nil || ours {
		return err
	}
	if there, err := os.ReadDir(c.Dir()); err != nil {
		return err
	} else if len(there) != 0 {
		return fmt.Errorf("store: %s isn't the queue's: move it away, so that the queue can keep its log there", c.Dir())
	}
	f, err := os.OpenFile(c.mark(), os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return err
	}
	return errors.Join(f.Sync(), f.Close(), localfs.SyncParent(c.mark()), localfs.SyncParent(c.Dir()))
}

// removeDir takes the mark last.
func (c *Claim) removeDir() error {
	all, err := os.ReadDir(c.Dir())
	for _, e := range all {
		if e.Name() != StandbyMark {
			err = errors.Join(err, os.RemoveAll(filepath.Join(c.Dir(), e.Name())))
		}
	}
	if err != nil {
		return err
	}
	return os.RemoveAll(c.Dir())
}

// Shipped reports whether the queue is in Dir, and not a plain file.
func (c *Claim) Shipped() (bool, error) {
	info, err := os.Lstat(c.path)
	if errors.Is(err, os.ErrNotExist) || err == nil && info.Mode()&os.ModeSymlink == 0 {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	to, err := os.Readlink(c.path)
	return filepath.ToSlash(to) == shippedLink, err
}

// Ship makes the closed database the copy id in Dir, where its log is ready.
// One rename decides: before it the plain file is the queue, after it Dir is.
func (c *Claim) Ship(id string) error {
	if info, err := os.Stat(c.path + "-wal"); err == nil && info.Size() != 0 {
		return fmt.Errorf("store: %s is open elsewhere", c.path)
	}
	if err := syncFile(c.path); err != nil {
		return err
	}
	if err := os.Link(c.path, c.Copy(id)); err != nil {
		return err
	}
	if err := c.link(shippedLink, c.path); err != nil {
		return err
	}
	return c.moveMarks(c.path, c.Reading())
}

// Join prepares Dir for a copy from another machine.
func (c *Claim) Join() error {
	if shipped, err := c.Shipped(); err != nil || shipped {
		return err
	}
	copies, err := c.Copies()
	if err != nil {
		return err
	}
	for _, path := range append(copies, c.path) {
		if there, err := exists(path); err != nil {
			return err
		} else if there {
			return fmt.Errorf("store: this machine already holds a queue of its own: %s", path)
		}
	}
	if err := c.MakeDir(); err != nil {
		return err
	}
	return c.link(shippedLink, c.path)
}

// link puts a link at path in one step, whatever is there.
func (c *Claim) link(to, path string) error {
	next := filepath.Join(c.Dir(), "link")
	if err := os.Remove(next); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	if err := os.Symlink(filepath.FromSlash(to), next); err != nil {
		return err
	}
	if err := localfs.SyncParent(next); err != nil {
		return err
	}
	return localfs.RenameDurable(next, path)
}

// Plain makes the finished copy the plain database again and removes Dir. For a
// queue that is plain already, it removes what a Ship or Plain left when it was
// cut short.
func (c *Claim) Plain(copy string) error {
	shipped, err := c.Shipped()
	if err != nil {
		return err
	}
	if shipped {
		if err := syncFile(copy); err != nil {
			return err
		}
		if err := localfs.RenameDurable(copy, c.path); err != nil {
			return err
		}
	}
	if ours, err := exists(c.mark()); err != nil || !ours {
		return err
	}
	copies, err := c.Copies()
	if err != nil {
		return err
	}
	for _, copy := range copies {
		data, err := os.Lstat(copy)
		if err != nil {
			return err
		}
		// Ship makes two names for one file. Two files are two queues.
		if plain, err := os.Lstat(c.path); err != nil || !os.SameFile(plain, data) {
			return fmt.Errorf("store: %s holds a queue, but %s doesn't lead there: move away the one that isn't yours", c.Dir(), c.path)
		}
	}
	if len(copies) == 0 {
		if err := c.moveMarks(c.Reading(), c.path); err != nil {
			return err
		}
	}
	return c.removeDir()
}

// moveMarks keeps what is known about the database beside it.
func (c *Claim) moveMarks(from, to string) error {
	for _, suffix := range []string{damagedSuffix, uncleanSuffix, checkedSuffix, triedSuffix, keptSuffix} {
		if err := os.Rename(from+suffix, to+suffix); err != nil && !errors.Is(err, os.ErrNotExist) {
			return err
		}
	}
	return nil
}

func syncFile(path string) error {
	f, err := os.OpenFile(path, os.O_RDWR, 0)
	if err != nil {
		return err
	}
	return errors.Join(f.Sync(), f.Close())
}

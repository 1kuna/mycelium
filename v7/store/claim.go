package store

import (
	"cmp"
	"errors"
	"fmt"
	"os"
	"path/filepath"

	"mycelium/v7/localfs"
)

// StandbyDir is the folder beside queue.db that holds a shipped queue: its log
// and the database itself.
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

// Dir is the queue's folder of a shipped queue, and Data its database there.
func (c *Claim) Dir() string  { return filepath.Join(filepath.Dir(c.path), StandbyDir) }
func (c *Claim) Data() string { return filepath.Join(c.Dir(), "queue.db") }

// markName is in every folder of ours, so that nothing is done to another one
// that has its name.
const markName = "mycelium-queue"

func (c *Claim) mark() string { return filepath.Join(c.Dir(), markName) }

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
		if e.Name() != markName {
			err = errors.Join(err, os.RemoveAll(filepath.Join(c.Dir(), e.Name())))
		}
	}
	if err != nil {
		return err
	}
	return os.RemoveAll(c.Dir())
}

// Shipped reports whether the queue's database is Data, and not a plain file.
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

// Ship moves the closed database into Dir, where its log is ready. One rename
// decides: before it the plain file is the queue, after it Data is.
func (c *Claim) Ship() error {
	if info, err := os.Stat(c.path + "-wal"); err == nil && info.Size() != 0 {
		return fmt.Errorf("store: %s is open elsewhere", c.path)
	}
	if err := syncFile(c.path); err != nil {
		return err
	}
	if err := os.Link(c.path, c.Data()); err != nil {
		return err
	}
	if err := c.link(); err != nil {
		return err
	}
	return c.moveMarks(c.path, c.Data())
}

// Join prepares Dir for a copy from another machine.
func (c *Claim) Join() error {
	if shipped, err := c.Shipped(); err != nil || shipped {
		return err
	}
	for _, path := range []string{c.path, c.Data()} {
		if there, err := exists(path); err != nil {
			return err
		} else if there {
			return fmt.Errorf("store: this machine already holds a queue of its own: %s", path)
		}
	}
	if err := c.MakeDir(); err != nil {
		return err
	}
	return c.link()
}

func (c *Claim) link() error {
	next := filepath.Join(c.Dir(), "link")
	if err := os.Remove(next); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	if err := os.Symlink(filepath.FromSlash(shippedLink), next); err != nil {
		return err
	}
	if err := localfs.SyncParent(c.Data()); err != nil {
		return err
	}
	return localfs.RenameDurable(next, c.path)
}

// Plain makes the closed database a plain file again and removes Dir. It also
// removes what a Ship or Plain left when it was cut short.
func (c *Claim) Plain() error {
	shipped, err := c.Shipped()
	if err != nil {
		return err
	}
	if shipped {
		if err := syncFile(c.Data()); err != nil {
			return err
		}
		if err := localfs.RenameDurable(c.Data(), c.path); err != nil {
			return err
		}
	}
	if ours, err := exists(c.mark()); err != nil || !ours {
		return err
	}
	if data, err := os.Lstat(c.Data()); err == nil {
		// Ship makes two names for one file. Two files are two queues.
		if plain, err := os.Lstat(c.path); err != nil || !os.SameFile(plain, data) {
			return fmt.Errorf("store: %s holds a queue, but %s doesn't lead there: move away the one that isn't yours", c.Data(), c.path)
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	} else if err := c.moveMarks(c.Data(), c.path); err != nil {
		return err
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

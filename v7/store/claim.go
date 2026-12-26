package store

import (
	"bufio"
	"cmp"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log"
	"os"
	"path/filepath"
	"strings"

	"mycelium/v7/localfs"
)

// StandbyDir is the folder beside queue.db that holds a shipped queue: its
// log, the copy the log writes, and the database of the current run.
const StandbyDir = "standby"

// ProofFile lies beside StandbyDir, and shows whether the log in there is whole.
const ProofFile = "standby.proof"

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

// find follows path to the queue database, which need not exist yet.
func find(path string) (*Claim, error) {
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
	return c, nil
}

// Take claims the queue database at path, which need not exist yet.
func Take(path string) (*Claim, error) {
	c, err := find(path)
	if err == nil {
		c.lock, err = lockDatabase(c.path)
	}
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

// Proof is the file that shows whether the log in Dir is whole. It lies outside,
// so that a Dir which was put back to an earlier state doesn't bring its own.
func (c *Claim) Proof() string { return filepath.Join(filepath.Dir(c.path), ProofFile) }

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

// notes is the name beside which a shipped queue's checks keep what they found.
func (c *Claim) notes() string { return filepath.Join(c.Dir(), "queue.db") }

const runPrefix = "run-"

// NewRun makes a folder for the database that SQLite works on while this
// machine leads. Its name is new each time, so a program that still has an
// earlier run's database open can do nothing to this one's.
func (c *Claim) NewRun() (file string, err error) {
	dir, err := os.MkdirTemp(c.Dir(), runPrefix)
	return filepath.Join(dir, "queue.db"), err
}

// EndRuns removes the databases of earlier runs.
func (c *Claim) EndRuns() {
	all, err := filepath.Glob(filepath.Join(c.Dir(), runPrefix+"*"))
	for _, dir := range all {
		err = errors.Join(err, os.RemoveAll(dir))
	}
	if err != nil {
		log.Printf("queue: cannot remove an earlier run's database: %v", err)
	}
}

// Running is the database of the queue at path, which another process runs.
func Running(path string) (string, error) {
	c, err := find(path)
	if err != nil {
		return "", err
	}
	if shipped, err := c.Shipped(); err != nil || !shipped {
		return c.path, err
	}
	all, err := filepath.Glob(filepath.Join(c.Dir(), runPrefix+"*", "queue.db-wal")) // there once it is open
	if err != nil {
		return "", err
	}
	if len(all) != 1 { // or an earlier run's could not be removed
		return "", errors.New("the queue doesn't run on this computer now, which only holds a copy. Ask the one that runs it, or try again if this one is starting")
	}
	return strings.TrimSuffix(all[0], "-wal"), nil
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
	} else if shipped, err := c.Shipped(); err != nil {
		return err
	} else if len(there) != 0 && !shipped {
		return fmt.Errorf("store: %s isn't the queue's: move it away, so that the queue can keep its log there", c.Dir())
	}
	f, err := os.OpenFile(c.mark(), os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return err
	}
	return errors.Join(f.Sync(), f.Close(), localfs.SyncParent(c.mark()), localfs.SyncParent(c.Dir()))
}

// removeDir takes what says that the rest is left over last.
func (c *Claim) removeDir() error {
	all, err := os.ReadDir(c.Dir())
	for _, e := range all {
		if e.Name() != StandbyMark && e.Name() != filepath.Base(c.changing()) {
			err = errors.Join(err, os.RemoveAll(filepath.Join(c.Dir(), e.Name())))
		}
	}
	if err != nil {
		return err
	}
	for _, path := range []string{c.Proof(), c.changing()} {
		if err := os.Remove(path); err != nil && !errors.Is(err, os.ErrNotExist) {
			return err
		}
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

// changing is there while the queue moves into Dir or out of it. Whichever of
// the two the database's name leads to is then the whole queue, and the other
// one is left over.
func (c *Claim) changing() string { return filepath.Join(c.Dir(), "changing") }

// Settled forgets a Ship that was cut short after it had decided.
func (c *Claim) Settled() error {
	if err := os.Remove(c.changing()); err != nil {
		if errors.Is(err, os.ErrNotExist) {
			err = nil
		}
		return err
	}
	return errors.Join(localfs.SyncParent(c.changing()), os.RemoveAll(c.staged()))
}

// staged is the folder where a rewritten queue is made.
func (c *Claim) staged() string { return filepath.Join(c.Dir(), "staged") }

// Rewrite makes a copy of the closed database from, sealed with to or plain
// without it, for Ship or Plain to put in place whole. Until then a crash or a
// full disk costs nothing.
func (c *Claim) Rewrite(from string, to *Seal) (file string, err error) {
	if err := c.MakeDir(); err != nil {
		return "", err
	}
	if err := os.RemoveAll(c.staged()); err != nil {
		return "", err
	}
	defer func() {
		if err != nil {
			err = errors.Join(err, os.RemoveAll(c.staged()))
		}
	}()
	if err := os.Mkdir(c.staged(), 0o700); err != nil {
		return "", err
	}
	if pending, err := pendingWAL(from); err != nil || pending {
		return "", errors.Join(err, fmt.Errorf("store: %s is open elsewhere", from))
	}
	info, err := os.Stat(from)
	if err != nil {
		return "", err
	}
	file = filepath.Join(c.staged(), "queue.db")
	if err := RoomFor(uint64(info.Size())+64<<20, file); err != nil {
		return "", err
	}
	in, err := OpenPlain(from)
	if err != nil {
		return "", err
	}
	defer in.Close()
	f, err := os.OpenFile(file, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
	if err != nil {
		return "", err
	}
	read, write := bufio.NewReaderSize(in, 1<<20), bufio.NewWriterSize(f, 1<<20)
	if to != nil {
		err = to.sealTo(write, read)
	} else {
		_, err = io.Copy(write, read)
	}
	return file, errors.Join(err, write.Flush(), f.Sync(), f.Close())
}

// Ship makes file the copy id in Dir, where its log is ready, and that the
// queue. One rename decides.
func (c *Claim) Ship(file, id string) error {
	if pending, err := pendingWAL(c.path); err != nil || pending {
		return errors.Join(err, fmt.Errorf("store: %s is open elsewhere", c.path))
	}
	if err := localfs.WriteDurable(c.changing(), nil); err != nil {
		return err
	}
	if err := localfs.RenameDurable(file, c.Copy(id)); err != nil {
		return err
	}
	if err := c.link(shippedLink, c.path); err != nil {
		return err
	}
	return errors.Join(c.moveMarks(c.path, c.notes()), c.Settled())
}

// Join prepares Dir for a copy from another machine.
func (c *Claim) Join() error {
	if shipped, err := c.Shipped(); err != nil {
		return err
	} else if shipped {
		return c.MakeDir()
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

// Plain makes file the plain database and removes Dir. One rename decides.
// Without a file it removes what a Ship or Plain left when it was cut short
// beside a plain queue.
func (c *Claim) Plain(file string) error {
	if file != "" {
		if err := localfs.WriteDurable(c.changing(), nil); err != nil {
			return err
		}
		if err := localfs.RenameDurable(file, c.path); err != nil {
			return err
		}
	}
	if ours, err := exists(c.mark()); err != nil || !ours {
		return err
	}
	if left, err := exists(c.changing()); err != nil {
		return err
	} else if left {
		if err := c.moveMarks(c.notes(), c.path); err != nil {
			return err
		}
	} else if copies, err := c.Copies(); err != nil {
		return err
	} else if len(copies) != 0 {
		return fmt.Errorf("store: %s holds a queue, but %s doesn't lead there: move away the one that isn't yours", c.Dir(), c.path)
	}
	if err := c.removeDir(); err != nil {
		return fmt.Errorf("%w: %w", ErrLeftOver, err)
	}
	return nil
}

// ErrLeftOver says that the plain queue is whole, and a folder it has no use
// for couldn't be removed.
var ErrLeftOver = errors.New("store: what an earlier log left can't be removed")

// moveMarks keeps what is known about the database beside it.
func (c *Claim) moveMarks(from, to string) error {
	for _, suffix := range []string{damagedSuffix, uncleanSuffix, checkedSuffix, triedSuffix, keptSuffix} {
		if err := os.Rename(from+suffix, to+suffix); err != nil && !errors.Is(err, os.ErrNotExist) {
			return err
		}
	}
	return nil
}

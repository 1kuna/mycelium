package install

import (
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"

	"mycelium/v7/internal/memberfs"
)

// A hub's folder can be copied, for a rehearsal or a backup, and the copy has
// the same key. So the hub records which file on which disk is the original
// (home, beside the identity). In a copy the record doesn't match, and
// computers follow only a hub that says it is the original.

type home int

const (
	homeUnknown home = iota // never recorded, or this disk can't tell
	homeOriginal
	homeCopy
)

func homePath(identity string) string { return filepath.Join(filepath.Dir(identity), "home") }

// custody names the identity file itself: its key, disk, folder, inode and
// time of creation. A copy has another file, and one copied over a file that
// was there has another key.
func custody(identity string) (string, error) {
	_, pin, err := LoadIdentity(identity)
	if err != nil {
		return "", err
	}
	root, err := os.OpenRoot(filepath.Dir(identity))
	if err != nil {
		return "", err
	}
	defer root.Close()
	name := filepath.Base(identity)
	info, err := root.Lstat(name)
	if err != nil {
		return "", err
	}
	is, err := memberfs.Custody(root, name, info)
	return pin + " " + is, err
}

func homeOf(identity string) (home, error) {
	was, err := os.ReadFile(homePath(identity))
	if errors.Is(err, os.ErrNotExist) {
		return homeUnknown, nil
	}
	if err != nil {
		return homeUnknown, err
	}
	is, err := custody(identity)
	if err != nil {
		return homeUnknown, err
	}
	if is != string(was) {
		return homeCopy, nil
	}
	return homeOriginal, nil
}

// IsOriginal says whether this is the hub's own folder, not a copy.
func IsOriginal(identity string) bool {
	h, err := homeOf(identity)
	return err == nil && h == homeOriginal
}

// IsCopy says whether this folder is known to be a copy of a hub's.
func IsCopy(identity string) bool {
	h, _ := homeOf(identity)
	return h == homeCopy
}

// HomeNotice is what the hub's log says when computers won't follow it.
func HomeNotice(identity string) string {
	h, err := homeOf(identity)
	switch {
	case err != nil:
		return fmt.Sprintf("computers won't follow this hub to a new address: %v", err)
	case h == homeCopy:
		return "this is a copy of a hub, so it isn't announced and computers won't follow it. If it replaces the old one, turn that one off and run: myce queue claim"
	case h == homeUnknown:
		return "computers won't follow this hub to a new address until you run: myce queue claim"
	}
	return ""
}

func claim(identity string) error {
	is, err := custody(identity)
	if err != nil {
		return err
	}
	return writeFile(homePath(identity), []byte(is), 0o600)
}

// QueueDB is the installed queue's database.
func QueueDB() (string, error) {
	l, err := localLayout("", "queue")
	if err != nil {
		return "", err
	}
	prev, err := readPrevious(l.Config())
	if err == nil && prev.DB == "" {
		err = errors.New("no hub is installed here")
	}
	return prev.DB, err
}

// Claim makes this folder the original. db is the queue's database, by
// default the installed one's.
func Claim(db string, stdout io.Writer) error {
	if db == "" {
		var err error
		if db, err = QueueDB(); err != nil {
			return fmt.Errorf("%w. Name its database: myce queue claim /PATH/TO/queue.db", err)
		}
	}
	if err := claim(IdentityPath(filepath.Dir(db))); err != nil {
		return err
	}
	_, err := fmt.Fprintln(stdout, "This is the hub now. Its computers follow it when its address changes. Keep the old one off.")
	return err
}

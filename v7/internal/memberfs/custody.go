package memberfs

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"mycelium/v7/contract"
)

var (
	ErrMemberCopy = errors.New("member storage differs from the provisioned original")
	ErrVolumeID   = errors.New("persistent volume identity unavailable")
	ErrBirthTime  = errors.New("filesystem did not supply an object creation time")
)

// DirectoryID is also the identity recorded for live seed pins and their
// pending cleanup. Recovery must recognize those directories after remount.
func DirectoryID(root *os.Root) (string, error) {
	parent, err := root.Stat(".")
	if err != nil {
		return "", err
	}
	return incarnation(root, ".", parent)
}

// LockIdentity appears in the pending basename, including on Windows.
func LockIdentity(root *os.Root, name string, info os.FileInfo) (string, error) {
	id, err := incarnation(root, name, info)
	return strings.ReplaceAll(id, ":", "-"), err
}

// Custody binds a database to the original parent and file incarnations.
// A hard link in a different directory or under a different basename would
// give SQLite a second set of WAL sidecars. The staged log is measured at
// its witness name but bound to its final basename before publication.
func Custody(root *os.Root, role, name, final string, expected os.FileInfo) (string, error) {
	if !filepath.IsLocal(name) || filepath.Base(name) != name || name == "." {
		return "", CopyHold(role)
	}
	dirID, err := DirectoryID(root)
	if err != nil {
		return "", StorageHold(role, root.Name(), err)
	}
	current, err := root.Lstat(name)
	if err != nil {
		return "", StorageHold(role, root.Name(), err)
	}
	if !current.Mode().IsRegular() || !os.SameFile(current, expected) {
		return "", CopyHold(role)
	}
	fileID, err := incarnation(root, name, current)
	if err != nil {
		return "", StorageHold(role, root.Name(), err)
	}
	return fmt.Sprintf("%s/%s/%s", dirID, fileID, final), nil
}

func CopyHold(role string) error {
	reason := contract.Reason{
		Code: contract.ReasonCustodyUnconfirmed, Owner: contract.OwnerOperator,
		Detail: fmt.Sprintf("The %s database or its directory differs from the provisioned original", role),
		Clears: "Both databases match the original member storage.",
		Next:   "Quarantine the copy and recover the original queue and log. If the originals are lost, keep activation closed and plan a new cluster with a new seal.",
	}
	return &BootstrapHold{Hold: reason.Hold(), Cause: ErrMemberCopy}
}

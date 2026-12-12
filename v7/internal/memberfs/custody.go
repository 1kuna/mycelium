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
// give SQLite a second set of WAL sidecars.
func Custody(root *os.Root, role, name string, expected os.FileInfo) (string, error) {
	return StagedCustody(root, root, role, name, name, expected)
}

// StagedCustody measures the private inode through its staging root and
// binds it to the directory and basename it will use after publication.
func StagedCustody(root, staging *os.Root, role, name, final string, expected os.FileInfo) (string, error) {
	if !filepath.IsLocal(name) || filepath.Base(name) != name || name == "." {
		return "", CopyHold(role)
	}
	dirID, err := DirectoryID(root)
	if err != nil {
		return "", StorageHold(role, root.Name(), err)
	}
	current, err := staging.Lstat(name)
	if err != nil {
		return "", StorageHold(role, staging.Name(), err)
	}
	if !current.Mode().IsRegular() || !os.SameFile(current, expected) {
		return "", CopyHold(role)
	}
	fileID, err := incarnation(staging, name, current)
	if err != nil {
		return "", StorageHold(role, staging.Name(), err)
	}
	return fmt.Sprintf("%s/%s/%s", dirID, fileID, final), nil
}

func CopyHold(role string) error {
	return CustodyHold(role, ErrMemberCopy)
}

// CustodyHold preserves the probe error when the record cannot be read.
func CustodyHold(role string, cause error) error {
	reason := contract.Reason{
		Code: contract.ReasonCustodyUnconfirmed, Owner: contract.OwnerOperator,
		Detail: fmt.Sprintf("Cannot verify the %s database and its directory: %v", role, cause),
		Clears: "Both databases match the original member storage.",
		Next:   "Quarantine the copy and recover the original queue and log. If the originals are lost, keep activation closed and plan a new cluster with a new seal.",
	}
	if role == "seed" {
		reason.Clears = "The published seed matches its original file, directory and basename."
		reason.Next = "Quarantine the suspect copy and recover the original published seed. If its custody cannot be verified, finish staging cleanup and take a fresh backup."
	}
	return &BootstrapHold{Hold: reason.Hold(), Cause: cause}
}

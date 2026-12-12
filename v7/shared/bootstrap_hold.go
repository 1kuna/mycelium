package shared

import (
	"crypto/rand"
	"errors"
	"os"
	"path/filepath"

	"mycelium/v7/contract"
)

// BootstrapHold is also returned by OpenDriver before a queue exists to
// publish status. Callers can extract the same hold used by job waits.
type BootstrapHold struct {
	Hold  *contract.Hold
	cause error
}

func (e *BootstrapHold) Error() string { return e.Hold.Detail + ". " + e.Hold.Next }
func (e *BootstrapHold) Unwrap() error { return e.cause }

var ErrBootstrapFilesystem = errors.New("shared: bootstrap filesystem lacks required capabilities")

func stagingHold(detail string, cause error) error {
	reason := contract.Reason{
		Code: contract.ReasonCustodyUnconfirmed, Owner: contract.OwnerOperator,
		Detail: detail, Clears: "The member has no unverified staging files.",
		Next: "Move the unverified staging files to a quarantine directory, then retry. Never delete them.",
	}
	return &BootstrapHold{reason.Hold(), errors.Join(ErrInvalidBootstrap, cause)}
}

func probeBootstrap(root *os.Root, mark func(*os.File, string) error) error {
	if err := checkBootstrapFiles(root, mark); err != nil {
		reason := contract.Reason{
			Code: contract.ReasonStorageDown, Owner: contract.OwnerOperator,
			Detail: "Replicated queue storage failed the hard link and extended attribute probe",
			Clears: "The queue directory passes both filesystem checks.",
			Next:   "Use a local filesystem supporting hard links and user extended attributes, then retry.",
		}
		return &BootstrapHold{reason.Hold(), errors.Join(ErrBootstrapFilesystem, err)}
	}
	return nil
}

func checkBootstrapFiles(root *os.Root, mark func(*os.File, string) error) (err error) {
	name := ".queue-probe-" + rand.Text()
	file, err := root.OpenFile(name, os.O_EXCL|os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		return err
	}
	info, statErr := file.Stat()
	err = errors.Join(statErr, mark(file, name), file.Close())
	if statErr != nil {
		return err
	}
	remove := func(path string) {
		if matchErr := (logStage{root: root}).matches(path, info); matchErr != nil {
			err = errors.Join(err, matchErr)
			return
		}
		err = errors.Join(err, root.Remove(path))
	}
	defer remove(name)
	if err != nil {
		return err
	}
	link := name + ".link"
	if err := root.Link(name, link); err != nil {
		return err
	}
	defer remove(link)
	alias, err := root.Open(link)
	if err != nil {
		return err
	}
	return errors.Join(checkAttempt(alias, name), alias.Close())
}

func checkMemberStorage(path, queuePath string) error {
	root, err := os.OpenRoot(filepath.Dir(path))
	if err != nil {
		return err
	}
	defer root.Close()
	if err := probeBootstrap(root, markAttempt); err != nil {
		return err
	}
	if queuePath != "" && filepath.Dir(queuePath) != filepath.Dir(path) {
		queue, err := os.OpenRoot(filepath.Dir(queuePath))
		if err != nil {
			return err
		}
		defer queue.Close()
		if err := probeBootstrap(queue, markAttempt); err != nil {
			return err
		}
	}
	return withBootstrapLock(root, filepath.Base(path), (*os.File).Sync, nil)
}

package shared

import (
	"errors"
	"os"
	"path/filepath"

	"mycelium/v7/contract"
	"mycelium/v7/internal/memberfs"
)

func stagingHold(detail string, cause error) error {
	reason := contract.Reason{
		Code: contract.ReasonCustodyUnconfirmed, Owner: contract.OwnerOperator,
		Detail: detail, Clears: "The member has no unverified staging files.",
		Next: "Move the unverified staging files to a quarantine directory, then retry. Never delete them.",
	}
	return &memberfs.BootstrapHold{Hold: reason.Hold(), Cause: errors.Join(ErrInvalidBootstrap, cause)}
}

func checkMemberStorage(path, queuePath string) error {
	if queuePath == "" {
		log, err := memberfs.OpenLog(path)
		if err != nil {
			return err
		}
		defer log.Close()
		return withBootstrapLock(log, filepath.Base(path), (*os.File).Sync, nil)
	}
	roots, err := (memberfs.Paths{Log: path, Queue: queuePath}).Open()
	if err != nil {
		return err
	}
	defer roots.Close()
	return withBootstrapLock(roots.Log, filepath.Base(path), (*os.File).Sync, nil)
}

package shared

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"

	"mycelium/v7/contract"
	"mycelium/v7/internal/memberfs"
)

func membershipHold(err error) error {
	reason := contract.Reason{
		Code: contract.ReasonCustodyUnconfirmed, Owner: contract.OwnerOperator,
		Detail: fmt.Sprintf("Invalid bootstrap membership: %v", err),
		Clears: "The initial voters, learners and assigned member ID agree with the membership plan.",
		Next:   "Verify exactly three initial voters and distinct valid IDs for all voters and learners. Use the assigned member ID from the sealed membership.",
	}
	return &memberfs.BootstrapHold{Hold: reason.Hold(), Cause: errors.Join(ErrInvalidBootstrap, err)}
}

func occupiedLogHold(name string) error {
	reason := contract.Reason{
		Code: contract.ReasonCustodyUnconfirmed, Owner: contract.OwnerOperator,
		Detail: fmt.Sprintf("The log destination %q is occupied", name),
		Clears: "The log destination is unused.",
		Next:   "Preserve the existing log and verify its owner. Retry the same member ID at an unused log destination.",
	}
	return &memberfs.BootstrapHold{Hold: reason.Hold(), Cause: os.ErrExist}
}

func bootstrapBusyHold(err error) error {
	reason := contract.Reason{
		Code: contract.ReasonCustodyUnconfirmed, Owner: contract.OwnerOperator,
		Detail: "Another bootstrap holds the log lock.",
		Clears: "The active bootstrap has released the log lock.",
		Next:   "Wait for the active bootstrap to finish and verify its result before retrying.",
	}
	return &memberfs.BootstrapHold{Hold: reason.Hold(), Cause: err}
}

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

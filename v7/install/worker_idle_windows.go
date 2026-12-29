package install

import (
	"context"
	"errors"
)

func (s Setup) lockWorkerInstall() (func(), error) {
	return nil, errors.New("use the Windows personal worker installer")
}

func (s Setup) checkWorkerIdle(context.Context) error { return nil }

func (Layout) macWorkerUnloaded(context.Context) bool { return false }

func (Layout) requireMacWorkerOwner(int, int) error {
	return errors.New("use the Windows personal worker installer")
}

package install

import (
	"context"
	"errors"
)

func (s Setup) lockWorkerInstall() (func(), error) {
	return nil, errors.New("use the Windows personal worker installer")
}

func (s Setup) checkWorkerIdle(context.Context) error        { return nil }
func (s Setup) checkInstallIdle(context.Context, bool) error { return nil }

func (Layout) macServiceUnloaded(context.Context) (bool, bool) { return false, false }
func (Setup) checkMacWorkerProcessesIdle(context.Context) error {
	return errors.New("use the Windows personal worker installer")
}

func (Layout) requireMacWorkerOwner(int, int) error {
	return errors.New("use the Windows personal worker installer")
}

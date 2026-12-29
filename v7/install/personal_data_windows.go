package install

import (
	"context"
	"errors"
	"io"

	"mycelium/v7/contract"
)

func linkPersonalData(Layout, string) error {
	return errors.New("use the Windows app to choose worker storage")
}

func movePersonalData(context.Context, Layout, string, io.Writer) error {
	return errors.New("use the Windows app to move worker storage")
}

func (Layout) uninstallPersonalData(context.Context, contract.NodeConfig, io.Writer) error {
	return nil
}

func (l Layout) personalDataRecord() string { return "" }

func removeMacWorkerState(string) error {
	return errors.New("use the Windows personal worker installer")
}

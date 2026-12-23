package install

import (
	"context"
	"io"
	"os"

	"mycelium/v7/client"
	"mycelium/v7/contract"
)

func workerUnitCmd(ctx context.Context, l Layout, dry bool, stdout io.Writer) error {
	if !dry {
		unlock, err := (Setup{Layout: l}).lockWorkerInstall()
		if err != nil {
			return err
		}
		defer unlock()
	}
	n, err := client.ReadInstalled(l.Config())
	if err != nil {
		return err
	}
	s := Setup{Layout: l, Node: n, priorSlice: n.Slice}
	if dry {
		_, err := io.WriteString(stdout, s.UnitText())
		return err
	}
	if err := s.checkWorkerIdle(ctx); err != nil {
		return err
	}
	if _, err := os.Stat(l.Binary()); err != nil {
		return err
	}
	return s.applyUnit(ctx)
}

// WorkerService says whether the installed unit is the one this release
// generates. A changed unit applies through install worker --service-only.
func WorkerService(n contract.NodeConfig, config, exe string) string {
	l, err := localLayout("", "worker")
	if err != nil || config != l.Config() || exe != l.Binary() {
		return "unmanaged"
	}
	got, err := os.ReadFile(l.Unit())
	switch {
	case err != nil:
		return "unknown: unit unreadable"
	case string(got) != (Setup{Layout: l, Node: n}).UnitText():
		return "pending: local unit differs from generated unit"
	}
	return "current"
}

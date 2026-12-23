package core

import (
	"bytes"
	"context"
	"errors"

	"mycelium/v7/contract"
	"mycelium/v7/internal/paged"
)

// UpgradeReturnedMember approves a release under exclusive writer custody.
func UpgradeReturnedMember(ctx context.Context, id uint64, root paged.Root, seal contract.TerminalSeal, profile contract.QueueCluster, dir, scratch string, limits paged.Limits, alerts func(contract.View) []contract.Alert, install orderedInstaller, approve func([]byte) ([]byte, error)) (err error) {
	m, data, err := openReturned(ctx, id, root, seal, profile, dir, scratch, limits, Config{Clock: contract.SystemClock{}}, alerts, install)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, m.Close(), data.Close()) }()
	old, err := m.Setting(ctx, contract.SettingRelease)
	if err != nil {
		return err
	}
	next, err := approve(old)
	if err != nil {
		return err
	}
	if bytes.Equal(old, next) {
		return nil
	}
	return m.SetSetting(ctx, contract.SettingRelease, next)
}

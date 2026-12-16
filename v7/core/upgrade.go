package core

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"

	"mycelium/v7/contract"
	"mycelium/v7/internal/paged"
)

// Only the terminal owner has a local release input. Its digest binds the
// private step cursor to these exact approved bytes across an interrupted run.
type offlineRelease struct{}

// UpgradeReturnedMember publishes approval and the converted projection
// together. The approved release also identifies an already completed retry.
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
	if !bytes.Equal(old, next) {
		if _, err := settingChange(contract.SettingRelease, next); err != nil {
			return err
		}
		ctx = context.WithValue(ctx, offlineRelease{}, next)
	}
	return m.activate(ctx, seal.Term)
}

func LegacyPartial(err error) bool {
	var ids partialRecords
	return errors.As(err, &ids)
}

// RehearseUpgrade uses the same activation inventory and closure check as
// apply. Only the exclusive physical writer may publish the resulting index.
func RehearseUpgrade(ctx context.Context, dir string, out io.Writer) error {
	return paged.ReadBackup(ctx, dir, func(v *paged.View) error {
		if active, err := hasJobFacts(v); err != nil {
			return err
		} else if active {
			return errors.New("queue: copy already upgraded")
		}
		clock := contract.SystemClock{}
		start := clock.Now()
		var x activation
		asOf, err := activationClock(v)
		if err != nil {
			return err
		}
		err = x.scan(v, asOf)
		x.report(out, asOf)
		elapsed := clock.Now().Sub(start)
		fmt.Fprintf(out, "preflight=%v live=%d finished=%d attempts=%d rows_per_second=%.0f\n", elapsed, x.live, x.finished, x.attempts, float64(x.live+x.finished+x.attempts)/elapsed.Seconds())
		if err == nil {
			fmt.Fprintln(out, "legacy_partial=0")
		}
		return err
	})
}

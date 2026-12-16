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

// UpgradeReturnedMember holds the physical writer from approval validation
// through both durable decisions. A crash after activation resumes at release
// approval. Only a pre-publication partial record permits the old binary back.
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
	if err := m.activate(ctx, seal.Term); err != nil {
		return err
	}
	if bytes.Equal(old, next) {
		return nil
	}
	return m.SetSetting(ctx, contract.SettingRelease, next)
}

// LegacyPartialSummary bounds the deployment log. The offline rehearsal
// retains the full error with every affected identity and failing reader.
func LegacyPartialSummary(err error) string {
	var ids partialRecords
	if !errors.As(err, &ids) {
		return ""
	}
	return ids.summary(5)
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
		err := x.scan(v, start)
		elapsed := clock.Now().Sub(start)
		fmt.Fprintf(out, "preflight=%v live=%d finished=%d attempts=%d rows_per_second=%.0f\n", elapsed, x.live, x.finished, x.attempts, float64(x.live+x.finished+x.attempts)/elapsed.Seconds())
		if err == nil {
			fmt.Fprintln(out, "legacy_partial=0")
		}
		return err
	})
}

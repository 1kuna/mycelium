package core

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/internal/paged"
	"mycelium/v7/store"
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

func LegacyPartial(err error) bool {
	var ids partialRecords
	return errors.As(err, &ids)
}

// RehearseUpgrade writes only to a logical restore in empty scratch space.
// Report the activation separately from the copy and the inventory walk.
func RehearseUpgrade(ctx context.Context, dir, scratch string, out io.Writer) (err error) {
	limits := paged.Limits{DiskBytes: 1 << 40, SnapshotBytes: 256 << 30, PinnedBytes: 512 << 30, Lifetime: time.Hour}
	data, err := paged.RehearseCopy(ctx, dir, scratch, limits)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, data.Close()) }()
	return rehearseActivation(ctx, newCommandExecutor(data, scratch, nil, nil), out)
}

func rehearseActivation(ctx context.Context, e *executor, out io.Writer) error {
	if err := e.data.PrepareIndex(ctx); err != nil {
		return err
	}
	owner := &terminalOwner{clock: contract.SystemClock{}, ctx: ctx, term: e.data.Current().Term, exec: e}
	m := &Member{memberOwner: owner, exec: e, clock: owner.clock}
	var live, finished int
	if err := e.data.ReadActivation(ctx, func(v *paged.View) error {
		if active, err := hasJobFacts(v); err != nil {
			return err
		} else if active {
			return errors.New("queue: copy already upgraded")
		}
		if err := readWorkerJSON(v, readinessKey, &m.opened); err != nil && !errors.Is(err, paged.ErrMissing) {
			return err
		}
		return nil
	}); err != nil {
		return err
	}
	start := owner.clock.Now()
	err := m.activate(ctx, owner.term)
	fmt.Fprintf(out, "activation=%v\n", owner.clock.Now().Sub(start))
	if err == nil {
		fmt.Fprintln(out, "legacy_partial=0")
	}
	if countErr := e.data.ReadActivation(ctx, func(v *paged.View) error {
		return planRows(v, store.Jobs, func(v *paged.View, row int64) error {
			key, err := store.LiveJobData(v, row)
			if err != nil {
				return err
			}
			var j pagedJob
			if err := readJSON(v, key, &j); err != nil {
				return err
			}
			if j.State.Terminal() {
				finished++
			} else {
				live++
			}
			return nil
		})
	}); countErr != nil {
		return errors.Join(err, countErr)
	}
	fmt.Fprintf(out, "live=%d finished=%d\n", live, finished)
	return err
}

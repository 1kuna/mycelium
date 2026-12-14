package worker

import (
	"context"
	"crypto/rand"
	"errors"
	"os"
	"slices"

	"mycelium/v7/contract"
)

// RegisterOff registers a new app-managed worker with no offers, then leaves
// it off using the same queue state as the switch. No runner is started.
func RegisterOff(ctx context.Context, api interface {
	Checkin(context.Context, contract.Checkin) (contract.CheckinReply, error)
	Leave(context.Context, string, bool) (bool, error)
}, p contract.Prober, n contract.NodeConfig, version string) error {
	inv, err := p.Inventory(ctx)
	if err != nil {
		return err
	}
	// A Windows worker's sandbox lives in its WSL lane, not on the host.
	if !slices.ContainsFunc(inv.ExecutionLanes(), func(l contract.ExecutionLane) bool { return len(l.Sandbox) > 0 }) {
		return errors.New("the worker needs a working kernel sandbox before joining")
	}
	path := sessionPath(n.StateRoot)
	session, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		session = []byte(rand.Text())
		err = os.WriteFile(path, session, 0o600)
	}
	if err != nil {
		return err
	}
	ledger, err := readLedger(custodyDir(n.StateRoot))
	if err != nil {
		return err
	}
	now := (contract.SystemClock{}).Now()
	inv.Personal = true
	reply, err := api.Checkin(ctx, contract.Checkin{
		Machine: n.Host, Session: string(session), Ledger: ledger, Version: version, Inventory: &inv,
		Sample: contract.Sample{At: now, Owner: contract.OwnerPresence{Personal: true}, MemoryStale: true},
	})
	if err != nil || reply.Leaving {
		return err
	}
	_, err = api.Leave(ctx, n.Host, true)
	return err
}

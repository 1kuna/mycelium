package installation

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
)

type ExchangeTicket func(ctx context.Context, address, pin, ticket string) ([]byte, error)

type PendingEnrollment struct {
	path   string
	unlock func()
}

type authority struct {
	Version     int    `json:"version"`
	Fingerprint string `json:"fingerprint"`
	Token       string `json:"token"`
	Address     string `json:"address"`
}

// OpenBootstrap serializes fresh enrollment and upgrades without owning the
// worker's spool lock.
func OpenBootstrap(state string) (*PendingEnrollment, error) {
	if err := privateDirectory(state); err != nil {
		return nil, err
	}
	unlock, err := lockFile(filepath.Join(state, "enroll.lock"))
	if err != nil {
		return nil, errors.New("another enrollment is active; wait for it to finish")
	}
	return &PendingEnrollment{path: filepath.Join(state, "invitation.json"), unlock: unlock}, nil
}

func (pending *PendingEnrollment) Path() string { return pending.path }

// Resolve saves the first redeemed invitation while the enrollment lock is
// held. A resumed invocation reads the existing authority without spending
// another ticket.
func (pending *PendingEnrollment) Resolve(ctx context.Context, address, pin, ticket string, exchange ExchangeTicket) (bool, error) {
	if pending.unlock == nil {
		return false, errors.New("enrollment lock is required")
	}
	var raw json.RawMessage
	switch err := readJSON(pending.path, &raw); {
	case errors.Is(err, os.ErrNotExist):
		if exchange == nil || ticket == "" {
			return false, errors.New("enrollment requires a private ticket")
		}
		raw, err = exchange(ctx, address, pin, ticket)
		if err != nil {
			return false, err
		}
		if err := checkAuthority(raw, address, pin); err != nil {
			return false, err
		}
		if err := publish(Artifact{pending.path, raw, 0600}); err != nil {
			return false, err
		}
		return false, nil
	case err != nil:
		return false, err
	default:
		if err := checkAuthority(raw, address, pin); err != nil {
			return false, errors.New("pending enrollment belongs to another mycelium; preserve its private authority and resolve explicitly")
		}
		return true, nil
	}
}

func (pending *PendingEnrollment) Close() {
	if pending.unlock != nil {
		pending.unlock()
		pending.unlock = nil
	}
}

func checkAuthority(raw []byte, address, pin string) error {
	var i authority
	if json.Unmarshal(raw, &i) != nil || i.Version != 1 || i.Token == "" || i.Address != address || i.Fingerprint != pin {
		return errors.New("invitation does not match pinned enrollment authority")
	}
	return nil
}

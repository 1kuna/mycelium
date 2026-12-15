package install

import (
	"bytes"
	"crypto/sha256"
	"encoding/base32"
	"encoding/json"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/internal/command"
)

// OrderedSetting is the deterministic part of the authenticated install
// handlers. Local staging, listener identity and transport stay at the edge.
func OrderedSetting(op command.Op, body []byte, f command.Facts, read func(string, any) (bool, error)) (key string, value any, reply json.RawMessage, err error) {
	d := json.NewDecoder(bytes.NewReader(body))
	d.DisallowUnknownFields()
	now := time.Unix(0, f.Clock).UTC()
	switch op {
	case command.Invite:
		var req struct {
			ExpiresSeconds int `json:"expires_seconds"`
		}
		if err = d.Decode(&req); err != nil {
			return
		}
		record, ok := NewInvite(req.ExpiresSeconds, now)
		if !ok {
			err = command.ErrFormat
			return
		}
		sum := sha256.Sum256(append([]byte("invite/"), f.Seed[:]...))
		ticket := base32.StdEncoding.WithPadding(base32.NoPadding).EncodeToString(sum[:16])
		key = InviteKey(ticket)
		var exists bool
		exists, err = read(key, new(InviteRecord))
		if err != nil {
			return
		}
		if exists {
			err = command.ErrConflict
			return
		}
		value = record
		reply, err = json.Marshal(ticket)
	case command.Redeem:
		var req struct {
			Ticket string `json:"ticket"`
			Host   string `json:"host"`
		}
		if err = d.Decode(&req); err != nil {
			return
		}
		key = InviteKey(req.Ticket)
		var old InviteRecord
		var found bool
		found, err = read(key, &old)
		if err != nil {
			return
		}
		if !found || !old.Consume(now) {
			err = command.ErrConflict
			return
		}
		value = old
	case command.SetRelease, command.ReconcileRelease:
		key = contract.SettingRelease
		var old Release
		var found bool
		found, err = read(key, &old)
		if err != nil {
			return
		}
		if op == command.ReconcileRelease {
			if !found || len(old.Targets) > 0 {
				return
			}
			old.EnableTargets()
			value = old
			return
		}
		var approval Approval
		if err = d.Decode(&approval); err != nil {
			return
		}
		var next Release
		next, err = Approve(approval, old, found)
		if err != nil {
			return
		}
		if found && next.sameTarget(old) {
			return
		}
		// A staged local upgrade withholds targets until the running binary
		// has confirmed that release against the same base.
		if f.Generation != 0 {
			next.Targets = nil
		}
		value = next
	default:
		err = command.ErrFormat
	}
	return
}

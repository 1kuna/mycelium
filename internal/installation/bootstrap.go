package installation

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"net/url"
	"os"
	"path/filepath"
)

type ExchangeTicket func(ctx context.Context, address, pin, ticket string) ([]byte, error)

type PendingEnrollment struct {
	Invitation []byte
	path       string
	unlock     func()
}

type authority struct {
	Version     int    `json:"version"`
	Fingerprint string `json:"fingerprint"`
	Token       string `json:"token"`
	Address     string `json:"address"`
}

// BeginBootstrap verifies the release and pins before acquiring the
// enrollment lock. Redeemed authority is saved before the install can apply
// host changes, so an interrupted attempt does not spend a second ticket.
func BeginBootstrap(ctx context.Context, state, executable, version string, request BootstrapRequest,
	input io.Reader, exchange ExchangeTicket) (*PendingEnrollment, error) {
	if request.Version != version {
		return nil, errors.New("release version mismatch before install")
	}
	if request.Digest != "" {
		digest, err := digestFile(executable)
		if err != nil {
			return nil, err
		}
		if hex.EncodeToString(digest) != request.Digest {
			return nil, errors.New("release checksum refused before install")
		}
	}
	if !validOrigin(request.Queue) || !validFingerprint(request.Pin) {
		return nil, errors.New("enrollment requires a pinned HTTPS queue")
	}
	ticket, err := request.ReadTicket(input)
	if err != nil {
		return nil, err
	}
	pending, err := OpenBootstrap(state)
	if err != nil {
		return nil, err
	}
	if _, err = pending.Resolve(ctx, request.Queue, request.Pin, ticket, exchange); err != nil {
		pending.Close()
		return nil, err
	}
	return pending, nil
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
		pending.Invitation = raw
		return false, nil
	case err != nil:
		return false, err
	default:
		if err := checkAuthority(raw, address, pin); err != nil {
			return false, errors.New("pending enrollment belongs to another mycelium; preserve its private authority and resolve explicitly")
		}
		pending.Invitation = raw
		return true, nil
	}
}

func (pending *PendingEnrollment) Close() {
	if pending.unlock != nil {
		pending.unlock()
		pending.unlock = nil
	}
}

// ConfirmInstalled retires the bootstrap copy after the installed private
// file proves the same authority. Failure keeps the bootstrap copy recoverable.
func (pending *PendingEnrollment) ConfirmInstalled(path string) error {
	if pending.unlock == nil || path == pending.path {
		return errors.New("enrollment does not hold a distinct installed invitation")
	}
	var saved json.RawMessage
	if err := readJSON(path, &saved); err != nil {
		return err
	}
	var expected, installed bytes.Buffer
	if json.Compact(&expected, pending.Invitation) != nil || json.Compact(&installed, saved) != nil ||
		!bytes.Equal(expected.Bytes(), installed.Bytes()) {
		return errors.New("installed invitation differs from pending authority")
	}
	return removeDurable(pending.path)
}

func checkAuthority(raw []byte, address, pin string) error {
	var i authority
	if json.Unmarshal(raw, &i) != nil || i.Version != 1 || i.Token == "" || i.Address != address || i.Fingerprint != pin {
		return errors.New("invitation does not match pinned enrollment authority")
	}
	return nil
}

func validFingerprint(pin string) bool {
	data, err := hex.DecodeString(pin)
	return err == nil && len(data) == sha256.Size
}

func validOrigin(origin string) bool {
	u, err := url.Parse(origin)
	return err == nil && u.Scheme == "https" && u.Hostname() != "" && u.User == nil &&
		u.RawQuery == "" && u.Fragment == "" && (u.Path == "" || u.Path == "/")
}

func digestFile(path string) ([]byte, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	h := sha256.New()
	_, err = io.Copy(h, f)
	return h.Sum(nil), errors.Join(err, f.Close())
}

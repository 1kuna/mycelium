package myce

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"time"
)

type InviteOptions struct {
	Source, IdentityDir, Address   string
	Private, ExplicitIdentity      bool
	Manifest, Key, Origin, CA, Out string
	TTL                            time.Duration
}

// IssueInvite uses the saved joining authority and returns the onboarding command.
func IssueInvite(ctx context.Context, opts InviteOptions) (string, error) {
	var invitation Invitation
	var err error
	if opts.Source != "" && !opts.ExplicitIdentity {
		invitation, err = ReadInvitation(opts.Source)
		invitation.Address = invitation.SavedJoiningAddress(opts.Source)
	} else {
		// An installed worker's private joining file is already the authority. Never
		// read a fleet EnvironmentFile or create an identity merely to issue an invite.
		home, e := os.UserHomeDir()
		if e != nil {
			return "", e
		}
		saved, e := ReadServiceConfig(filepath.Join(home, ".local", "share", "mycelium", "worker", "config.json"))
		if !opts.ExplicitIdentity && e == nil && saved.JoiningFile != "" {
			invitation, err = ReadInvitation(saved.JoiningFile)
			invitation.Address = invitation.SavedJoiningAddress(saved.JoiningFile)
		} else {
			if _, err = os.Stat(filepath.Join(opts.IdentityDir, "identity.json")); err == nil {
				var identity JoiningIdentity
				identity, err = LoadJoiningIdentity(opts.IdentityDir)
				invitation = Invitation{Version: 1, Fingerprint: identity.Fingerprint(), Token: os.Getenv("MYCE_TOKEN")}
			}
		}
	}
	if err != nil {
		return "", errors.New("cannot read existing joining authority; use an installed hypha, queue identity directory or private invitation")
	}
	if opts.Address != "" {
		invitation.Address = opts.Address
	}
	if err = invitation.Validate(); err != nil {
		return "", err
	}
	if opts.Private {
		if err = writeInviteOutput(opts.Out, nil, &invitation); err != nil {
			return "", err
		}
		return "myce install worker --joining-file " + ShellQuote(filepath.Base(opts.Out)), nil
	}
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	client, err := invitation.Client(invitation.Address)
	if err != nil {
		return "", err
	}
	defer client.HTTP.CloseIdleConnections()
	var distribution EnrollmentRelease
	if opts.Manifest != "" || opts.Key != "" || opts.Origin != "" || opts.CA != "" {
		data, e := os.ReadFile(opts.Manifest)
		if e != nil {
			return "", e
		}
		pub, e := ReadReleasePublicKey(opts.Key)
		if e != nil {
			return "", e
		}
		distribution.Manifest, e = VerifyRelease(data, pub)
		if e != nil {
			return "", e
		}
		distribution.Origin = opts.Origin
		if opts.CA != "" {
			cert, e := os.ReadFile(opts.CA)
			if e != nil {
				return "", e
			}
			distribution.CACert = string(cert)
		}
	} else if err = client.Call(ctx, "GET", "/api/invites/release", nil, &distribution); err != nil {
		return "", err
	}
	if err = distribution.Validate(); err != nil {
		return "", err
	}
	if _, err = BootstrapCommand(distribution.Manifest, distribution.Origin, invitation.Address, invitation.Fingerprint, strings.Repeat("a", 64), distribution.CACert); err != nil {
		return "", err
	}
	var ticket EnrollmentTicket
	if err = client.Call(ctx, "POST", "/api/invites", InviteRequest{TTL: opts.TTL}, &ticket); err != nil {
		return "", err
	}
	command, err := BootstrapCommand(distribution.Manifest, distribution.Origin, invitation.Address, invitation.Fingerprint, ticket.Ticket, distribution.CACert)
	if err != nil {
		return "", err
	}
	if opts.Out != "" {
		if err = writeInviteOutput(opts.Out, []byte(command+"\n"), nil); err != nil {
			return "", err
		}
	}
	return command, nil
}
func writeInviteOutput(path string, data []byte, invitation *Invitation) error {
	path, err := filepath.Abs(path)
	if err != nil {
		return err
	}
	file, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if err != nil {
		return err
	}
	if invitation != nil {
		if err = file.Close(); err != nil {
			return err
		}
		return WriteInvitation(path, *invitation)
	}
	_, err = file.Write(data)
	if err == nil {
		err = file.Sync()
	}
	return errors.Join(err, file.Close())
}

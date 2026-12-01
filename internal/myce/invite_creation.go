package myce

import (
	"context"
	"errors"
	"net"
	"net/url"
	"path/filepath"
	"strings"
	"time"
)

// IssueInvite returns the one line that joins another machine. It uses this
// machine's joining authority: an enrolled worker's private invitation, or the
// queue's own identity and credential. With an approved signed release the
// line downloads and verifies myce; without one it runs the myce the new
// machine already has. Either way it redeems a one-time ticket and never
// carries the fleet token.
func IssueInvite(ctx context.Context, home string, ttl time.Duration) (string, error) {
	invitation, err := localJoiningAuthority(home)
	if err != nil {
		return "", err
	}
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	client, err := invitation.Client(invitation.Address)
	if err != nil {
		return "", err
	}
	defer client.HTTP.CloseIdleConnections()
	var release EnrollmentRelease
	var unavailable *HTTPError
	// release_unavailable is a 503 answer, not overload: ask once.
	once := client
	once.singleAttempt = true
	err = once.Call(ctx, "GET", "/api/invites/release", nil, &release)
	signed := err == nil
	if err != nil && !(errors.As(err, &unavailable) && unavailable.Code == "release_unavailable") {
		return "", err
	}
	if signed {
		if err = release.Validate(); err != nil {
			return "", err
		}
		if _, err = BootstrapCommand(release.Manifest, release.Origin, invitation.Address, invitation.Fingerprint, strings.Repeat("a", 64), release.CACert); err != nil {
			return "", err
		}
	}
	var ticket EnrollmentTicket
	if err = client.Call(ctx, "POST", "/api/invites", InviteRequest{TTL: ttl}, &ticket); err != nil {
		return "", err
	}
	if signed {
		return BootstrapCommand(release.Manifest, release.Origin, invitation.Address, invitation.Fingerprint, ticket.Ticket, release.CACert)
	}
	if !validPin(ticket.Ticket) {
		return "", errors.New("invalid invite ticket")
	}
	// printf is a shell builtin, so the ticket never appears in a process list.
	return "printf %s " + ticket.Ticket + " | myce install worker --enroll --queue " + ShellQuote(invitation.Address) +
		" --pin " + invitation.Fingerprint + " --ticket-stdin", nil
}

func localJoiningAuthority(home string) (Invitation, error) {
	root := filepath.Join(home, ".local", "share", "mycelium")
	if c, err := ReadServiceConfig(filepath.Join(root, "worker", "config.json")); err == nil && c.JoiningFile != "" {
		i, err := ReadInvitation(c.JoiningFile)
		i.Address = i.SavedJoiningAddress(c.JoiningFile)
		return i, err
	}
	refused := errors.New("no joining authority here; run myce invite on the queue machine or an enrolled worker")
	c, err := ReadServiceConfig(filepath.Join(root, "queue", "config.json"))
	if err != nil {
		return Invitation{}, refused
	}
	identity, err := LoadJoiningIdentity(c.DB + ".joining")
	if err != nil {
		return Invitation{}, refused
	}
	token, err := ReadServiceToken(c)
	if err != nil {
		return Invitation{}, err
	}
	// The queue saves its joining bind; an unspecified host is reached at the
	// queue's own address.
	host, port, err := net.SplitHostPort(c.DiscoveryListen)
	if err != nil {
		return Invitation{}, errors.New("the queue has not started its joining endpoint yet")
	}
	if ip := net.ParseIP(host); host == "" || ip != nil && ip.IsUnspecified() {
		u, _ := url.Parse(c.Queue)
		host = u.Hostname()
	}
	i := Invitation{Version: 1, Fingerprint: identity.Fingerprint(), Token: token, Address: "https://" + net.JoinHostPort(host, port)}
	return i, i.Validate()
}

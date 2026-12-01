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
// queue's own identity and credential. The line downloads the approved signed
// release, verifies its size, checksum and reported version, and only then
// hands that binary a one-time ticket; it never carries the fleet token.
// Without a signed release there is nothing verified to hand the ticket to,
// so invite refuses. address is the queue origin the new machine dials; empty
// uses this machine's saved joining address unless it is loopback.
func IssueInvite(ctx context.Context, home, address string, ttl time.Duration) (string, error) {
	invitation, err := localJoiningAuthority(home)
	if err != nil {
		return "", err
	}
	if address == "" {
		address = invitation.Address
		if u, err := url.Parse(address); err == nil && loopbackHost(strings.ToLower(u.Hostname())) {
			return "", errors.New("this machine reaches the queue over loopback; pass --queue with the HTTPS joining origin the new machine can reach")
		}
	}
	if err = joiningURL(address); err != nil {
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
	if err = once.Call(ctx, "GET", "/api/invites/release", nil, &release); errors.As(err, &unavailable) && unavailable.Code == "release_unavailable" {
		return "", errors.New("release_unavailable: the queue has no approved signed release, so no verified myce can take a ticket; approve one, or install the worker with the fleet credential file (docs/operations.md)")
	} else if err != nil {
		return "", err
	}
	if err = release.Validate(); err != nil {
		return "", err
	}
	if _, err = BootstrapCommand(release.Manifest, release.Origin, address, invitation.Fingerprint, strings.Repeat("a", 64), release.CACert); err != nil {
		return "", err
	}
	var ticket EnrollmentTicket
	if err = client.Call(ctx, "POST", "/api/invites", InviteRequest{TTL: ttl}, &ticket); err != nil {
		return "", err
	}
	return BootstrapCommand(release.Manifest, release.Origin, address, invitation.Fingerprint, ticket.Ticket, release.CACert)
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

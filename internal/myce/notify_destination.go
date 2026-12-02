package myce

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"strings"
)

// NotifyDestinations is where the queue may send project completion
// webhooks. A project picks the URL, so every canary and delivery is checked
// when the connection is made, against the address DNS returned: public
// addresses only, unless the operator allows a host or range, or `myce dev`
// allows loopback.
type NotifyDestinations struct {
	loopback bool
	hosts    map[string]bool
	prefixes []netip.Prefix
}

// ParseNotifyDestinations reads the operator's comma-separated allow-list of
// host names, IP addresses and CIDR ranges (--notify-allow).
func ParseNotifyDestinations(value string) (NotifyDestinations, error) {
	var d NotifyDestinations
	for _, item := range strings.Split(value, ",") {
		item = strings.ToLower(strings.TrimSpace(item))
		switch {
		case item == "":
		case strings.Contains(item, "/"):
			prefix, err := netip.ParsePrefix(item)
			if err != nil {
				return d, fmt.Errorf("--notify-allow: %q is not a CIDR range", item)
			}
			d.prefixes = append(d.prefixes, prefix.Masked())
		default:
			if ip, err := netip.ParseAddr(item); err == nil {
				ip = checkedAddress(ip)
				d.prefixes = append(d.prefixes, netip.PrefixFrom(ip, ip.BitLen()))
				continue
			}
			if strings.ContainsAny(item, ":@ ") {
				return d, fmt.Errorf("--notify-allow: %q is not a host name, address or CIDR range", item)
			}
			if d.hosts == nil {
				d.hosts = map[string]bool{}
			}
			d.hosts[item] = true
		}
	}
	return d, nil
}

// WithNotifyDestinations sets the operator allow-list for receivers.
func WithNotifyDestinations(d NotifyDestinations) QueueOption {
	return func(q *Queue) { q.notifyDestinations.hosts, q.notifyDestinations.prefixes = d.hosts, d.prefixes }
}

// WithLoopbackReceivers lets `myce dev` and tests deliver to this machine.
func WithLoopbackReceivers() QueueOption {
	return func(q *Queue) { q.notifyDestinations.loopback = true }
}

// Never a public receiver: special-use ranges that IsGlobalUnicast and
// IsPrivate don't cover, including embeddings of IPv4 in IPv6.
var nonPublicPrefixes = func() []netip.Prefix {
	var out []netip.Prefix
	for _, s := range []string{"0.0.0.0/8", "100.64.0.0/10", "192.0.0.0/24", "192.0.2.0/24", "198.18.0.0/15",
		"198.51.100.0/24", "203.0.113.0/24", "240.0.0.0/4", "64:ff9b::/96", "64:ff9b:1::/48", "2001::/32",
		"2001:db8::/32", "2002::/16", "fec0::/10"} {
		out = append(out, netip.MustParsePrefix(s))
	}
	return out
}()

// checkedAddress is the form every range check uses: IPv4 unmapped from IPv6
// and no zone, since Prefix.Contains is false for any zoned address.
func checkedAddress(a netip.Addr) netip.Addr { return a.Unmap().WithZone("") }

func publicAddress(a netip.Addr) bool {
	a = checkedAddress(a)
	if !a.IsGlobalUnicast() || a.IsPrivate() {
		return false
	}
	for _, p := range nonPublicPrefixes {
		if p.Contains(a) {
			return false
		}
	}
	return true
}

// allowsPrivate reports whether the operator (or `myce dev`) allowed this
// host or address; a public address is not enough for that.
func (d NotifyDestinations) allowsPrivate(host string, a netip.Addr) bool {
	a = checkedAddress(a)
	if d.loopback && a.IsLoopback() || d.hosts[strings.ToLower(host)] {
		return true
	}
	for _, p := range d.prefixes {
		if p.Contains(a) {
			return true
		}
	}
	return false
}

// allows is the policy for a connection that will carry TLS.
func (d NotifyDestinations) allows(host string, a netip.Addr) bool {
	return publicAddress(a) || d.allowsPrivate(host, a)
}

// allowsPlain is the policy for plain HTTP: the bearer URL and payload travel
// in cleartext, so only to an allowed address that isn't public.
func (d NotifyDestinations) allowsPlain(host string, a netip.Addr) bool {
	return !publicAddress(a) && d.allowsPrivate(host, a)
}

var errNotifyDestinationDenied = errors.New("receiver destination is not allowed")

// dial resolves once and connects only to an address that passes policy, so
// a later DNS answer can't move the connection somewhere the check didn't see.
func (d NotifyDestinations) dial(ctx context.Context, network, addr string, policy func(string, netip.Addr) bool) (net.Conn, error) {
	host, port, err := net.SplitHostPort(addr)
	if err != nil {
		return nil, err
	}
	var addrs []netip.Addr
	if ip, err := netip.ParseAddr(host); err == nil {
		addrs = []netip.Addr{ip}
	} else if addrs, err = net.DefaultResolver.LookupNetIP(ctx, "ip", host); err != nil {
		return nil, err
	}
	dialer := net.Dialer{Timeout: completionWebhookTimeout}
	err = errNotifyDestinationDenied
	for _, a := range addrs {
		if !policy(host, a) {
			continue
		}
		var conn net.Conn
		// Dial keeps the zone a link-local address needs; checks drop it.
		if conn, err = dialer.DialContext(ctx, network, net.JoinHostPort(a.Unmap().String(), port)); err == nil {
			return conn, nil
		}
	}
	return nil, err
}

// dialTLS is the only way an https receiver is reached: the address passes
// allows, then TLS verifies the receiver's name.
func (d NotifyDestinations) dialTLS(ctx context.Context, network, addr string) (net.Conn, error) {
	raw, err := d.dial(ctx, network, addr, d.allows)
	if err != nil {
		return nil, err
	}
	host, _, _ := net.SplitHostPort(addr)
	conn := tls.Client(raw, &tls.Config{ServerName: host, MinVersion: tls.VersionTLS12, NextProtos: []string{"http/1.1"}})
	if err := conn.HandshakeContext(ctx); err != nil {
		raw.Close()
		return nil, err
	}
	return conn, nil
}

// client sends canaries and deliveries; every URL the queue dials for a
// project goes through it. Plain HTTP dials pass allowsPlain and HTTPS dials
// pass allows, each against the address actually dialed, every time. No
// proxy, no redirects and no reused connections.
func (d NotifyDestinations) client() *http.Client {
	return &http.Client{
		Timeout: completionWebhookTimeout,
		Transport: &http.Transport{
			DialContext: func(ctx context.Context, network, addr string) (net.Conn, error) {
				return d.dial(ctx, network, addr, d.allowsPlain)
			},
			DialTLSContext:    d.dialTLS,
			DisableKeepAlives: true,
		},
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
}

// validURL accepts HTTPS, and plain HTTP only to a destination that can't be
// on a public network path: loopback in `myce dev`, or an operator-allowed
// host or address. No credentials or fragments.
func (d NotifyDestinations) validURL(raw string) bool {
	u, err := url.Parse(raw)
	if err != nil || u.Hostname() == "" || u.User != nil || u.Fragment != "" || len(raw) > 2048 {
		return false
	}
	switch u.Scheme {
	case "https":
		return true
	case "http":
		host := strings.ToLower(u.Hostname())
		if d.hosts[host] || d.loopback && host == "localhost" {
			return true
		}
		ip, err := netip.ParseAddr(host)
		return err == nil && d.allowsPlain(host, ip)
	}
	return false
}

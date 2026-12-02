package myce

import (
	"context"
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
				d.prefixes = append(d.prefixes, netip.PrefixFrom(ip.Unmap(), ip.Unmap().BitLen()))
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

func publicAddress(a netip.Addr) bool {
	a = a.Unmap()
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

func (d NotifyDestinations) allows(host string, a netip.Addr) bool {
	a = a.Unmap()
	if publicAddress(a) || d.loopback && a.IsLoopback() || d.hosts[strings.ToLower(host)] {
		return true
	}
	for _, p := range d.prefixes {
		if p.Contains(a) {
			return true
		}
	}
	return false
}

var errNotifyDestinationDenied = errors.New("receiver destination is not allowed")

// dial resolves once and connects only to an allowed address, so a later DNS
// answer can't move the connection somewhere the check didn't see.
func (d NotifyDestinations) dial(ctx context.Context, network, addr string) (net.Conn, error) {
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
		if !d.allows(host, a) {
			continue
		}
		var conn net.Conn
		if conn, err = dialer.DialContext(ctx, network, net.JoinHostPort(a.Unmap().String(), port)); err == nil {
			return conn, nil
		}
	}
	return nil, err
}

// client sends canaries and deliveries. No proxy: the connect-time check must
// see the receiver's own address. No redirects and no reused connections.
func (d NotifyDestinations) client() *http.Client {
	return &http.Client{
		Timeout:       completionWebhookTimeout,
		Transport:     &http.Transport{DialContext: d.dial, DisableKeepAlives: true, TLSHandshakeTimeout: completionWebhookTimeout},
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
		return err == nil && !publicAddress(ip) && d.allows(host, ip)
	}
	return false
}

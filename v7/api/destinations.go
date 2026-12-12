package api

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"syscall"
	"time"

	"mycelium/v7/contract"
)

// Completion receivers are HTTPS at a public address. The operator's
// --notify-allow list adds host names, addresses and CIDR ranges that may
// also receive, over plain HTTP too since they are not public. The check
// runs at connect time against the address actually dialed, so a name that
// later resolves elsewhere gets nothing. No proxy, no redirects.
type destinations struct {
	nets  []*net.IPNet
	hosts map[string]bool
}

func parseAllow(list []string) destinations {
	d := destinations{hosts: map[string]bool{}}
	for _, raw := range list {
		for _, item := range strings.Split(raw, ",") {
			item = strings.TrimSpace(item)
			if _, n, err := net.ParseCIDR(item); err == nil {
				d.nets = append(d.nets, n)
			} else if ip := net.ParseIP(item); ip != nil {
				d.nets = append(d.nets, &net.IPNet{IP: ip, Mask: net.CIDRMask(len(ip)*8, len(ip)*8)})
			} else if item != "" {
				d.hosts[strings.ToLower(item)] = true
			}
		}
	}
	return d
}

var errDenied = errors.New("receiver_destination_denied")

// special are the ranges that are never public besides those net.IP names:
// carrier-grade NAT, benchmarking, documentation, IETF and reserved space.
var special = func() []*net.IPNet {
	var out []*net.IPNet
	for _, c := range []string{"0.0.0.0/8", "100.64.0.0/10", "192.0.0.0/24", "192.0.2.0/24", "198.18.0.0/15",
		"198.51.100.0/24", "203.0.113.0/24", "240.0.0.0/4", "64:ff9b:1::/48", "2001::/23", "2001:db8::/32"} {
		_, n, _ := net.ParseCIDR(c)
		out = append(out, n)
	}
	return out
}()

func public(ip net.IP) bool {
	if ip.IsLoopback() || ip.IsPrivate() || ip.IsLinkLocalUnicast() || ip.IsLinkLocalMulticast() || ip.IsUnspecified() || ip.IsMulticast() || ip.IsInterfaceLocalMulticast() {
		return false
	}
	for _, n := range special {
		if n.Contains(ip) {
			return false
		}
	}
	return true
}

func (d destinations) allowedIP(ip net.IP) bool {
	for _, n := range d.nets {
		if n.Contains(ip) {
			return true
		}
	}
	return false
}

// check validates a receiver URL before any connection.
func (d destinations) check(raw string) error {
	u, err := url.Parse(raw)
	if err != nil || u.Host == "" || u.User != nil || u.Fragment != "" || (u.Scheme != "https" && u.Scheme != "http") {
		return errDenied
	}
	if u.Scheme == "http" && !d.hosts[strings.ToLower(u.Hostname())] {
		if ip := net.ParseIP(u.Hostname()); ip == nil || !d.allowedIP(ip) {
			return errDenied
		}
	}
	return nil
}

// client dials only addresses the URL may reach: public ones over HTTPS, or
// allowed ones (by name or range) that are not public.
func (d destinations) client(u *url.URL) *http.Client {
	named := d.hosts[strings.ToLower(u.Hostname())]
	dialer := &net.Dialer{Control: func(network, address string, _ syscall.RawConn) error {
		host, _, err := net.SplitHostPort(address)
		ip := net.ParseIP(host)
		if err != nil || ip == nil {
			return errDenied
		}
		switch {
		case public(ip) && u.Scheme == "https":
			return nil
		case !public(ip) && (named || d.allowedIP(ip)):
			return nil
		}
		return errDenied
	}}
	return &http.Client{
		Timeout:       webhookTimeout,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		Transport:     &http.Transport{Proxy: nil, DialContext: dialer.DialContext, ForceAttemptHTTP2: true},
	}
}

// webhookTimeout bounds how long a receiver can hold its delivery lane.
const webhookTimeout = 10 * time.Second

// webhookEvent is the completion payload.
type webhookEvent struct {
	Hold            *contract.Hold        `json:"hold,omitempty"`
	PieceHolds      []contract.PieceHold  `json:"piece_holds,omitempty"`
	ID              string                `json:"delivery_id"`
	Event           string                `json:"event"`
	JobID           string                `json:"job_id"`
	State           string                `json:"status"`
	FinishedAt      *time.Time            `json:"finished_at,omitempty"`
	ResultReference contract.FileManifest `json:"result_reference"`
	DiagnosticCode  string                `json:"diagnostic_code,omitempty"`
	Reason          string                `json:"reason,omitempty"`
	Next            string                `json:"next,omitempty"`
}

// post delivers one event and returns "" or a public failure code. The
// receiver URL never appears in what it returns.
func (d destinations) post(ctx context.Context, receiver string, payload any) string {
	if d.check(receiver) != nil {
		return errDenied.Error()
	}
	if !validWebhook(payload) {
		return "webhook_payload_invalid"
	}
	body, err := json.Marshal(payload)
	if err != nil {
		return "webhook_payload_invalid"
	}
	u, _ := url.Parse(receiver)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, receiver, bytes.NewReader(body))
	if err != nil {
		return "receiver_unreachable"
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("User-Agent", "Mycelium-Notifier/1.0")
	res, err := d.client(u).Do(req)
	switch {
	case errors.Is(err, errDenied):
		return errDenied.Error()
	case err != nil:
		return "receiver_unreachable"
	}
	_ = res.Body.Close()
	if res.StatusCode < 200 || res.StatusCode > 299 {
		return "receiver_http_" + strconv.Itoa(res.StatusCode)
	}
	return ""
}

func validWebhook(payload any) bool {
	switch e := payload.(type) {
	case webhookEvent:
		return e.ID != "" && e.JobID != "" && e.Event == contract.EventCompleted && contract.JobState(e.State).Terminal()
	case contract.SubmissionWebhook:
		return e.ID != "" && e.JobID != "" && e.Event == contract.EventSubmitted
	default:
		return false
	}
}

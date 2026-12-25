package client

import (
	"context"
	"encoding/json"
	"errors"
	"net"
	"net/http"
	"slices"
	"strings"
	"sync"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/localfs"
)

// A queue may run on one of several machines (#1176). Each reply lists where
// (contract.SeatsHeader), and this machine keeps the list in its joining file.
// Only the machine that runs the queue now takes connections there.

// DialSeats connects to the first of the addresses that answers. It asks the
// others only when the first one refuses or is slow.
func DialSeats(ctx context.Context, dial func(context.Context, string, string) (net.Conn, error), network string, seats []string) (net.Conn, string, error) {
	if len(seats) == 1 {
		c, err := dial(ctx, network, seats[0])
		return c, seats[0], err
	}
	type answer struct {
		c    net.Conn
		seat string
		err  error
	}
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	answers := make(chan answer)
	ask := func(seats []string) {
		for _, seat := range seats {
			go func() {
				c, err := dial(ctx, network, seat)
				select {
				case answers <- answer{c, seat, err}:
				case <-ctx.Done():
					if c != nil {
						c.Close()
					}
				}
			}()
		}
	}
	ask(seats[:1])
	rest, patience := seats[1:], time.After(300*time.Millisecond)
	var errs []error
	for left := len(seats); left > 0; {
		select {
		case a := <-answers:
			if left--; a.err == nil {
				loseSoon(a.c)
				return a.c, a.seat, nil
			}
			errs = append(errs, a.err)
			ask(rest)
			rest = nil
		case <-patience:
			ask(rest)
			rest = nil
		case <-ctx.Done():
			return nil, "", errors.Join(append(errs, ctx.Err())...)
		}
	}
	return nil, "", errors.Join(errs...)
}

// lostAfter is how long a machine that died under a connection keeps it.
const lostAfter = 10 * time.Second

func loseSoon(c net.Conn) {
	if t, ok := c.(*net.TCPConn); ok {
		t.SetKeepAliveConfig(net.KeepAliveConfig{Enable: true, Idle: lostAfter / 2, Interval: lostAfter / 10, Count: 5})
		if raw, err := t.SyscallConn(); err == nil {
			raw.Control(dropUnanswered)
		}
	}
}

// Seats are the addresses in a joining file, without the scheme.
func (j Joining) Seats() (out []string) {
	for _, origin := range append([]string{j.Address}, j.Others...) {
		if seat, ok := strings.CutPrefix(origin, "https://"); ok && !slices.Contains(out, seat) {
			out = append(out, seat)
		}
	}
	return out
}

// NoteSeats keeps the joining file's list as the queue's replies have it.
func NoteSeats(file string, next http.RoundTripper) http.RoundTripper {
	return &noteSeats{file: file, next: next}
}

type noteSeats struct {
	file string
	next http.RoundTripper
	mu   sync.Mutex
	last string
}

func (n *noteSeats) RoundTrip(req *http.Request) (*http.Response, error) {
	resp, err := n.next.RoundTrip(req)
	if err != nil {
		return nil, err
	}
	if list := resp.Header.Get(contract.SeatsHeader); list != "" {
		n.mu.Lock()
		if list != n.last && saveSeats(n.file, strings.Split(list, ",")) == nil {
			n.last = list
		}
		n.mu.Unlock()
	}
	return resp, nil
}

// CloseIdleConnections is what http.Client asks its transport for.
func (n *noteSeats) CloseIdleConnections() {
	if t, ok := n.next.(interface{ CloseIdleConnections() }); ok {
		t.CloseIdleConnections()
	}
}

func saveSeats(file string, others []string) error {
	return EditJoining(file, func(j *Joining) bool {
		if slices.Equal(j.Others, others) {
			return false
		}
		j.Others = others
		return true
	})
}

var joiningFile sync.Mutex // one edit at a time here; the rename keeps the file whole for others

// EditJoining changes a joining file, if edit says so.
func EditJoining(file string, edit func(*Joining) bool) error {
	joiningFile.Lock()
	defer joiningFile.Unlock()
	j, err := ReadJoining(file)
	if err != nil || !edit(&j) {
		return err
	}
	data, err := json.MarshalIndent(j, "", "  ")
	if err != nil {
		return err
	}
	return localfs.WriteDurable(file, append(data, '\n'))
}

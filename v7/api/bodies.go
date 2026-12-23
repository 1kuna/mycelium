package api

import (
	"context"
	"net"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"mycelium/v7/contract"
)

// bodies is which computers are attached to run other machines' processes,
// as their workers report them. Memory only: a restarted queue relearns it
// within one period, and no decision about jobs reads it.
type bodies struct {
	mu      sync.Mutex
	seen    map[string]seenBody
	version int64
	changed chan struct{} // closed at the next change
}

func newBodies() *bodies {
	return &bodies{seen: map[string]seenBody{}, version: time.Now().UnixNano(), changed: make(chan struct{})}
}

// changedLocked wakes every home that waits for news.
func (b *bodies) changedLocked() {
	b.version++
	close(b.changed)
	b.changed = make(chan struct{})
}

type seenBody struct {
	contract.Body
	at time.Time
}

func (s *server) body(w http.ResponseWriter, r *http.Request) {
	var b contract.Body
	if !decode(w, r, &b) {
		return
	}
	host, _, err := net.SplitHostPort(r.RemoteAddr)
	if err != nil || net.ParseIP(host) == nil || b.Machine == "" || b.Port <= 0 || b.Port > 65535 || !contract.ValidSHA(b.Pin) || !contract.ValidSHA(b.Key) {
		fail(w, &contract.APIError{Status: http.StatusBadRequest, Code: contract.CodeRequestInvalid, Message: "invalid body report"})
		return
	}
	if own, _, err := net.SplitHostPort(b.URL); err == nil && net.ParseIP(own) != nil && net.ParseIP(host).IsLoopback() {
		host = own // it is on this machine, and says how others reach it
	}
	b.URL = net.JoinHostPort(host, strconv.Itoa(b.Port))
	if !b.Call && !b.Donor {
		v, err := s.q.View(r.Context())
		if err != nil {
			fail(w, err)
			return
		}
		b.Places = min(b.Places, v.Plan.Spare[b.Machine])
	}
	s.bodies.mu.Lock()
	old, known := s.bodies.seen[b.Machine]
	s.bodies.seen[b.Machine] = seenBody{b, time.Now()}
	if !known || old.Pin != b.Pin || old.URL != b.URL || (old.Places == 0) != (b.Places == 0) {
		s.bodies.changedLocked()
	}
	s.bodies.mu.Unlock()
	if b.Call && !known {
		go s.outlive(b.Machine)
	}
	reply(w, contract.Lent{Places: b.Places})
}

// outlive cancels a typed command's job when nobody waits for its result any
// more, whether or not it said so.
func (s *server) outlive(call string) {
	for silent := false; !silent; {
		time.Sleep(contract.BodyPeriod)
		s.bodies.mu.Lock()
		silent = time.Since(s.bodies.seen[call].at) > contract.SilentPeriods*contract.BodyPeriod
		s.bodies.mu.Unlock()
	}
	_, _ = s.q.CancelKey(context.Background(), contract.TypedProject, call)
}

func (s *server) listBodies(w http.ResponseWriter, r *http.Request) {
	out := contract.Bodies{Bodies: []contract.Body{}}
	s.bodies.mu.Lock()
	if after := r.URL.Query().Get("after"); after == strconv.FormatInt(s.bodies.version, 10) {
		changed := s.bodies.changed
		s.bodies.mu.Unlock()
		select {
		case <-changed:
		case <-time.After(contract.BodiesWait):
		case <-r.Context().Done():
			return
		}
		s.bodies.mu.Lock()
	}
	out.Version = s.bodies.version
	for name, b := range s.bodies.seen {
		if time.Since(b.at) > contract.SilentPeriods*contract.BodyPeriod {
			delete(s.bodies.seen, name)
			continue
		}
		out.Bodies = append(out.Bodies, b.Body)
	}
	s.bodies.mu.Unlock()
	slices.SortFunc(out.Bodies, func(a, b contract.Body) int { return strings.Compare(a.Machine, b.Machine) })
	reply(w, out)
}

// donor answers a worker, never a stranger: whoever is told may read the
// donor's system files and prepared environments.
func (s *server) donor(w http.ResponseWriter, r *http.Request) {
	var q contract.DonorAsk
	if !decode(w, r, &q) {
		return
	}
	s.bodies.mu.Lock()
	var best *contract.Body
	if c, ok := s.bodies.seen[q.Call]; ok && c.Call && time.Since(c.at) <= contract.SilentPeriods*contract.BodyPeriod {
		best = &c.Body
	}
	for _, b := range s.bodies.seen {
		if q.Call == "" && b.Donor && b.OS == q.OS && b.Arch == q.Arch && b.Machine != q.Machine && time.Since(b.at) <= contract.SilentPeriods*contract.BodyPeriod &&
			(best == nil || b.Machine < best.Machine) {
			best = &b.Body
		}
	}
	s.bodies.mu.Unlock()
	if best == nil {
		fail(w, &contract.APIError{Status: http.StatusNotFound, Code: "no_donor", Message: "no attached machine has those tools"})
		return
	}
	reply(w, best)
}

package api

import (
	"net"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"mycelium/v7/contract"
)

// Bodies is which computers are attached to run other machines' processes,
// as their workers report them. Memory only: a restarted queue relearns it
// within one period, and no decision about jobs reads it.
type Bodies struct {
	mu      sync.Mutex
	seen    map[string]seenBody
	removed map[string]bool // by the owner, until it is attached again
	version int64
	changed chan struct{} // closed at the next change
}

func NewBodies() *Bodies {
	return &Bodies{seen: map[string]seenBody{}, removed: map[string]bool{}, version: time.Now().UnixNano(), changed: make(chan struct{})}
}

// changedLocked wakes every home that waits for news.
func (b *Bodies) changedLocked() {
	b.version++
	close(b.changed)
	b.changed = make(chan struct{})
}

// Remove withdraws a computer whose access the owner took away, and tells
// homes to drop it.
func (b *Bodies) Remove(machine string) { b.drop(machine, "", true) }

// drop withdraws a computer. pin, when set, must be the one it reported, so
// a stopping worker can't withdraw its successor.
func (b *Bodies) drop(machine, pin string, removed bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if removed {
		b.removed[machine] = true
	} else if s, ok := b.seen[machine]; !ok || pin != "" && s.Pin != pin {
		return
	}
	delete(b.seen, machine)
	b.changedLocked()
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
	delete(s.bodies.removed, b.Machine) // only a machine attached again can report
	if !known || old.Pin != b.Pin || old.URL != b.URL || (old.Places == 0) != (b.Places == 0) {
		s.bodies.changedLocked()
	}
	s.bodies.mu.Unlock()
	reply(w, contract.Lent{Places: b.Places})
}

func (s *server) bodyGone(w http.ResponseWriter, r *http.Request) {
	var b contract.Body
	if decode(w, r, &b) {
		s.bodies.drop(b.Machine, b.Pin, false)
		reply(w, struct{}{})
	}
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
	for name := range s.bodies.removed {
		out.Removed = append(out.Removed, name)
	}
	slices.Sort(out.Removed)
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

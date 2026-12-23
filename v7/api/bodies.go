package api

import (
	"net"
	"net/http"
	"strconv"
	"sync"
	"time"

	"mycelium/v7/contract"
)

// bodies is which machines lend their tools and environments, as their workers
// report them. Memory only: a restarted queue relearns it within one period,
// and no decision about jobs reads it.
type bodies struct {
	mu   sync.Mutex
	seen map[string]seenBody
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
	s.bodies.mu.Lock()
	defer s.bodies.mu.Unlock()
	if s.bodies.seen == nil {
		s.bodies.seen = map[string]seenBody{}
	}
	s.bodies.seen[b.Machine] = seenBody{b, time.Now()}
	reply(w, struct{}{})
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
	for name, b := range s.bodies.seen {
		if time.Since(b.at) > contract.SilentPeriods*contract.BodyPeriod {
			delete(s.bodies.seen, name)
		} else if b.OS == q.OS && b.Arch == q.Arch && b.Machine != q.Machine && (best == nil || b.Machine < best.Machine) {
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

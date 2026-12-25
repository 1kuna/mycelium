package dev

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"io"
	"log"
	"net"
	"net/http"
	"os"
	"slices"
	"strings"
	"sync/atomic"
	"time"

	"github.com/hashicorp/raft"

	"mycelium/v7/contract"
	"mycelium/v7/files"
	"mycelium/v7/standby"
	"mycelium/v7/store"
)

// members is the side of the machine that runs the queue: who else holds it.
type members struct {
	c     StandbyConfig
	line  string // the copies' lineage
	group *standby.Group
	seal  *store.Seal
	cold  *files.ColdTier
	seats atomic.Pointer[string]
}

func newMembers(n *QueueNode) (*members, error) {
	m := &members{c: *n.cfg.Standby, seal: n.standing.shipping.Seal, cold: n.cold}
	m.group = &standby.Group{Node: n.standby, Home: n.standing.home, Now: time.Now, Votes: n.Queue.QueueTakesOver, Machines: func() []standby.Machine {
		room := uint64(2 << 30) // for the log and a while of growth, beside the copy, its replacement and the database it would work on
		if info, err := os.Stat(n.standing.claim.Reading()); err == nil {
			room += 3 * uint64(info.Size())
		}
		var out []standby.Machine
		for _, h := range n.Queue.QueueHolders(room) {
			out = append(out, standby.Machine{ID: h.ID, Fit: h.Fit, Now: h.Here})
		}
		return out
	}}
	m.list()
	var err error
	if m.line, err = standby.Lineage(n.standing.claim); err == nil && m.line == "" {
		m.line = rand.Text()
		err = standby.SetLineage(n.standing.claim, m.line)
	}
	return m, err
}

// list notes where the queue may run, for the replies.
func (m *members) list() {
	_, port, _ := net.SplitHostPort(m.c.Package.Joining)
	var seats []string
	for _, s := range m.group.Node.Servers() {
		if host, _, err := net.SplitHostPort(string(s.Address)); err == nil && host != "" && port != "" {
			seats = append(seats, "https://"+net.JoinHostPort(host, port))
		}
	}
	slices.Sort(seats)
	all := strings.Join(seats, ",")
	m.seats.Store(&all)
}

func (m *members) Seats() string { return *m.seats.Load() }

// run keeps the group whole until ctx ends.
func (m *members) run(ctx context.Context) {
	var kept time.Time // when the NAS was last tried
	for done := false; ; {
		if m.cold != nil && !done && time.Since(kept) > time.Minute {
			kept = time.Now()
			err := m.cold.Keep(contract.PrivateWorkKey, []byte(m.seal.Key()))
			if done = err == nil; !done {
				log.Printf("queue: the NAS doesn't have the key to private work yet: %v", err)
			}
		}
		if to := m.group.Step(); to != "" {
			log.Printf("queue: %s runs the queue from now on", standby.MachineOf(to))
			if err := m.group.Node.Move(to); err != nil {
				log.Printf("queue: it stays here: %v", err)
			}
		}
		m.list()
		select {
		case <-ctx.Done():
			return
		case <-time.After(standby.ReportEvery):
		}
	}
}

// seatRoutes answers workers and members. members is nil for a queue that
// keeps to itself: a machine that still holds a copy of it ends that.
func seatRoutes(m *members) http.Handler {
	mux := http.NewServeMux()
	read := func(w http.ResponseWriter, r *http.Request, in any) bool {
		if err := json.NewDecoder(io.LimitReader(r.Body, 1<<16)).Decode(in); err != nil {
			http.Error(w, `{"code":"request_invalid"}`, http.StatusBadRequest)
			return false
		}
		w.Header().Set("Content-Type", "application/json")
		return true
	}
	mux.HandleFunc(contract.RouteSeatAsk, func(w http.ResponseWriter, r *http.Request) {
		var in contract.SeatAsk
		if !read(w, r, &in) {
			return
		}
		out := contract.SeatAnswer{End: m == nil && in.Holds}
		if at := r.Header.Get("X-Myce-Attached"); at != "" && at != in.Machine {
			http.Error(w, `{"code":"request_invalid"}`, http.StatusForbidden)
			return
		}
		if m != nil {
			var begin bool
			begin, out.End = m.group.Ask(in.Machine, in.Holds)
			if begin && r.TLS != nil {
				out.Begin = &m.c.Package
			}
		}
		json.NewEncoder(w).Encode(out)
	})
	mux.HandleFunc(contract.RouteSeatReport, func(w http.ResponseWriter, r *http.Request) {
		var in standby.Report
		if !read(w, r, &in) {
			return
		}
		var out contract.SeatReply
		if m != nil {
			from, _ := net.ResolveTCPAddr("tcp", r.RemoteAddr)
			here, _ := r.Context().Value(http.LocalAddrContextKey).(*net.TCPAddr)
			if from != nil && here != nil && in.ID != "" && (in.Lineage == "" || in.Lineage == m.line) && raft.ServerID(in.ID) != m.group.Node.ID() {
				m.group.Hear(in, from.IP, here.IP)
			}
			out.Settings, out.Lineage = &m.c.Package.Settings, m.line
			if r.TLS != nil {
				out.Key = m.seal.Key()
			}
		}
		json.NewEncoder(w).Encode(out)
	})
	return mux
}

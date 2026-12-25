package standby

import (
	"cmp"
	"log"
	"net"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/hashicorp/raft"

	"mycelium/v7/contract"
)

// Members is how many machines hold the queue: with three, any one may die.
const Members = 3

// Machine is one that could hold a copy, best first in a list.
type Machine struct {
	ID string
	// Fit says it may hold one. A member that stops being fit is replaced.
	Fit bool
	// Now says it is here and has room, so it can begin.
	Now bool
}

// Report is what a member tells the leader every couple of seconds.
type Report struct {
	ID      string `json:"id"`
	Port    int    `json:"port"` // where it hears the others
	Applied uint64 `json:"applied"`
	Lineage string `json:"lineage,omitempty"`
	Home    bool   `json:"home,omitempty"` // it keeps the key to private work, so the queue belongs there
}

// ReportEvery is how often. A member unheard for silentFor isn't up to date,
// and one gone for goneFor is replaced if another machine can.
const (
	ReportEvery = 2 * time.Second
	silentFor   = 4 * ReportEvery
	goneFor     = 10 * time.Minute
	homeAfter   = time.Minute      // after which a home that is back runs the queue again
	AskEvery    = 10 * time.Second // how often every machine asks whether it should hold a copy
	behind      = 256              // log entries a member may lack and still get a vote
)

// Group picks the members and gives them their vote. The leader runs it. What
// it decides is in the log's own list of members, so the next leader goes on
// from there.
type Group struct {
	Node *Node
	Home bool // this machine keeps the key
	// Machines lists the fleet.
	Machines func() []Machine
	// Votes says whether copies may take over by themselves. Nil is yes.
	Votes func() bool
	Now   func() time.Time

	mu      sync.Mutex
	began   time.Time
	heard   map[raft.ServerID]heard
	asked   map[string]time.Time // machines that could: when each last asked
	ordered map[string]time.Time // machines asked to hold a copy, not yet in the group
	ready   time.Time            // since when the home could lead again
}

type heard struct {
	Report
	at time.Time
}

// MachineOf is the machine of a member's ID, which has a random part: one that
// lost its disk comes back as another member.
func MachineOf(id raft.ServerID) string {
	machine, _, _ := strings.Cut(string(id), "/")
	return machine
}

func (g *Group) begin() {
	if g.heard == nil {
		g.began, g.heard, g.asked, g.ordered = g.Now(), map[raft.ServerID]heard{}, map[string]time.Time{}, map[string]time.Time{}
	}
}

// lastSeen of a server counts from when this machine began to listen.
func (g *Group) lastSeen(id raft.ServerID) time.Time {
	if h, ok := g.heard[id]; ok {
		return h.at
	}
	return g.began
}

func (g *Group) gone(id raft.ServerID) bool { return g.Now().Sub(g.lastSeen(id)) > goneFor }

func (g *Group) self() raft.ServerID { return raft.ServerID(g.Node.cfg.ID) }

// Ask answers a machine that reports whether it holds a copy: it should begin
// one, remove it, or go on as it is.
func (g *Group) Ask(machine string, holds bool) (begin, end bool) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.begin()
	g.asked[machine] = g.Now()
	servers := g.Node.Servers()
	in := slices.ContainsFunc(servers, func(s raft.Server) bool { return MachineOf(s.ID) == machine })
	picked := slices.Contains(g.pick(servers), machine)
	switch {
	case holds:
		return false, !in && !picked && g.Now().Sub(g.began) >= 2*AskEvery
	case picked:
		if _, ok := g.ordered[machine]; !ok {
			g.ordered[machine] = g.Now()
			log.Printf("queue: %s gets a copy of the queue", machine)
		}
		return true, false
	}
	return false, false
}

// pick names the machines that should join: as many as are missing. One asked
// before stays, unless it hasn't come for goneFor. All get the time to ask
// first, so that the best is picked.
func (g *Group) pick(servers []raft.Server) (out []string) {
	if g.Now().Sub(g.began) < 2*AskEvery {
		return nil
	}
	missing := Members
	fleet := g.Machines()
	for _, s := range servers {
		if s.ID == g.self() || !g.gone(s.ID) && g.fit(fleet, s.ID) {
			missing--
		}
	}
	candidates := slices.DeleteFunc(slices.Clone(fleet), func(m Machine) bool {
		at, asked := g.ordered[m.ID]
		return !m.Fit || !m.Now && !asked || g.Now().Sub(g.asked[m.ID]) > 6*AskEvery || asked && g.Now().Sub(at) > goneFor && g.Now().Sub(at) < 6*goneFor ||
			slices.ContainsFunc(servers, func(s raft.Server) bool { return MachineOf(s.ID) == m.ID })
	})
	slices.SortStableFunc(candidates, func(a, b Machine) int {
		asked := func(m Machine) int {
			if at, ok := g.ordered[m.ID]; ok && g.Now().Sub(at) <= goneFor {
				return 0
			}
			return 1
		}
		return cmp.Compare(asked(a), asked(b))
	})
	for _, m := range candidates[:max(0, min(missing, len(candidates)))] {
		out = append(out, m.ID)
	}
	return out
}

// fit reports whether a member's machine may go on holding a copy. The queue's
// home always may, and one not heard yet could be the home.
func (g *Group) fit(fleet []Machine, id raft.ServerID) bool {
	was, heard := g.heard[id]
	i := slices.IndexFunc(fleet, func(m Machine) bool { return m.ID == MachineOf(id) })
	return was.Home || id == g.self() || i < 0 && !heard || i >= 0 && fleet[i].Fit
}

// Hear takes a member's report from the address it came from, sent to the
// address here. One that belongs to the group and isn't in it yet joins.
func (g *Group) Hear(r Report, from, here net.IP) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.begin()
	id := raft.ServerID(r.ID)
	servers := g.Node.Servers()
	g.heard[id] = heard{r, g.Now()}
	if _, port, err := net.SplitHostPort(g.Node.cfg.Listen); err == nil && here != nil {
		g.place(servers, g.self(), net.JoinHostPort(here.String(), port))
	}
	at := net.JoinHostPort(from.String(), strconv.Itoa(r.Port))
	if g.place(servers, id, at) {
		return
	}
	for _, s := range servers {
		if s.ID != g.self() && MachineOf(s.ID) == MachineOf(id) { // it lost its copy and begins another
			if !g.did("begins again among", s.ID, g.Node.Raft.RemoveServer(s.ID, 0, changeWait)) {
				return
			}
			servers = g.Node.Servers()
		}
	}
	if !r.Home && !slices.Contains(g.pick(servers), MachineOf(id)) {
		return
	}
	if g.did("joins", id, g.Node.Raft.AddNonvoter(id, raft.ServerAddress(at), 0, changeWait)) {
		delete(g.ordered, MachineOf(id))
	}
}

const changeWait = 10 * time.Second

func (g *Group) did(what string, id raft.ServerID, f raft.IndexFuture) bool {
	err := f.Error()
	if err != nil {
		log.Printf("queue: %s doesn't change: %v", MachineOf(id), err)
		return false
	}
	log.Printf("queue: %s %s the machines that hold the queue", MachineOf(id), what)
	return true
}

// place notes a member's address after its router gave it another. It reports
// whether id is a member.
func (g *Group) place(servers []raft.Server, id raft.ServerID, at string) bool {
	i := slices.IndexFunc(servers, func(s raft.Server) bool { return s.ID == id })
	if i < 0 || string(servers[i].Address) == at {
		return i >= 0
	}
	change := g.Node.Raft.AddNonvoter
	if servers[i].Suffrage == raft.Voter {
		change = g.Node.Raft.AddVoter
	}
	if err := change(id, raft.ServerAddress(at), 0, changeWait).Error(); err != nil {
		log.Printf("queue: %s is now at %s, not noted: %v", MachineOf(id), at, err)
	}
	return true
}

// Step does what is due: votes for members that caught up, a replacement for
// one that is gone, and the way back home. It returns the member that should
// lead instead of this one, if any.
func (g *Group) Step() (moveTo raft.ServerID) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.begin()
	servers, fleet, r := g.Node.Servers(), g.Machines(), g.Node.Raft
	var vote, wait []raft.ServerID // voters, and members that could be one now
	var out raft.ServerID          // the voter to replace first
	for _, s := range servers {
		switch {
		case s.Suffrage == raft.Voter:
			vote = append(vote, s.ID)
			if s.ID != g.self() && (g.gone(s.ID) || !g.fit(fleet, s.ID)) {
				out = s.ID
			}
		case g.gone(s.ID) || !g.fit(fleet, s.ID):
			g.did("leaves", s.ID, r.RemoveServer(s.ID, 0, changeWait))
			return ""
		case g.upToDate(s.ID):
			wait = append(wait, s.ID)
		}
	}
	add := func(id raft.ServerID) bool {
		return g.did("votes among", id, r.AddVoter(id, g.Node.addressOf(id), 0, changeWait))
	}
	switch {
	case g.Votes != nil && !g.Votes():
		if len(vote) > 1 {
			other := vote[0]
			if other == g.self() {
				other = vote[1]
			}
			g.did("holds only a copy among", other, r.DemoteVoter(other, 0, changeWait))
		}
		return ""
	case len(vote) == 1 && len(wait) >= Members-1:
		// Both at once: with two votes, either death would stop the queue.
		if add(wait[0]) {
			add(wait[1])
		}
	case len(vote) == 2 && len(wait) > 0:
		add(wait[0])
	case len(vote) == 2 && len(servers) == 2:
		// Nobody is left to be the third. One that decides alone is safer than
		// two that both must live.
		other := vote[0]
		if other == g.self() {
			other = vote[1]
		}
		if !g.anyoneElse(fleet, servers) && !g.gone(other) {
			g.did("holds only a copy among", other, r.DemoteVoter(other, 0, changeWait))
		}
	case len(vote) >= Members && len(wait) == 0:
		if out != "" && !g.gone(out) && !g.anyoneElse(fleet, servers) { // its owner wants none there
			g.did("leaves", out, r.RemoveServer(out, 0, changeWait))
		}
	case len(vote) >= Members:
		home := slices.IndexFunc(wait, func(id raft.ServerID) bool { return g.heard[id].Home })
		if out == "" && home >= 0 { // the queue's home is back, and one of the others was only for it
			for _, id := range vote {
				if id != g.self() && !g.heard[id].Home {
					out = id
				}
			}
			wait[0] = wait[home]
		}
		if out != "" && g.did("leaves", out, r.RemoveServer(out, 0, changeWait)) {
			add(wait[0])
		}
	}
	return g.homeward(vote)
}

// Holders lists the members, for health.
func (g *Group) Holders() (out []contract.QueueHolder) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.begin()
	last := g.Node.Raft.CommitIndex()
	for _, s := range g.Node.Servers() {
		h := contract.QueueHolder{Machine: MachineOf(s.ID), Votes: s.Suffrage == raft.Voter, Runs: s.ID == g.self()}
		if !h.Runs {
			was := g.heard[s.ID]
			h.Heard, h.Silent = was.at, g.Now().Sub(g.lastSeen(s.ID)) > silentFor
			if was.Applied < last {
				h.Behind = last - was.Applied
			}
		}
		out = append(out, h)
	}
	return out
}

func (g *Group) anyoneElse(fleet []Machine, servers []raft.Server) bool {
	return slices.ContainsFunc(fleet, func(m Machine) bool {
		return m.Fit && g.Now().Sub(g.asked[m.ID]) <= 6*AskEvery && !slices.ContainsFunc(servers, func(s raft.Server) bool { return MachineOf(s.ID) == m.ID })
	})
}

func (g *Group) upToDate(id raft.ServerID) bool {
	h, ok := g.heard[id]
	return ok && g.Now().Sub(h.at) <= silentFor && h.Applied+behind >= g.Node.Raft.CommitIndex()
}

// homeward is the home once it has been up to date for a while: private work's
// files may stay only there.
func (g *Group) homeward(vote []raft.ServerID) raft.ServerID {
	i := slices.IndexFunc(vote, func(id raft.ServerID) bool { return id != g.self() && g.heard[id].Home && g.upToDate(id) })
	if g.Home || i < 0 {
		g.ready = time.Time{}
		return ""
	}
	if g.ready.IsZero() {
		g.ready = g.Now()
	}
	if g.Now().Sub(g.ready) < homeAfter {
		return ""
	}
	g.ready = time.Time{}
	return vote[i]
}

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
	Preparation   string    `json:"preparation,omitempty"`
	PreparedBytes uint64    `json:"prepared_bytes,omitempty"`
	ID            string    `json:"id"`
	Port          int       `json:"port"` // where it hears the others
	Applied       uint64    `json:"applied"`
	Lineage       string    `json:"lineage,omitempty"`
	Home          bool      `json:"home,omitempty"`  // the queue belongs there
	Ready         bool      `json:"ready,omitempty"` // it could run the queue now
	Now           time.Time `json:"now,omitzero"`    // its clock
	// At is the last entry in its copy, and Digest what the copy then holds.
	At     uint64 `json:"at"`
	Digest uint64 `json:"digest"`
	Bad    bool   `json:"bad,omitempty"` // it knows that its copy is not the queue's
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
	clockOff    = 2 * time.Minute
)

// Group picks the members and gives them their vote. The leader runs it. What
// it decides is in the log's own list of members, so the next leader goes on
// from there.
type Group struct {
	Node *Node
	Home bool // this machine is the queue's home
	// Machines lists the fleet.
	Machines func() []Machine
	Now      func() time.Time

	mu      sync.Mutex
	began   time.Time
	heard   map[raft.ServerID]heard
	asked   map[string]time.Time // machines that could: when each last asked
	ordered map[string]order     // machines asked to hold a copy, not yet in the group
	ready   time.Time            // since when the home could lead again
	stayed  int                  // moves home that failed
	clocks  map[string]time.Duration
}

type order struct {
	at    time.Time
	times int
}

type heard struct {
	Report
	at      time.Time
	same    bool // its copy was found to be the leader's
	differs bool // or not to be
}

// MachineOf is the machine of a member's ID, which has a random part: one that
// lost its disk comes back as another member.
func MachineOf(id raft.ServerID) string {
	machine, _, _ := strings.Cut(string(id), "/")
	return machine
}

func (g *Group) begin() {
	if g.heard == nil {
		g.began, g.heard, g.asked, g.ordered = g.Now(), map[raft.ServerID]heard{}, map[string]time.Time{}, map[string]order{}
		g.clocks = map[string]time.Duration{}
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

// wrongClock reports whether most other machines' clocks disagree with this
// one's. Deadlines would pass at once if the queue ran there.
func (g *Group) wrongClock(machine string) bool {
	at, known := g.clocks[machine]
	if !known {
		return false
	}
	others, disagree := 1, 0
	if at.Abs() > clockOff {
		disagree++
	}
	for m, d := range g.clocks {
		if m == machine || g.Now().Sub(g.asked[m]) > 6*AskEvery {
			continue
		}
		if others++; (at - d).Abs() > clockOff {
			disagree++
		}
	}
	return 2*disagree > others
}

// TimeIsRight reports whether this machine's clock can be believed after the
// queue seems to have been off for long: the home's clock shows the same time,
// and at least as many others do as don't, or without the home most do.
func (g *Group) TimeIsRight() bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.begin()
	if g.Now().Sub(g.began) < 2*AskEvery {
		return false
	}
	off, home := map[string]time.Duration{}, g.Home
	for m, d := range g.clocks {
		if g.Now().Sub(g.asked[m]) <= 6*AskEvery {
			off[m] = d
		}
	}
	for id, h := range g.heard {
		if !h.Now.IsZero() && g.heardLately(id) {
			off[MachineOf(id)] = h.Now.Sub(h.at)
			home = home || h.Home && off[MachineOf(id)].Abs() <= clockOff
		}
	}
	agree := 0
	for _, d := range off {
		if d.Abs() <= clockOff {
			agree++
		}
	}
	if home {
		return 2*agree >= len(off)
	}
	return agree >= 2 && 2*agree > len(off)
}

// Member reports whether id belongs to the group and may stay.
func (g *Group) Member(id string) bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.begin()
	return slices.ContainsFunc(g.Node.Servers(), func(s raft.Server) bool { return s.ID == raft.ServerID(id) }) && g.fit(g.Machines(), raft.ServerID(id))
}

// Ask answers a machine that reports whether it holds a copy, and its clock: it
// should begin one, remove it, or go on as it is.
func (g *Group) Ask(machine string, holds bool, clock time.Time) (begin, end bool) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.begin()
	g.asked[machine] = g.Now()
	if off := clock.Sub(g.Now()); !clock.IsZero() && machine != MachineOf(g.self()) {
		if g.clocks[machine] = off; off.Abs() > clockOff && g.wrongClock(machine) {
			log.Printf("queue: the clock of %s is off by %s, so it holds no copy", machine, off.Round(time.Second))
		}
	}
	servers := g.Node.Servers()
	in := slices.ContainsFunc(servers, func(s raft.Server) bool { return MachineOf(s.ID) == machine })
	picked := slices.Contains(g.pick(servers), machine)
	switch {
	case holds:
		return false, !in && !picked && g.Now().Sub(g.began) >= 2*AskEvery
	case picked:
		if o := g.ordered[machine]; o.times == 0 || g.Now().Sub(o.at) > goneFor {
			g.ordered[machine] = order{g.Now(), o.times + 1}
			log.Printf("queue: %s gets a copy of the queue", machine)
		}
		return true, false
	}
	return false, false
}

// pick names the machines that should join: as many as are missing. One asked
// before has goneFor to come, and then waits behind the others. All get the
// time to ask first, so that the best is picked.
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
		o := g.ordered[m.ID]
		age := g.Now().Sub(o.at)
		return !m.Fit || g.wrongClock(m.ID) || !m.Now && o.times == 0 || g.Now().Sub(g.asked[m.ID]) > 6*AskEvery || o.times > 0 && age > goneFor && age < 6*goneFor ||
			slices.ContainsFunc(servers, func(s raft.Server) bool { return MachineOf(s.ID) == m.ID })
	})
	slices.SortStableFunc(candidates, func(a, b Machine) int {
		tried := func(m Machine) int {
			o := g.ordered[m.ID]
			if o.times > 0 && g.Now().Sub(o.at) <= goneFor {
				return -1
			}
			return o.times
		}
		return cmp.Compare(tried(a), tried(b))
	})
	for _, m := range candidates[:max(0, min(missing, len(candidates)))] {
		out = append(out, m.ID)
	}
	return out
}

// fit reports whether a member's machine may go on holding a copy. The queue's
// home always may, and one not heard yet could be the home.
func (g *Group) fit(fleet []Machine, id raft.ServerID) bool {
	if id != g.self() && g.wrongClock(MachineOf(id)) {
		return false
	}
	was, heard := g.heard[id]
	i := slices.IndexFunc(fleet, func(m Machine) bool { return m.ID == MachineOf(id) })
	return was.Home || id == g.self() || i < 0 && !heard || i >= 0 && fleet[i].Fit
}

// Hear takes a member's report from the address it came from, sent to the
// address here. One that belongs to the group and isn't in it yet joins. It
// returns what is known of the member's copy. A bad one is replaced, but the vote
// goes first: a leader that waits for a voter without a copy has no majority, and
// so can't give it one.
func (g *Group) Hear(r Report, from, here net.IP) (copy string) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.begin()
	id := raft.ServerID(r.ID)
	servers := g.Node.Servers()
	now := heard{Report: r, at: g.Now()}
	if was := g.heard[id]; g.heardLately(id) && r.At >= was.At {
		now.same, now.differs = was.same, was.differs
	}
	if same, known := g.Node.file.same(mark{r.At, r.Digest}); known {
		if !same && !now.differs {
			log.Printf("queue: the copy on %s isn't the one here, although both are at entry %d", MachineOf(id), r.At)
		}
		now.same, now.differs = same, !same
	}
	if r.Bad {
		now.same, now.differs = false, true
	}
	g.heard[id] = now
	switch {
	case now.differs && (!slices.Contains(g.voters(), id) || g.onlyCopies(id)):
		return contract.CopyReplace
	case now.differs:
		copy = contract.CopyDiffers
	case now.same:
		copy = contract.CopySame
	}
	// With several networks, each member can reach this machine at another address.
	// Any that it still has will do, or they would change it in turn for ever.
	if _, port, err := net.SplitHostPort(g.Node.cfg.Listen); err == nil && here != nil && !has(g.Node.addressOf(g.self())) {
		g.place(servers, g.self(), net.JoinHostPort(here.String(), port))
	}
	at := net.JoinHostPort(from.String(), strconv.Itoa(r.Port))
	if g.place(servers, id, at) {
		return copy
	}
	for _, s := range servers {
		if s.ID != g.self() && MachineOf(s.ID) == MachineOf(id) { // it lost its copy and begins another
			if !g.leaves("begins again among", s.ID) {
				return copy
			}
			servers = g.Node.Servers()
		}
	}
	if !r.Home && !slices.Contains(g.pick(servers), MachineOf(id)) {
		return copy
	}
	if g.did("joins", id, g.Node.Raft.AddNonvoter(id, raft.ServerAddress(at), 0, changeWait)) {
		delete(g.ordered, MachineOf(id))
	}
	return copy
}

// has reports whether this machine has the address, on a port with a network. A
// port whose cable is out keeps its address on Linux.
func has(at raft.ServerAddress) bool {
	host, _, _ := net.SplitHostPort(string(at))
	ports, _ := net.Interfaces()
	return slices.ContainsFunc(ports, func(p net.Interface) bool {
		all, _ := p.Addrs()
		return p.Flags&net.FlagRunning != 0 && slices.ContainsFunc(all, func(a net.Addr) bool { n, ok := a.(*net.IPNet); return ok && n.IP.Equal(net.ParseIP(host)) })
	})
}

const changeWait = 10 * time.Second

func (g *Group) heardLately(id raft.ServerID) bool {
	h, ok := g.heard[id]
	return id == g.self() || ok && g.Now().Sub(h.at) <= silentFor
}

// safe reports whether the queue goes on with these voters: most of them were
// heard lately. Every change of the voters asks it first.
func (g *Group) safe(vote []raft.ServerID) bool {
	n := 0
	for _, id := range vote {
		if g.heardLately(id) {
			n++
		}
	}
	return 2*n > len(vote)
}

func (g *Group) voters() (vote []raft.ServerID) {
	for _, s := range g.Node.Servers() {
		if s.Suffrage == raft.Voter {
			vote = append(vote, s.ID)
		}
	}
	return vote
}

// without reports whether the queue goes on once id has no vote.
func (g *Group) without(id raft.ServerID) bool {
	vote := g.voters()
	return !slices.Contains(vote, id) || g.safe(slices.DeleteFunc(vote, func(v raft.ServerID) bool { return v == id }))
}

func (g *Group) leaves(what string, id raft.ServerID) bool {
	return g.without(id) && g.did(what, id, g.Node.Raft.RemoveServer(id, 0, changeWait))
}

func (g *Group) onlyCopies(id raft.ServerID) bool {
	return g.without(id) && g.did("holds only a copy among", id, g.Node.Raft.DemoteVoter(id, 0, changeWait))
}

// Raft puts the same address in every RPC header that it asks for a
// vote under. Read this on heartbeats too, so a rolling change is noticed
// even if no entries are sent. A reply from a new occupant of an old
// address says nothing about the member that used to be there.
func (n *Node) noteAddress(id raft.ServerID, h raft.RPCHeader) {
	if raft.ServerID(h.ID) != id {
		n.named.Delete(id)
		return
	}
	named := raft.ServerID(h.Addr) == id
	if was, _ := n.named.Load(id); was != named {
		n.named.Store(id, named)
		if !named {
			log.Printf("queue: %s needs an update before it can vote alongside another older member", MachineOf(id))
		}
	}
}

// Before #4178 two machines used the same listening address. A voter
// could mistake a second candidate for the one it had already voted for.
// Count a member we have not heard from as old when granting new votes.
func (g *Group) distinct(vote []raft.ServerID, unknown bool) bool {
	old := false
	for _, id := range vote {
		if id == g.self() {
			continue
		}
		named, seen := g.Node.named.Load(id)
		if named == true || !seen && !unknown {
			continue
		}
		if old {
			return false
		}
		old = true
	}
	return true
}

func (g *Group) votes(id raft.ServerID) bool {
	vote := append(g.voters(), id)
	return g.distinct(vote, true) && g.safe(vote) && g.did("votes among", id, g.Node.Raft.AddVoter(id, g.Node.addressOf(id), 0, changeWait))
}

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
	servers, fleet := g.Node.Servers(), g.Machines()
	var vote, wait []raft.ServerID // voters, and members that could be one now
	var out []raft.ServerID        // voters to replace
	bad := false                   // a voter needs a new copy
	for _, s := range servers {
		switch {
		case s.Suffrage == raft.Voter:
			vote = append(vote, s.ID)
			bad = bad || g.heard[s.ID].differs
			if s.ID != g.self() && (g.gone(s.ID) || !g.fit(fleet, s.ID)) {
				out = append(out, s.ID)
			}
		case g.gone(s.ID) || !g.fit(fleet, s.ID):
			g.leaves("leaves", s.ID)
			return ""
		case g.upToDate(s.ID):
			wait = append(wait, s.ID)
		}
	}
	if !g.distinct(vote, false) {
		for _, id := range vote {
			if named, _ := g.Node.named.Load(id); named == false && g.onlyCopies(id) {
				break
			}
		}
		return ""
	}
	switch {
	case len(vote) == 1 && len(wait) >= Members-1:
		// Don't enter a two-voter configuration if the third is ineligible.
		if !g.distinct(wait[:2], true) {
			return ""
		}
		// Both at once: with two votes, either death would stop the queue.
		if g.votes(wait[0]) {
			g.votes(wait[1])
		}
	case len(vote) == 2 && len(wait) > 0:
		g.votes(wait[0])
	case len(vote) == 1 && len(servers) == 2 && len(wait) == 1 && g.heard[wait[0]].Home && g.heard[wait[0]].Ready:
		g.votes(wait[0]) // it lost its vote below, and the queue goes back there
	case len(vote) == 2 && len(servers) == 2:
		// Nobody is left to be the third. One that decides alone is safer than
		// two that both must live.
		other := vote[0]
		if other == g.self() {
			other = vote[1]
		}
		// The home, which has the key to the copies on its disk, if it can.
		// One not heard yet since this machine leads may be the home.
		if home, known := g.heard[other]; known && !g.anyoneElse(fleet, servers) && !g.gone(other) && !(home.Home && home.Ready && g.heardLately(other)) {
			g.onlyCopies(other)
		}
	case len(vote) >= Members:
		home := slices.IndexFunc(wait, func(id raft.ServerID) bool { return g.heard[id].Home })
		if home >= 0 { // the queue's home is back
			wait[0] = wait[home]
			if len(out) == 0 { // and one of the others was only for it
				out = slices.DeleteFunc(slices.Clone(vote), func(id raft.ServerID) bool { return id == g.self() || g.heard[id].Home })
			}
		}
		if len(out) == 0 {
			break
		}
		if i := slices.IndexFunc(out, func(id raft.ServerID) bool { return !g.heardLately(id) }); i >= 0 { // one that died first
			out[0] = out[i]
		}
		if len(wait) > 0 {
			if g.leaves("leaves", out[0]) {
				g.votes(wait[0])
			}
		} else if (!g.gone(out[0]) || bad) && !g.anyoneElse(fleet, servers) {
			g.leaves("leaves", out[0]) // its owner wants none there, or it holds up another's new copy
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
			h.Preparation = was.Preparation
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
		return m.Fit && !g.wrongClock(m.ID) && g.Now().Sub(g.asked[m.ID]) <= 6*AskEvery && !slices.ContainsFunc(servers, func(s raft.Server) bool { return MachineOf(s.ID) == m.ID })
	})
}

func (g *Group) upToDate(id raft.ServerID) bool {
	h, ok := g.heard[id]
	return ok && h.same && g.heardLately(id) && h.Applied+behind >= g.Node.Raft.CommitIndex()
}

// Stayed says that the move Step asked for failed. The next one waits longer.
func (g *Group) Stayed() { g.mu.Lock(); g.stayed++; g.mu.Unlock() }

// homeward is the home once it could have run the queue for a while: private
// work's files may stay only there.
func (g *Group) homeward(vote []raft.ServerID) raft.ServerID {
	i := slices.IndexFunc(vote, func(id raft.ServerID) bool {
		return id != g.self() && g.heard[id].Home && g.heard[id].Ready && g.upToDate(id)
	})
	if g.Home || i < 0 {
		g.ready = time.Time{}
		return ""
	}
	if g.ready.IsZero() {
		g.ready = g.Now()
	}
	if g.Now().Sub(g.ready) < homeAfter<<min(g.stayed, 6) {
		return ""
	}
	g.ready = time.Time{}
	return vote[i]
}

// Prepared returns a voter with a verified matching copy and a working
// database ready for a planned restart. Move checks reachability again.
func (g *Group) Prepared() raft.ServerID {
	g.mu.Lock()
	defer g.mu.Unlock()
	for _, id := range g.voters() {
		if h := g.heard[id]; id != g.self() && h.Ready && h.Preparation == "ready" && g.upToDate(id) {
			return id
		}
	}
	return ""
}

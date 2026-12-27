package dev

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"net/http/httputil"
	"net/url"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/hashicorp/raft"

	"mycelium/v7/client"
	"mycelium/v7/contract"
	"mycelium/v7/feedback"
	"mycelium/v7/feedback/state"
	"mycelium/v7/files"
	"mycelium/v7/internal/startup"
	"mycelium/v7/localfs"
	"mycelium/v7/standby"
	"mycelium/v7/store"
)

// StandbyConfig is how the queue shares its decisions with other machines.
type StandbyConfig struct {
	standby.Config
	// Package is what another member gets to take part, and says where the
	// queue is reached here.
	Package contract.SeatPackage
	// Seats are addresses to look for the queue besides those of the known
	// members.
	Seats []string
	// Changed hears of new settings while this machine stands by.
	Changed func(contract.QueueSettings)
}

// Joined has other machines join at the port of joining, as an installed queue
// does. The members hear each other one port above, both at every address of the
// machine: none knows its own from the start, and a router can change it.
func (c *StandbyConfig) Joined(joining string) error {
	_, name, err := net.SplitHostPort(joining)
	if err != nil {
		return err
	}
	port, err := net.LookupPort("tcp", name)
	if err != nil {
		return err
	}
	c.Package.Joining, c.Listen = ":"+strconv.Itoa(port), ":"+strconv.Itoa(port+1)
	return nil
}

// Standing is a machine's part in the queue: from StandBy on, it runs it.
type Standing struct {
	claim    *store.Claim
	node     *standby.Node // nil for a queue that keeps to itself
	shipping *store.Shipping
	home     bool
	keys     *keys
}

// StandBy takes the queue's folder and returns once this machine may run the
// queue. While another one does, this one keeps its copy current, tells how far
// it is, and hands on what local programs ask.
func StandBy(ctx context.Context, cfg QueueConfig) (*Standing, error) {
	dir := filepath.Dir(cfg.DB)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return nil, err
	}
	if err := noMember(dir); err != nil {
		return nil, err
	}
	claim, err := store.Take(cfg.DB) // before anything here changes a file
	if err != nil {
		return nil, err
	}
	s := &Standing{claim: claim}
	if cfg.Standby == nil {
		if err = standsAlone(ctx, cfg, claim); errors.Is(err, store.ErrLeftOver) {
			log.Printf("queue: %v", err)
			err = nil
		}
	} else {
		err = s.standBy(ctx, cfg)
	}
	if err != nil {
		return nil, errors.Join(err, s.Release())
	}
	return s, nil
}

// standsAlone makes the queue a plain file, whatever it was before.
func standsAlone(ctx context.Context, cfg QueueConfig, claim *store.Claim) error {
	shipped, err := claim.Shipped()
	if err != nil {
		return err
	}
	if !shipped {
		return claim.Plain("")
	}
	c := standby.Config{Queue: claim}
	alone, err := standby.Alone(c)
	if err != nil {
		return err
	}
	if !alone && (cfg.Leaves == nil || cfg.Leaves.Listen == "") {
		return errors.New("queue: other machines hold this queue too. Let them reach it at its joining address to end that")
	}
	k := &keys{cfg: cfg, home: true}
	if alone {
		file, err := standby.End(ctx, c)
		if err != nil {
			return err
		}
		return plain(claim, file, k)
	}
	// Another one may run the queue by now. This one hands on what is asked here
	// until it has the queue back.
	m := &member{cfg: cfg, c: *cfg.Leaves, home: true, keys: k, ends: true}
	m.c.Queue = claim
	n, _, err := m.run(ctx, pinOf(m.c))
	if err != nil {
		if n != nil {
			err = errors.Join(err, n.Leave())
		}
		return err
	}
	file, err := n.End()
	if err != nil {
		return err
	}
	return plain(claim, file, k)
}

// plain makes the copy in file the plain queue again.
func plain(claim *store.Claim, file string, k *keys) error {
	if err := k.open(file); err != nil {
		return err
	}
	next, err := claim.Rewrite(file, nil)
	if err != nil {
		return err
	}
	return claim.Plain(next)
}

// keys finds the key to the copies of the queue. It is kept beside the database at the
// queue's home and on the NAS, there under its ID. A member has it in memory
// only. The database says which key it needs, so a wrong or damaged one is never
// used, nor kept over the right one.
type keys struct {
	cfg  QueueConfig
	home bool

	mu   sync.Mutex
	here *store.Seal
}

func (k *keys) set(s *store.Seal) { k.mu.Lock(); k.here = s; k.mu.Unlock() }
func (k *keys) now() *store.Seal  { k.mu.Lock(); defer k.mu.Unlock(); return k.here }

func (k *keys) atHome() string { return filepath.Join(filepath.Dir(k.cfg.DB), contract.QueueKey) }

func nasKey(id string) string { return contract.QueueKey + "." + id }

// open finds the key of the database in file, for all that opens it here.
func (k *keys) open(file string) error {
	id, err := store.KeyID(file)
	if err == nil {
		err = k.find(id)
	}
	return err
}

// find gets the key with this ID, and puts it back at home if it isn't there.
func (k *keys) find(id string) error {
	k.mu.Lock()
	defer k.mu.Unlock()
	seal, missing := readKey(k.atHome(), id)
	if missing == nil {
		k.here = seal
		return nil
	}
	if seal = k.here; seal == nil || seal.ID() != id {
		err := missing
		if k.cfg.FileStore.Mount != "" {
			var away error
			seal, away = nasSeal(k.cfg.FileStore.Root, id)
			err = errors.Join(missing, away)
			if away == nil {
				err = nil
			}
		}
		if err != nil {
			return fmt.Errorf("queue: the key to its database is missing: %w", err)
		}
	}
	if k.home {
		log.Printf("queue: this computer has the key to the queue's database again (%v)", missing)
		if err := localfs.WriteDurable(k.atHome(), []byte(seal.Key())); err != nil {
			return err
		}
	}
	k.here = seal
	return nil
}

// nasSeal reads the key on the NAS, whose mount can hang.
func nasSeal(root, id string) (*store.Seal, error) {
	return answers(func() (*store.Seal, error) { return readKey(filepath.Join(root, nasKey(id)), id) })
}

func answers[T any](do func() (T, error)) (T, error) {
	type reply struct {
		v   T
		err error
	}
	done := make(chan reply, 1)
	go func() { v, err := do(); done <- reply{v, err} }()
	select {
	case r := <-done:
		return r.v, r.err
	case <-time.After(5 * time.Second):
		var none T
		return none, errors.New("the NAS doesn't answer")
	}
}

// readKey wants the key with this ID, or any if it is empty.
func readKey(path, id string) (*store.Seal, error) {
	text, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	seal, err := store.NewSeal(string(text))
	if err != nil {
		err = fmt.Errorf("%s: %w", path, err)
	} else if id != "" && seal.ID() != id {
		err = fmt.Errorf("%s has another key", path)
	}
	return seal, err
}

// toSeal is the key for the copies of a plain queue, a new one if there is none yet.
func (k *keys) toSeal() (*store.Seal, error) {
	seal, err := readKey(k.atHome(), "")
	if err == nil {
		return seal, nil
	}
	if !errors.Is(err, os.ErrNotExist) {
		log.Printf("queue: the copies get a new key: %v", err)
	}
	if seal, err = store.NewSeal(store.NewSealKey()); err != nil {
		return nil, err
	}
	return seal, localfs.WriteDurable(k.atHome(), []byte(seal.Key()))
}

func pinOf(c StandbyConfig) string {
	if c.Identity == nil {
		return ""
	}
	return contract.Fingerprint(c.Identity.Certificate[0])
}

func (s *Standing) standBy(ctx context.Context, cfg QueueConfig) error {
	c := *cfg.Standby
	c.Queue, s.home = s.claim, !c.Joins
	shipped, err := s.claim.Shipped()
	if err != nil {
		return err
	}
	k := &keys{cfg: cfg, home: s.home}
	s.keys = k
	if !c.Joins && !shipped {
		if err := standsAlone(ctx, cfg, s.claim); err != nil {
			return err
		}
		// This creates or checks it, and folds in its WAL.
		db, err := s.claim.Open(cfg.Clock, nil)
		if err != nil {
			return err
		}
		if err := db.Close(); err != nil {
			return err
		}
		seal, err := k.toSeal()
		if err != nil {
			return err
		}
		file, err := s.claim.Rewrite(s.claim.File(), seal)
		if err != nil {
			return err
		}
		if err := standby.Seed(c.Config, file); err != nil {
			return err
		}
	}
	m := &member{cfg: cfg, c: c, home: s.home, keys: k}
	s.node, s.shipping, err = m.run(ctx, pinOf(c))
	return err
}

// member is this machine while another one runs the queue.
type member struct {
	cfg  QueueConfig
	c    StandbyConfig
	home bool
	keys *keys
	ends bool // it only wants the queue back, to end the copies

	mu    sync.Mutex
	known []raft.Server // while no node runs
	node  *standby.Node
	last  atomic.Pointer[string] // where the queue answered last
	stray chan struct{}          // the queue that runs isn't the one this copy is of
}

// seats lists where the queue may be running, without this machine.
func (m *member) seats() (out []string) {
	m.mu.Lock()
	node, servers := m.node, m.known
	m.mu.Unlock()
	_, port, _ := net.SplitHostPort(m.c.Package.Joining)
	if node != nil {
		if now := node.Servers(); len(now) != 0 { // or it has yet to hear from them
			servers = now
		}
	}
	if at := m.last.Load(); at != nil {
		out = append(out, *at)
	}
	add := func(seat string) {
		if !slices.Contains(out, seat) {
			out = append(out, seat)
		}
	}
	for _, s := range servers {
		if host, _, err := net.SplitHostPort(string(s.Address)); err == nil && host != "" && port != "" && (node == nil || s.ID != node.ID()) {
			add(net.JoinHostPort(host, port))
		}
	}
	for _, seat := range m.c.Seats {
		add(seat)
	}
	return out
}

// reach connects to the machine that runs the queue now.
func (m *member) reach(pin string) *http.Transport {
	t := contract.PinnedTransport(pin)
	t.Proxy = nil
	client.ToSeats(t, func(string) []string { return m.seats() }, func(at string, err error) {
		if err == nil {
			m.last.Store(&at)
		}
	})
	return t
}

func (m *member) run(ctx context.Context, pin string) (*standby.Node, *store.Shipping, error) {
	if m.c.Listen == "" { // nobody else can join
		return m.lead(ctx, m.c.Config)
	}
	reach := m.reach(pin)
	defer reach.CloseIdleConnections()
	known, self, err := standby.Known(m.c.Config)
	broken := err
	switch {
	case errors.Is(err, store.ErrCorrupt):
	case errors.Is(err, os.ErrNotExist) && !m.home:
		m.c.Joins, broken = true, nil // it has no copy yet
	case err != nil:
		return nil, nil, err
	}
	m.known = slices.DeleteFunc(slices.Clone(known), func(s raft.Server) bool { return s.ID == self })
	m.stray = make(chan struct{})
	aside, cancel := context.WithCancel(ctx)
	var joined sync.WaitGroup
	defer joined.Wait() // its address here is free again for the queue
	defer cancel()
	joined.Go(func() { m.handOn(aside, reach) })
	joined.Go(func() { m.report(aside, reach) })
	if !m.home {
		joined.Go(func() { m.handBack(aside, reach) })
	}
	for {
		if broken != nil {
			if err := m.mend(ctx, reach, broken); err != nil {
				return nil, nil, err
			}
			m.c.Joins = true
		}
		leading, stop := context.WithCancel(ctx)
		done := make(chan led, 1)
		go func() {
			n, s, err := m.lead(leading, m.c.Config)
			done <- led{n, s, err}
		}()
		var l led
		again := false
		select {
		case l = <-done:
		case <-m.stray:
			stop()
			l, again = <-done, true
		}
		stop()
		if broken = l.err; !again && !errors.Is(l.err, store.ErrCorrupt) {
			return l.node, l.shipping, l.err
		}
		if l.node != nil {
			m.setNode(nil, l.node.Servers())
			if err := l.node.Leave(); err != nil {
				return nil, nil, errors.Join(broken, err)
			}
		}
		if again {
			if broken = nil; ctx.Err() != nil {
				return nil, nil, ctx.Err()
			}
			log.Printf("queue: this computer's copy is of a queue that no longer runs, so it gets a new one")
			if err := standby.ForgetGroup(m.c.Queue); err != nil {
				return nil, nil, err
			}
			m.c.Joins = true
		}
	}
}

// mend has this machine begin anew, under a new name, if the queue runs
// elsewhere: what it ever helped to confirm is there. Without that it stops,
// since its files may be all that is left.
func (m *member) mend(ctx context.Context, reach http.RoundTripper, damage error) error {
	line, err := standby.Lineage(m.c.Queue)
	if err != nil || line == "" && m.home {
		return errors.Join(damage, err)
	}
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second) // the others may be picking a leader
	var gives sync.WaitGroup
	defer gives.Wait() // its address is free again
	defer cancel()
	if m.home && m.c.Identity != nil {
		c := m.c.Config
		c.Key = m.key
		gives.Go(func() { standby.GiveKey(ctx, c, m.known) })
	}
	for {
		var told contract.SeatReply
		term, err := m.call(ctx, reach, contract.RouteSeatReport, standby.Report{}, &told)
		if err == nil && told.Lineage != line {
			err = errors.New("the queue that runs elsewhere isn't the one this copy is of")
			if !m.home {
				return standby.ForgetGroup(m.c.Queue)
			}
		}
		if err == nil {
			log.Printf("queue: this computer's copy is damaged, so it gets a new one from the computer that runs the queue. Look for a failing disk here. %v", damage)
			return standby.Forget(m.c.Queue, term)
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("%w (no other computer can replace it now: %v)", damage, err)
		case <-time.After(standby.ReportEvery):
		}
	}
}

type led struct {
	node     *standby.Node
	shipping *store.Shipping
	err      error
}

// lead takes part until this machine runs the queue. A node comes back with an
// error too, once it started.
func (m *member) lead(ctx context.Context, c standby.Config) (*standby.Node, *store.Shipping, error) {
	// It can have missed the key if every machine started anew at once.
	c.Lacks = func(file string) error {
		err := m.keys.open(file)
		if err == nil || m.home {
			return err
		}
		// The home may be up, but with a copy that can't run the queue.
		id, bad := store.KeyID(file)
		if bad == nil && id != "" {
			m.at().AskMatchingKey(func(key string) bool {
				given, bad := store.NewSeal(key)
				if bad != nil || given.ID() != id {
					return false
				}
				m.keys.set(given)
				err = m.keys.open(file)
				return err == nil
			})
		}
		return err
	}
	if m.home {
		c.Key = m.key
	} else {
		// A peer that just restarted may win the vote while the home
		// is frozen. Share only the in-memory key over the member link.
		c.Key = func() string {
			if seal := m.keys.now(); seal != nil {
				return seal.Key()
			}
			return ""
		}
	}
	n, err := standby.Start(c)
	if err != nil {
		return nil, nil, err
	}
	m.setNode(n, nil)
	if m.ends {
		return n, nil, n.Leads(ctx)
	}
	shipping, err := n.Lead(ctx)
	return n, shipping, err
}

// key is the one that home keeps, or "".
func (m *member) key() string {
	seal, err := readKey(m.keys.atHome(), "")
	if err != nil {
		return ""
	}
	return seal.Key()
}

func (m *member) at() *standby.Node { m.mu.Lock(); defer m.mu.Unlock(); return m.node }

// setNode keeps the members that were known when no node runs.
func (m *member) setNode(n *standby.Node, known []raft.Server) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if n == nil {
		self := m.node.ID()
		known = slices.DeleteFunc(slices.Clone(known), func(s raft.Server) bool { return s.ID == self })
	}
	if m.node = n; len(known) != 0 {
		m.known = known
	}
}

// call sends one request to the machine that runs the queue. A majority confirmed
// that one in the term it returns.
func (m *member) call(ctx context.Context, reach http.RoundTripper, route string, in, out any) (term uint64, err error) {
	method, path, _ := strings.Cut(route, " ")
	var body io.Reader
	if in != nil {
		data, err := json.Marshal(in)
		if err != nil {
			return 0, err
		}
		body = bytes.NewReader(data)
	}
	req, err := http.NewRequestWithContext(ctx, method, "https://"+queueSeat+path, body)
	if err != nil {
		return 0, err
	}
	req.Header.Set("Authorization", "Bearer "+m.c.Package.Token)
	resp, err := reach.RoundTrip(req)
	if err != nil {
		return 0, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return 0, fmt.Errorf("the queue answered %s", resp.Status)
	}
	term, _ = strconv.ParseUint(resp.Header.Get(standby.TermHeader), 10, 64)
	if out == nil {
		_, err = io.Copy(io.Discard, resp.Body)
		return term, err
	}
	return term, json.NewDecoder(resp.Body).Decode(out)
}

const queueSeat = "queue" // stands for whichever machine runs it

// report tells the leader how far this copy is, and learns what a leader needs.
func (m *member) report(ctx context.Context, reach http.RoundTripper) {
	_, at, _ := net.SplitHostPort(m.c.Listen)
	port, _ := strconv.Atoi(at)
	settings, said := m.c.Package.Settings, false
	for {
		node := m.at()
		next := standby.ReportEvery
		if node == nil {
			next = 100 * time.Millisecond // it learns the key as soon as it starts
		} else {
			tell, cancel := context.WithTimeout(ctx, 15*time.Second)
			var told contract.SeatReply
			line, err := standby.Lineage(m.c.Queue)
			var term uint64
			if err == nil {
				said := node.Report()
				said.Port, said.Lineage, said.Home = port, line, m.home
				term, err = m.call(tell, reach, contract.RouteSeatReport, said, &told)
			}
			cancel()
			switch {
			case err != nil:
			case told.Lineage == line:
				node.Admit(term)
			case line == "": // from now on the others can reach it
				node.Admit(term)
				if err = standby.SetLineage(m.c.Queue, told.Lineage); err == nil {
					continue
				}
			case m.home:
				if !said {
					log.Printf("queue: another queue with this one's identity runs elsewhere. If its owner started that one from a copy or a backup, remove the queue here: myce uninstall --role queue")
				}
				said = true
			default:
				select {
				case m.stray <- struct{}{}:
				case <-ctx.Done():
					return
				}
				for m.at() == node { // until it has begun again
					select {
					case <-ctx.Done():
						return
					case <-time.After(100 * time.Millisecond):
					}
				}
				continue
			}
			if err == nil {
				node.Compared(told.Copy)
			}
			if err == nil && told.Key != "" {
				if seal, err := store.NewSeal(told.Key); err == nil {
					m.keys.set(seal)
				}
			}
			if err == nil && told.Settings != nil && !reflect.DeepEqual(*told.Settings, settings) && m.c.Changed != nil {
				m.c.Changed(*told.Settings)
				settings = *told.Settings
			}
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(next):
		}
	}
}

// handBack gives the machine that runs the queue what this one took in while
// it did: files it may be the only one to have, and reports of its users. It
// keeps none of them. The home keeps its own, as the queue returns to it.
func (m *member) handBack(ctx context.Context, reach http.RoundTripper) {
	dir := filepath.Dir(m.cfg.DB)
	to := files.NewTransfer("https://"+queueSeat, m.c.Package.Token, &http.Client{Transport: reach})
	last := ""
	for {
		err := errors.Join(files.HandBack(ctx, dir, to), m.handBackReports(ctx, reach, state.InboxDir(m.cfg.DB)))
		if err == nil {
			return
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(time.Minute):
			if now := err.Error(); now != last {
				log.Printf("queue: some of what this computer took in while it ran the queue is still here: %v", err)
				last = now
			}
		}
	}
}

func (m *member) handBackReports(ctx context.Context, reach http.RoundTripper, inbox string) error {
	groups, err := state.Review(ctx, inbox)
	if err != nil {
		return err
	}
	for _, g := range groups {
		for _, r := range g.Reports {
			ask, cancel := context.WithTimeout(ctx, time.Minute)
			_, err := m.call(ask, reach, "POST "+feedback.Path, r.Report, nil)
			cancel()
			if err != nil {
				return err
			}
		}
	}
	return os.RemoveAll(inbox)
}

// handOn answers at this machine's plain address by asking the machine that
// runs the queue.
func (m *member) handOn(ctx context.Context, reach http.RoundTripper) {
	if m.c.Package.Listen == "" {
		return
	}
	var l net.Listener
	if startup.Wait(ctx, "the queue's address "+m.c.Package.Listen, func() (err error) {
		l, err = net.Listen("tcp", m.c.Package.Listen)
		return err
	}) != nil {
		return
	}
	h := &httputil.ReverseProxy{
		Rewrite: func(r *httputil.ProxyRequest) {
			r.SetURL(&url.URL{Scheme: "https", Host: queueSeat})
		},
		Transport: reach, FlushInterval: -1,
		ErrorHandler: func(w http.ResponseWriter, _ *http.Request, _ error) {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusServiceUnavailable)
			json.NewEncoder(w).Encode(contract.APIError{Code: contract.CodeQueueStandsBy, Message: "no computer runs the queue right now, or this one can't reach it"})
		},
	}
	srv := &http.Server{Handler: h, ReadHeaderTimeout: 5 * time.Second}
	stop := context.AfterFunc(ctx, func() { srv.Close() })
	defer stop()
	if err := srv.Serve(l); !errors.Is(err, http.ErrServerClosed) {
		log.Printf("queue: this computer no longer hands requests on: %v", err)
	}
}

// SharedStore finds the queue's files on this machine's own mount of the same
// NAS. The queue's key there shows that it is the same.
func (s *Standing) SharedStore(nas string, at *contract.SeatStore) (c FileStoreConfig) {
	if nas == "" || at == nil || s.shipping == nil {
		return c
	}
	key := s.keys.now().ID()
	mount, err := answers(func() (string, error) {
		mount := filepath.Clean(nas)
		here, err := localfs.Device(mount)
		for err == nil && mount != filepath.Dir(mount) {
			if up, err := localfs.Device(filepath.Dir(mount)); err != nil || up != here {
				break
			}
			mount = filepath.Dir(mount)
		}
		if err == nil && mount == filepath.Dir(mount) {
			err = errors.New("nothing is mounted at " + nas)
		}
		if err == nil {
			_, err = readKey(filepath.Join(mount, at.Path, nasKey(key)), key)
		}
		return mount, err
	})
	if err != nil {
		log.Printf("queue: its files on the NAS can't be reached from here, so those kept nowhere else are missing until its home is back (%v)", err)
		return c
	}
	return FileStoreConfig{Root: filepath.Join(mount, at.Path), Mount: mount, MinFreeBytes: at.MinFreeBytes, NASCopyBytesPerSecond: at.NASCopyBytesPerSecond}
}

// SeatStore says where the store is, for the other members.
func (c FileStoreConfig) SeatStore() *contract.SeatStore {
	if c.Mount == "" {
		return nil
	}
	path, err := filepath.Rel(c.Mount, c.Root)
	if err != nil {
		return nil
	}
	return &contract.SeatStore{Path: path, MinFreeBytes: c.MinFreeBytes, NASCopyBytesPerSecond: c.NASCopyBytesPerSecond}
}

// Release gives the folder up.
func (s *Standing) Release() error {
	if s.node != nil {
		return s.node.Close() // it closes the claim last
	}
	return s.claim.Close()
}

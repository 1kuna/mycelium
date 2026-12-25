package dev

import (
	"bytes"
	"context"
	"crypto/subtle"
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
	"mycelium/v7/core"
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

// Standing is a machine's part in the queue: from StandBy on, it runs it.
type Standing struct {
	claim    *store.Claim
	node     *standby.Node // nil for a queue that keeps to itself
	shipping *store.Shipping
	home     bool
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
		err = standsAlone(ctx, cfg, claim)
	} else {
		err = s.standBy(ctx, cfg)
	}
	if err != nil {
		return nil, errors.Join(err, s.Release())
	}
	return s, nil
}

// standsAlone folds an earlier log back into the database.
func standsAlone(ctx context.Context, cfg QueueConfig, claim *store.Claim) error {
	if shipped, err := claim.Shipped(); err != nil {
		return err
	} else if !shipped {
		return claim.Plain("")
	}
	c := standby.Config{Queue: claim}
	if cfg.Leaves != nil {
		c = cfg.Leaves.Config
		c.Queue = claim
	}
	if err := standby.End(ctx, c); err != nil {
		return err
	}
	seal, err := findKey(cfg)
	if err != nil || seal == nil {
		return err
	}
	return sealAll(ctx, cfg, claim, seal, true)
}

// sealAll opens the plain database and rewrites private work in it.
func sealAll(ctx context.Context, cfg QueueConfig, claim *store.Claim, seal *store.Seal, open bool) error {
	db, err := claim.Open(cfg.Clock, nil) // creates or checks it, and folds in its WAL
	if err != nil {
		return err
	}
	db.SealWith(seal)
	return errors.Join(core.SealAll(ctx, db, open), db.Close())
}

func keyPlaces(cfg QueueConfig) (home, nas string) {
	home = filepath.Join(filepath.Dir(cfg.DB), contract.PrivateWorkKey)
	if cfg.FileStore.Mount != "" {
		nas = filepath.Join(cfg.FileStore.Root, contract.PrivateWorkKey)
	}
	return home, nas
}

// findKey reads the key where it is kept. It returns nil if it is nowhere.
func findKey(cfg QueueConfig) (*store.Seal, error) {
	home, nas := keyPlaces(cfg)
	var errs []error
	for _, path := range []string{home, nas} {
		if path == "" {
			continue
		}
		text, err := os.ReadFile(path)
		if err == nil {
			return store.NewSeal(string(text))
		}
		if !errors.Is(err, os.ErrNotExist) {
			errs = append(errs, err)
		}
	}
	return nil, errors.Join(errs...)
}

func (s *Standing) standBy(ctx context.Context, cfg QueueConfig) error {
	c := *cfg.Standby
	c.Queue = s.claim
	home, _ := keyPlaces(cfg)
	pin := ""
	if c.Identity != nil {
		pin = contract.Fingerprint(c.Identity.Certificate[0])
	}
	shipped, err := s.claim.Shipped()
	if err != nil {
		return err
	}
	if !c.Joins && !shipped {
		if err := s.claim.Plain(""); err != nil { // before an empty queue is made
			return err
		}
		seal, err := findKey(cfg)
		if err != nil {
			return err
		}
		if seal == nil {
			if seal, err = store.NewSeal(store.NewSealKey()); err != nil {
				return err
			}
			if err := localfs.WriteDurable(home, []byte(seal.Key())); err != nil {
				return err
			}
		}
		if err := sealAll(ctx, cfg, s.claim, seal, false); err != nil {
			return err
		}
		if err := standby.Seed(c.Config); err != nil {
			return err
		}
	}
	_, err = os.Stat(home)
	s.home = err == nil
	m := &member{cfg: cfg, c: c, home: s.home, asked: make(chan order)}
	if m.key, err = findKey(cfg); err != nil {
		log.Printf("queue: the key to private work: %v", err)
	}
	s.node, s.shipping, err = m.run(ctx, pin)
	return err
}

// member is this machine while another one runs the queue.
type member struct {
	cfg   QueueConfig
	c     StandbyConfig
	home  bool
	asked chan order

	mu    sync.Mutex
	key   *store.Seal
	known []raft.Server // while no node runs
	node  *standby.Node
	last  atomic.Pointer[string] // where the queue answered last
}

type order struct {
	rejoin bool
	over   bool // no owner's: the copy here isn't of the queue that runs now
	lost   bool // the machines that don't answer are gone for good
	done   chan error
}

func (m *member) seal() *store.Seal { m.mu.Lock(); defer m.mu.Unlock(); return m.key }

// seats lists where the queue may be running, without this machine.
func (m *member) seats() (out []string) {
	m.mu.Lock()
	node, servers := m.node, m.known
	m.mu.Unlock()
	_, port, _ := net.SplitHostPort(m.c.Package.Joining)
	if node != nil {
		servers = node.Servers()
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
	dial := t.DialContext
	t.DialContext = func(ctx context.Context, network, _ string) (net.Conn, error) {
		seats := m.seats()
		if len(seats) == 0 {
			return nil, errors.New("no machine that runs the queue is known yet")
		}
		c, at, err := client.DialSeats(ctx, dial, network, seats)
		if err == nil {
			m.last.Store(&at)
		}
		return c, err
	}
	return t
}

func (m *member) run(ctx context.Context, pin string) (*standby.Node, *store.Shipping, error) {
	if m.c.Listen == "" { // nobody else can join
		return m.lead(ctx, m.c.Config)
	}
	reach := m.reach(pin)
	defer reach.CloseIdleConnections()
	over, err := m.supersededBy(ctx, reach)
	if err != nil && !errors.Is(err, store.ErrCorrupt) {
		return nil, nil, err
	}
	broken := err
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
			if over, err = m.mend(ctx, reach, broken); err != nil {
				return nil, nil, err
			}
			broken = nil
		}
		if over && !m.home { // only the home's copy is worth asking about
			if err := standby.Forget(m.c.Queue); err != nil {
				return nil, nil, err
			}
			over, m.c.Joins = false, true
		}
		if over {
			log.Printf("queue: another computer took the queue over while this one was off, so this one's copy is out of date. " +
				"To discard it and hold a new copy, run here: myce queue rejoin")
			select {
			case <-ctx.Done():
				return nil, nil, ctx.Err()
			case o := <-m.asked:
				if o.over {
					o.done <- nil
					continue
				}
				if !o.rejoin {
					o.done <- errors.New("the queue already runs on another computer. To hold a copy here again: myce queue rejoin")
					continue
				}
				err := standby.Forget(m.c.Queue)
				if o.done <- err; err != nil {
					return nil, nil, err
				}
				over, m.c.Joins = false, true
			}
		}
		leading, stop := context.WithCancel(ctx)
		done := make(chan led, 1)
		go func() {
			n, s, err := m.lead(leading, m.c.Config)
			done <- led{n, s, err}
		}()
	waiting:
		for {
			select {
			case l := <-done:
				stop()
				if !errors.Is(l.err, store.ErrCorrupt) {
					return l.node, l.shipping, l.err
				}
				if broken = l.err; l.node != nil {
					m.setNode(nil, l.node.Servers())
					if err := l.node.Leave(); err != nil {
						return nil, nil, errors.Join(broken, err)
					}
				}
				break waiting
			case o := <-m.asked:
				if o.rejoin {
					o.done <- errors.New("this computer's copy isn't out of date")
					continue
				}
				if !o.over {
					if err := m.mayTakeOver(reach, o.lost); err != nil {
						o.done <- err
						continue
					}
				}
				stop()
				l := <-done
				if l.err == nil {
					o.done <- nil // it could by itself
					return l.node, l.shipping, nil
				}
				var err error
				if l.node != nil {
					m.setNode(nil, l.node.Servers())
					err = l.node.Leave()
				}
				if err == nil && !o.over {
					err = standby.TakeOver(m.c.Config)
				}
				if o.done <- err; err != nil {
					return nil, nil, err
				}
				if over = o.over; !over {
					m.c.Joins = false
				}
				break waiting
			}
		}
	}
}

// mend discards this machine's damaged copy if the queue runs elsewhere: what
// this one ever helped to confirm is there. A queue that an owner started
// without this machine may lack some of it, and mend reports that instead.
func (m *member) mend(ctx context.Context, reach http.RoundTripper, damage error) (over bool, err error) {
	line, err := standby.Lineage(m.c.Queue)
	if err != nil || line == "" {
		return false, errors.Join(damage, err)
	}
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second) // the others may be picking a leader
	defer cancel()
	for {
		var told contract.SeatReply
		err := m.call(ctx, reach, contract.RouteSeatReport, standby.Report{}, &told)
		if err == nil && told.Lineage != "" {
			if told.Lineage != line {
				return true, nil
			}
			log.Printf("queue: this computer's copy is damaged, so it gets a new one from the computer that runs the queue. Look for a failing disk here. %v", damage)
			m.c.Joins = true
			return false, standby.Forget(m.c.Queue)
		}
		select {
		case <-ctx.Done():
			return false, fmt.Errorf("%w (no other computer runs the queue now: %v)", damage, err)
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
	n, err := standby.Start(c)
	if err != nil {
		return nil, nil, err
	}
	m.setNode(n, nil)
	shipping, err := n.Lead(ctx)
	if err != nil {
		return n, nil, err
	}
	for said := false; m.seal() == nil; said = true {
		// Without the key it could read only part of its records. It can have
		// missed it if every machine started anew at once.
		seal, err := findKey(m.cfg)
		if err == nil && seal != nil {
			m.setKey(seal)
			break
		}
		if !said {
			log.Printf("queue: this computer leads but has no key to private work (%v). Another one takes the queue, or it waits for the NAS or the queue's first computer", err)
		}
		if n.Move("") == nil {
			return n, nil, errors.New("another machine runs the queue, which has the key to private work")
		}
		select {
		case <-ctx.Done():
			return n, nil, ctx.Err()
		case <-n.Failed():
			return n, nil, n.Err()
		case <-time.After(standby.ReportEvery):
		}
	}
	shipping.Seal = m.seal()
	return n, shipping, nil
}

func (m *member) setKey(k *store.Seal) { m.mu.Lock(); m.key = k; m.mu.Unlock() }

// setNode keeps the members that were known when no node runs.
func (m *member) setNode(n *standby.Node, known []raft.Server) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if n == nil {
		self := m.node.ID()
		known = slices.DeleteFunc(slices.Clone(known), func(s raft.Server) bool { return s.ID == self })
	}
	m.node, m.known = n, known
}

// supersededBy reports whether another machine runs the queue that this one
// would run without asking anyone. An owner made it take over while this one
// was off.
func (m *member) supersededBy(ctx context.Context, reach *http.Transport) (bool, error) {
	known, self, err := standby.Known(m.c.Config)
	if errors.Is(err, os.ErrNotExist) && !errors.Is(err, store.ErrCorrupt) {
		m.c.Joins = true // it has no copy yet, or discarded it
		return false, nil
	}
	m.mu.Lock()
	m.known = slices.DeleteFunc(slices.Clone(known), func(s raft.Server) bool { return s.ID == self })
	m.mu.Unlock()
	if err != nil {
		return false, err
	}
	votes := 0
	alone := false
	for _, s := range known {
		if s.Suffrage == raft.Voter {
			votes++
			alone = alone || s.ID == self
		}
	}
	if votes != 1 || !alone || len(known) == 1 {
		return false, nil
	}
	return m.runsElsewhere(ctx, reach), nil
}

// runsElsewhere asks the other machines. One that only holds a copy doesn't
// listen where the queue would.
func (m *member) runsElsewhere(ctx context.Context, reach *http.Transport) bool {
	ctx, cancel := context.WithTimeout(ctx, 6*time.Second)
	defer cancel()
	return m.call(ctx, reach, contract.RoutePing, nil, nil) == nil
}

// mayTakeOver refuses what would make two queues. Only the owner knows that
// machines nobody hears are off for good, and says so with lost.
func (m *member) mayTakeOver(reach *http.Transport, lost bool) error {
	m.mu.Lock()
	node := m.node
	m.mu.Unlock()
	if node == nil {
		return errors.New("this computer's copy isn't open yet. Try again in a moment")
	}
	servers, votes := node.Servers(), 0
	for _, s := range servers {
		if s.Suffrage == raft.Voter {
			votes++
		}
	}
	switch {
	case len(servers) == 0:
		return errors.New("this computer has no copy of the queue yet")
	case m.runsElsewhere(context.Background(), reach):
		return errors.New("the queue still runs on another computer")
	case votes > 2 && !lost:
		return errors.New("the queue goes on by itself once two of its three computers are on. If the two others are gone for good, run: myce queue takeover --others-are-lost")
	}
	return nil
}

// call sends one request to the machine that runs the queue.
func (m *member) call(ctx context.Context, reach http.RoundTripper, route string, in, out any) error {
	method, path, _ := strings.Cut(route, " ")
	var body io.Reader
	if in != nil {
		data, err := json.Marshal(in)
		if err != nil {
			return err
		}
		body = bytes.NewReader(data)
	}
	req, err := http.NewRequestWithContext(ctx, method, "https://"+queueSeat+path, body)
	if err != nil {
		return err
	}
	req.Header.Set("Authorization", "Bearer "+m.c.Package.Token)
	resp, err := reach.RoundTrip(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("the queue answered %s", resp.Status)
	}
	if out == nil {
		_, err = io.Copy(io.Discard, resp.Body)
		return err
	}
	return json.NewDecoder(resp.Body).Decode(out)
}

const queueSeat = "queue" // stands for whichever machine runs it

// report tells the leader how far this copy is, and learns what a leader needs.
func (m *member) report(ctx context.Context, reach http.RoundTripper) {
	_, at, _ := net.SplitHostPort(m.c.Listen)
	port, _ := strconv.Atoi(at)
	settings := m.c.Package.Settings
	for {
		m.mu.Lock()
		node := m.node
		m.mu.Unlock()
		next := standby.ReportEvery
		if node == nil {
			next = 100 * time.Millisecond // it learns the key as soon as it starts
		} else {
			tell, cancel := context.WithTimeout(ctx, 15*time.Second)
			var told contract.SeatReply
			line, err := standby.Lineage(m.c.Queue)
			if err == nil {
				err = m.call(tell, reach, contract.RouteSeatReport, standby.Report{ID: string(node.ID()), Port: port, Applied: node.Raft.AppliedIndex(), Lineage: line, Home: m.home}, &told)
			}
			cancel()
			if err == nil && told.Lineage != "" && line != told.Lineage {
				if line == "" {
					err = standby.SetLineage(m.c.Queue, told.Lineage)
				} else {
					o := order{over: true, done: make(chan error, 1)}
					select {
					case m.asked <- o:
						<-o.done
					case <-ctx.Done():
						return
					}
					continue
				}
			}
			if err == nil && told.Key != "" {
				if seal, err := store.NewSeal(told.Key); err == nil {
					m.setKey(seal)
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
	for {
		err := files.HandBack(ctx, dir, to)
		if err == nil {
			err = m.handBackReports(ctx, reach, state.InboxDir(m.cfg.DB))
		}
		if err == nil {
			return
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(time.Minute):
			log.Printf("queue: what this computer took in while it ran the queue is still here: %v", err)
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
			err := m.call(ask, reach, "POST "+feedback.Path, r.Report, nil)
			cancel()
			if err != nil {
				return err
			}
		}
	}
	return os.RemoveAll(inbox)
}

// handOn answers at this machine's plain address by asking the machine that
// runs the queue. Two commands of the owner are for this machine itself.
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
	mux := http.NewServeMux()
	order := func(rejoin bool) http.HandlerFunc {
		return func(w http.ResponseWriter, r *http.Request) {
			if subtle.ConstantTimeCompare([]byte(r.Header.Get("Authorization")), []byte("Bearer "+m.c.Package.Token)) != 1 {
				http.Error(w, `{"code":"auth_required"}`, http.StatusUnauthorized)
				return
			}
			var in contract.TakeOver
			if err := json.NewDecoder(io.LimitReader(r.Body, 1<<10)).Decode(&in); err != nil && err != io.EOF {
				http.Error(w, `{"code":"request_invalid"}`, http.StatusBadRequest)
				return
			}
			o := orderHere(rejoin, in.OthersLost)
			select {
			case m.asked <- o:
			case <-r.Context().Done():
				return
			}
			err := <-o.done // it is being carried out
			if err != nil {
				w.WriteHeader(http.StatusConflict)
				json.NewEncoder(w).Encode(contract.APIError{Code: "queue_standby", Message: err.Error()})
				return
			}
			io.WriteString(w, "{}")
		}
	}
	mux.HandleFunc(contract.RouteTakeOver, order(false))
	mux.HandleFunc(contract.RouteRejoin, order(true))
	mux.Handle("/", &httputil.ReverseProxy{
		Rewrite: func(r *httputil.ProxyRequest) {
			r.SetURL(&url.URL{Scheme: "https", Host: queueSeat})
		},
		Transport: reach, FlushInterval: -1,
		ErrorHandler: func(w http.ResponseWriter, _ *http.Request, _ error) {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusServiceUnavailable)
			json.NewEncoder(w).Encode(contract.APIError{Code: contract.CodeQueueStandsBy, Message: "no computer runs the queue right now, or this one can't reach it"})
		},
	})
	srv := &http.Server{Handler: mux, ReadHeaderTimeout: 5 * time.Second}
	stop := context.AfterFunc(ctx, func() { srv.Close() })
	defer stop()
	if err := srv.Serve(l); !errors.Is(err, http.ErrServerClosed) {
		log.Printf("queue: this computer no longer hands requests on: %v", err)
	}
}

func orderHere(rejoin, lost bool) order {
	return order{rejoin: rejoin, lost: lost, done: make(chan error, 1)}
}

// SharedStore finds the queue's files on this machine's own mount of the same
// NAS. The key to private work there shows that it is the same.
func (s *Standing) SharedStore(nas string, at *contract.SeatStore) (c FileStoreConfig) {
	if nas == "" || at == nil || s.shipping == nil || s.shipping.Seal == nil {
		return c
	}
	mount := filepath.Clean(nas)
	here, err := localfs.Device(mount)
	for err == nil && mount != filepath.Dir(mount) {
		if up, err := localfs.Device(filepath.Dir(mount)); err != nil || up != here {
			break
		}
		mount = filepath.Dir(mount)
	}
	root := filepath.Join(mount, at.Path)
	key, err := os.ReadFile(filepath.Join(root, contract.PrivateWorkKey))
	if err != nil || string(key) != s.shipping.Seal.Key() || mount == filepath.Dir(mount) {
		log.Printf("queue: its files on the NAS can't be reached from here, so those kept nowhere else are missing until its home is back (%v)", err)
		return c
	}
	return FileStoreConfig{Root: root, Mount: mount, MinFreeBytes: at.MinFreeBytes, NASCopyBytesPerSecond: at.NASCopyBytesPerSecond}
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

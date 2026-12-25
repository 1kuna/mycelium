//go:build linux

package dev

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/big"
	"net"
	"net/http"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/hashicorp/raft"

	"mycelium/v7/api"
	"mycelium/v7/client"
	"mycelium/v7/contract"
	"mycelium/v7/feedback"
	"mycelium/v7/feedback/state"
	"mycelium/v7/files"
	"mycelium/v7/standby"
)

// seats are machines that hold one queue. Each is a process, as SQLite's
// locks are, with a loopback address of its own, which macOS lacks.
type seats struct {
	t   *testing.T
	hc  *http.Client
	all map[string]*seat
}

type seat struct {
	*seats
	is    seatConfig
	stop  func(os.Signal)
	alive atomic.Bool
}

// seatConfig is what a seat's process reads from its environment.
type seatConfig struct {
	Name, IP, DB, Ahead string // Ahead is the file with the group's clock
	Joins               bool
	Names, At           []string
	Cert, Key           []byte
}

const (
	joinPort = "17332"
	hearPort = "17333"
	hereAt   = "17331"
	seatEnv  = "V7DEV_SEAT"
)

func init() {
	if raw := os.Getenv(seatEnv); raw != "" {
		var c seatConfig
		err := json.Unmarshal([]byte(raw), &c)
		if err == nil {
			err = c.run()
		}
		if err != nil {
			fmt.Fprintf(os.Stderr, "%s: %v\n", c.Name, err)
			os.Exit(1)
		}
		os.Exit(0)
	}
}

func newSeats(t *testing.T, names ...string) *seats {
	public, key, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	cert := &x509.Certificate{SerialNumber: big.NewInt(1), NotAfter: time.Now().Add(time.Hour)}
	der, err := x509.CreateCertificate(rand.Reader, cert, cert, public, key)
	if err != nil {
		t.Fatal(err)
	}
	f := &seats{t: t, all: map[string]*seat{}}
	var at []string
	ahead := filepath.Join(t.TempDir(), "ahead")
	for i, name := range names {
		ip := fmt.Sprintf("127.%d.%d.%d", 1+os.Getpid()>>8%250, os.Getpid()%256, i+1) // others test here too
		at = append(at, net.JoinHostPort(ip, joinPort))
		f.all[name] = &seat{seats: f, is: seatConfig{Name: name, IP: ip, DB: filepath.Join(t.TempDir(), "queue.db"), Ahead: ahead, Joins: i > 0, Names: names, Cert: der, Key: key}}
	}
	for _, s := range f.all {
		s.is.At = at
	}
	tr := contract.PinnedTransport(contract.Fingerprint(der))
	dial := tr.DialContext
	tr.DialContext = func(ctx context.Context, network, _ string) (net.Conn, error) {
		c, _, err := client.DialSeats(ctx, dial, network, at)
		return c, err
	}
	f.hc = &http.Client{Transport: tr}
	return f
}

// skip moves the group's clock.
func (f *seats) skip(d time.Duration) {
	f.t.Helper()
	path := f.all["home"].is.Ahead
	if err := os.WriteFile(path+".new", []byte((f.ahead() + d).String()), 0o600); err != nil {
		f.t.Fatal(err)
	}
	if err := os.Rename(path+".new", path); err != nil {
		f.t.Fatal(err)
	}
}

func (f *seats) ahead() time.Duration { return f.all["home"].is.ahead() }

func (c seatConfig) ahead() time.Duration {
	text, _ := os.ReadFile(c.Ahead)
	d, _ := time.ParseDuration(string(text))
	return d
}

func (c seatConfig) running() string { return filepath.Join(filepath.Dir(c.DB), "tmp-running") }

// runs reports whether this machine runs the queue.
func (s *seat) runs() bool {
	_, err := os.Stat(s.is.running())
	return s.alive.Load() && err == nil
}

// start runs the machine's queue service, which starts again when it ends.
func (s *seat) start() {
	raw, err := json.Marshal(s.is)
	if err != nil {
		s.t.Fatal(err)
	}
	var ended atomic.Bool
	var now atomic.Pointer[os.Process]
	done := make(chan struct{})
	go func() {
		defer close(done)
		for !ended.Load() {
			os.Remove(s.is.running())
			cmd := exec.Command(os.Args[0])
			cmd.Env = append(os.Environ(), seatEnv+"="+string(raw))
			cmd.Stdout, cmd.Stderr = os.Stderr, os.Stderr
			cmd.SysProcAttr = &syscall.SysProcAttr{Pdeathsig: syscall.SIGKILL}
			runtime.LockOSThread() // whose end would kill it
			if err := cmd.Start(); err != nil {
				s.t.Error(err)
				return
			}
			s.alive.Store(true)
			now.Store(cmd.Process)
			cmd.Wait()
			s.alive.Store(false)
		}
	}()
	s.stop = func(sig os.Signal) {
		ended.Store(true)
		for {
			if p := now.Load(); p != nil {
				p.Signal(sig)
			}
			select {
			case <-done:
				s.hc.CloseIdleConnections()
				return
			case <-time.After(10 * time.Second):
				sig = syscall.SIGKILL
			}
		}
	}
	s.t.Cleanup(func() { s.stop(syscall.SIGKILL) })
}

// run is the service's process.
func (c seatConfig) run() error {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM)
	defer stop()
	cert := tls.Certificate{Certificate: [][]byte{c.Cert}, PrivateKey: ed25519.PrivateKey(c.Key)}
	cfg := QueueConfig{DB: c.DB, Clock: contract.SystemClock{}, API: api.Options{Token: "t"},
		Standby: &StandbyConfig{Config: standby.Config{Machine: c.Name, Listen: net.JoinHostPort(c.IP, hearPort), Joins: c.Joins, Silence: 500 * time.Millisecond, Identity: &cert},
			Package: contract.SeatPackage{Token: "t", Listen: net.JoinHostPort(c.IP, hereAt), Joining: ":" + joinPort}, Seats: c.At}}
	at, err := StandBy(ctx, cfg)
	if err != nil {
		return err
	}
	n, err := at.Open(cfg)
	if err != nil {
		return err
	}
	n.members.group.Now = func() time.Time { return time.Now().Add(c.ahead()) }
	n.members.group.Machines = func() (out []standby.Machine) {
		for _, name := range c.Names {
			out = append(out, standby.Machine{ID: name, Fit: true, Now: true})
		}
		return out
	}
	l, err := net.Listen("tcp", net.JoinHostPort(c.IP, joinPort))
	if err != nil {
		return errors.Join(err, n.Close())
	}
	h := n.HandlerWith(cfg.API)
	srv := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasSuffix(r.URL.Path, "/report") { // every connection here comes from 127.0.0.1
			body, _ := io.ReadAll(r.Body)
			var in standby.Report
			json.Unmarshal(body, &in)
			r.Body = io.NopCloser(bytes.NewReader(body))
			if i := slices.Index(c.Names, standby.MachineOf(raft.ServerID(in.ID))); i >= 0 {
				host, _, _ := net.SplitHostPort(c.At[i])
				r.RemoteAddr = net.JoinHostPort(host, "1")
			}
		}
		h.ServeHTTP(w, r)
	})}
	go srv.Serve(tls.NewListener(l, &tls.Config{Certificates: []tls.Certificate{cert}}))
	if err := os.WriteFile(c.running(), nil, 0o600); err != nil {
		return err
	}
	fmt.Fprintf(os.Stderr, "%s runs the queue\n", c.Name)
	err = n.Run(ctx)
	os.Remove(c.running())
	n.HandOver()
	srv.Close()
	return errors.Join(err, n.Close())
}

func (f *seats) until(what string, ok func() bool) {
	f.t.Helper()
	for deadline := time.Now().Add(60 * time.Second); !ok(); time.Sleep(50 * time.Millisecond) {
		if time.Now().After(deadline) {
			f.t.Fatalf("not in time: %s", what)
		}
	}
}

func (f *seats) call(at, route string, in, out any) error {
	method, path, _ := strings.Cut(route, " ")
	body, _ := json.Marshal(in)
	req, err := http.NewRequest(method, at+path, bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Authorization", "Bearer t")
	hc := f.hc
	if strings.HasPrefix(at, "http:") { // what the programs on one machine use
		hc = http.DefaultClient
	}
	resp, err := hc.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	answer, err := io.ReadAll(resp.Body)
	if err == nil && resp.StatusCode/100 != 2 {
		err = fmt.Errorf("%s: %s", resp.Status, answer)
	}
	if err == nil && out != nil {
		err = json.Unmarshal(answer, out)
	}
	return err
}

// holds gives the group the time to pick, then waits until each machine named, and no other, holds the queue, and can
// take over.
func (f *seats) holds(names ...string) {
	f.t.Helper()
	f.until("the queue answers", func() bool { return f.call("https://queue", contract.RoutePing, nil, nil) == nil })
	f.skip(25 * time.Second)
	f.until("held by "+strings.Join(names, ", "), func() bool {
		var out contract.HealthReport
		for _, name := range names {
			f.call("https://queue", contract.RouteSeatAsk, contract.SeatAsk{Machine: name, Holds: true}, nil)
		}
		if f.call("https://queue", contract.RouteHealth, nil, &out) != nil || len(out.Holders) != len(names) {
			return false
		}
		for _, h := range out.Holders {
			if !h.Votes || h.Silent {
				return false
			}
		}
		return true
	})
}

func TestTheQueueMovesBetweenMachines(t *testing.T) {
	f := newSeats(t, "home", "b", "c")
	home, b, c := f.all["home"], f.all["b"], f.all["c"]
	home.start()
	f.until("home leads", func() bool { return home.runs() })
	b.start()
	c.start()
	if err := f.call("https://queue", contract.RoutePolicySet, map[string]any{"expected_revision": 0, "yaml": "version: 1\nprojects:\n  private:\n    weight: 1\n    stored_on: []\n"}, nil); err != nil {
		t.Fatal(err)
	}
	f.holds("home", "b", "c")
	if err := f.call("http://"+net.JoinHostPort(b.is.IP, hereAt), contract.RoutePing, nil, nil); err != nil {
		t.Errorf("a standby doesn't hand its machine's programs on: %v", err)
	}
	submit := func() (job contract.Job, err error) {
		err = f.call("https://queue", contract.RouteSubmit, contract.Spec{Name: "one", Project: "private", SubmissionKey: "one",
			Run: contract.RunSpec{Command: []string{"true", "the-secret-argument"}}}, &job)
		return job, err
	}
	job, err := submit()
	if err != nil {
		t.Fatal(err)
	}
	there := func() { // the same submission finds its job
		t.Helper()
		if got, err := submit(); err != nil || got.ID != job.ID {
			t.Fatalf("the job was %s and is now %q: %v", job.ID, got.ID, err)
		}
	}

	// A copy that went bad is replaced from the machine that runs the queue.
	b.stop(syscall.SIGTERM)
	copies, _ := filepath.Glob(filepath.Join(filepath.Dir(b.is.DB), "standby", "copy-*.db"))
	if len(copies) != 1 {
		t.Fatalf("b holds %v", copies)
	}
	disk, err := os.OpenFile(copies[0], os.O_WRONLY, 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := disk.WriteAt([]byte("not what the queue wrote"), 2*4096+100); err != nil {
		t.Fatal(err)
	}
	disk.Close()
	name := func(s *seat) string {
		id, _ := os.ReadFile(filepath.Join(filepath.Dir(s.is.DB), "standby", "id"))
		return string(id)
	}
	was := name(b)
	b.start()
	f.until("b begins again", func() bool { return name(b) != was })
	f.holds("home", "b", "c")

	// Home loses power. Another takes over, with the key it holds only in memory.
	home.stop(syscall.SIGKILL)
	var next *seat
	f.until("another leads", func() bool {
		for _, s := range []*seat{b, c} {
			if s.runs() {
				next = s
			}
		}
		return next != nil
	})
	there()
	filepath.WalkDir(filepath.Dir(next.is.DB), func(path string, d os.DirEntry, err error) error {
		if err != nil || d.IsDir() || !d.Type().IsRegular() {
			return nil
		}
		if data, _ := os.ReadFile(path); d.Name() == contract.PrivateWorkKey || bytes.Contains(data, []byte("the-secret-argument")) {
			t.Errorf("private work or its key is readable on a member: %s", path)
		}
		return nil
	})
	upload := filepath.Join(t.TempDir(), "upload")
	if err := os.WriteFile(upload, []byte("taken in elsewhere"), 0o600); err != nil {
		t.Fatal(err)
	}
	file, err := os.Open(upload)
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	ref, err := files.NewTransfer("https://queue", "t", f.hc).Put(t.Context(), file)
	if err != nil {
		t.Fatal(err)
	}
	note := feedback.Report{Observation: feedback.Observation{Outcome: "Upload a file", Observed: "It worked while the queue was away from home", Impact: "None"}, Version: "test", Submission: "one"}
	if err := f.call("https://queue", "POST "+feedback.Path, note, nil); err != nil {
		t.Fatal(err)
	}

	// Home is back, and gets the queue and what the other one took in.
	home.start()
	f.holds("home", "b", "c")
	f.until("the queue is home", func() bool {
		f.skip(100 * time.Millisecond) // slow enough that nobody seems silent
		return home.runs()
	})
	there()
	kept := func(s *seat) bool {
		_, err := os.Stat(filepath.Join(filepath.Dir(s.is.DB), "blobs", ref.SHA256[:2], ref.SHA256))
		return err == nil
	}
	f.until("home has the file and its helper doesn't", func() bool { return kept(home) && !kept(next) })
	f.until("home has the report", func() bool {
		groups, err := state.Review(t.Context(), state.InboxDir(home.is.DB))
		return err == nil && len(groups) == 1
	})

	// Two of three are lost. The third waits for its owner's word.
	// Until then it has the key to private work only in memory.
	f.holds("home", "b", "c")
	c.stop(syscall.SIGKILL)
	home.stop(syscall.SIGKILL)
	here := "http://" + net.JoinHostPort(b.is.IP, hereAt)
	f.until("b refuses to go on alone", func() bool {
		err := f.call(here, contract.RouteTakeOver, contract.TakeOver{}, nil)
		return err != nil && strings.Contains(err.Error(), "--others-are-lost")
	})
	if b.runs() {
		t.Fatal("one of three runs the queue alone")
	}
	if err := f.call(here, contract.RouteTakeOver, contract.TakeOver{OthersLost: true}, nil); err != nil {
		t.Fatal(err)
	}
	f.until("b leads", func() bool { return b.runs() })
	there()

	// Home's copy no longer fits, so it waits for the owner too.
	home.start()
	f.until("home begins again", func() bool {
		return f.call("http://"+net.JoinHostPort(home.is.IP, hereAt), contract.RouteRejoin, nil, nil) == nil
	})
	f.until("home holds a copy", func() bool {
		var out contract.HealthReport
		return f.call("https://queue", contract.RouteHealth, nil, &out) == nil && len(out.Holders) == 2 && !out.Holders[1].Silent
	})
	there()

	// So does c's, and nobody needs its.
	was = name(c)
	c.start()
	f.until("c begins again", func() bool { return name(c) != was })
	f.holds("b", "c", "home")
	there()
}

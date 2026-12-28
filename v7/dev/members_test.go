//go:build linux

package dev

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"hash/crc32"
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
	"mycelium/v7/store"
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
	pid   atomic.Int64
	alive atomic.Bool
}

// seatConfig is what a seat's process reads from its environment.
type seatConfig struct {
	Name, IP, DB, Ahead string // Ahead is the file with the group's clock
	Joins, Off          bool   // Off: its owner turned the copies off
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
	client.ToSeats(tr, func(string) []string { return at }, nil)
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
			s.pid.Store(int64(cmd.Process.Pid))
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
			Package: contract.SeatPackage{Token: "t", Listen: net.JoinHostPort(c.IP, hereAt), Joining: ":" + joinPort}}}
	if c.Joins { // home has no list
		cfg.Standby.Seats = c.At
	}
	if c.Off {
		cfg.Standby, cfg.Leaves = nil, cfg.Standby
	}
	at, err := StandBy(ctx, cfg)
	if err != nil {
		return err
	}
	n, err := at.Open(cfg)
	if err != nil {
		return err
	}
	if n.members != nil {
		n.members.group.Now = func() time.Time { return time.Now().Add(c.ahead()) }
		n.members.group.Machines = func() (out []standby.Machine) {
			for _, name := range c.Names {
				out = append(out, standby.Machine{ID: name, Fit: true, Now: true})
			}
			return out
		}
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
	n.Serving()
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

// What a crash or a person can leave of a member's files never keeps it from
// getting them again, without a hint of where the others are.
func TestAMemberWithoutItsFilesFindsTheQueue(t *testing.T) {
	f := newSeats(t, "home", "b", "c")
	home, b, c := f.all["home"], f.all["b"], f.all["c"]
	home.start()
	f.until("home leads", func() bool { return home.runs() })
	b.start()
	c.start()
	for _, lost := range []struct {
		what  string
		of    *seat
		loses func(*store.Claim) error
	}{
		{"home's log is gone, and its copy is from before the others joined", home, func(q *store.Claim) error {
			dir := q.Dir()
			return errors.Join(os.Remove(dir+"/log.db"), os.RemoveAll(dir+"/log.db-wal"), os.RemoveAll(dir+"/log.db-shm"))
		}},
		{"home has dropped its copy", home, func(q *store.Claim) error { return standby.Forget(q, 0) }},
		{"home has begun anew", home, func(q *store.Claim) error {
			if err := standby.Forget(q, 0); err != nil {
				return err
			}
			n, err := standby.Start(standby.Config{Machine: "home", Queue: q, Joins: true})
			if err != nil {
				return err
			}
			return n.Close()
		}},
		{"b's folder is gone", b, func(q *store.Claim) error { return os.RemoveAll(q.Dir()) }},
	} {
		f.holds("home", "b", "c")
		lost.of.stop(syscall.SIGKILL)
		q, err := store.Take(lost.of.is.DB)
		if err != nil {
			t.Fatal(err)
		}
		if err := lost.loses(q); err != nil {
			t.Fatal(err)
		}
		q.Close() // which a node does
		t.Log(lost.what)
		lost.of.start()
	}
	f.holds("home", "b", "c")

	// b could have helped c to lead, and no longer knows. So with c off as well,
	// nothing goes on until c is back.
	c.stop(syscall.SIGKILL)
	submit := func(within time.Duration) (id string, err error) {
		var j contract.Job
		for start := time.Now(); time.Since(start) < within; time.Sleep(100 * time.Millisecond) {
			if err = f.call("https://queue", contract.RouteSubmit, contract.Spec{Name: "one", Project: "p", SubmissionKey: "one", Run: contract.RunSpec{Command: []string{"true"}}}, &j); err == nil {
				break
			}
		}
		return j.ID, err
	}
	job, err := submit(time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	b.stop(syscall.SIGKILL)
	if err := os.RemoveAll(filepath.Join(filepath.Dir(b.is.DB), store.StandbyDir)); err != nil {
		t.Fatal(err)
	}
	b.start()
	if _, err := submit(5 * time.Second); err == nil {
		t.Error("the queue goes on with a member that forgot its votes")
	}
	c.start()
	f.holds("home", "b", "c")
	if now, err := submit(time.Minute); err != nil || now != job {
		t.Errorf("job %s is now %q: %v", job, now, err)
	}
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
	name := func(s *seat) string {
		id, _ := os.ReadFile(filepath.Join(filepath.Dir(s.is.DB), "standby", "id"))
		return string(id)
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
	for id, member := range map[string]bool{"b/of-old": false, "": false, name(b): true} { // the token alone gets no key
		var told contract.SeatReply
		if err := f.call("https://queue", contract.RouteSeatReport, standby.Report{ID: id}, &told); err != nil || (told.Key != "") != member {
			t.Errorf("the queue gave %q the key %q: %v", id, told.Key, err)
		}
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
	size, err := disk.Seek(0, io.SeekEnd)
	if err != nil {
		t.Fatal(err)
	}
	for at := int64(4096); at < size; at += 4096 { // the log still has some of the pages, and mends them
		if _, err := disk.WriteAt([]byte("not what the queue wrote"), at+100); err != nil {
			t.Fatal(err)
		}
	}
	disk.Close()
	was := name(b)
	b.start()
	f.until("b begins again", func() bool { return name(b) != was })
	f.holds("home", "b", "c")

	// So is one that passes its own check and isn't the queue's, as an old image
	// of the disk could be.
	b.stop(syscall.SIGTERM)
	if copies, _ = filepath.Glob(filepath.Join(filepath.Dir(b.is.DB), "standby", "copy-*.db")); len(copies) != 1 {
		t.Fatalf("b holds %v", copies)
	}
	if disk, err = os.OpenFile(copies[0], os.O_RDWR, 0); err != nil {
		t.Fatal(err)
	}
	base := filepath.Join(filepath.Dir(copies[0]), "base") // a line of JSON, each page's checksum, and one of all that
	sums, err := os.ReadFile(base)
	if err != nil {
		t.Fatal(err)
	}
	sum := func(b []byte) uint32 { return crc32.Checksum(b, crc32.MakeTable(crc32.Castagnoli)) }
	page, from := make([]byte, 4096), bytes.IndexByte(sums, '\n')+1
	for no := int64(1); no < int64(len(sums)-from-4)/4; no++ { // the log mends some again
		if _, err := disk.ReadAt(page, no*4096); err != nil {
			t.Fatal(err)
		}
		copy(page[4000:], "what another run of the queue wrote")
		if _, err := disk.WriteAt(page, no*4096); err != nil {
			t.Fatal(err)
		}
		binary.LittleEndian.PutUint32(sums[from+int(no)*4:], sum(page))
	}
	disk.Close()
	binary.LittleEndian.PutUint32(sums[len(sums)-4:], sum(sums[:len(sums)-4]))
	if err := os.WriteFile(base, sums, 0o600); err != nil {
		t.Fatal(err)
	}
	was = name(b)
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
		if data, _ := os.ReadFile(path); d.Name() == contract.QueueKey || slices.ContainsFunc([]string{"the-secret-argument", "private", "submission_key"}, func(word string) bool { return bytes.Contains(data, []byte(word)) }) {
			t.Errorf("the queue or its key is readable on a member: %s", path)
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
	take := func(project string, ref contract.FileRef) error {
		return f.call("https://queue", contract.RouteSubmit, contract.Spec{Name: "with a file", Project: project, SubmissionKey: "file",
			Run: contract.RunSpec{Command: []string{"true"}}, Files: contract.FileManifest{"in": ref}}, nil)
	}
	if err := take("open", ref); err != nil {
		t.Errorf("other work doesn't go on: %v", err)
	}
	if err := take("private", ref); err == nil || !strings.Contains(err.Error(), contract.CodeFileStaysHome) {
		t.Errorf("a private file is kept on a member: %v", err)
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

	// Its process hangs. The system still takes connections for it, and one
	// that was open stays open.
	f.holds("home", "b", "c")
	if err := syscall.Kill(int(home.pid.Load()), syscall.SIGSTOP); err != nil {
		t.Fatal(err)
	}
	f.until("another leads", func() bool { return b.runs() || c.runs() })
	c1, err := client.New(client.Config{Queue: "https://queue", Token: "t", HTTP: f.hc})
	if err != nil {
		t.Fatal(err)
	}
	start := time.Now()
	if _, err := c1.Status(t.Context(), ""); err != nil {
		t.Error(err)
	}
	there()
	if took := time.Since(start); took > 10*time.Second {
		t.Errorf("the queue was found after %s", took)
	}
	if err := syscall.Kill(int(home.pid.Load()), syscall.SIGCONT); err != nil {
		t.Fatal(err)
	}
	f.until("home stands by again", func() bool { return !home.runs() })
	f.holds("home", "b", "c")

	// Its owner turns the copies off while another machine runs the queue and
	// the third is down.
	other := c
	if c.runs() {
		other = b
	}
	other.stop(syscall.SIGKILL)
	home.stop(syscall.SIGTERM)
	home.is.Off = true
	home.start()
	f.until("home runs alone", func() bool {
		f.skip(100 * time.Millisecond)
		return home.runs()
	})
	there()
	if _, err := os.Lstat(filepath.Join(filepath.Dir(home.is.DB), "standby")); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("the log is still there: %v", err)
	}
	var out contract.SeatAnswer
	if err := f.call("https://queue", contract.RouteSeatAsk, contract.SeatAsk{Machine: "b", Holds: true}, &out); err != nil || !out.End {
		t.Errorf("the other machines keep their copies: %v", err)
	}
}

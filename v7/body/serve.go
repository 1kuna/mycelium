package body

import (
	"bufio"
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"math"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"runtime"
	"sync"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/probe"
)

// Lend is what a machine needs to take part.
type Lend struct {
	Machine string
	Dir     string // its own folder: the guest's kernel, and homes' programs by digest
	Report  func(context.Context, contract.Body) (contract.Lent, error)
	Uses    func(cores float64) // hears each second what guests use, which goes when a job needs it
}

// Kernel is the guest kernel's name in Lend.Dir.
var Kernel = "kernel-" + runtime.GOARCH

// Freezer is the archive beside it that holds what freezes a whole job.
const Freezer = "criu.cpio"

// sameProcessor hides from guests what only some machines' processors have
// and a program could not do without once it had found it: a frozen program
// carries on wherever it is woken.
const sameProcessor = "arm64.nopauth arm64.nosve arm64.nosme arm64.nomte random.trust_cpu=on"

// Hail opens every connection from a home. Init is the digest of home's own
// linux myce, which becomes the guest's one program. Key proves that the
// queue sent this home here: a body never holds the fleet token.
type Hail struct {
	Key  string `json:"key"`
	Init string `json:"init"`
	Size int64  `json:"size"`
}

// Reply is the answer: Send asks for the program first; Ready says that
// everything after this line goes to and comes from the guest.
type Reply struct {
	Send  bool   `json:"send,omitempty"`
	Ready bool   `json:"ready,omitempty"`
	Err   string `json:"err,omitempty"`
}

type guest interface {
	dial(port uint32) (*os.File, error)
	wait()
	close()
	pause(on bool) error
	yield(on bool) error
}

const (
	homePort    = 5001 // connections from homes
	controlPort = 5002 // the machine's own word about how much may run

	idleFor = 5 * time.Minute // a guest nobody uses gives its memory back
	maxInit = 512 << 20
)

type host struct {
	Lend
	key    string
	mu     sync.Mutex
	guests map[string]*running
	places int // that others leave free here
	lent   int // of which no waiting job wants, as the queue said last
}

type running struct {
	g     guest
	ready chan struct{}
	err   error
	users int
	last  time.Time
	busy  float64 // cores the guest uses now
}

// Serve lends this machine until ctx ends.
func Serve(ctx context.Context, l Lend) error {
	if _, err := os.Stat(filepath.Join(l.Dir, Kernel)); err != nil {
		return fmt.Errorf("body: no guest kernel: %w", err)
	}
	cert, pin, err := certificate()
	if err != nil {
		return err
	}
	ln, err := tls.Listen("tcp", ":0", &tls.Config{MinVersion: tls.VersionTLS13, Certificates: []tls.Certificate{cert}})
	if err != nil {
		return err
	}
	secret := make([]byte, 32)
	if _, err := rand.Read(secret); err != nil {
		return err
	}
	h := &host{Lend: l, key: hex.EncodeToString(secret), guests: map[string]*running{}, places: runtime.NumCPU()}
	context.AfterFunc(ctx, func() { ln.Close(); h.closeAll("") })
	go h.measure(ctx)
	go h.report(ctx, contract.Body{Machine: l.Machine, OS: GuestOS, Arch: runtime.GOARCH, Port: ln.Addr().(*net.TCPAddr).Port, Pin: pin, Key: h.key})
	for {
		c, err := ln.Accept()
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			return err
		}
		go h.serve(c)
	}
}

func (h *host) report(ctx context.Context, b contract.Body) {
	for failing := false; ; {
		h.mu.Lock()
		b.Places = h.places
		h.mu.Unlock()
		lent, err := h.Report(ctx, b)
		h.mu.Lock()
		h.lent = lent.Places
		h.mu.Unlock()
		if err == nil && lent.Places == 0 {
			h.closeAll("") // a job wants the room; homes do that work again elsewhere
		}
		if err != nil && !failing && ctx.Err() == nil {
			log.Printf("body: not announced: %v", err) // once per run of failures
		}
		failing = err != nil
		select {
		case <-ctx.Done():
			return
		case <-time.After(contract.BodyPeriod):
		}
	}
}

func (h *host) serve(c net.Conn) {
	defer c.Close()
	_ = c.SetDeadline(time.Now().Add(2 * time.Minute))
	r := bufio.NewReaderSize(c, 64<<10)
	say := func(a Reply) error { b, _ := json.Marshal(a); _, err := c.Write(append(b, '\n')); return err }
	var q Hail
	line, err := r.ReadSlice('\n')
	if err != nil || json.Unmarshal(line, &q) != nil || subtle.ConstantTimeCompare([]byte(q.Key), []byte(h.key)) != 1 {
		return // a stranger learns nothing
	}
	if !contract.ValidSHA(q.Init) || q.Size <= 0 || q.Size > maxInit {
		_ = say(Reply{Err: "invalid program"})
		return
	}
	h.mu.Lock()
	room := h.lent > 0
	h.mu.Unlock()
	if !room {
		_ = say(Reply{Err: "jobs need all of it now"})
		return
	}
	initrd := filepath.Join(h.Dir, q.Init+".initrd")
	if _, err := os.Stat(initrd); err != nil {
		if say(Reply{Send: true}) != nil {
			return
		}
		program, err := io.ReadAll(io.LimitReader(r, q.Size))
		if err == nil {
			err = saveInit(initrd, q.Init, program, nil)
		}
		if err != nil {
			_ = say(Reply{Err: err.Error()})
			return
		}
	}
	g, err := h.guest(q.Init, initrd)
	if err != nil {
		_ = say(Reply{Err: err.Error()})
		return
	}
	defer h.leave(g)
	in, err := g.g.dial(homePort)
	if err != nil {
		h.closeAll(q.Init) // it no longer answers; the next one gets a new guest
		_ = say(Reply{Err: err.Error()})
		return
	}
	defer in.Close()
	if say(Reply{Ready: true}) != nil {
		return
	}
	_ = c.SetDeadline(time.Time{})
	go func() {
		_, _ = io.Copy(c, in)
		c.Close()
		in.Close()
	}()
	_, _ = io.Copy(in, r)
}

// guest returns the running guest for one program, booting it when needed.
func (h *host) guest(id, initrd string) (*running, error) {
	h.mu.Lock()
	g := h.guests[id]
	if g != nil {
		g.users++
		h.mu.Unlock()
		<-g.ready
		return g, g.err
	}
	g = &running{ready: make(chan struct{}), users: 1}
	h.guests[id] = g
	h.mu.Unlock()
	g.g, g.err = h.boot(initrd)
	if g.err != nil {
		h.mu.Lock()
		delete(h.guests, id)
		h.mu.Unlock()
	} else {
		go func() {
			g.g.wait()
			h.mu.Lock()
			if h.guests[id] == g {
				delete(h.guests, id)
			}
			h.mu.Unlock()
		}()
		go h.control(g)
	}
	close(g.ready)
	return g, g.err
}

func (h *host) boot(initrd string) (guest, error) {
	free, total, err := probe.FreeRAM()
	if err != nil {
		return nil, err
	}
	// Half the machine at most, and clear room left for whoever else is here.
	memory := min(total/2, free-min(free, 3<<30)) &^ (1<<20 - 1)
	if memory < 1<<30 {
		return nil, errors.New("no memory to lend now")
	}
	console, err := os.Create(filepath.Join(h.Dir, "console.log"))
	if err != nil {
		return nil, err
	}
	defer console.Close()
	g, err := startGuest(filepath.Join(h.Dir, Kernel), initrd, Machine{CPUs: runtime.NumCPU(), Memory: memory}, console)
	if err != nil {
		return nil, err
	}
	if err = answers(g); err == nil {
		return g, nil
	}
	g.close()
	return nil, fmt.Errorf("the guest did not start: %w", err)
}

func (h *host) leave(g *running) {
	h.mu.Lock()
	g.users--
	g.last = time.Now()
	h.mu.Unlock()
}

func (h *host) closeAll(id string) {
	h.mu.Lock()
	defer h.mu.Unlock()
	for k, g := range h.guests {
		if id == "" || k == id {
			delete(h.guests, k)
			go func() {
				<-g.ready
				if g.g != nil {
					g.g.close()
				}
			}()
		}
	}
}

// control tells the guest how much may run and hears how busy it is.
func (h *host) control(g *running) {
	c, err := g.g.dial(controlPort)
	if err != nil {
		return
	}
	defer c.Close()
	r := bufio.NewReader(c)
	for {
		h.mu.Lock()
		n := min(h.places, h.lent)
		h.mu.Unlock()
		if _, err := fmt.Fprintln(c, n); err != nil {
			return
		}
		var busy float64
		if _, err := fmt.Fscanln(r, &busy); err != nil {
			return
		}
		h.mu.Lock()
		g.busy = busy
		h.mu.Unlock()
		time.Sleep(time.Second)
	}
}

// measure gives way to everything else on this machine: a place is a core
// that others leave free. With memory short the guest goes at once, which
// costs homes nothing but time.
func (h *host) measure(ctx context.Context) {
	busy, total, _ := probe.CPUTicks()
	cores := float64(runtime.NumCPU())
	others := 0.0
	for {
		select {
		case <-ctx.Done():
			return
		case <-time.After(time.Second):
		}
		b, t, err := probe.CPUTicks()
		if err != nil || t <= total {
			continue
		}
		used, lent := float64(b-busy)/float64(t-total)*cores, 0.0
		busy, total = b, t
		free, _, err := probe.FreeRAM()
		h.mu.Lock()
		for id, g := range h.guests {
			used, lent = used-g.busy, lent+g.busy
			if g.users == 0 && !g.last.IsZero() && time.Since(g.last) > idleFor || err == nil && free < 1<<30 {
				delete(h.guests, id)
				go func() { <-g.ready; g.g.close() }()
			}
		}
		others += (max(used, 0) - others) / 3
		h.places = max(int(math.Ceil(cores-others-0.5)), 0)
		h.mu.Unlock()
		if h.Uses != nil {
			h.Uses(lent)
		}
	}
}

// saveInit checks home's program and wraps it as the guest's whole system.
func saveInit(to, sha string, b, more []byte) error {
	if sum := sha256.Sum256(b); hex.EncodeToString(sum[:]) != sha {
		return errors.New("the program does not match its digest")
	}
	f, err := os.CreateTemp(filepath.Dir(to), ".initrd-*")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	_, err = f.Write(append(cpio("init", b), more...))
	if err = errors.Join(err, f.Close()); err != nil {
		return err
	}
	// Only the newest few programs are worth keeping.
	if old, _ := filepath.Glob(filepath.Join(filepath.Dir(to), "*.initrd")); len(old) > 3 {
		for _, p := range old {
			if st, err := os.Stat(p); err == nil && time.Since(st.ModTime()) > 24*time.Hour {
				os.Remove(p)
			}
		}
	}
	return os.Rename(f.Name(), to)
}

// cpio is an archive in the kernel's "newc" form holding one program.
func cpio(name string, data []byte) []byte {
	var out bytes.Buffer
	entry := func(name string, mode int, data []byte) {
		fmt.Fprintf(&out, "070701%08x%08x%08x%08x%08x%08x%08x%08x%08x%08x%08x%08x%08x", 0, mode, 0, 0, 1, 0, len(data), 0, 0, 0, 0, len(name)+1, 0)
		out.WriteString(name + "\x00")
		out.Write(make([]byte, -out.Len()&3))
		out.Write(data)
		out.Write(make([]byte, -out.Len()&3))
	}
	entry(name, 0o100755, data)
	entry("TRAILER!!!", 0, nil)
	return out.Bytes()
}

// certificate is this process's identity. Its pin reaches homes only through
// the queue, over the worker's own authenticated channel.
func certificate() (tls.Certificate, string, error) {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return tls.Certificate{}, "", err
	}
	now := time.Now()
	t := &x509.Certificate{SerialNumber: big.NewInt(now.UnixNano()), Subject: pkix.Name{CommonName: "myce body"},
		NotBefore: now.Add(-time.Hour), NotAfter: now.AddDate(10, 0, 0),
		KeyUsage: x509.KeyUsageDigitalSignature, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}}
	der, err := x509.CreateCertificate(rand.Reader, t, t, &key.PublicKey, key)
	return tls.Certificate{Certificate: [][]byte{der}, PrivateKey: key}, contract.Fingerprint(der), err
}

// Dial connects home to a body and, when it is new to this program, sends
// it. The connection that comes back is to the guest itself.
func Dial(ctx context.Context, b contract.Body, init string) (net.Conn, error) {
	program, sha, err := programOf(init)
	if err != nil {
		return nil, err
	}
	tr := contract.PinnedTransport(b.Pin)
	d := tls.Dialer{NetDialer: &net.Dialer{Timeout: 5 * time.Second}, Config: tr.TLSClientConfig}
	c, err := d.DialContext(ctx, "tcp", b.URL)
	if err != nil {
		return nil, err
	}
	_ = c.SetDeadline(time.Now().Add(2 * time.Minute))
	say, _ := json.Marshal(Hail{Key: b.Key, Init: sha, Size: int64(len(program))})
	if _, err = c.Write(append(say, '\n')); err != nil {
		c.Close()
		return nil, err
	}
	for {
		var a Reply
		if err = readLine(c, &a); err == nil && a.Err != "" {
			err = errors.New(a.Err)
		}
		if err != nil {
			c.Close()
			return nil, err
		}
		if a.Ready {
			_ = c.SetDeadline(time.Time{})
			return c, nil
		}
		if a.Send {
			if _, err := c.Write(program); err != nil {
				c.Close()
				return nil, err
			}
		}
	}
}

// readLine takes exactly one line, leaving what follows for the guest's user.
func readLine(r io.Reader, v any) error {
	var line []byte
	for b := make([]byte, 1); len(line) < 4096; {
		if _, err := io.ReadFull(r, b); err != nil {
			return err
		}
		if b[0] == '\n' {
			return json.Unmarshal(line, v)
		}
		line = append(line, b[0])
	}
	return errors.New("body: answer too long")
}

var program struct {
	sync.Mutex
	path, sha string
	data      []byte
}

func programOf(path string) ([]byte, string, error) {
	program.Lock()
	defer program.Unlock()
	if program.path != path {
		b, err := os.ReadFile(path)
		if err != nil {
			return nil, "", err
		}
		sum := sha256.Sum256(b)
		program.path, program.data, program.sha = path, b, hex.EncodeToString(sum[:])
	}
	return program.data, program.sha, nil
}

package install

import (
	"bytes"
	"context"
	"crypto/sha256"
	"crypto/tls"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"

	"mycelium/v7/contract"
)

type attachQueue struct {
	contract.Queue
	mu sync.Mutex
	kv map[string][]byte

	machines []contract.MachineView
	left     []string // machines told to leave, then slept
}

type interruptedAdmissionQueue struct {
	*attachQueue
	err               error
	commitBeforeError bool
}

func (q *interruptedAdmissionQueue) SetSetting(ctx context.Context, key string, value []byte) error {
	if q.err != nil && strings.HasPrefix(key, "machine-credential/") {
		if q.commitBeforeError {
			if err := q.attachQueue.SetSetting(ctx, key, value); err != nil {
				return err
			}
		}
		return q.err
	}
	return q.attachQueue.SetSetting(ctx, key, value)
}

func TestInterruptedAttachAdmissionCanBeRetried(t *testing.T) {
	blocked := errors.New("generated settings publication failure")
	queue := &interruptedAdmissionQueue{attachQueue: &attachQueue{kv: map[string][]byte{}}, err: blocked}
	desk := attachDesk{q: queue}
	k := Knock{Machine: "generated-machine", Credential: strings.Repeat("0", 64)}
	if err := desk.admit(t.Context(), k); !errors.Is(err, blocked) || queue.stored() != 0 {
		t.Fatal("expected the credential write to fail after the index write")
	}
	queue.err = nil
	queue.machines = []contract.MachineView{{ID: k.Machine}}
	if err := desk.admit(t.Context(), k); !errors.Is(err, errNameTaken) {
		t.Fatalf("listed ID in queue view: %v", err)
	}
	queue.machines = nil
	if err := desk.admit(t.Context(), k); err != nil {
		t.Fatalf("the same machine could not finish enrolling after the write failed: %v", err)
	}
}

func TestAttachRetryAfterStoredWriteError(t *testing.T) {
	ctx := t.Context()
	blocked := errors.New("write acknowledgement lost")
	q := &interruptedAdmissionQueue{attachQueue: &attachQueue{kv: map[string][]byte{}}, err: blocked, commitBeforeError: true}
	d := attachDesk{q: q}
	k := testKnock
	sum := sha256.Sum256([]byte("original"))
	k.Credential = hex.EncodeToString(sum[:])
	if err := d.admit(ctx, k); !errors.Is(err, blocked) {
		t.Fatal(err)
	}
	q.err = nil
	checkTaken := func(revoked bool) {
		t.Helper()
		for _, retry := range []Knock{k, testKnock} {
			if err := d.admit(ctx, retry); !errors.Is(err, errNameTaken) {
				t.Fatalf("retry with revoked=%v: %v", revoked, err)
			}
		}
		if id, removed := Attached(q)(ctx, "original"); id != k.Machine || removed != revoked || q.stored() != 1 {
			t.Fatalf("after retries: id=%q removed=%v records=%d", id, removed, q.stored())
		}
	}
	checkTaken(false)
	// Revocation persists but reports failure, leaving the name listed.
	q.err = blocked
	remove := func() int {
		w := httptest.NewRecorder()
		d.take(w, httptest.NewRequest(http.MethodPost, routeAttachRemove, nil), k.Machine, true)
		return w.Code
	}
	if status := remove(); status != 500 {
		t.Fatalf("interrupted removal: %d", status)
	}
	q.err = nil
	checkTaken(true)
	if status := remove(); status != 200 {
		t.Fatalf("finishing removal: %d", status)
	}
}

func TestAttachRetryWithFreshCredential(t *testing.T) {
	q := &interruptedAdmissionQueue{attachQueue: &attachQueue{kv: map[string][]byte{}}, err: errors.New("write failed")}
	for _, bearer := range []string{"first", "retry"} {
		// A fresh handler must recover from the queue settings alone.
		srv, pin := attachServerFor(t, q)
		k := testKnock
		sum := sha256.Sum256([]byte(bearer))
		k.Credential = hex.EncodeToString(sum[:])
		var shown screen
		got := make(chan error, 1)
		go func() { got <- pairAt(t.Context(), srv.URL, pin, "", k, &shown, newGuesses(nil)) }()
		status, body := typeCode(t, srv, shown.code(t))
		err := <-got
		srv.Close()
		if bearer == "first" {
			if status != 409 || err == nil || q.stored() != 0 {
				t.Fatalf("interrupted attach: %d %s, client %v", status, body, err)
			}
			q.err = nil
			continue
		}
		if status != 200 || err != nil || q.stored() != 1 {
			t.Fatalf("retry: %d %s, client %v", status, body, err)
		}
		all, err := readAttached(t.Context(), q)
		if err != nil || all[k.Machine] != k.Credential {
			t.Fatalf("retry indexed incorrectly: %v %v", all, err)
		}
		if id, removed := Attached(q)(t.Context(), bearer); id != k.Machine || removed {
			t.Fatalf("retry credential: id=%q removed=%v", id, removed)
		}
	}
}

func (q *attachQueue) View(context.Context) (contract.View, error) {
	return contract.View{Machines: q.machines}, nil
}

func (q *attachQueue) Leave(_ context.Context, machine string, now bool) (bool, error) {
	q.left = append(q.left, fmt.Sprint(machine, now))
	return false, nil
}

func (q *attachQueue) Sleep(_ context.Context, n contract.SleepNotice) error {
	q.left = append(q.left, n.Machine+n.Session)
	return nil
}

func (q *attachQueue) Setting(_ context.Context, k string) ([]byte, error) {
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.kv[k], nil
}

func (q *attachQueue) SetSetting(_ context.Context, k string, v []byte) error {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.kv[k] = v
	return nil
}

func (q *attachQueue) stored() int { // working credentials
	q.mu.Lock()
	defer q.mu.Unlock()
	n := 0
	for k := range q.kv {
		if strings.HasPrefix(k, "machine-credential/") {
			n++
		}
	}
	return n
}

// screen is the new computer's display.
type screen struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (s *screen) Write(b []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.buf.Write(b)
}

// wait returns everything shown once want is.
func (s *screen) wait(t *testing.T, want string) string {
	t.Helper()
	for range 1000 {
		s.mu.Lock()
		text := s.buf.String()
		s.mu.Unlock()
		if strings.Contains(text, want) {
			return text
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("never showed %q", want)
	return ""
}

func (s *screen) code(t *testing.T) string {
	t.Helper()
	for range 300 {
		s.mu.Lock()
		text := s.buf.String()
		s.mu.Unlock()
		if _, after, ok := strings.Cut(text, "myce attach "); ok && len(after) >= 8 {
			return after[:8]
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("no code shown")
	return ""
}

func attachServer(t *testing.T) (*attachQueue, *httptest.Server, string) {
	q := &attachQueue{kv: map[string][]byte{}}
	srv, pin := attachServerFor(t, q)
	return q, srv, pin
}

func attachServerFor(t *testing.T, q contract.Queue) (*httptest.Server, string) {
	srv := httptest.NewUnstartedServer(nil)
	srv.StartTLS()
	t.Cleanup(srv.Close)
	pin := contract.Fingerprint(srv.Certificate().Raw)
	srv.Config.Handler = AttachHandler(q, pin, nil, nil)
	return srv, pin
}

func typeCode(t *testing.T, srv *httptest.Server, code string) (int, string) {
	t.Helper()
	body, _ := json.Marshal(map[string]string{"code": code})
	r, err := srv.Client().Post(srv.URL+routeAttachApprove, "application/json", bytes.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	defer r.Body.Close()
	b, _ := io.ReadAll(r.Body)
	return r.StatusCode, string(b)
}

var testKnock = Knock{Credential: strings.Repeat("ab", 32), Machine: "m2-abc", Kind: "linux/arm64", CPUs: 4, MemoryGB: 8}

func TestAttachExchange(t *testing.T) {
	for _, c := range []struct {
		name  string
		typed func(string) string
		ok    bool
	}{
		{"the shown code attaches", func(s string) string { return s }, true},
		{"one wrong digit ends the code and stores nothing", func(s string) string { return s[:7] + string('0'+(s[7]-'0'+1)%10) }, false},
	} {
		t.Run(c.name, func(t *testing.T) {
			q, srv, pin := attachServer(t)
			var shown screen
			got := make(chan error, 1)
			go func() { got <- pairAt(t.Context(), srv.URL, pin, "", testKnock, &shown, newGuesses(nil)) }()
			code := shown.code(t)
			status, body := typeCode(t, srv, c.typed(code))
			err := <-got
			if (status == 200) != c.ok || (err == nil) != c.ok || (q.stored() == 1) != c.ok {
				t.Fatalf("status %d %s, new computer: %v, stored %d", status, body, err, q.stored())
			}
			if status, _ := typeCode(t, srv, code); status != 404 {
				t.Fatalf("a finished code answered %d", status)
			}
		})
	}
}

// A relay forwards every byte between the two, under its own TLS identity.
func TestAttachRefusesRelay(t *testing.T) {
	q, srv, _ := attachServer(t)
	target, _ := url.Parse(srv.URL)
	proxy := httputil.NewSingleHostReverseProxy(target)
	proxy.Transport = &http.Transport{TLSClientConfig: &tls.Config{InsecureSkipVerify: true}}
	relay := httptest.NewUnstartedServer(proxy)
	cert, _, err := TemporaryIdentity(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	relay.TLS = &tls.Config{Certificates: []tls.Certificate{cert}}
	relay.StartTLS()
	defer relay.Close()
	var shown screen
	got := make(chan error, 1)
	pin := contract.Fingerprint(relay.TLS.Certificates[0].Certificate[0])
	go func() { got <- pairAt(t.Context(), relay.URL, pin, "", testKnock, &shown, newGuesses(nil)) }()
	status, _ := typeCode(t, srv, shown.code(t))
	if err := <-got; status == 200 || err == nil || q.stored() != 0 {
		t.Fatalf("relay joined: status %d, new computer %v, stored %d", status, err, q.stored())
	}
}

// Whoever holds the wire gets one guess at a code from each side, never two.
func TestAttachCodeAnswersOnce(t *testing.T) {
	const pin, session, code = "pin", "session", "123456"
	a, err := newApprover(pin, session, code, testKnock)
	if err != nil {
		t.Fatal(err)
	}
	guess, err := newNewcomer(pin, session, "123457", testKnock)
	if err != nil {
		t.Fatal(err)
	}
	ke2, err := guess.answer(a.ke1)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := a.finish(ke2); !errors.Is(err, errPair) {
		t.Fatalf("the queue took a wrong guess: %v", err)
	}
	n, err := newNewcomer(pin, session, code, testKnock)
	if err != nil {
		t.Fatal(err)
	}
	if ke2, err = n.answer(a.ke1); err != nil {
		t.Fatal(err)
	}
	if _, err := a.finish(ke2); !errors.Is(err, errPair) {
		t.Fatalf("the queue took a second answer: %v", err)
	}
	if _, err := n.answer(a.ke1); !errors.Is(err, errPair) {
		t.Fatalf("the new computer answered twice: %v", err)
	}
	if err := n.proven(make([]byte, 64)); !errors.Is(err, errPair) {
		t.Fatalf("the new computer took a made-up proof: %v", err)
	}
}

// Removal needs nothing from the machine: it may be gone.
func TestDetach(t *testing.T) {
	q, srv, _ := attachServer(t)
	d := &attachDesk{q: q}
	bearer := "secret"
	sum := sha256.Sum256([]byte(bearer))
	k := testKnock
	k.Credential = hex.EncodeToString(sum[:])
	if err := d.admit(t.Context(), k); err != nil {
		t.Fatal(err)
	}
	other := testKnock
	if err := d.admit(t.Context(), other); err == nil {
		t.Fatal("a second credential took a name in use")
	}
	other.Machine = "fleet-1"
	q.machines = []contract.MachineView{{ID: "fleet-1"}}
	if err := d.admit(t.Context(), other); !errors.Is(err, errNameTaken) || q.stored() != 1 {
		t.Fatal("a new credential took the ID of a machine the queue knows", err)
	}
	q.machines = []contract.MachineView{{ID: k.Machine, Session: "s1", Silent: true}, {ID: "other", Session: "s2"}}
	remove := func() int {
		r, err := srv.Client().Post(srv.URL+routeAttachRemove, "application/json", strings.NewReader(`{"machine":"m2"}`))
		if err != nil {
			t.Fatal(err)
		}
		r.Body.Close()
		return r.StatusCode
	}
	if m, removed := Attached(q)(t.Context(), bearer); m != k.Machine || removed {
		t.Fatal(m, removed)
	}
	if s := remove(); s != 200 {
		t.Fatal(s)
	}
	if _, removed := Attached(q)(t.Context(), bearer); !removed {
		t.Fatal("the removed credential still works")
	}
	if got := fmt.Sprint(q.left); got != "[m2-abcs1 m2-abctrue]" {
		t.Fatal(got)
	}
	if s := remove(); s != 404 {
		t.Fatal(s)
	}
}

func TestAttachAllowsFiveComputersFromOneAddress(t *testing.T) {
	_, srv, _ := attachServer(t)
	client := srv.Client()
	for i := range 5 {
		k := testKnock
		k.Machine = fmt.Sprintf("computer-%d", i)
		k.Select = fmt.Sprintf("%02d", i)
		k.Credential = fmt.Sprintf("%064x", i+1)
		body, err := json.Marshal(k)
		if err != nil {
			t.Fatal(err)
		}
		res, err := client.Post(srv.URL+RouteAttachKnock, "application/json", bytes.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		res.Body.Close()
		if res.StatusCode != http.StatusOK {
			t.Fatalf("computer %d got HTTP %d, want 200", i+1, res.StatusCode)
		}
	}
	res, err := client.Get(srv.URL + routeAttachPending)
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	var waiting []pendingComputer
	if err := json.NewDecoder(res.Body).Decode(&waiting); err != nil {
		t.Fatal(err)
	}
	if len(waiting) != 5 {
		t.Fatalf("%d computers waiting, want 5", len(waiting))
	}
}

// Two computers that picked the same number: neither passkey is tried.
func TestAttachAmbiguousNumber(t *testing.T) {
	q, srv, _ := attachServer(t)
	k := testKnock
	k.Select = "42"
	body, _ := json.Marshal(k)
	for range 2 {
		r, err := srv.Client().Post(srv.URL+RouteAttachKnock, "application/json", bytes.NewReader(body))
		if err != nil || r.StatusCode != 200 {
			t.Fatal(r, err)
		}
		r.Body.Close()
	}
	if status, _ := typeCode(t, srv, "42123456"); status != 409 || q.stored() != 0 {
		t.Fatalf("status %d, stored %d", status, q.stored())
	}
}

// Three queues' worth of failed codes, from however many queues, and the new
// computer waits for a key.
func TestAttachLimitsGuesses(t *testing.T) {
	keys := 0
	g := newGuesses(func() error { keys++; return nil })
	for i := range maxGuesses + 1 {
		_, srv, pin := attachServer(t) // each time a queue it has not met
		var shown screen
		got := make(chan error, 1)
		go func() { got <- pairAt(t.Context(), srv.URL, pin, "", testKnock, &shown, g) }()
		code := shown.code(t)
		typeCode(t, srv, code[:7]+string('0'+(code[7]-'0'+1)%10))
		if err := <-got; errors.Is(err, errNoGuesses) != (i == maxGuesses) {
			t.Fatalf("wrong code %d: %v", i+1, err)
		}
	}
	if err := g.refill(); err != nil || keys != 1 || !g.spend() {
		t.Fatalf("a key press allows new codes: %v, %d keys", err, keys)
	}
	g = newGuesses(func() error { return io.EOF })
	g.left = 0
	if err := g.refill(); !errors.Is(err, errUnattended) {
		t.Fatalf("went on with nobody there: %v", err)
	}
}

type attachProgressQueue struct {
	attachQueue
	jobs map[string]contract.Job
	errs map[string]error
}

func (q *attachProgressQueue) Job(_ context.Context, id string) (contract.Job, error) {
	return q.jobs[id], q.errs[id]
}

func TestAttachProgressRetriesTransientJobRead(t *testing.T) {
	q := &attachProgressQueue{
		jobs: map[string]contract.Job{"j": {State: contract.StateSucceeded}},
		errs: map[string]error{
			"j":       errors.New("temporary queue read error"),
			"missing": &contract.APIError{Status: http.StatusNotFound, Code: contract.CodeJobUnknown},
		},
	}
	d := attachDesk{q: q, ran: map[string]map[string]bool{"fixture": {"j": true, "missing": true}}, did: map[string]int{}}

	read := func() int {
		t.Helper()
		req := httptest.NewRequest(http.MethodGet, "/api/attach/self", nil)
		req.Header.Set("X-Myce-Attached", "fixture")
		rec := httptest.NewRecorder()
		d.self(rec, req)
		var out AttachedSelf
		if err := json.Unmarshal(rec.Body.Bytes(), &out); rec.Code != http.StatusOK || err != nil {
			t.Fatalf("status %d: %s (%v)", rec.Code, rec.Body.String(), err)
		}
		return out.Finished
	}
	if got := read(); got != 0 || d.ran["fixture"]["missing"] {
		t.Fatalf("first read finished %d and kept jobs %v", got, d.ran["fixture"])
	}
	delete(q.errs, "j")
	if got := read(); got != 1 {
		t.Fatalf("second read finished %d, want 1", got)
	}
	if got := read(); got != 1 {
		t.Fatalf("third read finished %d, want 1", got)
	}
}

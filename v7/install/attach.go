package install

// Attaching a computer.
//
//	new computer:       myce attach              shows "42 318 907"
//	any computer in it: myce attach 42318907     the owner approves
//
// line.go is the same exchange from one pasted line, with the code in it.
// Without one, the new computer finds the queue on the local network and makes its own
// random credential. Only the credential's SHA-256 leaves it before the queue
// is proven, and the fleet token never reaches it. The first two digits pick
// the waiting computer; the other six are the passkey (pair.go).

import (
	"bufio"
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"os/user"
	"path/filepath"
	"regexp"
	"runtime"
	"slices"
	"strings"
	"sync"
	"time"

	"mycelium/v7/client"
	"mycelium/v7/contract"
	"mycelium/v7/probe"
)

const (
	RouteAttachKnock   = "/api/attach/knock"   // unauthenticated, TLS only
	RouteAttachPair    = "/api/attach/pair"    // unauthenticated, TLS only
	RouteAttachSelf    = "/api/attach/self"    // the machine's own credential
	routeAttachPending = "/api/attach/pending" // fleet token
	routeAttachApprove = "/api/attach/approve" // fleet token
	routeAttachRemove  = "/api/attach/remove"  // fleet token

	maxKnocks = 32
	knockLife = 40 * time.Second // since its last poll
	pairWait  = 20 * time.Second
)

// Knock is what a new computer says about itself. The owner sees it, so it
// is untrusted text until the exchange ends.
type Knock struct {
	Select     string `json:"select"`
	Credential string `json:"credential"` // hex SHA-256
	Machine    string `json:"machine"`
	Kind       string `json:"kind"`
	CPUs       int    `json:"cpus"`
	MemoryGB   int    `json:"memory_gb"`
	GPU        string `json:"gpu,omitempty"`
}

var (
	plainName   = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]{0,90}$`)
	plainWords  = regexp.MustCompile(`^[A-Za-z0-9 ._/+()-]{0,80}$`)
	twoDigits   = regexp.MustCompile(`^[0-9]{2}$`)
	sixDigits   = regexp.MustCompile(`^[0-9]{6}$`)
	eightDigits = regexp.MustCompile(`^[0-9]{8}$`)
)

func (k Knock) valid() bool {
	return twoDigits.MatchString(k.Select) && hex64.MatchString(k.Credential) && plainName.MatchString(k.Machine) &&
		plainWords.MatchString(k.Kind) && plainWords.MatchString(k.GPU) && k.CPUs > 0 && k.MemoryGB >= 0
}

func (k Knock) String() string {
	s := fmt.Sprintf("%s (%s, %d CPUs, %d GB", shortName(k.Machine), k.Kind, k.CPUs, k.MemoryGB)
	if k.GPU != "" {
		s += ", " + k.GPU
	}
	return s + ")"
}

type pairRequest struct {
	Session string `json:"session"`
	KE2     []byte `json:"ke2,omitempty"` // without it, wait for the owner
}

type pairReply struct {
	Wait bool   `json:"wait,omitempty"` // the owner has not typed the code yet
	KE1  []byte `json:"ke1,omitempty"`
	KE3  []byte `json:"ke3,omitempty"`
}

const (
	codeOnlyCopies = "only_copies"
	codeDeclined   = "attach_declined"
)

func onlyCopies(n int) string {
	return fmt.Sprintf("copying files only this computer keeps to another one: %d left", n)
}

func pause(ctx context.Context) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(time.Second):
		return nil
	}
}

// shortName is a machine ID without its random end, or the .local or
// domain that its network adds.
func shortName(id string) string {
	if i := strings.LastIndexByte(id, '-'); i > 0 {
		id = id[:i]
	}
	name, _, _ := strings.Cut(id, ".")
	return name
}

// ---- the queue's side ---------------------------------------------------

type waiting struct {
	Knock
	session string
	seen    time.Time
	code    chan struct{} // closed once the owner typed the code
	pair    *approver
	done    chan error // buffered: the outcome, for the approver
	no      bool       // the owner said no
}

type attachDesk struct {
	mu   sync.Mutex
	q    contract.Queue
	pin  string
	gone func(string)
	only func(string) contract.LeavingReply
	open map[string]*waiting
	ran  map[string]map[string]bool // machine -> jobs it was seen running
	did  map[string]int             // machine -> how many of those succeeded
}

// MachineCredential is the stored half of an attached computer's credential.
type MachineCredential struct {
	Machine string    `json:"machine"`
	At      time.Time `json:"at"`
	Revoked bool      `json:"revoked,omitempty"`
}

func credentialKey(digest string) string { return "machine-credential/" + digest }

// attachedKey holds which credential each attached computer has, by machine.
const attachedKey = "attached-machines"

func readAttached(ctx context.Context, q contract.Queue) (map[string]string, error) {
	all := map[string]string{}
	raw, err := q.Setting(ctx, attachedKey)
	if err != nil || len(raw) == 0 {
		return all, err
	}
	return all, json.Unmarshal(raw, &all)
}

func writeAttached(ctx context.Context, q contract.Queue, all map[string]string) error {
	raw, err := json.Marshal(all)
	if err != nil {
		return err
	}
	return q.SetSetting(ctx, attachedKey, raw)
}

var errNameTaken = errors.New("the queue already has a computer with that ID, so this one was not attached")

// admit stores the new computer's credential. The name comes first, so a
// credential that works can always be removed by name. An ID the queue
// already knows, attached or not, is refused: its new credential could speak
// for that machine. Caller holds d.mu.
func (d *attachDesk) admit(ctx context.Context, k Knock) error {
	all, err := readAttached(ctx, d.q)
	if err != nil {
		return err
	}
	v, err := d.q.View(ctx)
	if err != nil {
		return err
	}
	if slices.ContainsFunc(v.Machines, func(m contract.MachineView) bool { return m.ID == k.Machine }) {
		return errNameTaken
	}
	if digest, listed := all[k.Machine]; listed {
		// A crash between the two writes leaves just the name. A fresh
		// approval may replace it only if the listed credential is absent.
		// Even a revoked record reserves the name until removal finishes.
		raw, err := d.q.Setting(ctx, credentialKey(digest))
		if err != nil {
			return err
		}
		if len(raw) != 0 {
			return errNameTaken
		}
	}
	all[k.Machine] = k.Credential
	if err := writeAttached(ctx, d.q, all); err != nil {
		return err
	}
	value, err := json.Marshal(MachineCredential{Machine: k.Machine, At: time.Now().UTC()})
	if err != nil {
		return err
	}
	return d.q.SetSetting(ctx, credentialKey(k.Credential), value)
}

// remove takes a computer's access away. It needs nothing from that
// computer: its credential stops working at once, and whatever it was
// running starts again elsewhere, because no result from it can count now.
func (d *attachDesk) remove(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Machine string `json:"machine"`
		Now     bool   `json:"now"`
	}
	if !decode(w, r, &req) {
		return
	}
	d.take(w, r, req.Machine, req.Now)
}

// take removes a computer. Unless now is set, one that is still there first
// gets the files only it keeps copied to another.
func (d *attachDesk) take(w http.ResponseWriter, r *http.Request, name string, now bool) {
	d.mu.Lock()
	defer d.mu.Unlock()
	ctx := r.Context()
	all, err := readAttached(ctx, d.q)
	if err != nil {
		apiError(w, 500, "request_failed", "attached computers are unreadable")
		return
	}
	var match []string
	for id := range all {
		if id == name {
			match = []string{id}
			break
		}
		if short, _, _ := strings.Cut(name, "."); shortName(id) == short {
			match = append(match, id)
		}
	}
	slices.Sort(match)
	if len(match) != 1 {
		text := "no attached computer has that name"
		if len(match) > 1 {
			text = "several have that name; use one of: " + strings.Join(match, ", ")
		}
		apiError(w, 404, contract.CodeMachineUnknown, text)
		return
	}
	id := match[0]
	if !now && d.only != nil {
		if left := d.only(id); left.Present && left.Only > 0 {
			apiError(w, 409, codeOnlyCopies, onlyCopies(left.Only))
			return
		}
	}
	value, _ := json.Marshal(MachineCredential{Machine: id, At: time.Now().UTC(), Revoked: true})
	if err := d.q.SetSetting(ctx, credentialKey(all[id]), value); err != nil {
		apiError(w, 500, "request_failed", "not removed")
		return
	}
	if d.gone != nil {
		d.gone(id)
	}
	if err := d.release(ctx, id); err != nil {
		// Its access is gone. Keep the name so the same command finishes.
		apiError(w, 500, "request_failed", "its access is removed, but its work has not moved yet; run this again")
		return
	}
	delete(all, id)
	if err := writeAttached(ctx, d.q, all); err != nil {
		apiError(w, 500, "request_failed", "its access is removed, but its name is still listed; run this again")
		return
	}
	reply(w, map[string]string{"machine": id})
}

// leave is a computer giving up its own access, once it is no longer lent.
func (d *attachDesk) leave(w http.ResponseWriter, r *http.Request) {
	d.take(w, r, r.Header.Get("X-Myce-Attached"), true)
}

// release moves a removed computer's work and forgets the computer.
func (d *attachDesk) release(ctx context.Context, id string) error {
	v, err := d.q.View(ctx)
	if err != nil {
		return err
	}
	for _, m := range v.Machines {
		if m.ID != id {
			continue
		}
		if err := d.q.Sleep(ctx, contract.SleepNotice{Machine: id, Session: m.Session, Gone: true}); err != nil && !errors.Is(err, contract.ErrStale) {
			return err
		}
		if _, err := d.q.Leave(ctx, id, true); err != nil {
			return err
		}
	}
	return nil
}

// Attached says which computer a bearer credential belongs to, and whether
// the owner has taken its access away.
func Attached(q contract.Queue) func(context.Context, string) (machine string, removed bool) {
	return func(ctx context.Context, bearer string) (string, bool) {
		sum := sha256.Sum256([]byte(bearer))
		raw, err := q.Setting(ctx, credentialKey(hex.EncodeToString(sum[:])))
		var c MachineCredential
		if err != nil || len(raw) == 0 || json.Unmarshal(raw, &c) != nil {
			return "", false
		}
		return c.Machine, c.Revoked
	}
}

// AttachHandler serves /api/attach/*. Package api authenticates every route
// but knock and pair, which hand out nothing without the passkey.
// gone hears of each removed computer. only says how many files a computer
// about to go is the only one to keep.
func AttachHandler(q contract.Queue, pin string, gone func(machine string), only func(machine string) contract.LeavingReply) http.Handler {
	d := &attachDesk{q: q, pin: pin, gone: gone, only: only, open: map[string]*waiting{}, ran: map[string]map[string]bool{}, did: map[string]int{}}
	m := http.NewServeMux()
	m.HandleFunc("POST "+RouteAttachKnock, d.knock)
	m.HandleFunc("POST "+RouteAttachPair, d.exchange)
	m.HandleFunc("GET "+RouteAttachSelf, d.self)
	m.HandleFunc("DELETE "+RouteAttachSelf, d.leave)
	m.HandleFunc("GET "+routeAttachPending, d.pending)
	m.HandleFunc("POST "+routeAttachApprove, d.approve)
	m.HandleFunc("POST "+routeAttachRemove, d.remove)
	return m
}

func (d *attachDesk) pruneLocked() {
	for id, w := range d.open {
		if time.Since(w.seen) > knockLife {
			d.endLocked(id, errors.New("that computer stopped answering"))
		}
	}
}

func (d *attachDesk) endLocked(id string, outcome error) {
	if w := d.open[id]; w != nil {
		w.done <- outcome
		delete(d.open, id)
	}
}

func (d *attachDesk) knock(w http.ResponseWriter, r *http.Request) {
	var k Knock
	if r.TLS == nil || d.pin == "" {
		apiError(w, 403, "attach_needs_tls", "attach over the queue's HTTPS joining endpoint")
		return
	}
	if !decode(w, r, &k) {
		return
	}
	if !k.valid() {
		apiError(w, 400, contract.CodeRequestInvalid, "invalid computer description")
		return
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	d.pruneLocked()
	if len(d.open) >= maxKnocks {
		apiError(w, 429, "attach_busy", "too many computers are waiting for approval")
		return
	}
	id := rand.Text()
	d.open[id] = &waiting{Knock: k, session: id, seen: time.Now(), code: make(chan struct{}), done: make(chan error, 1)}
	reply(w, map[string]string{"session": id})
}

func (d *attachDesk) exchange(w http.ResponseWriter, r *http.Request) {
	var req pairRequest
	if !decode(w, r, &req) {
		return
	}
	gone := func() {
		apiError(w, 410, "attach_ended", "this code is finished; use the new one")
	}
	d.mu.Lock()
	k := d.open[req.Session]
	if k == nil || r.TLS == nil {
		d.mu.Unlock()
		gone()
		return
	}
	k.seen = time.Now()
	d.mu.Unlock()
	if req.KE2 == nil {
		select {
		case <-k.code:
		case <-r.Context().Done():
			return
		case <-time.After(pairWait):
			d.mu.Lock()
			k.seen = time.Now()
			d.mu.Unlock()
			reply(w, pairReply{Wait: true})
			return
		}
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.open[req.Session] != k || k.pair == nil && !k.no {
		gone()
		return
	}
	if k.no {
		d.endLocked(req.Session, nil)
		apiError(w, 403, codeDeclined, "the owner said no")
		return
	}
	if req.KE2 == nil {
		reply(w, pairReply{KE1: k.pair.ke1})
		return
	}
	ke3, err := k.pair.finish(req.KE2)
	if err != nil {
		d.endLocked(req.Session, errors.New("the codes did not match: retype the code that computer shows now. If it happens again, something on this network may be interfering"))
		gone()
		return
	}
	if err := d.admit(r.Context(), k.Knock); err != nil {
		if !errors.Is(err, errNameTaken) {
			err = errors.New("the queue could not store the new computer")
		}
		d.endLocked(req.Session, err)
		apiError(w, 500, "request_failed", "not stored")
		return
	}
	d.endLocked(req.Session, nil)
	reply(w, pairReply{KE3: ke3})
}

// self answers the machine package api authenticated, about itself only.
func (d *attachDesk) self(w http.ResponseWriter, r *http.Request) {
	machine := r.Header.Get("X-Myce-Attached")
	v, err := d.q.View(r.Context())
	if err != nil {
		apiError(w, 500, "request_failed", "unreadable")
		return
	}
	var out AttachedSelf
	for _, m := range v.Machines {
		if m.ID == machine {
			out.Seen, out.Running = true, len(m.Running)
			d.mu.Lock()
			if d.ran[machine] == nil {
				d.ran[machine] = map[string]bool{}
			}
			for _, a := range m.Running {
				d.ran[machine][a.Ref.Job] = true
			}
			d.mu.Unlock()
		}
	}
	// The view drops a job soon after it ends, so ask about each one seen.
	var ended []string
	d.mu.Lock()
	for id := range d.ran[machine] {
		ended = append(ended, id)
	}
	d.mu.Unlock()
	for _, id := range ended {
		j, err := d.q.Job(r.Context(), id)
		var api *contract.APIError
		if err != nil && (!errors.As(err, &api) || api.Code != contract.CodeJobUnknown) {
			continue
		}
		if err == nil && !j.State.Terminal() {
			continue
		}
		d.mu.Lock()
		if d.ran[machine][id] {
			delete(d.ran[machine], id)
			if err == nil && j.State == contract.StateSucceeded {
				d.did[machine]++
			}
		}
		d.mu.Unlock()
	}
	d.mu.Lock()
	out.Finished = d.did[machine]
	d.mu.Unlock()
	reply(w, out)
}

func (d *attachDesk) pending(w http.ResponseWriter, _ *http.Request) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.pruneLocked()
	out := []pendingComputer{}
	for _, k := range d.open {
		out = append(out, pendingComputer{k.Select, k.session, k.String()})
	}
	slices.SortFunc(out, func(a, b pendingComputer) int { return strings.Compare(a.Computer+a.Session, b.Computer+b.Session) })
	reply(w, out)
}

// pendingComputer is a waiting computer as the owner sees it before saying yes.
type pendingComputer struct {
	Select   string `json:"select"`
	Session  string `json:"session"`
	Computer string `json:"computer"`
}

// approve takes the digits the owner reads off the new computer.
func (d *attachDesk) approve(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Code    string `json:"code"`
		Session string `json:"session,omitempty"` // the computer whose details the owner saw
		No      bool   `json:"no,omitempty"`      // the owner doesn't want it
	}
	if !decode(w, r, &req) {
		return
	}
	code := strings.NewReplacer(" ", "", "-", "").Replace(req.Code)
	if len(code) != 8 {
		apiError(w, 400, contract.CodeRequestInvalid, "a code is eight digits")
		return
	}
	d.mu.Lock()
	d.pruneLocked()
	var match []*waiting
	for _, k := range d.open {
		if k.Select == code[:2] && k.pair == nil && !k.no && (req.Session == "" || req.Session == k.session) {
			match = append(match, k)
		}
	}
	if len(match) != 1 {
		// One typed code is one attempt, so never try it on two computers.
		for _, k := range match {
			d.endLocked(k.session, nil)
		}
		d.mu.Unlock()
		if len(match) == 0 {
			apiError(w, 404, "attach_unknown", "no computer waiting here shows that code")
		} else {
			apiError(w, 409, "attach_ambiguous", "two waiting computers chose the same number; type the new code it shows now")
		}
		return
	}
	k := match[0]
	if req.No {
		k.no = true
		close(k.code)
		d.mu.Unlock()
		reply(w, map[string]string{})
		return
	}
	p, err := newApprover(d.pin, k.session, code[2:], k.Knock)
	if err != nil {
		d.mu.Unlock()
		apiError(w, 400, contract.CodeRequestInvalid, err.Error())
		return
	}
	k.pair = p
	close(k.code)
	d.mu.Unlock()
	select {
	case err = <-k.done:
	case <-time.After(pairWait):
		d.mu.Lock()
		select {
		case err = <-k.done: // it finished as the wait ran out
		default:
			err = errors.New("that computer stopped answering")
			delete(d.open, k.session)
		}
		d.mu.Unlock()
	}
	if err != nil {
		apiError(w, 409, "attach_failed", err.Error())
		return
	}
	reply(w, map[string]string{"attached": k.String(), "machine": k.Machine})
}

// ---- the commands -------------------------------------------------------

func attachCmd(ctx context.Context, args []string, stdin io.Reader, stdout, stderr io.Writer) error {
	f := flag.NewFlagSet("attach", flag.ContinueOnError)
	f.SetOutput(stderr)
	at := f.String("queue", "", "HTTPS joining address, when this computer isn't on the queue's network")
	address := f.String("address", "", "hub address to put in the line when adding another computer")
	here := f.Bool("here", false, "lend this computer only while this command runs")
	personal := f.Bool("personal", laptop(), "someone uses this computer too, so it never borrows system-wide job accounts")
	storage := f.Float64("storage-gb", 0, storageUsage)
	yes := f.Bool("yes", false, "attach it without asking (approving)")
	code := f.String("code", "", "the code in the line this computer was given")
	a := authorityFlagsNamed(f)
	if err := f.Parse(args); err != nil {
		return err
	}
	if f.NArg() > 0 { // the owner's side
		c, err := a.client()
		if err != nil {
			return err
		}
		var waiting []pendingComputer
		if err := c.Call(ctx, http.MethodGet, routeAttachPending, nil, &waiting); err != nil {
			return err
		}
		typed := strings.Join(f.Args(), "")
		waiting = slices.DeleteFunc(waiting, func(w pendingComputer) bool { return !strings.HasPrefix(typed, w.Select) })
		if len(waiting) != 1 { // the queue says why
			waiting, *yes = []pendingComputer{{}}, true
		}
		return approveOne(ctx, c, typed, waiting[0], *yes, bufio.NewReader(stdin), stdout)
	}
	if *at == "" && *code == "" && !*here && isMember(ctx) {
		c, err := a.client()
		if err != nil {
			return err
		}
		return attachAnother(ctx, c, *address, *yes, stdin, stdout)
	}
	if *address != "" {
		return errors.New("run myce attach --address on a computer that has already joined")
	}
	return attachThis(ctx, *at, *code, *here, *personal, *storage, stdout, stderr)
}

// detachCmd takes a computer's access away, whether or not it still exists.
func detachCmd(ctx context.Context, args []string, stdout, stderr io.Writer) error {
	f := flag.NewFlagSet("detach", flag.ContinueOnError)
	f.SetOutput(stderr)
	now := f.Bool("now", false, "don't wait for the files only that computer keeps to be copied")
	a := authorityFlagsNamed(f)
	if err := f.Parse(args); err != nil {
		return err
	}
	if f.NArg() != 1 {
		return errors.New("name the computer: myce detach NAME")
	}
	c, err := a.client()
	if err != nil {
		return err
	}
	var out map[string]string
	for said := false; ; said = true {
		err := c.Call(ctx, http.MethodPost, routeAttachRemove, map[string]any{"machine": f.Arg(0), "now": *now}, &out)
		var api *contract.APIError
		if err == nil {
			break
		}
		if !errors.As(err, &api) || api.Code != codeOnlyCopies {
			return err
		}
		if !said {
			fmt.Fprintln(stdout, api.Message+" (myce detach --now doesn't wait)")
		}
		if err := pause(ctx); err != nil {
			return err
		}
	}
	_, err = fmt.Fprintf(stdout, "detached: %s\n", shortName(out["machine"]))
	return err
}

func authorityFlagsNamed(f *flag.FlagSet) *authority {
	a := &authority{queue: os.Getenv(contract.EnvQueue), joining: os.Getenv(contract.EnvJoin)}
	f.StringVar(&a.config, "config", "", "installed config (approving)")
	return a
}

func attachThis(ctx context.Context, at, code string, here, personal bool, storage float64, stdout, stderr io.Writer) error {
	l, err := localLayout("", "worker")
	if err != nil {
		return err
	}
	prev, err := readPrevious(l.Config())
	if err != nil {
		return err
	}
	if prev.Queue != "" {
		if !prev.Attached || !detached(ctx, l) {
			return errors.New("this computer is already attached. Run the line on the new one (" + commandHere() + " uninstall takes this one out)")
		}
		// Its owner detached it. What is left here is only its own.
		if err := requireNoKept(prev.NodeConfig); err != nil {
			return err
		}
		if err := l.end(ctx, false); err != nil {
			return err
		}
		if err := l.remove(ctx, prev.NodeConfig, true, nil); err != nil {
			return err
		}
		prev = previous{}
	}
	n := contract.NodeConfig{Roles: []string{"worker"}, Role: "node", Attached: true, Personal: personal, StorageGB: storage, Path: os.Getenv("PATH")}
	s, err := plan(l, n, prev)
	if err != nil {
		return err
	}
	inv, err := probe.InventoryFor(ctx, s.Node)
	if err != nil {
		return err
	}
	if code != "" && !eightDigits.MatchString(code) {
		return errors.New("the line was cut short. Copy the whole line again")
	}
	if at != "" {
		if at, err = codeOrigin(at); err != nil {
			return err
		}
	}
	credential := rand.Text() + rand.Text()
	sum := sha256.Sum256([]byte(credential))
	k := Knock{Credential: hex.EncodeToString(sum[:]), Machine: s.Node.Host, Kind: inv.Kind.OS + "/" + inv.Kind.Arch,
		CPUs: inv.LogicalCPUs, MemoryGB: int(inv.RAMBytes >> 30)}
	for _, d := range inv.Devices {
		if d.Fault == "" {
			k.GPU = gpuMaker(d.Platform) + " GPU"
		}
	}
	addr, pin, err := pairAnywhere(ctx, at, code, k, stdout, stderr)
	if err != nil {
		return err
	}
	s.Authorize(addr, credential, pin)
	if !here && l.OS == "linux" && !serviceManager(ctx) {
		here = true
		fmt.Fprintln(stderr, "This computer has no user service manager, so it is lent while this command runs.")
	}
	if here {
		_, err := os.Stat(s.Binary())
		mine := errors.Is(err, os.ErrNotExist) // a myce that was here before stays
		s.Node.Slice, s.Node.Here = "", true
		if err := s.apply(ctx, true); err != nil {
			return err
		}
		c := exec.CommandContext(ctx, s.Binary(), "join", "--config", s.Config())
		c.Cancel = func() error { return c.Process.Signal(os.Interrupt) }
		c.WaitDelay = 20 * time.Second
		log, err := os.Create(filepath.Join(filepath.Dir(s.Config()), "service.log")) // where the service would write
		if err != nil {
			return err
		}
		defer log.Close()
		c.Stdout, c.Stderr = log, log
		if err = c.Start(); err == nil {
			go func() { _ = s.firstWork(ctx, stdout) }() // only tells the person here
			if err = c.Wait(); ctx.Err() != nil {
				err = nil // Ctrl-C is how a computer lent for a while leaves
			}
		}
		if err != nil { // the log goes with the rest, so show why
			if text, e := os.ReadFile(log.Name()); e == nil {
				stderr.Write(text[max(0, len(text)-2048):])
			}
		}
		if e := requireNoKept(s.Node); e != nil {
			return errors.Join(err, e)
		}
		if e := s.takeBack(context.WithoutCancel(ctx)); e != nil {
			fmt.Fprintln(stderr, detachHint(s.Node.Host, e))
		}
		return errors.Join(err, s.remove(context.WithoutCancel(ctx), s.Node, mine, nil))
	}
	s.explainLocalNetwork(stderr)
	if err := s.Apply(ctx); err != nil {
		return err
	}
	stayOn(ctx, stderr)
	adviseOOMD(ctx, stderr)
	adviseCache(ctx, stderr)
	for _, d := range inv.Devices {
		if d.Fault == "driver_unavailable" {
			fmt.Fprintf(stderr, "Its %s graphics card has no working driver, so it takes only processor work until you install one.\n", gpuMaker(d.Platform))
			break
		}
	}
	if runtime.GOOS == "linux" {
		if !slices.Contains(inv.Sandbox, "bwrap") {
			fmt.Fprintf(stderr, "Until you set up bubblewrap here, jobs that bring their own Python packages go to other computers, and files that jobs leave in /dev/shm keep holding memory: %s\n", bubblewrapHelp)
		}
	}
	if err := s.firstWork(ctx, stdout); err != nil {
		return err
	}
	_, err = fmt.Fprintf(stdout, "To take it out again: %s uninstall\n", commandHere())
	return err
}

const bubblewrapHelp = "https://github.com/1kuna/mycelium/blob/main/docs/native-isolation.md#optional-administrator-action-per-host-apparmor-user-namespaces"

// takeBack ends this computer's access, so nothing is left at the queue of a
// computer that was lent for a while.
func (l Layout) takeBack(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, goodbye)
	defer cancel()
	c, err := client.FromInstalled(l.Config())
	if err != nil {
		return err
	}
	if err = c.Call(ctx, http.MethodDelete, RouteAttachSelf, nil, nil); removed(err) {
		return nil
	}
	return err
}

func gpuMaker(platform string) string {
	if maker := map[string]string{"cuda": "Nvidia", "xpu": "Intel", "metal": "Apple"}[platform]; maker != "" {
		return maker
	}
	return strings.ToUpper(platform)
}

// stayOn keeps a Linux user's services running after they log out.
func stayOn(ctx context.Context, stderr io.Writer) {
	if runtime.GOOS != "linux" {
		return
	}
	if u, err := user.Current(); err == nil {
		if _, err := os.Stat("/var/lib/systemd/linger/" + u.Username); err != nil && Service(ctx, "loginctl", "enable-linger") != nil {
			fmt.Fprintln(stderr, "It stops when you log out here. To keep it on: sudo loginctl enable-linger "+u.Username)
		}
	}
}

// adviseOOMD prints what only an administrator can change, as stayOn does.
func adviseOOMD(ctx context.Context, stderr io.Writer) {
	if advice := contract.OOMDAdvice(probe.OOMD(ctx)); advice != "" {
		fmt.Fprintln(stderr, advice)
	}
}

// adviseCache does the same for file cache, which matters where a GPU shares
// the machine's RAM.
func adviseCache(ctx context.Context, stderr io.Writer) {
	if advice := probe.CacheAdvice(ctx); advice != "" {
		fmt.Fprintln(stderr, "To "+advice)
	}
}

// goodbye bounds how long leaving waits for a queue that doesn't answer:
// someone is waiting for their prompt.
const goodbye = 5 * time.Second

// removed: the queue, known by its pin, no longer accepts this computer's
// credential.
func removed(err error) bool {
	var e *contract.APIError
	return errors.As(err, &e) && e.Status == http.StatusUnauthorized
}

// detached asks the queue whether this computer's access was taken away.
func detached(ctx context.Context, l Layout) bool {
	ctx, cancel := context.WithTimeout(ctx, goodbye)
	defer cancel()
	c, err := client.FromInstalled(l.Config())
	return err == nil && removed(c.Call(ctx, http.MethodGet, RouteAttachSelf, nil, nil))
}

func detachHint(host string, err error) string {
	return fmt.Sprintf("The queue still lists this computer (%v). To take it off: myce detach %s", err, shortName(host))
}

// AttachedSelf is GET /api/attach/self: only the asking machine's own facts.
type AttachedSelf struct {
	Seen     bool `json:"seen"`
	Running  int  `json:"running"`
	Finished int  `json:"finished"`
}

// unseenHint is several check-in periods: a service that works is seen in one.
const unseenHint = 10 * time.Second

// explainLocalNetwork runs before launchd starts the worker and can show its prompt.
func (s Setup) explainLocalNetwork(out io.Writer) {
	if s.OS == "darwin" {
		fmt.Fprintln(out, "If macOS asks whether Mycelium can find devices on your local network, click Allow. If joining stays here with no alert, look for Mycelium in System Settings > Privacy & Security > Local Network and turn it on if listed.")
	}
}

func (s Setup) joinStatusClient() (*client.Client, error) {
	var cfg client.Config
	if s.OS == "darwin" {
		// The local terminal can reach a healthy queue while macOS blocks
		// the worker. The generic queue restart notice obscures the setup step.
		cfg.RetryOutput = io.Discard
	}
	return client.Resolve(s.Config(), cfg)
}

// firstWork waits until this computer has finished its first piece of work,
// or the queue has seen it and has nothing for it.
func (s Setup) firstWork(ctx context.Context, stdout io.Writer) error {
	c, err := s.joinStatusClient()
	if err != nil {
		return err
	}
	said, idle := false, 0
	for started, hinted := time.Now(), s.OS == "darwin"; ; {
		var me AttachedSelf
		if err := c.Call(ctx, http.MethodGet, RouteAttachSelf, nil, &me); err != nil {
			return err
		}
		if me.Seen && !said {
			said = true
			fmt.Fprintln(stdout, "Attached.")
		}
		if !me.Seen && !hinted && time.Since(started) > unseenHint {
			hinted = true
			fmt.Fprintf(stdout, "Approved, but the service here hasn't reached the queue yet. To see why: journalctl --user -u %s\nStill waiting...\n", filepath.Base(s.Unit()))
		}
		if me.Finished > 0 {
			fmt.Fprintln(stdout, "First piece of work finished. You can walk away.")
			return nil
		}
		if idle++; me.Running > 0 || !me.Seen {
			idle = 0
		}
		if idle > 5 {
			fmt.Fprintln(stdout, "Nothing is waiting right now. It takes the next work that fits. You can walk away.")
			return nil
		}
		if err := pause(ctx); err != nil {
			return err
		}
	}
}

// pairAnywhere knocks at every queue the network announces, each with its
// own code, and returns the first the owner approves. An impostor can show
// up here, but only learns the code meant for it.
func pairAnywhere(ctx context.Context, at, code string, k Knock, stdout, stderr io.Writer) (addr, pin string, err error) {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	type result struct {
		addr, pin string
		err       error
	}
	won := make(chan result, 1)
	var mu sync.Mutex
	pins := map[string]bool{}
	left := newGuesses(anyKey)
	try := func(origin string) {
		_, pin, err := dialPin(ctx, origin)
		if err != nil {
			return
		}
		mu.Lock()
		known := pins[pin]
		pins[pin] = true
		mu.Unlock()
		if known {
			return
		}
		for ctx.Err() == nil {
			err := left.refill()
			if err == nil {
				err = pairAt(ctx, origin, pin, code, k, stdout, left)
				if errors.Is(err, errNoGuesses) {
					continue
				}
			}
			if err == nil || errors.Is(err, errUnattended) {
				select {
				case won <- result{origin, pin, err}:
				default:
				}
				return
			}
			var api *contract.APIError
			if errors.As(err, &api) && api.Code == codeDeclined && at != "" {
				won <- result{err: errors.New("not attached: the answer on the other computer was no")}
				return
			}
			if !errors.As(err, &api) || api.Status != 410 {
				time.Sleep(time.Second)
			}
		}
	}
	if at != "" {
		go try(at)
	} else {
		go func() {
			for round := 0; ctx.Err() == nil; round++ {
				bctx, stop := context.WithTimeout(ctx, browseFor)
				found, err := discover(bctx)
				if err == nil {
					for o := range found {
						go try(o)
					}
				}
				stop()
				mu.Lock()
				none := len(pins) == 0
				mu.Unlock()
				if none && round == 0 {
					fmt.Fprintln(stderr, "Looking for your computers on this network...")
				}
			}
		}()
	}
	select {
	case r := <-won:
		return r.addr, r.pin, r.err
	case <-ctx.Done():
		return "", "", ctx.Err()
	}
}

// guesses bounds how many codes queues may try here before someone at this
// computer says to go on. A queue that answers a code gets one guess at it,
// and anything on the network can announce itself as a queue, so without a
// limit it could keep guessing. It is shared by every queue being tried.
type guesses struct {
	mu   sync.Mutex
	left int
	ask  func() error
	told sync.Once // where to say yes, for a code this computer was given
}

// maxGuesses allows a mistyped code or two. All three together find a code
// about 3 times in a million.
const maxGuesses = 3

var (
	errNoGuesses  = errors.New("too many codes were tried")
	errUnattended = errors.New("too many wrong codes were tried, and nobody is at this computer to go on. Run myce attach again")
)

func newGuesses(ask func() error) *guesses { return &guesses{left: maxGuesses, ask: ask} }

// spend takes one guess, before it is answered.
func (g *guesses) spend() bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.left == 0 {
		return false
	}
	g.left--
	return true
}

// refill waits for a key once every guess is used.
func (g *guesses) refill() error {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.left > 0 {
		return nil
	}
	if err := g.ask(); err != nil {
		return errUnattended
	}
	g.left = maxGuesses
	return nil
}

// anyKey asks at the terminal itself: stdin may be the install script.
func anyKey() error {
	tty, err := os.OpenFile("/dev/tty", os.O_RDWR, 0)
	if err != nil {
		return err
	}
	defer tty.Close()
	fmt.Fprintf(tty, "\n%d wrong codes were tried. If that wasn't you, something on this network may be guessing.\nPress Enter for a new code, or Ctrl-C to stop. ", maxGuesses)
	_, err = bufio.NewReader(tty).ReadString('\n')
	return err
}

func dialPin(ctx context.Context, origin string) (net.Addr, string, error) {
	pin := ""
	d := tls.Dialer{Config: &tls.Config{MinVersion: tls.VersionTLS12, InsecureSkipVerify: true, // the exchange authenticates it
		VerifyPeerCertificate: func(raw [][]byte, _ [][]*x509.Certificate) error {
			if len(raw) == 0 {
				return contract.ErrIdentity
			}
			pin = contract.Fingerprint(raw[0])
			return nil
		}}}
	c, err := d.DialContext(ctx, "tcp", strings.TrimPrefix(origin, "https://"))
	if err != nil {
		return nil, "", err
	}
	defer c.Close()
	return c.RemoteAddr(), pin, nil
}

func postJSON(ctx context.Context, hc *http.Client, url string, in, out any) error {
	body, err := json.Marshal(in)
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(body))
	if err != nil {
		return err
	}
	r, err := hc.Do(req)
	if err != nil {
		return err
	}
	defer r.Body.Close()
	d := json.NewDecoder(io.LimitReader(r.Body, 1<<16))
	if r.StatusCode != http.StatusOK {
		e := &contract.APIError{}
		_ = d.Decode(e)
		e.Status = r.StatusCode
		return e
	}
	return d.Decode(out)
}

// pairAt runs one exchange with the queue at origin, with the code this
// computer was given or a new one that it shows.
func pairAt(ctx context.Context, origin, pin, code string, k Knock, stdout io.Writer, left *guesses) error {
	given := code != ""
	if !given {
		var err error
		if code, err = newCode(); err != nil {
			return err
		}
	}
	k.Select = code[:2]
	// Not package client: its stall watch and retries need a credential the
	// queue already accepts, and a repeated answer would burn the code.
	t := contract.PinnedTransport(pin)
	defer t.CloseIdleConnections()
	hc := &http.Client{Transport: t, Timeout: 2 * pairWait}
	call := func(path string, in, out any) error { return postJSON(ctx, hc, origin+path, in, out) }
	var s struct {
		Session string `json:"session"`
	}
	if err := call(RouteAttachKnock, k, &s); err != nil {
		return err
	}
	p, err := newNewcomer(pin, s.Session, code[2:], k)
	if err != nil {
		return err
	}
	w := bufio.NewWriter(stdout)
	if given {
		left.told.Do(func() {
			fmt.Fprintf(w, "Now say yes on the computer where you ran myce attach.\n(No question there? Type this on it:  myce attach %s)\n", code)
		})
	} else {
		fmt.Fprintf(w, "\n    %s %s %s\n\nType this on a computer you already have:  myce attach %s\n\n", code[:2], code[2:5], code[5:], code)
	}
	w.Flush()
	req := pairRequest{Session: s.Session}
	for {
		var out pairReply
		if err := call(RouteAttachPair, req, &out); err != nil {
			return err
		}
		switch {
		case req.KE2 != nil:
			return p.proven(out.KE3)
		case !out.Wait:
			if !left.spend() {
				return errNoGuesses
			}
			if req.KE2, err = p.answer(out.KE1); err != nil {
				return err
			}
		}
	}
}

// Package follow lets a job run on a machine that has none of the tools or
// environments it needs, by letting them follow it there.
//
// A Linux machine that has them, the donor, answers for its tools, prepares
// environments and serves their files. Another machine offers the donor's
// kind of system as one more execution lane. A job placed on that lane runs
// in a small Linux guest of its own (package body): the job's folder is this
// machine's, shared with the guest, and everything else is the donor's, read
// as it is opened and kept on this machine's disk.
//
// To the worker such a job is an ordinary local process, so custody, logs,
// stops, checkpoints and results work as they do for any other.
package follow

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/gob"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"time"

	"mycelium/v7/body"
	"mycelium/v7/contract"
	"mycelium/v7/env"
)

// What a donor may be asked. Every answer is gob except the program.
const (
	routeTools   = "/follow/tools"
	routePrepare = "/follow/prepare"
	routeRelease = "/follow/release"
	routeRenew   = "/follow/renew"
	routeList    = "/follow/list"
	routeInUse   = "/follow/in-use"
	routeFetch   = "/follow/fetch"
	routeMany    = "/follow/many"
	routeHot     = "/follow/hot"
	routeUsed    = "/follow/used"
	routeProgram = "/follow/program"
	routeDisk    = "/follow/disk"
	routeKernel  = "/follow/kernel"
	routeFreezer = "/follow/freezer"
)

type prepareAsk struct {
	Recipe    contract.EnvironmentRecipe
	Target    contract.ExecutionTarget
	Isolation string
	CacheOnly bool
}

type prepared struct {
	Key, Dir, Log string
	Loan          string // names this one use of it
	Env           map[string]string
	Err           string
	Cause         *contract.Cause
}

// Loan is one use of an environment that the machine which has it keeps for a
// job elsewhere, for as long as it is told now and then that it is needed.
type Loan struct{ Name, Key string }

const loansHeader = "Myce-Loans"

var errGone = errors.New("the environment is not kept for this job any more")

// about is the donor as a job finds it.
type about struct {
	Version  string
	Base     map[string]string // its own part of a job's environment
	UID, GID int
	Umask    int // what its jobs start with
	Groups   []int
	Host     string
	Program  string // digest
	Kernel   string // digest, empty without one
	Freezer  string // digest, empty without one
	Tools    map[string]string
}

// FetchAsk is exported for net/rpc, which takes no other types.
type FetchAsk struct {
	Path string
	Off  int64
}

type hotAsk struct {
	Kind  string
	Roots []string // environments, wanted whole
}

// hot is what a job is expected to open: all of its environments, and what
// jobs of its kind opened or looked for elsewhere.
type hot struct {
	Dirs  map[string]*body.Listing
	Files []string
}

// many is a part of one of the files asked for together. The last part of
// each is shorter than a chunk.
type many struct {
	I int
	body.Blob
}

type used struct{ Files, Dirs []string }

type usedAsk struct {
	Kind string
	Used used
}

// Donor is a connection to one donor.
type Donor struct {
	Body  contract.Body
	http  *http.Client
	loans []Loan // what the job this one asks for uses
}

// of is the donor as one job asks it, which uses these loans.
func (d Donor) of(loans []Loan) *Donor {
	d.loans = loans
	return &d
}

// renew says that loans are still in use. Without them the job can't go on.
func (d *Donor) renew(ctx context.Context, loans []Loan) error {
	var there bool
	if len(loans) == 0 {
		return nil
	}
	if err := d.of(nil).call(ctx, routeRenew, loans, &there); err != nil {
		return err
	}
	if !there {
		return cause("donor_lost", "the machine its environment comes from has cleaned it away")
	}
	return nil
}

func Open(b contract.Body) *Donor {
	t := contract.PinnedTransport(b.Pin)
	t.MaxIdleConnsPerHost = 32
	t.ResponseHeaderTimeout = 0
	// A connection for each request: one that hangs then holds up nothing else,
	// and asking again gets a new one.
	t.Protocols = new(http.Protocols)
	t.Protocols.SetHTTP1(true)
	return &Donor{Body: b, http: &http.Client{Transport: t}}
}

// quiet is how long a donor may send nothing in the middle of an answer. Only
// an environment it still has to build takes longer than that.
var quiet = 20 * time.Second

var errQuiet = errors.New("it stopped sending")

func (d *Donor) post(ctx context.Context, route string, in []byte) (*http.Response, error) {
	resp, err := d.once(ctx, route, in)
	if errors.Is(err, errGone) { // it may have restarted, and forgot
		if err = d.renew(ctx, d.loans); err == nil {
			resp, err = d.once(ctx, route, in)
		}
	}
	return resp, err
}

func (d *Donor) once(ctx context.Context, route string, in []byte) (*http.Response, error) {
	ctx, end := context.WithCancelCause(ctx)
	r, err := http.NewRequestWithContext(ctx, http.MethodPost, "https://"+d.Body.URL+route, bytes.NewReader(in))
	if err != nil {
		end(nil)
		return nil, err
	}
	r.Header.Set("Authorization", "Bearer "+d.Body.Key)
	var names []string
	for _, l := range d.loans {
		names = append(names, l.Name)
	}
	r.Header.Set(loansHeader, strings.Join(names, ","))
	a := &answered{ctx: ctx, end: end, late: time.AfterFunc(quiet, func() { end(errQuiet) })}
	if route == routePrepare {
		a.late.Stop()
	}
	resp, err := d.http.Do(r)
	a.late.Stop()
	if err != nil {
		return nil, a.why(err)
	}
	a.ReadCloser, resp.Body = resp.Body, a
	if resp.StatusCode != http.StatusOK {
		resp.Body.Close()
		if resp.StatusCode == http.StatusGone {
			return nil, errGone
		}
		return nil, fmt.Errorf("donor answered %s", resp.Status)
	}
	return resp, nil
}

// answered is an answer whose reader doesn't wait for ever.
type answered struct {
	io.ReadCloser
	ctx  context.Context
	end  context.CancelCauseFunc
	late *time.Timer
}

func (a *answered) Read(b []byte) (int, error) {
	a.late.Reset(quiet)
	n, err := a.ReadCloser.Read(b)
	a.late.Stop()
	return n, a.why(err)
}

func (a *answered) Close() error {
	defer a.end(nil)
	return a.ReadCloser.Close()
}

func (a *answered) why(err error) error {
	if err != nil && context.Cause(a.ctx) == errQuiet {
		return errQuiet
	}
	return err
}

func (d *Donor) call(ctx context.Context, route string, in, out any) error {
	var b bytes.Buffer
	if err := gob.NewEncoder(&b).Encode(in); err != nil {
		return err
	}
	resp, err := d.post(ctx, route, b.Bytes())
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if out == nil {
		return nil
	}
	return gob.NewDecoder(resp.Body).Decode(out)
}

func (d *Donor) about(ctx context.Context, tools env.ToolCheck) (a about, err error) {
	return a, d.call(ctx, routeTools, tools, &a)
}

// bring keeps at p the donor's file with this digest.
func (d *Donor) bring(ctx context.Context, route, sha, p string) error {
	resp, err := d.post(ctx, route, nil)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	w, err := os.CreateTemp(filepath.Dir(p), ".new-*")
	if err != nil {
		return err
	}
	defer os.Remove(w.Name())
	sum := sha256.New()
	_, err = io.Copy(io.MultiWriter(w, sum), resp.Body)
	if err = errors.Join(err, w.Close()); err != nil {
		return err
	}
	if hex.EncodeToString(sum.Sum(nil)) != sha {
		return errors.New("what arrived does not match its digest")
	}
	return os.Rename(w.Name(), p)
}

// patient asks until the donor answers: a job already under way waits for a
// donor that is restarting rather than being told something untrue.
func (d *Donor) patient(ctx context.Context, route string, in, out any) error {
	for wait := 100 * time.Millisecond; ; wait = min(wait*2, 5*time.Second) {
		err := d.call(ctx, route, in, out)
		var known *contract.CauseError
		if err == nil || errors.Is(err, contract.ErrIdentity) || errors.As(err, &known) {
			return err
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("%w (%v)", context.Cause(ctx), err)
		case <-time.After(wait):
		}
	}
}

func cause(code, reason string) error {
	return &contract.CauseError{Cause: contract.Cause{Operation: "follow", Class: "host", Code: code, Reason: reason}}
}

func unsuited(reason string) error {
	return &contract.CauseError{Cause: contract.GuestUnsuited("follow", reason)}
}

// giveBack ends loans. Without it they end by themselves, only later.
func giveBack(d *Donor, loans []Loan) {
	if len(loans) == 0 {
		return
	}
	var names []string
	for _, l := range loans {
		names = append(names, l.Name)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = d.call(ctx, routeRelease, names, nil)
}

// Plan is what the process that runs one job needs to know.
type Plan struct {
	Donor   contract.Body
	About   about
	Kind    string   // jobs that open the same files
	Roots   []string // environments, which are here whole
	Loans   []Loan   // this job's own use of them
	Known   string   // a file of the donor's folders as they were found
	Dir     string   // kernel and guest programs
	Cache   string
	Command []string
	Env     map[string]string
	Workdir string
	Folders []folder // the first is its work folder
	Collect []string // what comes back from there
	Notes   string   // the file it reports progress in
	Saves   string   // the folder it saves in, which outlives the guest
	Save    string   // where the whole job may be saved, "" if it may not
	Copies  bool     // and is, while it runs
	LogAt   int64    // how much output it had before it began
	Disk    string
	Network bool
	CPUs    int
	Limit   uint64 // the most memory it may have, 0 for what is free
}

// folder is one of this machine's as the job sees it: read from here, written
// on the guest's disk.
type folder struct {
	Path string   // here
	Seen string   // by the job, which may have started on another machine
	Own  bool     // the job's to write in
	Only []string // what of it the job may see, everything when empty
}

func (p Plan) encode() ([]byte, error) { return json.Marshal(p) }

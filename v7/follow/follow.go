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
	routeList    = "/follow/list"
	routeTree    = "/follow/tree"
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
	Env           map[string]string
	Err           string
	Cause         *contract.Cause
}

// about is the donor as a job finds it.
type about struct {
	Version  string
	Base     map[string]string // its own part of a job's environment
	UID, GID int
	Groups   []int
	Uname    [3]string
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
	Near  string   // the folder it is in: what lies around it is a good guess
}

// hot is what a job is expected to open: all of its environments, and what
// jobs of its kind opened or looked for elsewhere.
type hot struct {
	Dirs  map[string]*body.Listing
	Files []string
	Guess []string // it may open these; not worth a long wait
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
	Body contract.Body
	http *http.Client
}

func Open(b contract.Body) *Donor {
	t := contract.PinnedTransport(b.Pin)
	t.MaxIdleConnsPerHost = 32
	t.ResponseHeaderTimeout = 0
	return &Donor{Body: b, http: &http.Client{Transport: t}}
}

func (d *Donor) post(ctx context.Context, route string, in io.Reader) (*http.Response, error) {
	r, err := http.NewRequestWithContext(ctx, http.MethodPost, "https://"+d.Body.URL+route, in)
	if err != nil {
		return nil, err
	}
	r.Header.Set("Authorization", "Bearer "+d.Body.Key)
	resp, err := d.http.Do(r)
	if err != nil {
		return nil, err
	}
	if resp.StatusCode != http.StatusOK {
		resp.Body.Close()
		return nil, fmt.Errorf("donor answered %s", resp.Status)
	}
	return resp, nil
}

func (d *Donor) call(ctx context.Context, route string, in, out any) error {
	var b bytes.Buffer
	if err := gob.NewEncoder(&b).Encode(in); err != nil {
		return err
	}
	resp, err := d.post(ctx, route, &b)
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
		if err == nil || errors.Is(err, contract.ErrIdentity) {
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

// Plan is what the process that runs one job needs to know.
type Plan struct {
	Donor   contract.Body
	Typed   string // for a typed command, whose files the donor's are: its machine
	Machine string // this one
	About   about
	Kind    string   // jobs that open the same files
	Roots   []string // environments, which are here whole
	Near    string   // the folder a typed command is in
	Known   string   // a file of the donor's folders as they were found
	Dir     string   // kernel and guest programs
	Cache   string
	Command []string
	Env     map[string]string
	Workdir string
	Folders []folder     // the first is its work folder
	Collect []string     // what comes back from there
	Notes   string       // the file it reports progress in
	Shares  []body.Share // folders it has with this machine for real
	Save    string       // where the whole job may be saved, "" if it may not
	Disk    string
	Network bool
	Intel   bool // its programs are for the other processor
	CPUs    int
	Memory  uint64 // the least it needs
	Limit   uint64 // the most it may have, 0 for what is free
}

// folder is one of this machine's as the job sees it: read from here,
// written on the guest's disk.
type folder struct {
	Path string // here
	Seen string // by the job, which may have started on another machine
	Own  bool   // the job's to write in
}

func (p Plan) encode() ([]byte, error) { return json.Marshal(p) }

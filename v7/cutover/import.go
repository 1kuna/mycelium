// Package cutover imports r6.77's live state into a fresh v7 queue database
// (docs/v7/spec.md §6.1). r6.77's own code exports it (export_overlay.go.txt,
// overlaid onto the deployed release) as JSON lines; this package reads only
// that dump and never r6.77's storage codec.
package cutover

import (
	"bufio"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"syscall"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/store"
)

// Report is what the import found. Retired lists unfinished jobs on a
// format v7 does not run (MY-73); a retired checkpoint format restarts from
// scratch in the current format, as the maintainer accepted (2026-12-08).
type Report struct {
	Release  string             `json:"release"`
	Snapshot time.Time          `json:"snapshot_at"`
	Kinds    map[string]int     `json:"kinds"`  // dump lines by kind
	States   map[string]int     `json:"states"` // imported jobs by v7 state
	Requeued []string           `json:"requeued,omitempty"`
	Retired  []RetiredJob       `json:"retired,omitempty"`
	Files    []contract.FileRef `json:"-"` // every file reference the import holds
	Missing  []MissingFile      `json:"missing,omitempty"`
	// MissingJobs are jobs an unfinished job depends on that the dump
	// lacks, each with the unfinished jobs that need it.
	MissingJobs []MissingJob `json:"missing_jobs,omitempty"`

	holders          map[string][]Holder // by digest: every record that names or needs the file
	imported, copied bool                // Import committed; CopyBlobs copied and verified every file
}

// What a file is to the record that names it (Holder.Use).
const (
	UseInput      = "input"      // a job's stored, shared or upstream input
	UseCheckpoint = "checkpoint" // a file or the marker of a job's accepted checkpoint
	UseExtension  = "extension"  // an extension's files, or those of a job's extension
	UseOutput     = "output"     // a job's result
	UseKept       = "kept"       // files kept from an ended attempt
	UseUpload     = "upload"     // the upload index: uploaded, not yet named by a record
	UseUpstream   = "upstream"   // a MissingJob: the after: producer an unfinished job waits on
	UsePiece      = "piece"      // a MissingJob: a piece an unfinished fan-out parent settles on
)

// Holder is one record that names a file or a job: a job (with its class
// and whether it is unfinished), an extension or the upload index. Via is
// set when an unfinished job needs the file through a job it depends on
// (needs): Via is that job, and Use what the file is to it.
type Holder struct {
	Job        string `json:"job,omitempty"`
	Use        string `json:"use"`
	Via        string `json:"via,omitempty"`
	Production bool   `json:"production,omitempty"`
	Unfinished bool   `json:"unfinished,omitempty"`
}

// Needs reports whether the holder cannot run without the file or job: an
// unfinished job's inputs, accepted checkpoint and extension, the jobs it
// depends on, and whatever it needs through them.
func (h Holder) Needs() bool {
	if !h.Unfinished {
		return false
	}
	switch h.Use {
	case UseInput, UseCheckpoint, UseExtension, UseUpstream, UsePiece:
		return true
	}
	return h.Via != ""
}

// MissingFile is a file the import holds that r6.77's store lacks, with
// every record that names it.
type MissingFile struct {
	contract.FileRef
	Holders []Holder `json:"holders"`
}

// MissingJob is a job an unfinished job depends on that the dump lacks: an
// after: producer ("JOB", or "JOB piece KEY" for a piece the producer does
// not list) or a fan-out piece, with every unfinished job that needs it.
type MissingJob struct {
	ID      string   `json:"id"`
	Holders []Holder `json:"holders"`
}

// Stranded lists the unfinished production jobs that need a file r6.77's
// store lacks or a job the dump lacks, directly or through a job they
// depend on. v7 must not carry them: each would fail, or wait forever, in v7.
func (r Report) Stranded() []string {
	var out []string
	add := func(hs []Holder) {
		for _, h := range hs {
			if h.Production && h.Needs() {
				out = append(out, h.Job)
			}
		}
	}
	for _, m := range r.Missing {
		add(m.Holders)
	}
	for _, m := range r.MissingJobs {
		add(m.Holders)
	}
	slices.Sort(out)
	return slices.Compact(out)
}

// RetiredJob is a non-terminal job that uses a format v7 does not run.
type RetiredJob struct {
	ID  string `json:"id"`
	Why string `json:"why"`
}

// line is one dump record (§6.1), one JSON object per line. Kinds: header
// (exactly one), policy, machine, extension, parity, receiver, setting,
// submission (a key reserved or bound: project, key, job, cancelled_at),
// job, observation and file. Beyond §6.1's sketch a job line may carry
// piece, pieces (a grouped child's piece keys and arguments, from a release
// before r6.77 that ran several pieces in one child), starts, cancelled_at,
// reason, diagnostic_code, start_by, notify, notify_delivered, fan_out_next,
// pause_revision, kept (attempt number -> files), nas_delivery and
// checkpoint_format ("nas" when the accepted
// checkpoint is on the NAS, not in the file store). Fields not used by a kind
// stay empty.
type line struct {
	Kind string `json:"kind"`

	// header
	Release    string    `json:"release"`
	SnapshotAt time.Time `json:"snapshot_at"`
	Marker     string    `json:"marker"`

	// policy
	Revision uint64 `json:"revision"`
	YAML     string `json:"yaml"`

	// machine
	ID          string             `json:"id"`
	Inventory   contract.Inventory `json:"inventory"`
	Role        string             `json:"role"`
	Maintenance *struct {
		Reason         string     `json:"reason"`
		ExpectedReturn *time.Time `json:"expected_return"`
	} `json:"maintenance"`
	DevicesOff map[string]string `json:"devices_off"`
	Slice      *struct {
		MemoryBytes int64 `json:"memory_bytes"`
		CPUCores    int   `json:"cpu_cores"`
	} `json:"slice"` // a shared host's lending allowances

	// extension, parity, receiver, setting
	Digest    string                   `json:"digest"`
	Extension *contract.Extension      `json:"extension"`
	Approval  *contract.ParityApproval `json:"approval"`
	Project   string                   `json:"project"`
	Name      string                   `json:"name"`
	URL       string                   `json:"url"`
	Key       string                   `json:"key"`
	Value     json.RawMessage          `json:"value"`

	// job
	Spec          json.RawMessage                  `json:"spec"`
	State         contract.JobState                `json:"state"`
	SubmissionKey string                           `json:"submission_key"`
	SubmissionFP  string                           `json:"submission_fingerprint"` // r6.77's stored as-submitted fingerprint
	Queued        time.Time                        `json:"queued"`
	Attempt       int                              `json:"attempt"`
	Starts        int                              `json:"starts"`
	Losses        int                              `json:"losses"`
	InfraRetries  int                              `json:"infrastructure_retries"`
	Preemptions   int                              `json:"preemption_count"`
	Pause         *contract.JobPause               `json:"pause"`
	PauseRevision uint64                           `json:"pause_revision"`
	Children      []string                         `json:"fan_out_children"`
	Parent        string                           `json:"batch_parent"`
	Piece         string                           `json:"piece"`
	Pieces        []contract.FanOutPiece           `json:"pieces"` // a grouped child's pieces
	Dependency    *dumpDependency                  `json:"dependency"`
	Checkpoint    *dumpCheckpoint                  `json:"accepted_checkpoint"`
	Outputs       contract.FileManifest            `json:"output_refs"`
	Kept          map[string]contract.FileManifest `json:"kept"` // attempt number -> files
	FinishedAt    *time.Time                       `json:"finished_at"`
	CancelledAt   *time.Time                       `json:"cancelled_at"`
	ExitCode      *int                             `json:"exit_code"`
	Cause         *contract.Cause                  `json:"cause"`
	Reason        string                           `json:"reason"`
	Diagnostic    string                           `json:"diagnostic_code"`
	StartBy       *time.Time                       `json:"start_by"`
	Notify        string                           `json:"notify"`
	Delivered     bool                             `json:"notify_delivered"` // r6.77 already posted the completion
	FanOutNext    *int                             `json:"fan_out_next"`     // r6.77's fan-out cursor: pieces from here are undispatched
	NASDelivery   bool                             `json:"nas_delivery"`
	CheckpointFmt string                           `json:"checkpoint_format"`
	Job           string                           `json:"job"` // submission: bound job ID

	// observation
	Observation *contract.Observation `json:"observation"`

	// file
	SHA256     string    `json:"sha256"`
	SizeBytes  int64     `json:"size_bytes"`
	UploadedAt time.Time `json:"uploaded_at"`
}

// dumpDependency is r6.77's after: binding. Inputs are the producer's
// outputs a ready edge bound by NAS path rather than by digest (r6.77's
// output_files): v7 stages only digest-backed files, so a job that needs one
// runs on a retired format (needs).
type dumpDependency struct {
	contract.DependencyState
	Inputs map[string]string `json:"inputs"`
}

type dumpCheckpoint struct {
	Generation  int64                    `json:"generation"`
	Files       contract.FileManifest    `json:"files"`
	Marker      contract.FileRef         `json:"marker"`
	Target      contract.ExecutionTarget `json:"target"`
	SaveSeconds float64                  `json:"save_seconds"`
	Attempt     int                      `json:"attempt"`
	Machine     string                   `json:"machine"`
}

// Import reads the dump at path into a fresh v7 database at db.
func Import(dump, db string, clock contract.Clock) (Report, error) {
	rep := Report{Kinds: map[string]int{}, States: map[string]int{}, holders: map[string][]Holder{}}
	f, err := os.Open(dump)
	if err != nil {
		return rep, err
	}
	defer f.Close()
	d, err := store.Open(db, clock)
	if err != nil {
		return rep, err
	}
	defer d.Close()
	if d.Seq() != 0 {
		return rep, errors.New("cutover: the v7 database is not fresh")
	}
	now := clock.Now().UTC()
	st := &state{seen: map[string]bool{}, delivered: map[string]notifyRecord{}, grouped: map[string][]contract.FanOutPiece{}, extFiles: map[string][]contract.FileRef{}, missingJobs: map[string][]Holder{}, nasBound: map[string][]string{}}
	_, err = d.Write(func(tx *store.Tx) error {
		r := bufio.NewReaderSize(f, 1<<20)
		for n := 1; ; n++ {
			raw, err := r.ReadBytes('\n')
			if len(raw) > 0 {
				var l line
				if err := json.Unmarshal(raw, &l); err != nil {
					return fmt.Errorf("cutover: dump line %d: %w", n, err)
				}
				rep.Kinds[l.Kind]++
				if err := importLine(tx, &rep, l, now, st); err != nil {
					return fmt.Errorf("cutover: dump line %d (%s): %w", n, l.Kind, err)
				}
			}
			if err == io.EOF {
				break
			}
			if err != nil {
				return err
			}
		}
		if rep.Kinds["header"] != 1 {
			return errors.New("cutover: the dump has no header")
		}
		for _, id := range slices.Sorted(maps.Keys(st.grouped)) {
			if err := ungroup(tx, &rep, st, id, st.grouped[id], now); err != nil {
				return fmt.Errorf("cutover: grouped child %s: %w", id, err)
			}
		}
		if err := holdPieces(tx, &rep, now); err != nil {
			return err
		}
		if err := markPiecesRan(tx); err != nil {
			return err
		}
		if err := needs(tx, &rep, st); err != nil {
			return err
		}
		if len(st.delivered) > 0 {
			return tx.Put(store.Settings, contract.SettingNotifyDeliveries, st.delivered)
		}
		return nil
	})
	slices.SortFunc(rep.Retired, func(a, b RetiredJob) int { return compare(a.ID, b.ID) })
	rep.imported = err == nil
	return rep, err
}

// state is what the import carries from line to line.
type state struct {
	seen        map[string]bool                   // file digests already in Report.Files
	delivered   map[string]notifyRecord           // completions r6.77 delivered, by job ID
	grouped     map[string][]contract.FanOutPiece // grouped children's pieces, by child ID
	extFiles    map[string][]contract.FileRef     // extension files, by extension digest
	missingJobs map[string][]Holder               // by job: unfinished jobs that need a job the dump lacks
	nasBound    map[string][]string               // by job: inputs its ready after: edge bound to NAS paths
}

// see adds each file to the ones the import holds, which CopyBlobs copies
// and verifies or reports missing.
func (st *state) see(rep *Report, refs ...contract.FileRef) {
	for _, r := range refs {
		if r.SHA256 != "" && !st.seen[r.SHA256] {
			st.seen[r.SHA256] = true
			rep.Files = append(rep.Files, r)
		}
	}
}

// bound gives piece c, which copies parent p's binding (newPiece), p's
// NAS-bound inputs.
func (st *state) bound(c, p *store.Job) {
	if names := st.nasBound[p.ID]; len(names) > 0 {
		st.nasBound[c.ID] = names
	}
}

// hold records h as a holder of each named file.
func hold(rep *Report, h Holder, refs ...contract.FileRef) {
	for _, r := range refs {
		if r.SHA256 != "" && !slices.Contains(rep.holders[r.SHA256], h) {
			rep.holders[r.SHA256] = append(rep.holders[r.SHA256], h)
		}
	}
}

// jobFiles is what a job runs on: its inputs (stored, shared and upstream
// files) and its accepted checkpoint's files and marker.
func jobFiles(j *store.Job) (inputs, checkpoint []contract.FileRef) {
	inputs = refs(j.Spec.Files)
	for _, in := range j.Spec.SharedInputs {
		if in.NAS == "" && in.SHA256 != "" {
			inputs = append(inputs, contract.FileRef{SHA256: in.SHA256, SizeBytes: in.SizeBytes})
		}
	}
	if j.Dependency != nil {
		inputs = append(inputs, refs(j.Dependency.Files)...)
	}
	if c := j.Checkpoint; c != nil {
		checkpoint = append(refs(c.Files), c.Marker)
	}
	return inputs, checkpoint
}

// needs walks from each unfinished job through every job it depends on and
// records, against the unfinished job, every file and job the walk reaches:
//
//   - an unfinished job needs its inputs, checkpoint and extension's files,
//     the after: producer it still waits on, and its fan-out pieces;
//   - a succeeded producer or piece gives the outputs the job will take
//     from it (an after: producer's mapped outputs, a piece's outputs its
//     parent settles on);
//   - a failed or cancelled one gives nothing: the job settles in v7 as it
//     would have in r6.77.
//
// An unfinished job the walk reaches whose ready after: edge bound inputs to
// NAS paths makes the job it was reached from a retired format: v7 cannot
// stage those inputs. A job the walk reaches that the dump lacks is a
// MissingJob. Every file it reaches is held by the import, so CopyBlobs
// copies and verifies it or reports it missing with the jobs that need it.
func needs(tx *store.Tx, rep *Report, st *state) error {
	jobs := map[string]*store.Job{}
	if err := tx.Jobs("", nil, func(j *store.Job) error { jobs[j.ID] = j; return nil }); err != nil {
		return err
	}
	for _, id := range slices.Sorted(maps.Keys(jobs)) {
		if jobs[id].State.Terminal() {
			continue
		}
		root := Holder{Job: id, Production: jobs[id].Spec.Class == "production", Unfinished: true}
		reached := map[string]bool{}
		need := func(via *store.Job, use string, files ...contract.FileRef) {
			h := root
			h.Use = use
			if via.ID != id {
				h.Via = via.ID
			}
			st.see(rep, files...)
			hold(rep, h, files...)
		}
		lack := func(via *store.Job, use, missing string) {
			h := root
			h.Use = use
			if via.ID != id {
				h.Via = via.ID
			}
			if !slices.Contains(st.missingJobs[missing], h) {
				st.missingJobs[missing] = append(st.missingJobs[missing], h)
			}
		}
		// retire reports the job on a retired format once: it, or an
		// unfinished job it depends on, needs a file v7 cannot stage.
		retired := false
		retire := func(why string) {
			if !retired {
				retired = true
				rep.Retired = append(rep.Retired, RetiredJob{ID: id, Why: why})
			}
		}
		// visit reaches d; outputs names the outputs taken from it when it
		// has succeeded (nil: all of them).
		var visit func(d *store.Job, outputs map[string]string)
		visit = func(d *store.Job, outputs map[string]string) {
			switch {
			case d.State == contract.StateSucceeded:
				if d.ID == id {
					return
				}
				out := refs(d.Outputs)
				if outputs != nil {
					out = nil
					for _, name := range outputs {
						if ref, ok := d.Outputs[name]; ok {
							out = append(out, ref)
						}
					}
				}
				need(d, UseOutput, out...)
				return
			case d.State.Terminal() || reached[d.ID]:
				return
			}
			reached[d.ID] = true
			inputs, checkpoint := jobFiles(d)
			need(d, UseInput, inputs...)
			need(d, UseCheckpoint, checkpoint...)
			if d.Spec.ExtensionDigest != "" {
				need(d, UseExtension, st.extFiles[d.Spec.ExtensionDigest]...)
			}
			if names := st.nasBound[d.ID]; len(names) > 0 {
				why := "after: inputs " + strings.Join(names, ", ") + " bound to NAS paths"
				if d.ID != id {
					why += " through " + d.ID
				}
				retire(why)
			}
			if a := d.Spec.After; a != nil && (d.Dependency == nil || d.Dependency.State != "ready") {
				switch p := jobs[a.Job]; {
				case p == nil:
					lack(d, UseUpstream, a.Job)
				case a.Piece == "":
					visit(p, a.Outputs)
				default:
					var src *store.Job
					for _, cid := range p.Children {
						if c := jobs[cid]; c != nil && c.Piece == a.Piece {
							src = c
						}
					}
					if src == nil {
						lack(d, UseUpstream, a.Job+" piece "+a.Piece)
					} else {
						visit(src, a.Outputs)
					}
				}
			}
			for _, cid := range d.Children {
				if c := jobs[cid]; c == nil {
					lack(d, UsePiece, cid)
				} else {
					visit(c, nil)
				}
			}
		}
		visit(jobs[id], nil)
	}
	for _, id := range slices.Sorted(maps.Keys(st.missingJobs)) {
		rep.MissingJobs = append(rep.MissingJobs, MissingJob{ID: id, Holders: st.missingJobs[id]})
	}
	return nil
}

// holdPieces pauses each queued piece of a paused fan-out under its parent's
// pause (store.PieceHold), the rule core applies whenever a piece returns to
// the queue. r6.77 keeps running a dispatched piece after its parent pauses,
// and the import requeues every running piece, so without this v7 would
// grant pieces of a paused fan-out. The pause counts from now: a requeued
// piece's relative start window already moved to the import.
func holdPieces(tx *store.Tx, rep *Report, now time.Time) error {
	jobs := map[string]*store.Job{}
	if err := tx.Jobs("", nil, func(j *store.Job) error { jobs[j.ID] = j; return nil }); err != nil {
		return err
	}
	for _, id := range slices.Sorted(maps.Keys(jobs)) {
		j := jobs[id]
		h := store.PieceHold(jobs[j.Parent])
		if j.State != contract.StateQueued || h == nil {
			continue
		}
		j.State, j.Pause, j.PausedAt = contract.StatePaused, h, tptr(now)
		j.PauseRevision++
		rep.States[string(contract.StateQueued)]--
		rep.States[string(contract.StatePaused)]++
		if err := tx.PutJob(j); err != nil {
			return err
		}
	}
	return nil
}

// markPiecesRan records on each finished fan-out whether any of its pieces
// ever started. v7 keeps that answer on a finished parent's row, so its
// release status reads no piece rows (core's Queue.ran).
func markPiecesRan(tx *store.Tx) error {
	jobs := map[string]*store.Job{}
	if err := tx.Jobs("", nil, func(j *store.Job) error { jobs[j.ID] = j; return nil }); err != nil {
		return err
	}
	for _, id := range slices.Sorted(maps.Keys(jobs)) {
		p := jobs[id]
		if !p.State.Terminal() || !slices.ContainsFunc(p.Children, func(c string) bool { return jobs[c] != nil && jobs[c].Attempt > 0 }) {
			continue
		}
		p.PiecesRan = true
		if err := tx.PutJob(p); err != nil {
			return err
		}
	}
	return nil
}

// notifyRecord is one entry of the completion delivery setting.
type notifyRecord struct {
	Delivered bool `json:"delivered"`
}

func importLine(tx *store.Tx, rep *Report, l line, now time.Time, st *state) error {
	see := func(refs ...contract.FileRef) { st.see(rep, refs...) }
	switch l.Kind {
	case "header":
		rep.Release, rep.Snapshot = l.Release, l.SnapshotAt
	case "policy":
		return tx.Put(store.Policies, "policy", store.PolicyDoc{Revision: l.Revision, YAML: l.YAML})
	case "machine":
		// r6.77 kept the role on the queue; v7 reads it from the inventory
		// (the installed role) until the machine's v7 worker reports.
		m := &store.Machine{ID: l.ID, Inventory: l.Inventory, Role: l.Role, DevicesOff: l.DevicesOff, FirstSeen: now}
		m.Inventory.Role = l.Role
		// An interactive host lends only its measured slice, which r6.77
		// requires and the installer carries into the machine's worker.
		if l.Role == "interactive" {
			if l.Slice == nil || l.Slice.MemoryBytes <= 0 || l.Slice.CPUCores <= 0 {
				return fmt.Errorf("interactive machine %s carries no CPU and RAM allowance", l.ID)
			}
			m.Inventory.SliceGB, m.Inventory.SliceCores = float64(l.Slice.MemoryBytes)/(1<<30), float64(l.Slice.CPUCores)
		}
		if l.Maintenance != nil {
			m.Off, m.ExpectedReturn = l.Maintenance.Reason, l.Maintenance.ExpectedReturn
		}
		return tx.PutMachine(m)
	case "extension":
		// The extension carries its own digest. The line's "digest" is
		// r6.77's registry key (name@version), never the identity.
		if l.Extension == nil || l.Extension.Digest == "" {
			return errors.New("no extension or extension digest")
		}
		e := *l.Extension
		files := extensionFiles(e)
		see(files...)
		hold(rep, Holder{Use: UseExtension}, files...)
		st.extFiles[e.Digest] = files
		if err := tx.SeeFiles(now, files...); err != nil {
			return err
		}
		return tx.Put(store.Extensions, e.Digest, e)
	case "parity":
		if l.Approval == nil {
			return errors.New("no approval")
		}
		p := *l.Approval
		return tx.Put(store.Parity, p.Project+"\x00"+p.Work+"\x00"+p.Kind, p)
	case "receiver":
		return tx.Put(store.Receivers, l.Project+"/"+l.Name, contract.Receiver{URL: l.URL})
	case "setting":
		return tx.Put(store.Settings, l.Key, l.Value)
	case "submission":
		return tx.PutSubmission(&store.Submission{Project: l.Project, Key: l.Key, Job: l.Job, CancelledAt: l.CancelledAt})
	case "observation":
		if l.Observation == nil {
			return errors.New("no observation")
		}
		return tx.Observe(*l.Observation)
	case "file":
		ref := contract.FileRef{SHA256: l.SHA256, SizeBytes: l.SizeBytes}
		see(ref)
		hold(rep, Holder{Use: UseUpload}, ref)
		return tx.SeeFiles(l.UploadedAt, ref)
	case "job":
		j, err := importJob(rep, l, now)
		if err != nil {
			return err
		}
		pieces, err := undispatched(j, l.FanOutNext, now)
		if err != nil {
			return err
		}
		if d := l.Dependency; d != nil && len(d.Inputs) > 0 && !j.State.Terminal() {
			st.nasBound[j.ID] = slices.Sorted(maps.Keys(d.Inputs))
		}
		for _, c := range pieces {
			if err := tx.PutJob(c); err != nil {
				return err
			}
			st.bound(c, j)
			rep.States[string(c.State)]++
		}
		if l.Delivered {
			st.delivered[j.ID] = notifyRecord{Delivered: true}
		}
		if len(l.Pieces) > 1 {
			if j.Parent == "" {
				return fmt.Errorf("grouped child %s has no batch_parent", j.ID)
			}
			st.grouped[j.ID] = l.Pieces
		}
		// Every file a record names; what each unfinished job needs is
		// walked once every job is in (needs).
		inputs, checkpoint := jobFiles(j)
		var kept []contract.FileRef
		for _, files := range l.Kept {
			kept = append(kept, refs(files)...)
		}
		h := Holder{Job: j.ID, Production: j.Spec.Class == "production", Unfinished: !j.State.Terminal()}
		for _, u := range []struct {
			use   string
			files []contract.FileRef
		}{{UseInput, inputs}, {UseCheckpoint, checkpoint}, {UseOutput, refs(j.Outputs)}, {UseKept, kept}} {
			h.Use = u.use
			hold(rep, h, u.files...)
		}
		held := slices.Concat(inputs, refs(j.Outputs), checkpoint, kept)
		see(held...)
		at := j.Queued
		if j.FinishedAt != nil {
			at = *j.FinishedAt
		}
		if err := tx.SeeFiles(at, held...); err != nil {
			return err
		}
		for n, files := range l.Kept {
			var attempt int
			fmt.Sscan(n, &attempt)
			a := &store.Attempt{Ref: contract.AttemptRef{Job: j.ID, Attempt: attempt}, Kept: files, Released: true, EndedAt: j.FinishedAt}
			if err := tx.PutAttempt(a); err != nil {
				return err
			}
		}
		if j.Spec.SubmissionKey != "" {
			if old, err := tx.Submission(j.Spec.Project, j.Spec.SubmissionKey); err != nil {
				return err
			} else if old == nil || old.Job == "" || old.Job == j.ID {
				s := &store.Submission{Project: j.Spec.Project, Key: j.Spec.SubmissionKey, Job: j.ID, Fingerprint: j.Fingerprint, Legacy: l.SubmissionFP}
				if old != nil {
					s.CancelledAt = old.CancelledAt
				}
				if err := tx.PutSubmission(s); err != nil {
					return err
				}
			}
		}
		rep.States[string(j.State)]++
		return tx.PutJob(j)
	default:
		return fmt.Errorf("unknown kind %q", l.Kind)
	}
	return nil
}

// importJob turns a dump job into a v7 job. Running and stopping jobs
// become queued with their accepted checkpoint; the quiesce interval counts
// as a pause, so it never counts against a production start window.
func importJob(rep *Report, l line, now time.Time) (*store.Job, error) {
	var s contract.Spec
	if err := json.Unmarshal(l.Spec, &s); err != nil {
		return nil, err
	}
	s.FoldDiagnostics()
	if s.SubmissionKey == "" {
		s.SubmissionKey = l.SubmissionKey
	}
	if s.Class == "" {
		s.Class = s.Priority
	}
	if s.Class == "" {
		s.Class = "experiment"
	}
	if s.Priority == "" && (s.Class == "production" || s.Class == "deadline" || s.Class == "experiment") {
		s.Priority = s.Class
	}
	j := &store.Job{
		ID: l.ID, Spec: s, State: l.State, Revision: 1, Queued: l.Queued, WaitingSince: l.Queued, Notify: l.Notify,
		Attempt: l.Attempt, Starts: l.Starts, Losses: l.Losses, InfraRetries: l.InfraRetries, Preemptions: l.Preemptions,
		Pause: l.Pause, PauseRevision: l.PauseRevision, FinishedAt: l.FinishedAt, CancelledAt: l.CancelledAt,
		ExitCode: l.ExitCode, Cause: l.Cause, Reason: l.Reason, Diagnostic: l.Diagnostic, Outputs: l.Outputs,
		Parent: l.Parent, Piece: l.Piece, Children: l.Children, StartBy: l.StartBy,
	}
	if d := l.Dependency; d != nil {
		dep := d.DependencyState
		j.Dependency = &dep
	}
	j.Fingerprint = store.Fingerprint(s)
	if c := l.Checkpoint; c != nil {
		j.Checkpoint = &store.Checkpoint{Generation: c.Generation, Files: c.Files, Marker: c.Marker, Target: c.Target,
			SaveSeconds: c.SaveSeconds, Attempt: c.Attempt, Machine: c.Machine, At: rep.Snapshot}
	}
	switch j.State {
	case contract.StateRunning, contract.StateStopping:
		j.State, j.WaitingSince = contract.StateQueued, now
		rep.Requeued = append(rep.Requeued, j.ID)
	case contract.StatePaused:
		// The pause counts from the snapshot: a production job's start_by
		// is the window r6.77's resume would start then, and v7's resume
		// moves it by the time paused.
		j.PausedAt = &rep.Snapshot
	case contract.StateQueued, contract.StateSucceeded, contract.StateFailed, contract.StateCancelled:
	default:
		return nil, fmt.Errorf("job %s has state %q", j.ID, j.State)
	}
	if j.State == contract.StateCancelled && j.CancelledAt == nil {
		j.CancelledAt = j.FinishedAt
	}
	// Only a window r6.77 generated (a relative one) moves by the cutover:
	// the export keeps a caller's absolute start_by in the spec, and it
	// always binds.
	if j.StartBy != nil && s.StartBy == nil && j.State == contract.StateQueued && j.Starts == 0 && !rep.Snapshot.IsZero() && now.After(rep.Snapshot) {
		j.StartBy = tptr(j.StartBy.Add(now.Sub(rep.Snapshot)))
	}
	if !j.State.Terminal() {
		if why := retired(s, l.NASDelivery, l.CheckpointFmt); why != "" {
			rep.Retired = append(rep.Retired, RetiredJob{ID: j.ID, Why: why})
			if strings.HasPrefix(why, "checkpoint format") {
				// Its save is on the NAS in r6.77's format: it restarts from
				// scratch, resumable in the current layout with no policy.
				j.Spec.CheckpointPolicy, j.Checkpoint = "", nil
			}
		}
	}
	return j, nil
}

// undispatched creates the pieces r6.77 had not dispatched yet. r6.77
// materializes an extension piece only when it is assigned, advancing its
// cursor; v7 creates every piece as a child when the job is submitted and
// settles the parent once its children settle. Without them the parent
// would settle on the dispatched pieces alone. Each new piece is derived the
// way v7's submit derives one and follows its parent's pause, cancellation
// and start window.
func undispatched(p *store.Job, next *int, now time.Time) ([]*store.Job, error) {
	f := p.Spec.FanOut
	if f == nil || p.State.Terminal() {
		return nil, nil
	}
	if next == nil || *next < 0 || *next > len(f.Pieces) {
		return nil, fmt.Errorf("fan-out job %s has no valid fan_out_next", p.ID)
	}
	var out []*store.Job
	for _, piece := range f.Pieces[*next:] {
		child := newPiece(p, piece, newID(), now)
		p.Children = append(p.Children, child.ID)
		out = append(out, child)
	}
	return out, nil
}

// newPiece is a fresh unstarted piece of parent p, derived the way v7's
// submit derives one, following its parent's pause, cancellation and start
// window.
func newPiece(p *store.Job, piece contract.FanOutPiece, id string, now time.Time) *store.Job {
	c := p.Spec
	c.FanOut, c.SubmissionKey, c.AuthoringOrigin = nil, "", "fan_out_child"
	if c.ExtensionDigest != "" {
		c.Args = append(slices.Clone(p.Spec.Args), piece.Args...)
	} else {
		c.Run.Command = append(slices.Clone(p.Spec.Run.Command), piece.Args...)
	}
	c.Files = pieceFiles(p.Spec.Files, piece.Key)
	child := &store.Job{ID: id, Spec: c, State: p.State, Revision: 1, Queued: now, WaitingSince: now,
		Parent: p.ID, Piece: piece.Key, StartBy: p.StartBy, PausedAt: p.PausedAt, CancelledAt: p.CancelledAt}
	if d := p.Dependency; d != nil {
		dep := *d
		child.Dependency = &dep
	}
	child.Pause = store.PieceHold(p)
	return child
}

// ungroup gives each piece of a grouped child its own v7 child. A release
// before r6.77 ran several pieces in one child, and r6.77 settles every one
// of their keys on that child's result. v7 has one child per piece and
// settles the parent on each child's piece key, so the child keeps its ID
// for its first piece and each further piece becomes a child beside it, in
// the parent's child order:
//
//   - a finished grouped child's pieces all finish as it did, with its
//     outputs, which is the result r6.77 gave each key;
//   - an unfinished one cannot run as a group in v7, so its pieces start
//     afresh, derived from the parent like any undispatched piece; its saved
//     progress belonged to the group and is dropped, as for a retired format.
func ungroup(tx *store.Tx, rep *Report, st *state, id string, pieces []contract.FanOutPiece, now time.Time) error {
	j, err := tx.Job(id)
	if err != nil {
		return err
	}
	p, err := tx.Job(j.Parent)
	if err != nil {
		return err
	}
	if p == nil {
		return fmt.Errorf("its parent %s is not in the dump", j.Parent)
	}
	at := slices.Index(p.Children, id)
	if at < 0 {
		return fmt.Errorf("its parent %s does not list it", p.ID)
	}
	var made []*store.Job
	for i, piece := range pieces {
		cid := id
		if i > 0 {
			cid = newID()
		}
		var c *store.Job
		if j.State.Terminal() {
			cp := *j
			cp.ID, cp.Piece = cid, piece.Key
			c = &cp
		} else {
			c = newPiece(p, piece, cid, now)
			st.bound(c, p)
			c.State, c.Pause, c.PausedAt, c.PauseRevision = j.State, j.Pause, j.PausedAt, j.PauseRevision
			c.Queued, c.WaitingSince = j.Queued, j.WaitingSince
			if i == 0 {
				rep.Retired = append(rep.Retired, RetiredJob{ID: id, Why: fmt.Sprintf("grouped batch of %d pieces: each restarts as its own piece", len(pieces))})
			}
		}
		if i > 0 {
			rep.States[string(c.State)]++
		}
		made = append(made, c)
	}
	ids := make([]string, len(made))
	for i, c := range made {
		ids[i] = c.ID
		if err := tx.PutJob(c); err != nil {
			return err
		}
	}
	p.Children = slices.Insert(slices.Delete(p.Children, at, at+1), at, ids...)
	return tx.PutJob(p)
}

// pieceFiles is a piece's inputs: the common ones and its own stored files,
// renamed to their destinations (core's piece layout).
func pieceFiles(files contract.FileManifest, key string) contract.FileManifest {
	const prefix = ".myce-pieces/"
	out := contract.FileManifest{}
	for name, ref := range files {
		if rest, ok := strings.CutPrefix(name, prefix+key+"/"); ok {
			out[rest] = ref
		} else if !strings.HasPrefix(name, prefix) {
			out[name] = ref
		}
	}
	return out
}

func newID() string {
	var b [8]byte
	rand.Read(b[:])
	return hex.EncodeToString(b[:])
}

// retired names the r6.77 format a job uses that v7 does not run (MY-73).
func retired(s contract.Spec, nasDelivery bool, checkpointFormat string) string {
	switch {
	case s.CheckpointPolicy == "nas" || s.CheckpointPolicy == "local_first":
		return "checkpoint format " + s.CheckpointPolicy
	case checkpointFormat == "nas":
		return "checkpoint format nas"
	case len(s.Inputs) > 0:
		return "NAS-path inputs"
	case nasDelivery:
		return "NAS result delivery"
	}
	for name, in := range s.SharedInputs {
		if in.NAS != "" && in.SHA256 == "" && len(in.Manifest) == 0 {
			return "shared input " + name + " has no digest"
		}
	}
	return ""
}

// Seal writes the evidence install requires before it replaces an r6.77
// queue (contract.ImportMarker): that Import committed into db, CopyBlobs
// then copied and verified every file the import holds into the store beside
// it, and the caller's checks accepted the import. It names db's exact bytes
// and every copied file, so a database changed or replaced afterwards, or a
// copied file removed, no longer passes. Without both steps there is nothing
// to seal; the caller seals only an import it accepted. It never seals an
// unfinished production job that needs a missing file or job (Stranded).
func Seal(rep Report, db string) error {
	if !rep.imported || !rep.copied {
		return errors.New("cutover: seal needs a finished import and file copy")
	}
	sum, size, err := Digest(db)
	if err != nil {
		return err
	}
	if s := rep.Stranded(); len(s) > 0 {
		return fmt.Errorf("cutover: unfinished production jobs need files or jobs the export lacks: %s", strings.Join(s, " "))
	}
	missing := map[contract.FileRef]bool{}
	for _, f := range rep.Missing {
		missing[f.FileRef] = true
	}
	files := slices.DeleteFunc(slices.Clone(rep.Files), func(f contract.FileRef) bool { return missing[f] })
	slices.SortFunc(files, func(a, b contract.FileRef) int { return compare(a.SHA256, b.SHA256) })
	files = slices.Compact(files)
	e := contract.ImportEvidence{Release: rep.Release, Snapshot: rep.Snapshot, DBSHA256: sum, DBSize: size, Files: files, Missing: len(rep.Missing)}
	data, err := json.MarshalIndent(e, "", "  ")
	if err != nil {
		return err
	}
	return writeSynced(contract.ImportMarker(db), data)
}

// Digest is a file's SHA-256 and size.
func Digest(path string) (string, int64, error) {
	f, err := os.Open(path)
	if err != nil {
		return "", 0, err
	}
	defer f.Close()
	h := sha256.New()
	n, err := io.Copy(h, f)
	return hex.EncodeToString(h.Sum(nil)), n, err
}

// writeSynced writes data to path atomically and durably.
func writeSynced(path string, data []byte) error {
	tmp := path + ".tmp"
	f, err := os.OpenFile(tmp, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o600)
	if err != nil {
		return err
	}
	_, err = f.Write(data)
	if err == nil {
		err = f.Sync()
	}
	if err = errors.Join(err, f.Close()); err != nil {
		os.Remove(tmp)
		return err
	}
	return os.Rename(tmp, path)
}

// CopyBlobs hard-links (same volume) or copies every file the import holds
// from r6.77's store root into v7's, verifying each digest, and reports the
// ones the old store lacks. r6.77 keeps blobs/SHA256; v7 keeps
// blobs/AB/SHA256. Nothing is removed from the old root.
func CopyBlobs(rep *Report, from, to string) error {
	rep.Missing, rep.copied = nil, false
	for _, ref := range rep.Files {
		src := filepath.Join(from, "blobs", ref.SHA256)
		dst := filepath.Join(to, "blobs", ref.SHA256[:2], ref.SHA256)
		if _, err := os.Stat(src); errors.Is(err, os.ErrNotExist) {
			rep.Missing = append(rep.Missing, MissingFile{ref, rep.holders[ref.SHA256]})
			continue
		}
		if err := os.MkdirAll(filepath.Dir(dst), 0o755); err != nil {
			return err
		}
		if _, err := os.Stat(dst); errors.Is(err, os.ErrNotExist) {
			err := os.Link(src, dst)
			if errors.Is(err, syscall.EXDEV) {
				err = copyFile(src, dst) // another volume: copy
			}
			if err != nil {
				return err
			}
		}
		if err := verify(dst, ref); err != nil {
			return err
		}
	}
	rep.copied = true
	return nil
}

func copyFile(src, dst string) error {
	in, err := os.Open(src)
	if err != nil {
		return err
	}
	defer in.Close()
	tmp := dst + ".tmp"
	out, err := os.Create(tmp)
	if err != nil {
		return err
	}
	if _, err := io.Copy(out, in); err != nil {
		out.Close()
		return err
	}
	if err := out.Close(); err != nil {
		return err
	}
	return os.Rename(tmp, dst)
}

func verify(path string, ref contract.FileRef) error {
	sum, n, err := Digest(path)
	if err != nil {
		return err
	}
	if n != ref.SizeBytes || sum != ref.SHA256 {
		return fmt.Errorf("cutover: blob %s does not match its digest", ref.SHA256)
	}
	return nil
}

// extensionFiles is every file an extension holds, as core holds them.
func extensionFiles(e contract.Extension) []contract.FileRef {
	out := refs(e.Assets)
	if e.FilesRef != nil {
		out = append(out, *e.FilesRef)
	}
	for _, v := range e.Variants {
		for _, r := range v.Environments {
			out = append(out, refs(r.Assets)...)
			if r.FilesRef != nil {
				out = append(out, *r.FilesRef)
			}
		}
	}
	return out
}

func refs(m contract.FileManifest) []contract.FileRef {
	out := make([]contract.FileRef, 0, len(m))
	for _, r := range m {
		out = append(out, r)
	}
	return out
}

func tptr(t time.Time) *time.Time { return &t }

func compare(a, b string) int {
	switch {
	case a < b:
		return -1
	case a > b:
		return 1
	}
	return 0
}

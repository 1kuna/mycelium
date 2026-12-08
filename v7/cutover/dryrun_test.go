package cutover_test

// The import dry run against a real private backup (docs/v7/spec.md §6.1,
// §6.2 step 1). It runs only when MYCE_V7_DRYRUN_DIR names a private 0700
// directory holding r6.77's export (dump.jsonl, export-summary.json), the
// r6.77 store listing (blobs.txt, "<sha256> <size>" per line) and,
// optionally, bodies.jsonl from bodies_overlay.go.txt: consumer bodies
// rebuilt so that r6.77's own fingerprint matches the one it stored. It
// writes dryrun.json there; the
// report holds job IDs and stays private.
//
//	MYCE_V7_DRYRUN_DIR=<dir> MYCE_V7_DRYRUN_AT=<snapshot UTC> \
//	  go test ./v7/cutover -run '^TestDryRun$' -count=1 -v

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"mycelium/v7/api"
	"mycelium/v7/contract"
	"mycelium/v7/core"
	"mycelium/v7/cutover"
	"mycelium/v7/dev"
	"mycelium/v7/files"
)

var refusalDetail = regexp.MustCompile(`^[a-z_]+: `)

type dryLine struct {
	Kind       string                `json:"kind"`
	ID         string                `json:"id"`
	State      string                `json:"state"`
	Project    string                `json:"project"`
	Key        string                `json:"key"`
	Digest     string                `json:"digest"`
	Spec       json.RawMessage       `json:"spec"`
	Outputs    contract.FileManifest `json:"output_refs"`
	Dependency *struct {
		Files contract.FileManifest `json:"files"`
	} `json:"dependency"`
	Checkpoint *struct {
		Files  contract.FileManifest `json:"files"`
		Marker contract.FileRef      `json:"marker"`
	} `json:"accepted_checkpoint"`
	Extension       *contract.Extension              `json:"extension"`
	CheckpointFmt   string                           `json:"checkpoint_format"`
	SubmissionFP    string                           `json:"submission_fingerprint"`
	CancelledAtLine *time.Time                       `json:"cancelled_at"`
	FinishedAt      *time.Time                       `json:"finished_at"`
	Kept            map[string]contract.FileManifest `json:"kept"`
}

type recordingBlobs struct {
	contract.Blobs
	removed []contract.FileRef
}

func (r *recordingBlobs) Remove(_ context.Context, ref contract.FileRef) error {
	r.removed = append(r.removed, ref)
	return nil
}

func TestDryRun(t *testing.T) {
	dir := os.Getenv("MYCE_V7_DRYRUN_DIR")
	if dir == "" {
		t.Skip("MYCE_V7_DRYRUN_DIR is not set")
	}
	at, err := time.Parse(time.RFC3339, os.Getenv("MYCE_V7_DRYRUN_AT"))
	if err != nil {
		t.Fatal("MYCE_V7_DRYRUN_AT (RFC 3339 UTC) is required")
	}
	ctx := t.Context()
	out := map[string]any{}
	fail := func(format string, args ...any) { t.Errorf(format, args...) }

	// The r6.77 store listing stands in for the store: v7's store gets
	// size-matched sparse files, so stat and retention see what is there.
	listed := map[string]int64{}
	if f, err := os.Open(filepath.Join(dir, "blobs.txt")); err == nil {
		s := bufio.NewScanner(f)
		for s.Scan() {
			if fields := strings.Fields(s.Text()); len(fields) == 2 {
				if size, err := strconv.ParseInt(fields[1], 10, 64); err == nil {
					listed[fields[0]] = size
				}
			}
		}
		f.Close()
	}

	// 1. Import.
	root := filepath.Join(dir, "v7")
	if err := os.MkdirAll(root, 0o700); err != nil {
		t.Fatal(err)
	}
	clock := contract.NewFakeClock(at.Add(time.Minute))
	rep, err := cutover.Import(filepath.Join(dir, "dump.jsonl"), filepath.Join(root, "queue.db"), clock)
	if err != nil {
		t.Fatalf("import: %v", err)
	}
	var missing []contract.FileRef
	for _, ref := range rep.Files {
		size, ok := listed[ref.SHA256]
		if !ok {
			missing = append(missing, ref)
			continue
		}
		if size != ref.SizeBytes {
			fail("blob %s listed at %d bytes, referenced at %d", ref.SHA256, size, ref.SizeBytes)
		}
		p := filepath.Join(root, "blobs", ref.SHA256[:2], ref.SHA256)
		os.MkdirAll(filepath.Dir(p), 0o700)
		f, err := os.Create(p)
		if err != nil {
			t.Fatal(err)
		}
		f.Truncate(size)
		f.Close()
	}
	out["import"] = map[string]any{"kinds": rep.Kinds, "states": rep.States, "requeued": rep.Requeued, "retired": rep.Retired,
		"files_held": len(rep.Files), "files_missing_from_store": missing}

	// Counts against r6.77's own summary.
	var summary struct {
		Exported     map[string]int `json:"exported"`
		Submissions  map[string]int `json:"submissions"`
		Machines     int            `json:"machines"`
		Extensions   int            `json:"extensions"`
		Parity       int            `json:"parity"`
		Receivers    int            `json:"receivers"`
		Observations int            `json:"observations"`
		UploadIndex  int            `json:"upload_index"`
	}
	raw, err := os.ReadFile(filepath.Join(dir, "export-summary.json"))
	if err != nil || json.Unmarshal(raw, &summary) != nil {
		t.Fatal("export-summary.json unreadable")
	}
	exported := 0
	for _, n := range summary.Exported {
		exported += n
	}
	counts := map[string][2]int{
		"jobs": {exported, rep.Kinds["job"]}, "machines": {summary.Machines, rep.Kinds["machine"]},
		"extensions": {summary.Extensions, rep.Kinds["extension"]}, "parity": {summary.Parity, rep.Kinds["parity"]},
		"receivers": {summary.Receivers, rep.Kinds["receiver"]}, "observations": {summary.Observations, rep.Kinds["observation"]},
		"upload_index":  {summary.UploadIndex, rep.Kinds["file"]},
		"reserved_keys": {summary.Submissions["reserved"] + summary.Submissions["bound_cancelled_first"], rep.Kinds["submission"]},
	}
	for state, n := range summary.Exported {
		v7state := state
		if state == "running" || state == "stopping" {
			v7state = "queued"
		}
		c := counts["state "+v7state]
		c[0] += n
		c[1] = rep.States[v7state]
		counts["state "+v7state] = c
	}

	// 2. The queue, assembled as `myce queue` assembles it.
	node, err := dev.NewQueue(dev.QueueConfig{DB: filepath.Join(root, "queue.db"), Clock: clock, Retention: core.DefaultFileRetention})
	if err != nil {
		t.Fatalf("open the imported queue: %v", err)
	}
	defer node.Close()
	v, err := node.Queue.View(ctx)
	if err != nil {
		t.Fatal(err)
	}
	byState := map[string]int{}
	jobs := map[string]contract.Job{}
	for _, j := range v.Jobs {
		byState[string(j.State)]++
		jobs[j.ID] = j
	}
	// The view lists finished jobs inside the retention; older fan-out
	// members exported with their family stay in the database only.
	inWindow := 0
	for _, l := range readDump(t, filepath.Join(dir, "dump.jsonl")) {
		if l.Kind == "job" && (l.FinishedAt == nil || clock.Now().Sub(*l.FinishedAt) < core.DefaultFileRetention) {
			inWindow++
		}
	}
	counts["jobs inside the window (queue view)"] = [2]int{inWindow, len(v.Jobs)}
	countsMatch := true
	for name, c := range counts {
		if c[0] != c[1] {
			countsMatch = false
			fail("count %s: r6.77 %d, v7 %d", name, c[0], c[1])
		}
	}
	out["counts"], out["counts_match"], out["view_states"] = counts, countsMatch, byState

	// Every waiting job has one valid reason once the queue has planned.
	if err := node.Queue.Tick(ctx); err != nil {
		t.Fatal(err)
	}
	unreasoned := waitingWithoutReason(t, node)
	out["waiting_without_valid_reason"] = unreasoned
	if len(unreasoned) > 0 {
		fail("%d waiting jobs have no valid reason", len(unreasoned))
	}
	// Every unfinished job must compile under v7: a refusal ("code:
	// message" in the detail) means the dump lost something the job needs,
	// as r6.77's frozen lock files once were.
	vv, err := node.Queue.View(ctx)
	if err != nil {
		t.Fatal(err)
	}
	var refused []string
	for _, j := range vv.Jobs {
		if h := j.Hold; h != nil && h.Kind == contract.ReasonCantRunAnywhere && refusalDetail.MatchString(h.Detail) {
			refused = append(refused, j.ID+" "+h.Detail)
		}
	}
	out["refused_by_v7"] = refused
	if len(refused) > 0 {
		fail("%d imported unfinished jobs are refused by v7's variant compiler", len(refused))
	}

	// 3. Retired formats restart from scratch in the current layout.
	var retired []map[string]any
	for _, r := range rep.Retired {
		j := jobs[r.ID]
		ok := !j.State.Terminal() && j.ResumeFiles == nil && j.Spec.CheckpointPolicy == ""
		retired = append(retired, map[string]any{"id": r.ID, "why": r.Why, "state": j.State, "clean": ok})
		if !ok {
			fail("retired job %s did not reset: %+v", r.ID, j.ResumeFiles)
		}
	}
	out["retired"] = retired

	// 4. Retention: what the first sweep, and later ones, would delete,
	// against every file an unfinished job needs (from the dump itself).
	lines := readDump(t, filepath.Join(dir, "dump.jsonl"))
	needed := neededFiles(lines)
	// A finished job's files stay fetchable for the retention after it
	// finished: digest -> the latest finish among the jobs naming it.
	finished := map[string]time.Time{}
	for _, l := range lines {
		if l.Kind != "job" || l.FinishedAt == nil || (l.State != "succeeded" && l.State != "failed" && l.State != "cancelled") {
			continue
		}
		var spec contract.Spec
		json.Unmarshal(l.Spec, &spec)
		ms := []contract.FileManifest{spec.Files, l.Outputs}
		for _, k := range l.Kept {
			ms = append(ms, k)
		}
		for _, m := range ms {
			for _, r := range m {
				if l.FinishedAt.After(finished[r.SHA256]) {
					finished[r.SHA256] = *l.FinishedAt
				}
			}
		}
	}
	sweeps := map[string]any{}
	for _, after := range []time.Duration{0, time.Hour, 24 * time.Hour, 71 * time.Hour, 73 * time.Hour, 7 * 24 * time.Hour} {
		clock.Advance(at.Add(time.Minute + after).Sub(clock.Now()))
		rec := &recordingBlobs{Blobs: node.Blobs}
		if err := files.Sweep(ctx, node.Queue, rec, core.DefaultFileRetention, clock); err != nil {
			t.Fatalf("sweep at +%s: %v", after, err)
		}
		var bad, early []string
		for _, ref := range rec.removed {
			if who := needed[ref.SHA256]; len(who) > 0 {
				bad = append(bad, ref.SHA256+" needed by "+strings.Join(who, ","))
			}
			if f, ok := finished[ref.SHA256]; ok && clock.Now().Sub(f) < core.DefaultFileRetention {
				early = append(early, ref.SHA256)
			}
		}
		if len(early) > 0 {
			fail("sweep at +%s condemns %d files of jobs finished inside the retention", after, len(early))
		}
		sweeps["+"+after.String()] = map[string]any{"condemned": len(rec.removed), "needed_by_unfinished": bad, "inside_retention": early}
		if len(bad) > 0 {
			fail("sweep at +%s condemns %d files unfinished jobs need", after, len(bad))
		}
		// The recorder kept the bytes; the queue already forgot them, so
		// later sweeps only see newly expired files.
	}
	out["sweeps"] = sweeps
	out["needed_files"] = len(needed)

	// 5. Resends, over HTTP as consumers send them, at import time again.
	node.Close()
	clock2 := contract.NewFakeClock(at.Add(2 * time.Minute))
	root2 := filepath.Join(dir, "v7-resend")
	os.MkdirAll(root2, 0o700)
	if _, err := cutover.Import(filepath.Join(dir, "dump.jsonl"), filepath.Join(root2, "queue.db"), clock2); err != nil {
		t.Fatal(err)
	}
	for _, ref := range rep.Files {
		if size, ok := listed[ref.SHA256]; ok {
			p := filepath.Join(root2, "blobs", ref.SHA256[:2], ref.SHA256)
			os.MkdirAll(filepath.Dir(p), 0o700)
			f, _ := os.Create(p)
			f.Truncate(size)
			f.Close()
		}
	}
	node2, err := dev.NewQueue(dev.QueueConfig{DB: filepath.Join(root2, "queue.db"), Clock: clock2, Retention: core.DefaultFileRetention})
	if err != nil {
		t.Fatal(err)
	}
	defer node2.Close()
	const token = "dry-run"
	srv := httptest.NewServer(node2.HandlerWith(api.Options{Token: token}))
	defer srv.Close()
	post := func(body []byte) (int, contract.Job, string) {
		req, _ := http.NewRequestWithContext(ctx, http.MethodPost, srv.URL+"/api/jobs", bytes.NewReader(body))
		req.Header.Set("Authorization", "Bearer "+token)
		req.Header.Set("Content-Type", "application/json")
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		var buf bytes.Buffer
		buf.ReadFrom(resp.Body)
		var j contract.Job
		json.Unmarshal(buf.Bytes(), &j)
		var e struct {
			Code string `json:"code"`
		}
		json.Unmarshal(buf.Bytes(), &e)
		return resp.StatusCode, j, e.Code
	}
	type outcome struct {
		ID, Got, Code string
		Status        int
	}
	tally := func(name string, results []outcome) {
		byStatus := map[string]int{}
		var wrong []outcome
		for _, r := range results {
			k := http.StatusText(r.Status)
			if r.Code != "" {
				k += " " + r.Code
			}
			byStatus[k]++
			if r.Status != 200 || r.Got != r.ID {
				wrong = append(wrong, r)
			}
		}
		out[name] = map[string]any{"sent": len(results), "by_status": byStatus, "not_the_imported_job": wrong}
	}

	// 5a. Rebuilt consumer bodies (r6.77's fingerprint verified each one).
	var rebuilt []outcome
	conflicts := 0
	if f, err := os.Open(filepath.Join(dir, "bodies.jsonl")); err == nil {
		s := bufio.NewScanner(f)
		s.Buffer(make([]byte, 1<<20), 64<<20)
		for s.Scan() {
			var b struct {
				ID        string          `json:"id"`
				Extension bool            `json:"extension"`
				Body      json.RawMessage `json:"body"`
			}
			if json.Unmarshal(s.Bytes(), &b) != nil || len(b.Body) == 0 {
				continue
			}
			status, j, code := post(b.Body)
			rebuilt = append(rebuilt, outcome{ID: b.ID, Got: j.ID, Status: status, Code: code})
			if status == http.StatusConflict {
				conflicts++
			}
		}
		f.Close()
	}
	tally("resend_rebuilt_bodies", rebuilt)
	out["resend_409s"] = conflicts
	if conflicts > 0 {
		fail("%d rebuilt consumer bodies got 409", conflicts)
	}

	// 5b. Keys cancelled before submission bind to a cancelled job.
	var reserved []outcome
	for _, l := range lines {
		if l.Kind != "submission" || l.CancelledAtLine == nil {
			continue
		}
		body, _ := json.Marshal(map[string]any{"name": "resend", "project": l.Project, "submission_key": l.Key, "run": map[string]any{"command": []string{"true"}}})
		status, j, code := post(body)
		got := ""
		if j.State == contract.StateCancelled {
			got = "cancelled"
		}
		reserved = append(reserved, outcome{ID: "cancelled", Got: got, Status: status, Code: code})
	}
	tally("resend_reserved_keys", reserved)

	// 5c. The stored (resolved) spec of every keyed job. No consumer sends
	// this; r6.77 answers it 409 whenever its stored fingerprint differs.
	var stored []outcome
	for _, l := range lines {
		if l.Kind != "job" || l.SubmissionFP == "" {
			continue
		}
		var s map[string]any
		json.Unmarshal(l.Spec, &s)
		delete(s, "diagnostics")
		delete(s, "portable")
		body, _ := json.Marshal(s)
		status, j, code := post(body)
		stored = append(stored, outcome{ID: l.ID, Got: j.ID, Status: status, Code: code})
	}
	tally("resend_stored_specs", stored)

	data, _ := json.MarshalIndent(out, "", " ")
	if err := os.WriteFile(filepath.Join(dir, "dryrun.json"), data, 0o600); err != nil {
		t.Fatal(err)
	}
	t.Logf("counts match: %v; rebuilt resends %d (409s %d); reserved %d; retired %d", countsMatch, len(rebuilt), conflicts, len(reserved), len(retired))
}

func waitingWithoutReason(t *testing.T, node *dev.QueueNode) []string {
	v, err := node.Queue.View(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	return unreasonedIn(v)
}

// unreasonedIn lists v's waiting jobs that lack one valid reason.
func unreasonedIn(v contract.View) []string {
	var bad []string
	for _, j := range v.Jobs {
		if j.State.Terminal() || j.State == contract.StateRunning || j.State == contract.StateStopping || j.FanOut != nil {
			continue
		}
		if j.Hold == nil {
			bad = append(bad, j.ID+": no reason")
			continue
		}
		r := contract.Reason{Code: j.Hold.Kind, Owner: j.Hold.Owner, Clears: j.Hold.Clears, By: j.Hold.By, Machine: j.Hold.Scope, Next: j.Hold.Next}
		if err := r.Validate(); err != nil {
			bad = append(bad, j.ID+": "+err.Error())
		}
	}
	return bad
}

func readDump(t *testing.T, path string) []dryLine {
	f, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	var out []dryLine
	s := bufio.NewScanner(f)
	s.Buffer(make([]byte, 1<<20), 64<<20)
	for s.Scan() {
		var l dryLine
		if err := json.Unmarshal(s.Bytes(), &l); err != nil {
			t.Fatal(err)
		}
		if l.Kind == "job" {
			var spec struct {
				Project string `json:"project"`
				Key     string `json:"submission_key"`
			}
			json.Unmarshal(l.Spec, &spec)
			l.Project, l.Key = spec.Project, spec.Key
		}
		out = append(out, l)
	}
	return out
}

// neededFiles is every digest an unfinished job needs to run, read straight
// from the dump: its files, stored shared inputs, accepted checkpoint (not
// a retired one, which restarts), dependency files, its producer's outputs
// and its extension's bundles. digest -> job IDs.
func neededFiles(lines []dryLine) map[string][]string {
	byID := map[string]dryLine{}
	exts := map[string]contract.Extension{}
	for _, l := range lines {
		switch l.Kind {
		case "job":
			byID[l.ID] = l
		case "extension":
			if l.Extension != nil {
				exts[l.Extension.Digest] = *l.Extension
			}
		}
	}
	need := map[string][]string{}
	add := func(id string, refs ...contract.FileRef) {
		for _, r := range refs {
			if r.SHA256 != "" && !slices.Contains(need[r.SHA256], id) {
				need[r.SHA256] = append(need[r.SHA256], id)
			}
		}
	}
	manifest := func(m contract.FileManifest) []contract.FileRef {
		var out []contract.FileRef
		for _, r := range m {
			out = append(out, r)
		}
		return out
	}
	for _, l := range lines {
		if l.Kind != "job" || l.State == "succeeded" || l.State == "failed" || l.State == "cancelled" {
			continue
		}
		var s contract.Spec
		json.Unmarshal(l.Spec, &s)
		add(l.ID, manifest(s.Files)...)
		for _, in := range s.SharedInputs {
			if in.NAS == "" && in.SHA256 != "" {
				add(l.ID, contract.FileRef{SHA256: in.SHA256, SizeBytes: in.SizeBytes})
			}
		}
		retired := s.CheckpointPolicy == "nas" || s.CheckpointPolicy == "local_first" || l.CheckpointFmt == "nas"
		if c := l.Checkpoint; c != nil && !retired {
			add(l.ID, append(manifest(c.Files), c.Marker)...)
		}
		if d := l.Dependency; d != nil {
			add(l.ID, manifest(d.Files)...)
		}
		if s.After != nil {
			if p, ok := byID[s.After.Job]; ok {
				add(l.ID, manifest(p.Outputs)...)
			}
		}
		if e, ok := exts[s.ExtensionDigest]; ok {
			add(l.ID, manifest(e.Assets)...)
			if e.FilesRef != nil {
				add(l.ID, *e.FilesRef)
			}
			for _, v := range e.Variants {
				for _, r := range v.Environments {
					add(l.ID, manifest(r.Assets)...)
					if r.FilesRef != nil {
						add(l.ID, *r.FilesRef)
					}
				}
			}
		}
	}
	return need
}

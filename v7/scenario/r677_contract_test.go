package scenario

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"slices"
	"sort"
	"strings"
	"testing"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/contract/pinned"
)

// call is one consumer route call that may answer an error.
func (f *fleet) call(method, path string, body any) (int, []byte) {
	f.t.Helper()
	var in io.Reader
	if body != nil {
		data, err := json.Marshal(body)
		if err != nil {
			f.t.Fatal(err)
		}
		in = bytes.NewReader(data)
	}
	req, err := http.NewRequestWithContext(f.ctx, method, f.srv.URL+path, in)
	if err != nil {
		f.t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer "+f.token)
	req.Header.Set("Content-Type", "application/json")
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		f.t.Fatal(err)
	}
	defer res.Body.Close()
	data, err := io.ReadAll(res.Body)
	if err != nil {
		f.t.Fatal(err)
	}
	return res.StatusCode, data
}

// like checks a v7 reply against r6.77's published example of the same
// situation: it validates against its published schemas and preserves the
// example's fields, except for the retired project priority policy. The
// fields that say what happened (state, release, code, ...) are equal.
func like(t *testing.T, kind pinned.Kind, example string, body []byte) map[string]any {
	t.Helper()
	if err := pinned.Check(kind, body); err != nil {
		t.Errorf("%s: fails the %s schemas:\n%v\nreply: %s", example, kind, err, body)
	}
	want, err := pinned.Example(example)
	if err != nil {
		t.Fatal(err)
	}
	if kind == pinned.Job {
		// Job priority replaces the project policy with spec.job_priority in job-v2.
		delete(want, "priority_policy")
	}
	var got map[string]any
	if err := json.Unmarshal(body, &got); err != nil {
		t.Fatalf("%s: %v: %s", example, err, body)
	}
	var missing []string
	present(want, got, "", &missing)
	if missing != nil {
		t.Errorf("%s: r6.77 gave these a value, v7 doesn't: %s\nreply: %s", example, strings.Join(missing, ", "), body)
	}
	for _, k := range []string{"state", "release", "will_not_run", "code"} {
		if w, ok := want[k]; ok && fmt.Sprint(w) != fmt.Sprint(got[k]) {
			t.Errorf("%s: %s = %v, r6.77 answered %v\nreply: %s", example, k, got[k], w, body)
		}
	}
	return got
}

// present lists each path the example gives a value that got lacks.
func present(want, got map[string]any, at string, missing *[]string) {
	keys := make([]string, 0, len(want))
	for k := range want {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		w, p := want[k], at+k
		// The examples show the submitted spec; r6.77's replies projected
		// it (no run, no needs detail), as v7's do (contract.SpecOmitted).
		if w == nil || p == "spec" {
			continue
		}
		g, ok := got[k]
		if !ok || g == nil {
			*missing = append(*missing, p)
			continue
		}
		if wm, ok := w.(map[string]any); ok {
			if gm, ok := g.(map[string]any); ok {
				present(wm, gm, p+".", missing)
			}
		}
	}
}

// Every r6.77 published example reply (docs/schemas/examples), reproduced on
// v7 through the consumer routes. Examples with no v7 situation are listed
// in skipped.
func TestR677ExampleReplies(t *testing.T) {
	t.Parallel()
	seen := map[string]bool{}
	check := func(kind pinned.Kind, example string, body []byte) map[string]any {
		t.Helper()
		seen[example] = true
		return like(t, kind, example, body)
	}
	f := newFleet(t, cpuBox, twoGPU)
	cpu, gpus := f.machine("cpu-a"), f.machine("two-gpu-b")

	// A keyed job: submit while matching machines are off, queued, wait, pause, resume.
	f.node.Queue.SetHostOff(f.ctx, contract.HostOff{Machine: "cpu-a", Off: true, Reason: "hold"})
	f.node.Queue.SetHostOff(f.ctx, contract.HostOff{Machine: "two-gpu-b", Off: true, Reason: "hold"})
	s := keyed(command("hold"), "keyed-1")
	sub := check(pinned.Job, "job-queued-keyed", f.raw("POST", "/api/jobs", s))
	id := sub["id"].(string)
	check(pinned.Job, "job-queued-keyed", f.raw("GET", "/api/jobs/"+id, nil))
	var wait contract.WaitReply
	if err := json.Unmarshal(f.raw("POST", "/api/wait", contract.WaitRequest{IDs: []string{id}}), &wait); err != nil || len(wait.Jobs) != 1 || wait.Jobs[0].ID != id || wait.Jobs[0].Revision == 0 {
		t.Errorf("wait %+v %v", wait, err)
	}
	p := f.conform(pinned.Job, "pause", f.raw("POST", "/api/jobs/"+id+"/pause", contract.PauseJobRequest{Reason: "later"}))
	if p["state"] != "paused" || p["pause"] == nil {
		t.Errorf("pause reply %v", p)
	}
	r := f.conform(pinned.Job, "resume", f.raw("POST", "/api/jobs/"+id+"/resume", contract.ResumeJobRequest{IfRevision: uint64(p["pause_revision"].(float64))}))
	if r["state"] != "queued" {
		t.Errorf("resume reply %v", r)
	}
	cancelPath := "/api/jobs/" + id + "/cancel?project=" + s.Project
	check(pinned.Cancel, "cancel-queued", f.raw("POST", cancelPath, nil))
	if again, err := f.c.CancelInProject(f.ctx, id, s.Project); err != nil || !again.WillNotRun {
		t.Fatalf("repeated cancel: %+v %v", again, err)
	}
	f.node.Queue.SetHostOff(f.ctx, contract.HostOff{Machine: "cpu-a", Off: false})
	f.node.Queue.SetHostOff(f.ctx, contract.HostOff{Machine: "two-gpu-b", Off: false})

	// A job that runs, succeeds, and is released by cancel.
	run := keyed(command("work"), "run-1")
	run.Outputs = map[string]string{"out.txt": "out.txt", "empty": "empty"}
	starts := cpu.starts
	rid := f.submit(run).ID
	f.until("runs", cpu.runsAny(rid))
	f.until("start reported", func() bool { return f.job(rid).StartedAt != nil })
	check(pinned.Job, "job-running", f.raw("GET", "/api/jobs/"+rid, nil))
	if running := f.job(rid); running.State != contract.StateRunning || len(running.OutputRefs) != 0 {
		t.Fatalf("job before result acceptance: state %s, outputs %v", running.State, running.OutputRefs)
	}
	if err := cpu.exit(rid, 0, map[string]string{"out.txt": "done", "empty": ""}); err != nil {
		t.Fatal(err)
	}
	f.until("succeeds", f.is(rid, contract.StateSucceeded))
	done := check(pinned.Job, "job-succeeded", f.raw("GET", "/api/jobs/"+rid, nil))
	reply, err := f.c.Wait(f.ctx, contract.WaitRequest{IDs: []string{rid}, After: map[string]uint64{rid: f.job(rid).Revision - 1}, Seconds: 1})
	if err != nil || len(reply.Jobs) != 1 || reply.Jobs[0].State != contract.StateSucceeded {
		t.Fatalf("wait %+v %v", reply, err)
	}
	f.checkCompletedLedger(rid, cpu.id)
	again := f.submit(run)
	f.step()
	if again.ID != rid || again.State != contract.StateSucceeded || cpu.starts != starts+1 {
		t.Fatalf("repeat %s %s, starts %d (before %d)", again.ID, again.State, cpu.starts, starts)
	}
	changed := run
	changed.Run.Command = []string{"changed"}
	if _, err := f.c.Submit(f.ctx, changed, ""); code(err) != contract.CodeSubmissionConflict {
		t.Fatalf("a changed command under the same key: %v", err)
	}
	if want := (contract.ExecutionTarget{OS: "linux", Arch: "amd64", Platform: "cpu"}); again.ExecutionTarget == nil || *again.ExecutionTarget != want {
		t.Fatalf("the finished job names target %+v, want %+v", again.ExecutionTarget, want)
	}
	check(pinned.Cancel, "cancel-terminal", f.raw("POST", "/api/jobs/"+rid+"/cancel", nil))
	// Its result: the output's bytes by digest, exactly.
	out, _ := done["output_refs"].(map[string]any)["out.txt"].(map[string]any)
	if code, body := f.call("GET", "/api/files/blobs/"+fmt.Sprint(out["sha256"]), nil); code != 200 || string(body) != "done" {
		t.Errorf("result blob: %d %q", code, body)
	}
	result := f.job(rid)
	empty, ok := result.OutputRefs["empty"]
	if got, err := f.fetch(empty); !ok || err != nil || got != "" {
		t.Fatalf("empty result: ref %v, bytes %q, error %v", empty, got, err)
	}
	cpu.checkin() // advertise recovered RAM before testing another start on this worker

	// A running job cancelled: stopping until its release is proven.
	stop := keyed(command("long"), "stop-1")
	sid := f.submit(stop).ID
	f.until("runs", cpu.runsAny(sid))
	check(pinned.Cancel, "cancel-running-pending", f.raw("POST", "/api/jobs/"+sid+"/cancel", nil))
	cpu.exit(sid, 143, nil)
	f.until("released", f.is(sid, contract.StateCancelled))

	// A device job: its reply names the card it holds.
	g := gpu("train", 20)
	gid := f.submit(g).ID
	f.until("gpu job runs", gpus.runsAny(gid))
	check(pinned.Job, "job-device-selected", f.raw("GET", "/api/jobs/"+gid, nil))

	// A key cancelled before any submit: the later submit never runs.
	check(pinned.Cancel, "cancel-absent", f.raw("POST", "/api/jobs/cancel", map[string]string{"project": "proj", "submission_key": "early-1"}))
	check(pinned.Job, "job-reserved-cancelled", f.raw("POST", "/api/jobs", keyed(command("late"), "early-1")))

	// A fan-out cancelled after one piece succeeded.
	fan := keyed(command("split"), "fan-1")
	fan.Outputs = map[string]string{"r": "r"}
	fan.FanOut = &contract.FanOut{Pieces: []contract.FanOutPiece{{Key: "first"}, {Key: "second"}}}
	fid := f.submit(fan).ID
	kids := f.job(fid).FanOut.Children
	var ran string
	f.until("a piece runs", func() bool {
		for _, c := range kids {
			if cpu.runs(c) {
				ran = c
			}
		}
		return ran != ""
	})
	cpu.exit(ran, 0, map[string]string{"r": "x"})
	f.until("piece succeeds", f.is(ran, contract.StateSucceeded))
	f.raw("POST", "/api/jobs/"+fid+"/cancel", nil)
	for _, c := range kids {
		if c != ran && cpu.runs(c) {
			cpu.exit(c, 143, nil)
		}
	}
	f.until("fan-out cancelled", f.is(fid, contract.StateCancelled))
	fo := check(pinned.Job, "job-cancelled-fan-out", f.raw("GET", "/api/jobs/"+fid, nil))
	if sc, _ := fo["cancellation_scope"].(map[string]any); sc != nil {
		ps, _ := sc["pieces"].([]any)
		ms, _ := sc["members"].([]any)
		if len(ps) != 2 || len(ms) != 2 || ps[0].(map[string]any)["key"] != "first" {
			t.Errorf("cancellation_scope %v", sc)
		}
	}

	// Errors.
	errReply := func(example string, wantStatus int, method, path string, body any) {
		t.Helper()
		code, data := f.call(method, path, body)
		if code != wantStatus {
			t.Errorf("%s: HTTP %d, want %d: %s", example, code, wantStatus, data)
		}
		check(pinned.Error, example, data)
	}
	errReply("error-job-unknown", 404, "POST", "/api/jobs/ffffffffffffffff/cancel", nil)
	if code, data := f.call("GET", "/api/jobs/ffffffffffffffff", nil); code != 404 || pinned.Check(pinned.Error, data) != nil {
		t.Errorf("GET unknown job: %d %s", code, data)
	}
	// Seventeen distinct hexadecimal IDs must share a first digit.
	prefixes := map[string]bool{}
	for range 17 {
		prefix := f.submit(command("ambiguous-prefix")).ID[:1]
		if prefixes[prefix] {
			errReply("error-job-ambiguous", 409, "GET", "/api/jobs/"+prefix, nil)
			break
		}
		prefixes[prefix] = true
	}
	errReply("error-submission-conflict", 409, "POST", "/api/jobs", keyed(command("other"), "run-1"))
	errReply("error-submission-invalid", 400, "POST", "/api/jobs", keyed(command("x"), "bad key!"))
	nowhere := command("nowhere")
	nowhere.AllowedMachines, nowhere.ExcludedMachines = []string{"cpu-a"}, []string{"cpu-a"}
	errReply("error-no-qualified-target", 400, "POST", "/api/jobs", nowhere)
	ext := fixtureExtension()
	f.raw("POST", "/api/extensions", ext)
	ext.Files["check.sh"] = []byte("true")
	errReply("error-extension-version", 409, "POST", "/api/extensions", ext)
	var pol contract.PolicyDocument
	json.Unmarshal(f.raw("GET", "/api/policy", nil), &pol)
	stale := pol.Revision + 7
	errReply("error-policy-revision", 409, "PUT", "/api/policy", contract.PolicyUpdate{ExpectedRevision: &stale, YAML: pol.YAML})

	// Status: the jobs page and the storage section.
	var doc struct {
		Page json.RawMessage `json:"jobs_page"`
	}
	json.Unmarshal(f.raw("GET", "/api/status?jobs=all", nil), &doc)
	f.conform(pinned.JobsPage, "status jobs_page", doc.Page)

	// r6.77 examples with no situation v7 can produce, and why.
	skipped := map[string]string{
		"cancel-removed":              "v7 keeps a finished job's row; r6.77 removed retained jobs",
		"cancel-expired-unknown":      "needs a submission digest marker whose time expired; v7 keeps submission times",
		"error-environment-unknown":   "v7 has no named environment library",
		"error-gpu-count-unsupported": "v7 has no explicit GPU count field",
		"error-machine-renamed":       "v7 has no per-GPU machine names to rename",
		"error-submission-expired":    "needs a submission key past its retention",
	}
	for _, e := range pinned.Examples() {
		if !seen[e] && skipped[e] == "" {
			t.Errorf("r6.77 example %s is neither reproduced nor skipped with a reason", e)
		}
	}
	f.clock.Advance(73 * time.Hour)
	f.tick()
	if got := f.job(rid); !got.FilesExpired {
		t.Fatal("files not expired after 73 h")
	}
}

func (f *fleet) checkCompletedLedger(id, machine string) {
	f.t.Helper()
	path := "/api/jobs/" + id + "/ledger"
	decode := func(body []byte) contract.LedgerPage {
		f.t.Helper()
		var page contract.LedgerPage
		if err := json.Unmarshal(body, &page); err != nil {
			f.t.Fatal(err)
		}
		return page
	}
	body := f.raw("GET", path, nil)
	f.conform(pinned.Ledger, "ledger", body)
	all := decode(body)
	var states []string
	for _, entry := range all.Entries {
		states = append(states, entry.State)
		if entry.State == string(contract.StateRunning) && (entry.Machine != machine || entry.Attempt != 1) {
			f.t.Fatalf("running entry %+v", entry)
		}
	}
	if !slices.Contains(states, string(contract.StateQueued)) || !slices.Contains(states, string(contract.StateRunning)) ||
		states[len(states)-1] != string(contract.StateSucceeded) || all.HighWater != all.Entries[len(all.Entries)-1].Sequence {
		f.t.Fatalf("ledger %+v", all)
	}
	first := decode(f.raw("GET", path+"?limit=1", nil))
	rest := decode(f.raw("GET", path+fmt.Sprintf("?after=%d&high_water=%d", first.Next, first.HighWater), nil))
	if len(first.Entries) != 1 || first.HighWater != all.HighWater || len(rest.Entries) != len(all.Entries)-1 {
		f.t.Fatalf("pages %+v then %+v", first, rest)
	}
}

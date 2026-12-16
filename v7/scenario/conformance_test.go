package scenario

import (
	"bytes"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"mycelium/v7/api"
	"mycelium/v7/contract"
	"mycelium/v7/contract/pinned"
	"mycelium/v7/core"
	"mycelium/v7/cutover"
	"mycelium/v7/dev"
)

// raw calls the queue's HTTP API and returns the reply body as sent.
func (f *fleet) raw(method, path string, body any) []byte {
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
	if res.StatusCode != http.StatusOK {
		f.t.Fatalf("%s %s: %d %s", method, path, res.StatusCode, data)
	}
	return data
}

// conform checks one reply against the published schemas for its kind and
// returns it decoded.
func (f *fleet) conform(kind pinned.Kind, label string, body []byte) map[string]any {
	f.t.Helper()
	if err := pinned.Check(kind, body); err != nil {
		f.t.Errorf("%s does not satisfy the %s schemas:\n%v\nreply: %s", label, kind, err, body)
	}
	var v map[string]any
	_ = json.Unmarshal(body, &v)
	return v
}

func (f *fleet) conformJob(label, id string) map[string]any {
	f.t.Helper()
	return f.conform(pinned.Job, label+" GET", f.raw("GET", "/api/jobs/"+id, nil))
}

// Every job reply a consumer can receive satisfies the current job schema.
// v7's first live hour broke this contract: batch had no concurrency and a
// dependency had neither a job nor a piece.
func TestJobRepliesSatisfyJobReplySchema(t *testing.T) {
	t.Parallel()
	t.Run("plain job through its lifetime", func(t *testing.T) {
		f := newFleet(t)
		s := resumable(command("train"))
		s.Outputs = map[string]string{"out.txt": "out.txt"}
		s.JobPriority = "urgent"
		j := f.conform(pinned.Job, "submit", f.raw("POST", "/api/jobs", keyed(s, "plain-1")))
		id := j["id"].(string)
		if got := f.conformJob("queued", id)["spec"].(map[string]any)["job_priority"]; got != "urgent" {
			t.Errorf("queued job priority = %v, want urgent", got)
		}
		p := f.conform(pinned.Job, "pause", f.raw("POST", "/api/jobs/"+id+"/pause", contract.PauseJobRequest{Reason: "later"}))
		f.conformJob("paused", id)
		f.conform(pinned.Job, "resume", f.raw("POST", "/api/jobs/"+id+"/resume", contract.ResumeJobRequest{IfRevision: uint64(p["pause_revision"].(float64))}))
		m := f.join(cpuBox, "cpu-a")
		f.until("runs", m.runsAny(id))
		f.conformJob("running", id)
		if _, err := m.save(id, 1, "weights"); err != nil {
			t.Fatal(err)
		}
		f.step()
		saved := f.conformJob("saved", id)
		if saved["progress"] != 1.0 {
			t.Errorf("progress %v, want the accepted generation 1", saved["progress"])
		}
		if err := m.exit(id, 0, map[string]string{"out.txt": "done"}); err != nil {
			t.Fatal(err)
		}
		f.until("succeeds", f.is(id, contract.StateSucceeded))
		f.conformJob("succeeded", id)
		f.conform(pinned.Ledger, "ledger", f.raw("GET", "/api/jobs/"+id+"/ledger", nil))
		// A finished graph is released by cancelling it: the ack names the
		// stored first cancel time, unchanged on a retry by key.
		first := f.conform(pinned.Cancel, "cancel succeeded", f.raw("POST", "/api/jobs/"+id+"/cancel", nil))
		f.clock.Advance(time.Minute)
		again := f.conform(pinned.Cancel, "cancel succeeded by key", f.raw("POST", "/api/jobs/cancel", map[string]string{"project": s.Project, "submission_key": "plain-1"}))
		at, _ := first["acknowledged_at"].(string)
		if _, err := time.Parse(time.RFC3339Nano, at); err != nil || !strings.HasSuffix(at, "Z") || again["acknowledged_at"] != at {
			t.Errorf("acknowledged_at %v then %v, want one stored UTC time", first["acknowledged_at"], again["acknowledged_at"])
		}
		if first["state"] != "succeeded" || first["release"] != "confirmed" || again["job_id"] != id {
			t.Errorf("cancel of a succeeded job: %v then %v", first, again)
		}
		if got := f.conformJob("succeeded after cancel", id); got["state"] != "succeeded" || got["output_refs"] == nil {
			t.Errorf("a finished job stays as it finished: %v", got)
		}
	})

	t.Run("cancelled job", func(t *testing.T) {
		f := newFleet(t)
		id := f.submit(command("idle")).ID
		f.conform(pinned.Cancel, "cancel", f.raw("POST", "/api/jobs/"+id+"/cancel", nil))
		f.conformJob("cancelled", id)
	})

	t.Run("fan-out parent and its pieces", func(t *testing.T) {
		f := newFleet(t, cpuBox)
		m := f.machine("cpu-a")
		s := command("split")
		s.Outputs = map[string]string{"r": "r"}
		s.FanOut = &contract.FanOut{MaxConcurrency: 1, Pieces: []contract.FanOutPiece{{Key: "a", Args: []string{"1"}}, {Key: "b", Args: []string{"2"}}}}
		parent := f.conform(pinned.Job, "fan-out submit", f.raw("POST", "/api/jobs", s))
		pid := parent["id"].(string)
		got := f.conformJob("fan-out parent", pid)
		fan, _ := got["fan_out"].(map[string]any)
		if fan["next"] != 2.0 {
			t.Errorf("fan_out %v: next should count both materialized pieces", fan)
		}
		children := f.job(pid).FanOut.Children
		for i, cid := range children {
			c := f.conformJob("piece", cid)
			b, _ := c["batch"].(map[string]any)
			if b["parent"] != pid || b["concurrency"] != 1.0 {
				t.Errorf("piece %d batch %v", i, b)
			}
		}
		var first string
		f.until("a piece runs", func() bool {
			for _, cid := range children {
				if m.runs(cid) {
					first = cid
				}
			}
			return first != ""
		})
		f.conformJob("running piece", first)
		m.exit(first, 0, map[string]string{"r": "done"})
		f.until("piece succeeds", f.is(first, contract.StateSucceeded))
		key := f.job(first).Batch.Pieces[0].Key
		wantResults(t, f.conformJob("fan-out parent, one piece done", pid), map[string]string{key: first})
		f.conformJob("succeeded piece", first)
		second := children[0]
		if second == first {
			second = children[1]
		}
		f.until("second piece runs", m.runsAny(second))
		m.exit(second, 0, map[string]string{"r": "done"})
		f.until("parent succeeds", f.is(pid, contract.StateSucceeded))
		done := f.conformJob("succeeded fan-out parent", pid)
		wantResults(t, done, map[string]string{"a": children[0], "b": children[1]})
		if done["batch"] != nil {
			t.Errorf("parent batch %v, want none (r6.77 set batch on pieces only)", done["batch"])
		}
		for _, cid := range children {
			if b, _ := f.conformJob("succeeded piece", cid)["batch"].(map[string]any); b["parent"] != pid {
				t.Errorf("piece %s batch %v, want parent %s", cid, b, pid)
			}
		}
	})

	t.Run("after: dependency on a job and on a piece", func(t *testing.T) {
		f := newFleet(t, cpuBox)
		m := f.machine("cpu-a")
		p := command("produce")
		p.Outputs = map[string]string{"out.txt": "out.txt"}
		prod := f.submit(p)
		c := command("consume")
		c.After = &contract.PieceDependency{Job: prod.ID, Outputs: map[string]string{"in.txt": "out.txt"}}
		cons := f.conform(pinned.Job, "consumer submit", f.raw("POST", "/api/jobs", c))
		cid := cons["id"].(string)
		blocked := f.conformJob("blocked consumer", cid)
		if d, _ := blocked["dependency"].(map[string]any); d["job"] != prod.ID || d["piece"] != "" || d["state"] != "blocked" {
			t.Errorf("blocked dependency %v", d)
		}

		fan := command("split")
		fan.Outputs = map[string]string{"out.txt": "out.txt"}
		fan.FanOut = &contract.FanOut{Pieces: []contract.FanOutPiece{{Key: "a"}, {Key: "b"}}}
		fj := f.submit(fan)
		pc := command("use-piece")
		pc.After = &contract.PieceDependency{Job: fj.ID, Piece: "b", Outputs: map[string]string{"in.txt": "out.txt"}}
		pcid := f.conform(pinned.Job, "piece consumer submit", f.raw("POST", "/api/jobs", pc))["id"].(string)
		if d, _ := f.conformJob("piece consumer", pcid)["dependency"].(map[string]any); d["job"] != fj.ID || d["piece"] != "b" {
			t.Errorf("piece dependency %v", d)
		}

		f.until("producer runs", m.runsAny(prod.ID))
		m.exit(prod.ID, 0, map[string]string{"out.txt": "bytes"})
		f.until("consumer ready", func() bool { return f.job(cid).Dependency.State == "ready" })
		if d, _ := f.conformJob("ready consumer", cid)["dependency"].(map[string]any); d["job"] != prod.ID {
			t.Errorf("ready dependency %v", d)
		}
	})

	t.Run("extension job", func(t *testing.T) {
		f := newFleet(t)
		if reg, err := f.node.Queue.AddExtension(f.ctx, fixtureExtension()); err != nil || !reg.OK {
			t.Fatalf("register: %+v %v", reg, err)
		}
		s := contract.Spec{Name: "fixture@1", Project: "proj", Extension: "fixture@1", SubmissionKey: "ext-1"}
		j := f.conform(pinned.Job, "extension submit", f.raw("POST", "/api/jobs", s))
		id := j["id"].(string)
		f.conformJob("extension job", id)
		// A release canary reads, for the exact current attempt, the
		// extension it ran, its release and whether it held its device alone.
		m := f.join(kind{name: "here", os: runtime.GOOS, arch: runtime.GOARCH, cpus: 8, ramGB: 32, sandbox: []string{"landlock"}}, "here-a")
		f.until("extension job runs", m.runsAny(id))
		running := f.conformJob("running extension job", id)
		if running["release_confirmed"] != nil || running["device_exclusive"] != false {
			t.Errorf("running: release_confirmed %v device_exclusive %v, want unreleased and shared", running["release_confirmed"], running["device_exclusive"])
		}
		m.exit(id, 0, nil)
		f.until("extension job succeeds", f.is(id, contract.StateSucceeded))
		done := f.conformJob("succeeded extension job", id)
		ext, _ := done["extension"].(map[string]any)
		if want := reg(f).Digest; ext["name"] != "fixture" || ext["version"] != "1" || ext["digest"] != want {
			t.Errorf("extension %v, want fixture@1 digest %s", done["extension"], want)
		}
		if done["release_confirmed"] != true || done["attempt"] != 1.0 || done["device_exclusive"] != false {
			t.Errorf("succeeded: release_confirmed %v attempt %v device_exclusive %v", done["release_confirmed"], done["attempt"], done["device_exclusive"])
		}
	})

	t.Run("exclusive device job", func(t *testing.T) {
		f := newFleet(t, smallGPU)
		m := f.machine("small-gpu-a")
		s := gpu("alone", 4)
		s.Advanced = &contract.Advanced{Exclusive: "device"}
		id := f.submit(sized(s, 4)).ID
		f.until("it runs", m.runsAny(id))
		m.exit(id, 0, nil)
		f.until("it succeeds", f.is(id, contract.StateSucceeded))
		done := f.conformJob("succeeded exclusive job", id)
		if done["device_exclusive"] != true || done["release_confirmed"] != true || len(done["allocated_devices"].([]any)) != 1 {
			t.Errorf("device_exclusive %v release_confirmed %v allocated_devices %v, want the card held alone and released",
				done["device_exclusive"], done["release_confirmed"], done["allocated_devices"])
		}
	})

	t.Run("status jobs page", func(t *testing.T) {
		f := newFleet(t)
		f.submit(command("one"))
		f.submit(command("two"))
		for _, q := range []string{"", "?jobs=all&limit=1", "?jobs=all", "?project=proj"} {
			var doc struct {
				Page json.RawMessage `json:"jobs_page"`
			}
			body := f.raw("GET", "/api/status"+q, nil)
			if err := json.Unmarshal(body, &doc); err != nil || doc.Page == nil {
				t.Errorf("status%s has no jobs_page: %s", q, body)
				continue
			}
			f.conform(pinned.JobsPage, "status"+q, doc.Page)
		}
	})
}

// Jobs imported from r6.77 at cutover satisfy the current reply schema too.
func TestImportedJobRepliesSatisfyJobReplySchema(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	db := filepath.Join(root, "queue", "queue.db")
	if err := os.MkdirAll(filepath.Dir(db), 0o700); err != nil {
		t.Fatal(err)
	}
	f := &fleet{t: t, ctx: t.Context(), root: root, clock: contract.NewFakeClock(t0), token: "scenario-token", m: map[string]*machine{}}
	if _, err := cutover.Import("../cutover/testdata/r677.jsonl", db, f.clock); err != nil {
		t.Fatal(err)
	}
	n, err := dev.NewQueue(dev.QueueConfig{DB: db, Clock: f.clock, Retention: core.DefaultFileRetention})
	if err != nil {
		t.Fatal(err)
	}
	f.node = n
	f.srv = httptest.NewServer(n.HandlerWith(api.Options{Token: f.token}))
	t.Cleanup(func() { f.srv.Close(); n.Close() })
	v, err := n.Queue.View(f.ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(v.Jobs) == 0 {
		t.Fatal("import brought no jobs")
	}
	for _, j := range v.Jobs {
		f.conformJob("imported "+j.ID, j.ID)
	}
	// A carried-over fan-out names its accepted pieces as r6.77 did.
	wantResults(t, f.conformJob("imported fan-out parent", "fan00001"), map[string]string{"a": "piece0a1"})
	if b, _ := f.conformJob("imported piece", "piece0a1")["batch"].(map[string]any); b["parent"] != "fan00001" {
		t.Errorf("imported piece batch %v", b)
	}
}

// A succeeded fan-out imported from r6.77 answers with every piece in
// fan_out.results, as the r6.77 queue did.
func TestImportedSucceededFanOutNamesItsPieces(t *testing.T) {
	t.Parallel()
	ref := `{"sha256":"` + strings.Repeat("d", 64) + `","size_bytes":2}`
	spec := `{"name":"sweep","project":"proj","priority":"experiment","run":{"command":["sweep"]},"needs":{"platform":{},"memory_gb":0},"resumable":false,"outputs":{"o":"o"},"fan_out":{"pieces":[{"key":"a","args":["1"]}]}}`
	child := `{"name":"sweep","project":"proj","priority":"experiment","run":{"command":["sweep","1"]},"needs":{"platform":{},"memory_gb":0},"resumable":false,"outputs":{"o":"o"}}`
	dump := strings.Join([]string{
		`{"kind":"header","release":"r6.77","snapshot_at":"2026-12-08T11:00:00Z","marker":"normalized-state-v3"}`,
		`{"kind":"job","id":"donefan1","spec":` + spec + `,"state":"succeeded","queued":"2026-12-08T09:00:00Z","finished_at":"2026-12-08T09:30:00Z","fan_out_children":["donepc01"],"output_refs":{"a/o":` + ref + `}}`,
		`{"kind":"job","id":"donepc01","spec":` + child + `,"state":"succeeded","queued":"2026-12-08T09:00:00Z","attempt":2,"batch_parent":"donefan1","piece":"a","finished_at":"2026-12-08T09:30:00Z","output_refs":{"o":` + ref + `}}`,
	}, "\n") + "\n"
	root := t.TempDir()
	in := filepath.Join(root, "dump.jsonl")
	if err := os.WriteFile(in, []byte(dump), 0o600); err != nil {
		t.Fatal(err)
	}
	db := filepath.Join(root, "queue", "queue.db")
	if err := os.MkdirAll(filepath.Dir(db), 0o700); err != nil {
		t.Fatal(err)
	}
	f := &fleet{t: t, ctx: t.Context(), root: root, clock: contract.NewFakeClock(t0), token: "scenario-token", m: map[string]*machine{}}
	if _, err := cutover.Import(in, db, f.clock); err != nil {
		t.Fatal(err)
	}
	n, err := dev.NewQueue(dev.QueueConfig{DB: db, Clock: f.clock, Retention: core.DefaultFileRetention})
	if err != nil {
		t.Fatal(err)
	}
	f.node = n
	f.srv = httptest.NewServer(n.HandlerWith(api.Options{Token: f.token}))
	t.Cleanup(func() { f.srv.Close(); n.Close() })
	got := f.conformJob("imported succeeded fan-out", "donefan1")
	wantResults(t, got, map[string]string{"a": "donepc01"})
	r := got["fan_out"].(map[string]any)["results"].(map[string]any)["a"].(map[string]any)
	if e := r["execution"].(map[string]any); e["attempt"] != 2.0 {
		t.Errorf("execution %v, want the piece's attempt 2", e)
	}
	if o, _ := r["output_refs"].(map[string]any)["o"].(map[string]any); o["sha256"] != strings.Repeat("d", 64) {
		t.Errorf("piece output_refs %v", r["output_refs"])
	}
	if b, _ := f.conformJob("imported succeeded piece", "donepc01")["batch"].(map[string]any); b["parent"] != "donefan1" {
		t.Errorf("piece batch %v", b)
	}
}

// wantResults checks a fan-out parent reply's fan_out.results names exactly
// the pieces in want (piece key -> child job ID), each with the child's
// attempt and its output_refs, as r6.77 did.
func wantResults(t *testing.T, parent map[string]any, want map[string]string) {
	t.Helper()
	fan, _ := parent["fan_out"].(map[string]any)
	results, _ := fan["results"].(map[string]any)
	if len(results) != len(want) {
		t.Fatalf("fan_out.results %v, want pieces %v", fan["results"], want)
	}
	for key, child := range want {
		r, _ := results[key].(map[string]any)
		e, _ := r["execution"].(map[string]any)
		if e["id"] != child || e["attempt"] == nil || e["attempt"].(float64) < 1 {
			t.Errorf("fan_out.results[%s] = %v, want execution of %s", key, r, child)
		}
		if _, ok := r["output_refs"].(map[string]any); !ok {
			t.Errorf("fan_out.results[%s] has no output_refs: %v", key, r)
		}
	}
}

// reg is the fixture extension as the queue registered it.
func reg(f *fleet) contract.Extension {
	f.t.Helper()
	e, err := f.node.Queue.Extension(f.ctx, "fixture@1")
	if err != nil {
		f.t.Fatal(err)
	}
	return e
}

// fixtureExtension is a registrable extension with one CPU variant on this
// machine's target.
func fixtureExtension() contract.Extension {
	doc := "name: fixture\nversion: \"1\"\npurpose: test\nvariants:\n  - target: {os: " + runtime.GOOS + ", arch: " + runtime.GOARCH + ", platform: cpu}\n" +
		"    environments: {tools: {build: [sh, -c, 'mkdir -p {root}/bin']}}\n    needs: {memory_gb: 0}\n" +
		"    execution: {main: {command: [\"true\"], environment: tools}}\n    check: [sh, '{extension}/check.sh']\n" +
		"    baselines: {'extension:fixture': {input: in.txt, output: out.txt, measure: exact, native: n, variation: v}}\n"
	return contract.Extension{Files: map[string][]byte{"extension.yaml": []byte(doc), "check.sh": []byte(strings.TrimSpace("cp \"$MYCE_CHECK_INPUT\" \"$MYCE_CHECK_OUTPUT\"")),
		"in.txt": []byte("same\n"), "out.txt": []byte("same\n")}}
}

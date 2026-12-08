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

// conform checks one reply body against every pinned consumer schema of
// its kind (pinned.Check) and returns it decoded.
func (f *fleet) conform(kind pinned.Kind, label string, body []byte) map[string]any {
	f.t.Helper()
	if err := pinned.Check(kind, body); err != nil {
		f.t.Errorf("%s does not satisfy the pinned %s schemas:\n%v\nreply: %s", label, kind, err, body)
	}
	var v map[string]any
	_ = json.Unmarshal(body, &v)
	return v
}

func (f *fleet) conformJob(label, id string) map[string]any {
	f.t.Helper()
	return f.conform(pinned.Job, label+" GET", f.raw("GET", "/api/jobs/"+id, nil))
}

// Every job reply a consumer can receive, for every job shape, satisfies
// the job schemas pinned clients validate against (r6.77's and r6.10's
// published job-v1 and the consumer-pinned copy). v7's first live hour
// failed them all: batch had no concurrency, a dependency no job or piece.
func TestJobRepliesSatisfyPinnedSchemas(t *testing.T) {
	t.Run("plain job through its lifetime", func(t *testing.T) {
		f := newFleet(t)
		s := resumable(command("train"))
		s.Outputs = map[string]string{"out.txt": "out.txt"}
		j := f.conform(pinned.Job, "submit", f.raw("POST", "/api/jobs", keyed(s, "plain-1")))
		id := j["id"].(string)
		f.conformJob("queued", id)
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
		f.conformJob("fan-out parent, one piece done", pid)
		f.conformJob("succeeded piece", first)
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
		f.conformJob("extension job", j["id"].(string))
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

// Jobs imported from r6.77 at cutover answer in the pinned shapes too.
func TestImportedJobRepliesSatisfyPinnedSchemas(t *testing.T) {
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

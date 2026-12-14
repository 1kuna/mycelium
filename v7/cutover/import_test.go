package cutover

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"maps"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"mycelium/v7/api"
	"mycelium/v7/author"
	"mycelium/v7/contract"
	"mycelium/v7/core"
	"mycelium/v7/learn"
	"mycelium/v7/store"
)

var importAt = time.Date(2026, 12, 8, 12, 0, 0, 0, time.UTC)

type startFirst struct{}

// Plan starts every ready queued job without a core reason on the first
// fresh machine that is on.
func (startFirst) Plan(s contract.Snapshot) contract.Plan {
	p := contract.Plan{At: s.Now, Reasons: map[string]contract.Reason{}}
	for _, j := range s.Jobs {
		if j.State != contract.StateQueued || j.Reason != nil || !j.Ready {
			continue
		}
		for _, m := range s.Machines {
			if m.Fresh && m.Off == "" {
				p.Starts = append(p.Starts, contract.Start{Job: j.ID, Machine: m.ID})
				break
			}
		}
	}
	return p
}

func oneVariant(contract.Spec, *contract.Extension) ([]contract.Variant, error) {
	return []contract.Variant{{Target: contract.ExecutionTarget{OS: "linux", Arch: "amd64", Platform: "cpu"}}}, nil
}

func planStarts(t *testing.T, q *core.Queue, machine string, clock *contract.FakeClock) []contract.Directive {
	t.Helper()
	ctx := t.Context()
	const gib = 1 << 30
	// startFirst grants every ready job at once, so the worker offers a
	// setup permit for each; the fleet default would hold some back.
	checkin := contract.Checkin{
		Machine: machine, Session: "s", SetupPermits: 8,
		Inventory: &contract.Inventory{
			Kind:        contract.MachineKind{OS: "linux", Arch: "amd64", Platforms: []string{"cpu"}},
			Fingerprint: "hw1",
		},
		Sample: contract.Sample{At: clock.Now(), FreeCPUs: 4, Pools: []contract.Pool{
			{Name: "ram", CapacityBytes: 16 * gib, FreeBytes: 12 * gib, ReserveBytes: 4 * gib},
		}},
	}
	if _, err := q.Checkin(ctx, checkin); err != nil {
		t.Fatal(err)
	}
	q.Tick(ctx)
	checkin.Inventory = nil
	reply, err := q.Checkin(ctx, checkin)
	if err != nil {
		t.Fatal(err)
	}
	return slices.DeleteFunc(reply.Directives, func(d contract.Directive) bool {
		return d.Action != contract.ActStart
	})
}

func TestImportKeepsEverything(t *testing.T) {
	clock := contract.NewFakeClock(importAt)
	db := filepath.Join(t.TempDir(), "queue.db")
	rep, err := Import("testdata/r677.jsonl", db, clock)
	if err != nil {
		t.Fatal(err)
	}
	if rep.Release != "r6.77" || rep.Kinds["job"] != 10 || rep.States["queued"] != 4 || rep.States["succeeded"] != 3 || rep.States["paused"] != 3 {
		t.Fatalf("report %+v", rep)
	}
	if len(rep.Requeued) != 1 || rep.Requeued[0] != "queued01" {
		t.Fatalf("requeued %v", rep.Requeued)
	}
	// A job with an empty checkpoint policy whose checkpoint r6.77 kept on
	// the NAS is retired too.
	if len(rep.Retired) != 2 || rep.Retired[0].ID != "legacy01" || rep.Retired[1] != (RetiredJob{ID: "nasckpt1", Why: "checkpoint format nas"}) {
		t.Fatalf("retired-format jobs not reported: %+v", rep.Retired)
	}
	// Extension bundles and stored shared inputs are held and copied too.
	if len(rep.Files) != 10 {
		t.Fatalf("file references %d", len(rep.Files))
	}
	if _, err := Import("testdata/r677.jsonl", db, clock); err == nil {
		t.Fatal("imported twice into one database")
	}

	q, err := core.Open(core.Config{DB: db, Clock: clock, Planner: startFirst{}, Variants: oneVariant, Register: func(e contract.Extension) (contract.Extension, error) { return e, nil },
		LegacyFingerprint: author.LegacyFingerprint, FileRetention: core.DefaultFileRetention})
	if err != nil {
		t.Fatal(err)
	}
	defer q.Close()
	ctx := context.Background()

	j, err := q.Job(ctx, "queued01")
	if err != nil {
		t.Fatal(err)
	}
	if j.State != contract.StateQueued || j.Attempt != 3 || j.Losses != 1 || j.PreemptionCount != 1 || j.ResumeFiles == nil || j.ResumeFiles.Generation != 7 {
		t.Fatalf("imported job %+v", j)
	}
	// A keyed repeat after cutover returns the imported job, never a rerun.
	var dump struct {
		Spec contract.Spec `json:"spec"`
	}
	data, _ := os.ReadFile("testdata/r677.jsonl")
	for _, l := range splitLines(data) {
		var probe struct {
			ID string `json:"id"`
		}
		json.Unmarshal(l, &probe)
		if probe.ID == "queued01" {
			json.Unmarshal(l, &dump)
		}
	}
	again, err := q.Submit(ctx, contract.SubmitRequest{Spec: dump.Spec})
	if err != nil || again.ID != "queued01" {
		t.Fatalf("keyed repeat: %s %v", again.ID, err)
	}
	// A consumer's resend of an imported job by extension name (r6.77
	// stored the resolved spec) matches r6.77's as-submitted fingerprint.
	var bodies []struct {
		Name string        `json:"name"`
		Body contract.Spec `json:"body"`
	}
	raw, _ := os.ReadFile("../author/testdata/fingerprint/bodies.json")
	json.Unmarshal(raw, &bodies)
	for _, b := range bodies {
		if b.Name == "python-extension-0" {
			if ext, err := q.Submit(ctx, contract.SubmitRequest{Spec: b.Body}); err != nil || ext.ID != "extjob01" {
				t.Fatalf("resend by extension name: %s %v", ext.ID, err)
			}
		}
	}
	if done, _ := q.Job(ctx, "done0001"); done.State != contract.StateSucceeded || done.OutputRefs["score.json"].SizeBytes != 2 || done.FilesExpired {
		t.Fatalf("finished job %+v", done)
	}
	reserved := contract.Spec{Name: "x", Project: "proj", SubmissionKey: "reserved-key", Run: contract.RunSpec{Command: []string{"x"}}}
	if r, err := q.Submit(ctx, contract.SubmitRequest{Spec: reserved}); err != nil || r.State != contract.StateCancelled {
		t.Fatalf("reserved key: %+v %v", r, err)
	}
	if fan, _ := q.Job(ctx, "fan00001"); fan.FanOut == nil || len(fan.FanOut.Children) != 2 {
		t.Fatalf("fan-out %+v", fan.FanOut)
	}
	// Retired checkpoint formats restart from scratch in the current one.
	for _, id := range []string{"legacy01", "nasckpt1"} {
		if r, err := q.Job(ctx, id); err != nil || r.Spec.CheckpointPolicy != "" || r.ResumeFiles != nil {
			t.Fatalf("retired %s: policy %q resume %+v %v", id, r.Spec.CheckpointPolicy, r.ResumeFiles, err)
		}
	}
	if prod, _ := q.Job(ctx, "prod0001"); prod.State != contract.StateQueued {
		t.Fatalf("production %s", prod.State)
	}
	if err := q.Tick(ctx); err != nil {
		t.Fatal(err)
	}
	if prod, _ := q.Job(ctx, "prod0001"); prod.State == contract.StateFailed {
		t.Fatal("the quiesce interval counted against a production start window")
	}
	// A paused production job keeps the start window r6.77's resume would
	// start, and the restorable save: resumed after the quiesce, the window
	// starts again and binds.
	paused, _ := q.Job(ctx, "prodpaus")
	for name := range paused.ResumeFiles.Files {
		if !strings.HasPrefix(name, "generation-4/") {
			t.Fatalf("imported save names %q outside its generation", name)
		}
	}
	if _, err := q.Resume(ctx, "prodpaus", contract.ResumeJobRequest{IfRevision: paused.PauseRevision}); err != nil {
		t.Fatal(err)
	}
	clock.Advance(149 * time.Second)
	q.Tick(ctx)
	if got, _ := q.Job(ctx, "prodpaus"); got.State != contract.StateQueued {
		t.Fatalf("resumed production job %s %s before its window ended", got.State, got.DiagnosticCode)
	}
	clock.Advance(2 * time.Second)
	q.Tick(ctx)
	if got, _ := q.Job(ctx, "prodpaus"); got.State != contract.StateFailed || got.DiagnosticCode != "start_deadline_exceeded" {
		t.Fatalf("resumed production job without a start window: %s %s", got.State, got.DiagnosticCode)
	}

	if e, err := q.Extension(ctx, "resize@1"); err != nil || e.Digest != "eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee" {
		t.Fatalf("extension %+v %v", e, err)
	}
	if hs, err := q.HostState(ctx, "gpu-box"); err != nil || hs.Off != "v7 cutover" || hs.DevicesOff["cuda:0"] != "fan" {
		t.Fatalf("machine %+v %v", hs, err)
	}
	if p, doc, _ := q.Policy(ctx); p.Revision != 4 || p.Weights["proj"] != 2 || len(doc) == 0 {
		t.Fatalf("policy %+v", p)
	}
	if par, _ := q.Parity(ctx); len(par) != 1 || par[0].Evidence != "run 42" {
		t.Fatalf("parity %+v", par)
	}
	if v, _ := q.Setting(ctx, "release_target"); string(v) != `{"version":"r6.77"}` {
		t.Fatalf("setting %s", v)
	}
	// Every referenced file is held: nothing live or retained is condemned.
	if gone, _ := q.CondemnFiles(ctx, importAt.Add(-time.Hour)); len(gone) != 0 {
		t.Fatalf("condemned %v", gone)
	}

	// The requeued job resumes from its accepted checkpoint, attempt 4.
	if _, err := q.SetHostOff(ctx, contract.HostOff{Machine: "gpu-box", Off: false}); err != nil {
		t.Fatal(err)
	}
	for _, d := range planStarts(t, q, "gpu-box", clock) {
		if d.Ref.Job != "queued01" {
			continue
		}
		if d.Ref.Attempt != 4 || d.Launch == nil || d.Launch.Resume == nil || d.Launch.Resume.Generation != 7 {
			t.Fatalf("resume directive %+v", d)
		}
		return
	}
	t.Fatal("the imported checkpoint job never started")
}

func splitLines(b []byte) [][]byte {
	var out [][]byte
	for len(b) > 0 {
		i := 0
		for i < len(b) && b[i] != '\n' {
			i++
		}
		out = append(out, b[:i])
		if i < len(b) {
			i++
		}
		b = b[i:]
	}
	return out
}

func TestCopyBlobsVerifiesAndReportsMissing(t *testing.T) {
	from, to := t.TempDir(), t.TempDir()
	body := []byte("weights")
	sum := sha256.Sum256(body)
	good := contract.FileRef{SHA256: hex.EncodeToString(sum[:]), SizeBytes: int64(len(body))}
	path := filepath.Join(from, "blobs", good.SHA256) // r6.77's flat layout
	os.MkdirAll(filepath.Dir(path), 0o755)
	os.WriteFile(path, body, 0o644)
	missing := contract.FileRef{SHA256: "ab" + good.SHA256[2:], SizeBytes: 1}
	rep := Report{Files: []contract.FileRef{good, missing}}
	if err := CopyBlobs(&rep, from, to); err != nil {
		t.Fatal(err)
	}
	if len(rep.Missing) != 1 || rep.Missing[0].FileRef != missing {
		t.Fatalf("missing %v", rep.Missing)
	}
	if got, _ := os.ReadFile(filepath.Join(to, "blobs", good.SHA256[:2], good.SHA256)); string(got) != "weights" {
		t.Fatal("blob not linked")
	}
	if _, err := os.Stat(path); err != nil {
		t.Fatal("old store lost a blob")
	}
	os.WriteFile(path+"x", nil, 0o644)
	bad := Report{Files: []contract.FileRef{{SHA256: good.SHA256, SizeBytes: 99}}}
	if err := CopyBlobs(&bad, from, t.TempDir()); err == nil {
		t.Fatal("a blob that fails its digest was accepted")
	}
}

// r6.77 state the job translation must carry beyond the fixture: an
// extension-style fan-out dispatched up to its cursor (one piece done, two
// never assigned), a completion r6.77 already delivered beside one it still
// owes, and a command failure's exit code.
func TestImportCarriesCursorDeliveryAndExitCode(t *testing.T) {
	var posts sync.Map
	recv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var e struct {
			JobID string `json:"job_id"`
		}
		json.NewDecoder(r.Body).Decode(&e)
		n, _ := posts.LoadOrStore(e.JobID, new(atomic.Int32))
		n.(*atomic.Int32).Add(1)
	}))
	defer recv.Close()
	out := filepath.Join(t.TempDir(), "dump.jsonl")
	ok := `{"sha256":"` + strings.Repeat("d", 64) + `","size_bytes":2}`
	dump := strings.Join([]string{
		`{"kind":"header","release":"r6.77","snapshot_at":"2026-12-08T11:00:00Z","marker":"normalized-state-v3"}`,
		`{"kind":"receiver","project":"proj","name":"hook","url":"` + recv.URL + `"}`,
		`{"kind":"job","id":"fanpart1","spec":{"name":"sweep","project":"proj","priority":"experiment","run":{"command":["sweep"]},"needs":{"platform":{},"memory_gb":0},"resumable":false,"fan_out":{"pieces":[{"key":"a","args":["1"]},{"key":"b","args":["2"]},{"key":"c","args":["3"]}],"max_concurrency":1},"outputs":{"o":"o"}},"state":"queued","queued":"2026-12-08T09:00:00Z","fan_out_children":["pieceaa1"],"fan_out_next":1}`,
		`{"kind":"job","id":"pieceaa1","spec":{"name":"sweep","project":"proj","priority":"experiment","run":{"command":["sweep","1"]},"needs":{"platform":{},"memory_gb":0},"resumable":false,"outputs":{"o":"o"}},"state":"succeeded","queued":"2026-12-08T09:00:00Z","attempt":1,"batch_parent":"fanpart1","piece":"a","output_refs":{"o":` + ok + `},"finished_at":"2026-12-08T09:30:00Z"}`,
		`{"kind":"job","id":"delivrd1","spec":{"name":"x","project":"proj","priority":"experiment","run":{"command":["x"]},"needs":{"platform":{},"memory_gb":0},"resumable":false},"state":"succeeded","queued":"2026-12-08T09:00:00Z","attempt":1,"finished_at":"2026-12-08T10:00:00Z","notify":"hook","notify_delivered":true}`,
		`{"kind":"job","id":"owed0001","spec":{"name":"y","project":"proj","priority":"experiment","run":{"command":["y"]},"needs":{"platform":{},"memory_gb":0},"resumable":false},"state":"succeeded","queued":"2026-12-08T09:00:00Z","attempt":1,"finished_at":"2026-12-08T10:00:00Z","notify":"hook"}`,
		`{"kind":"job","id":"exit0042","spec":{"name":"z","project":"proj","priority":"experiment","run":{"command":["z"]},"needs":{"platform":{},"memory_gb":0},"resumable":false},"state":"failed","queued":"2026-12-08T09:00:00Z","attempt":1,"finished_at":"2026-12-08T10:00:00Z","exit_code":42,"cause":{"operation":"command","class":"command_exit","exit_code":42}}`,
	}, "\n") + "\n"
	os.WriteFile(out, []byte(dump), 0o600)
	clock := contract.NewFakeClock(importAt)
	db := filepath.Join(t.TempDir(), "queue.db")
	rep, err := Import(out, db, clock)
	if err != nil {
		t.Fatal(err)
	}
	if rep.States["queued"] != 3 {
		t.Fatalf("undispatched pieces not created: %+v", rep.States)
	}
	// Each new piece is derived as v7's submit derives one (replies hide run).
	commands := map[string][]string{}
	sd, err := store.Open(db, clock)
	if err != nil {
		t.Fatal(err)
	}
	sd.Read(func(tx *store.Tx) error {
		return tx.Jobs("", nil, func(j *store.Job) error {
			if j.Parent == "fanpart1" {
				commands[j.Piece] = j.Spec.Run.Command
			}
			return nil
		})
	})
	sd.Close()
	if !slices.Equal(commands["b"], []string{"sweep", "2"}) || !slices.Equal(commands["c"], []string{"sweep", "3"}) {
		t.Fatalf("piece commands %v", commands)
	}
	q, err := core.Open(core.Config{DB: db, Clock: clock, Planner: startFirst{}, Variants: oneVariant, Register: func(e contract.Extension) (contract.Extension, error) { return e, nil },
		LegacyFingerprint: author.LegacyFingerprint, FileRetention: core.DefaultFileRetention})
	if err != nil {
		t.Fatal(err)
	}
	defer q.Close()
	ctx := context.Background()

	// The parent waits for every declared piece, never only the dispatched one.
	q.Tick(ctx)
	parent, _ := q.Job(ctx, "fanpart1")
	if parent.State != contract.StateQueued || parent.FanOut == nil || len(parent.FanOut.Children) != 3 || parent.FanOut.Children[0] != "pieceaa1" {
		t.Fatalf("parent %s, fan-out %+v", parent.State, parent.FanOut)
	}
	for i, id := range parent.FanOut.Children[1:] {
		c, _ := q.Job(ctx, id)
		key := []string{"b", "c"}[i]
		if c.State != contract.StateQueued || c.Batch == nil || c.Batch.Parent != "fanpart1" || c.Batch.Pieces[0].Key != key {
			t.Fatalf("piece %s: %s %+v", key, c.State, c.Batch)
		}
	}

	// Imported command failures keep their code where clients read it.
	if j, _ := q.Job(ctx, "exit0042"); j.ExecutionCause == nil || j.ExecutionCause.ExitCode == nil || *j.ExecutionCause.ExitCode != 42 {
		t.Fatalf("execution cause %+v", j.ExecutionCause)
	}

	// Delivery posts the completion r6.77 still owed, never the delivered one.
	dctx, cancel := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() { done <- api.Deliver(dctx, q, "", []string{"127.0.0.1"}, clock) }()
	deadline := time.Now().Add(10 * time.Second)
	for {
		if n, ok := posts.Load("owed0001"); ok && n.(*atomic.Int32).Load() > 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("the owed completion was never posted")
		}
		time.Sleep(10 * time.Millisecond)
	}
	cancel()
	<-done
	if _, ok := posts.Load("delivrd1"); ok {
		t.Fatal("a completion r6.77 already delivered was posted again")
	}
}

// An interactive host keeps r6.77's measured CPU and RAM allowances as its
// slice, which the installer reads back for the host's worker; one without
// them is refused rather than lent whole.
func TestImportCarriesSharedHostSlice(t *testing.T) {
	clock := contract.NewFakeClock(importAt)
	header := `{"kind":"header","release":"r6.77","snapshot_at":"2026-12-08T11:00:00Z","marker":"normalized-state-v3"}`
	shared := `{"kind":"machine","id":"shared","inventory":{"logical_cpus":16,"ram_bytes":68719476736},"role":"interactive","slice":{"memory_bytes":6442450944,"cpu_cores":3}}`
	dump := filepath.Join(t.TempDir(), "dump.jsonl")
	os.WriteFile(dump, []byte(header+"\n"+shared+"\n"), 0o600)
	dir := t.TempDir()
	db := filepath.Join(dir, "queue.db")
	if _, err := Import(dump, db, clock); err != nil {
		t.Fatal(err)
	}
	q, err := core.Open(core.Config{DB: db, Clock: clock, Planner: startFirst{}, Variants: oneVariant, Register: func(e contract.Extension) (contract.Extension, error) { return e, nil },
		LegacyFingerprint: author.LegacyFingerprint, FileRetention: core.DefaultFileRetention})
	if err != nil {
		t.Fatal(err)
	}
	defer q.Close()
	if hs, err := q.HostState(context.Background(), "shared"); err != nil || hs.Role != "interactive" || hs.SliceGB != 6 || hs.SliceCores != 3 {
		t.Fatalf("host %+v %v", hs, err)
	}
	unsliced := strings.Replace(shared, `,"slice":{"memory_bytes":6442450944,"cpu_cores":3}`, "", 1)
	os.WriteFile(dump, []byte(header+"\n"+unsliced+"\n"), 0o600)
	if _, err := Import(dump, filepath.Join(t.TempDir(), "queue.db"), clock); err == nil || !strings.Contains(err.Error(), "allowance") {
		t.Fatalf("imported an interactive host with no allowance: %v", err)
	}
}

// storedBlobs stands for a file store that holds every file.
type storedBlobs struct{ contract.Blobs }

func (storedBlobs) Stat(context.Context, contract.FileRef) (bool, error) { return true, nil }

// A grouped child from a release before r6.77 ran pieces a and b in one
// child, and r6.77 gave each key that child's result. Piece c finishes after
// the cutover: the parent settles with every piece's output under its own
// key, never under an empty piece. An unfinished grouped child's pieces
// start afresh, one child each, derived from the parent.
func TestImportCarriesGroupedChildPieces(t *testing.T) {
	ref := func(c string) string { return `{"sha256":"` + strings.Repeat(c, 64) + `","size_bytes":2}` }
	spec := `{"name":"sweep","project":"proj","priority":"experiment","run":{"command":["sweep"]},"needs":{"platform":{},"memory_gb":0},"resumable":false,"fan_out":{"pieces":[{"key":"a","args":["1"]},{"key":"b","args":["2"]},{"key":"c","args":["3"]}],"max_concurrency":2},"outputs":{"o":"o"}}`
	child := func(cmd string) string {
		return `{"name":"sweep","project":"proj","priority":"experiment","run":{"command":["sweep"` + cmd + `]},"needs":{"platform":{},"memory_gb":0},"resumable":false,"outputs":{"o":"o"}}`
	}
	dump := strings.Join([]string{
		`{"kind":"header","release":"r6.77","snapshot_at":"2026-12-08T11:00:00Z","marker":"normalized-state-v3"}`,
		`{"kind":"job","id":"grpfan01","spec":` + spec + `,"state":"queued","queued":"2026-12-08T09:00:00Z","fan_out_children":["grouped1","piecec01"],"fan_out_next":3}`,
		`{"kind":"job","id":"grouped1","spec":` + child("") + `,"state":"succeeded","queued":"2026-12-08T09:00:00Z","attempt":1,"batch_parent":"grpfan01","pieces":[{"key":"a","args":["1"]},{"key":"b","args":["2"]}],"output_refs":{"o":` + ref("d") + `},"finished_at":"2026-12-08T09:30:00Z"}`,
		`{"kind":"job","id":"piecec01","spec":` + child(`,"3"`) + `,"state":"queued","queued":"2026-12-08T09:00:00Z","batch_parent":"grpfan01","piece":"c"}`,
		`{"kind":"job","id":"grpfan02","spec":` + spec + `,"state":"queued","queued":"2026-12-08T09:00:00Z","fan_out_children":["grouped2"],"fan_out_next":2}`,
		`{"kind":"job","id":"grouped2","spec":` + child("") + `,"state":"running","queued":"2026-12-08T09:00:00Z","attempt":1,"batch_parent":"grpfan02","pieces":[{"key":"a","args":["1"]},{"key":"b","args":["2"]}]}`,
	}, "\n") + "\n"
	out := filepath.Join(t.TempDir(), "dump.jsonl")
	os.WriteFile(out, []byte(dump), 0o600)
	clock := contract.NewFakeClock(importAt)
	db := filepath.Join(t.TempDir(), "queue.db")
	rep, err := Import(out, db, clock)
	if err != nil {
		t.Fatal(err)
	}
	if len(rep.Retired) != 1 || rep.Retired[0].ID != "grouped2" {
		t.Fatalf("the unfinished grouped child is not reported: %+v", rep.Retired)
	}
	q, err := core.Open(core.Config{DB: db, Clock: clock, Planner: startFirst{}, Variants: oneVariant, Register: func(e contract.Extension) (contract.Extension, error) { return e, nil },
		Blobs: storedBlobs{}, LegacyFingerprint: author.LegacyFingerprint, FileRetention: core.DefaultFileRetention})
	if err != nil {
		t.Fatal(err)
	}
	defer q.Close()
	ctx := context.Background()

	// The unfinished group: one queued child per piece, each running its
	// own piece, the first under the grouped child's ID.
	two, _ := q.Job(ctx, "grpfan02")
	if two.FanOut == nil || len(two.FanOut.Children) != 3 || two.FanOut.Children[0] != "grouped2" {
		t.Fatalf("unfinished group's parent %+v", two.FanOut)
	}
	for i, id := range two.FanOut.Children {
		c, _ := q.Job(ctx, id)
		if key := []string{"a", "b", "c"}[i]; c.State != contract.StateQueued || c.Batch == nil || c.Batch.Pieces[0].Key != key || c.ResumeFiles != nil {
			t.Fatalf("piece %s: %s %+v", key, c.State, c.Batch)
		}
	}

	// The finished group: a and b succeeded; c runs and succeeds after cutover.
	one, _ := q.Job(ctx, "grpfan01")
	if one.FanOut == nil || len(one.FanOut.Children) != 3 || one.FanOut.Children[0] != "grouped1" || one.FanOut.Children[2] != "piecec01" {
		t.Fatalf("finished group's parent %+v", one.FanOut)
	}
	if b, _ := q.Job(ctx, one.FanOut.Children[1]); b.State != contract.StateSucceeded || b.Batch == nil || b.Batch.Pieces[0].Key != "b" || b.OutputRefs["o"].SHA256 != strings.Repeat("d", 64) {
		t.Fatalf("piece b %s %+v %v", b.State, b.Batch, b.OutputRefs)
	}
	starts := planStarts(t, q, "box", clock)
	var started *contract.AttemptRef
	for _, d := range starts {
		if d.Ref.Job == "piecec01" {
			started = &d.Ref
		}
	}
	if started == nil {
		t.Fatalf("piece c never started: %+v", starts)
	}
	zero := 0
	var cOut contract.FileRef
	json.Unmarshal([]byte(ref("e")), &cOut)
	if err := q.Complete(ctx, contract.AttemptResult{Ref: *started, Machine: "box", Session: "s", Success: true, ExitCode: &zero,
		Outcome: contract.OutcomeAccepted, Outputs: contract.FileManifest{"o": cOut}, Released: true, Run: time.Minute}); err != nil {
		t.Fatal(err)
	}
	done, _ := q.Job(ctx, "grpfan01")
	want := map[string]string{"a/o": strings.Repeat("d", 64), "b/o": strings.Repeat("d", 64), "c/o": strings.Repeat("e", 64)}
	got := map[string]string{}
	for name, r := range done.OutputRefs {
		got[name] = r.SHA256
	}
	if done.State != contract.StateSucceeded || !maps.Equal(got, want) {
		t.Fatalf("parent %s with outputs %v, want %v", done.State, got, want)
	}
}

// A finished fan-out carried over says its machines were released once a
// piece ran: its release status reads the parent's own row, which r6.77
// never wrote that answer on.
func TestImportedFinishedFanOutConfirmsRelease(t *testing.T) {
	spec := `{"name":"sweep","project":"proj","priority":"experiment","run":{"command":["sweep"]},"needs":{"platform":{},"memory_gb":0},"resumable":false,"fan_out":{"pieces":[{"key":"a","args":["1"]}]}}`
	child := `{"name":"sweep","project":"proj","priority":"experiment","run":{"command":["sweep","1"]},"needs":{"platform":{},"memory_gb":0},"resumable":false}`
	dump := strings.Join([]string{
		`{"kind":"header","release":"r6.77","snapshot_at":"2026-12-08T11:00:00Z","marker":"normalized-state-v3"}`,
		`{"kind":"job","id":"donefan1","spec":` + spec + `,"state":"succeeded","queued":"2026-12-08T09:00:00Z","finished_at":"2026-12-08T09:30:00Z","fan_out_children":["donepc01"]}`,
		`{"kind":"job","id":"donepc01","spec":` + child + `,"state":"succeeded","queued":"2026-12-08T09:00:00Z","attempt":1,"batch_parent":"donefan1","piece":"a","finished_at":"2026-12-08T09:30:00Z"}`,
	}, "\n") + "\n"
	out := filepath.Join(t.TempDir(), "dump.jsonl")
	os.WriteFile(out, []byte(dump), 0o600)
	clock := contract.NewFakeClock(importAt)
	db := filepath.Join(t.TempDir(), "queue.db")
	if _, err := Import(out, db, clock); err != nil {
		t.Fatal(err)
	}
	q, err := core.Open(core.Config{DB: db, Clock: clock, Planner: startFirst{}, Variants: oneVariant, Register: func(e contract.Extension) (contract.Extension, error) { return e, nil },
		Blobs: storedBlobs{}, LegacyFingerprint: author.LegacyFingerprint, FileRetention: core.DefaultFileRetention})
	if err != nil {
		t.Fatal(err)
	}
	defer q.Close()
	c, err := q.Cancel(context.Background(), "donefan1")
	if err != nil {
		t.Fatal(err)
	}
	if c.Release == nil || *c.Release != "confirmed" {
		t.Fatalf("release %+v, want confirmed", c)
	}
}

// Only a production window r6.77 generated moves by the time since the
// snapshot. A caller's absolute start_by, which the export keeps in the
// spec, binds at its original time.
func TestImportMovesOnlyRelativeStartWindows(t *testing.T) {
	job := func(id, spec string) string {
		return `{"kind":"job","id":"` + id + `","spec":{"name":"serve","project":"proj","priority":"production","class":"production","run":{"command":["serve"]},"needs":{"platform":{},"memory_gb":0},"resumable":false` + spec + `},"state":"queued","queued":"2026-12-08T10:59:00Z","start_by":"2026-12-08T13:00:00Z"}`
	}
	dump := strings.Join([]string{
		`{"kind":"header","release":"r6.77","snapshot_at":"2026-12-08T11:00:00Z","marker":"normalized-state-v3"}`,
		job("absolut1", `,"start_by":"2026-12-08T13:00:00Z"`),
		job("relativ1", ""),
	}, "\n") + "\n"
	out := filepath.Join(t.TempDir(), "dump.jsonl")
	os.WriteFile(out, []byte(dump), 0o600)
	db := filepath.Join(t.TempDir(), "queue.db")
	// Two minutes after the snapshot.
	if _, err := Import(out, db, contract.NewFakeClock(time.Date(2026, 12, 8, 11, 2, 0, 0, time.UTC))); err != nil {
		t.Fatal(err)
	}
	d, err := store.Open(db, contract.NewFakeClock(importAt))
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	deadline := time.Date(2026, 12, 8, 13, 0, 0, 0, time.UTC)
	for id, want := range map[string]time.Time{"absolut1": deadline, "relativ1": deadline.Add(2 * time.Minute)} {
		var j *store.Job
		if err := d.Read(func(tx *store.Tx) (err error) { j, err = tx.Job(id); return err }); err != nil {
			t.Fatal(err)
		}
		if j.StartBy == nil || !j.StartBy.Equal(want) {
			t.Errorf("%s start_by %v, want %v", id, j.StartBy, want)
		}
	}
}

// r6.77 keeps running a dispatched piece after its fan-out pauses. The
// import requeues it, and its queued, stopping and undispatched siblings
// all hold the parent's pause: none is granted until the parent's timed
// pause ends, and then every piece resumes with it.
func TestImportedPiecesOfAPausedFanOutStayPaused(t *testing.T) {
	spec := `{"name":"sweep","project":"proj","priority":"experiment","run":{"command":["sweep"]},"needs":{"platform":{},"memory_gb":0},"resumable":false,"fan_out":{"pieces":[{"key":"a","args":["1"]},{"key":"b","args":["2"]},{"key":"c","args":["3"]},{"key":"d","args":["4"]}]}}`
	piece := func(id, key, arg, state string) string {
		return `{"kind":"job","id":"` + id + `","spec":{"name":"sweep","project":"proj","priority":"experiment","run":{"command":["sweep","` + arg + `"]},"needs":{"platform":{},"memory_gb":0},"resumable":false},"state":"` + state + `","queued":"2026-12-08T09:00:00Z","attempt":1,"batch_parent":"pausefan","piece":"` + key + `"}`
	}
	dump := strings.Join([]string{
		`{"kind":"header","release":"r6.77","snapshot_at":"2026-12-08T11:00:00Z","marker":"normalized-state-v3"}`,
		`{"kind":"job","id":"pausefan","spec":` + spec + `,"state":"paused","queued":"2026-12-08T09:00:00Z","pause":{"reason":"operator","until":"2026-12-08T13:00:00Z"},"pause_revision":1,"fan_out_children":["piecerun","piecequ1","piecestp"],"fan_out_next":3}`,
		piece("piecerun", "a", "1", "running"),
		piece("piecequ1", "b", "2", "queued"),
		piece("piecestp", "c", "3", "stopping"),
	}, "\n") + "\n"
	out := filepath.Join(t.TempDir(), "dump.jsonl")
	os.WriteFile(out, []byte(dump), 0o600)
	clock := contract.NewFakeClock(importAt)
	db := filepath.Join(t.TempDir(), "queue.db")
	rep, err := Import(out, db, clock)
	if err != nil {
		t.Fatal(err)
	}
	if rep.States["queued"] != 0 || rep.States["paused"] != 5 {
		t.Fatalf("report states %v, want all five paused", rep.States)
	}
	q, err := core.Open(core.Config{DB: db, Clock: clock, Planner: startFirst{}, Variants: oneVariant, Register: func(e contract.Extension) (contract.Extension, error) { return e, nil },
		Blobs: storedBlobs{}, LegacyFingerprint: author.LegacyFingerprint, FileRetention: core.DefaultFileRetention})
	if err != nil {
		t.Fatal(err)
	}
	defer q.Close()
	ctx := context.Background()
	parent, _ := q.Job(ctx, "pausefan")
	if parent.FanOut == nil || len(parent.FanOut.Children) != 4 {
		t.Fatalf("parent %+v", parent.FanOut)
	}
	for _, id := range parent.FanOut.Children {
		if c, _ := q.Job(ctx, id); c.State != contract.StatePaused {
			t.Fatalf("piece %s is %s, want paused", id, c.State)
		}
	}
	granted := map[string]bool{}
	round := func() {
		for _, d := range planStarts(t, q, "box", clock) {
			granted[d.Ref.Job] = true
		}
	}
	for range 3 {
		round()
		clock.Advance(10 * time.Minute)
	}
	if len(granted) > 0 {
		t.Fatalf("pieces of a paused fan-out were granted: %v", granted)
	}
	clock.Advance(time.Date(2026, 12, 8, 13, 0, 1, 0, time.UTC).Sub(clock.Now()))
	round()
	if parent, _ = q.Job(ctx, "pausefan"); parent.State == contract.StatePaused {
		t.Fatalf("the parent stayed paused past its until")
	}
	for _, id := range parent.FanOut.Children {
		if c, _ := q.Job(ctx, id); c.State == contract.StatePaused {
			t.Fatalf("piece %s stayed paused after its parent resumed", id)
		}
	}
	if len(granted) == 0 {
		t.Fatalf("no piece started after the parent resumed")
	}
}

// An imported r6.77 observation without its job still teaches duration on
// the effective target. Its peaks need the retained recipe to teach memory.
func TestImportedObservationWithoutRecipe(t *testing.T) {
	clock := contract.NewFakeClock(importAt)
	header := `{"kind":"header","release":"r6.77","snapshot_at":"2026-12-08T11:00:00Z","marker":"normalized-state-v3"}`
	kind := `{"os":"linux","arch":"amd64","platforms":["cpu","xpu"],"memory_layout":"discrete"}`
	machine := `{"kind":"machine","id":"xpu-box","inventory":{"kind":` + kind + `,"logical_cpus":24,"ram_bytes":68719476736,"devices":[{"id":"xpu:0","platform":"xpu","memory_bytes":25769803776}],"fingerprint":"hw"},"role":"node"}`
	obs := `{"kind":"observation","observation":{"job":"old01","work":"command:serve","variant":"linux/amd64/xpu/1","machine":"xpu-box","platform":` + kind +
		`,"fingerprint":"hw","at":"2026-12-08T10:00:00Z","outcome":"accepted","run":60000000000,"peaks":{"ram":{"bytes":2147483648,"clean":true},"card":{"bytes":6442450944,"clean":true}}}}`
	dump := filepath.Join(t.TempDir(), "dump.jsonl")
	os.WriteFile(dump, []byte(header+"\n"+machine+"\n"+obs+"\n"), 0o600)
	db := filepath.Join(t.TempDir(), "queue.db")
	if _, err := Import(dump, db, clock); err != nil {
		t.Fatal(err)
	}
	var est contract.Estimator
	q, err := core.Open(core.Config{DB: db, Clock: clock, Planner: startFirst{}, Variants: oneVariant, Register: func(e contract.Extension) (contract.Extension, error) { return e, nil },
		LegacyFingerprint: author.LegacyFingerprint, FileRetention: core.DefaultFileRetention,
		Learn: func(prior *learn.State, o []contract.Observation, now time.Time) contract.Estimator {
			est = learn.Build(prior, o, now)
			return est
		}})
	if err != nil {
		t.Fatal(err)
	}
	defer q.Close()
	if err := q.Tick(context.Background()); err != nil || est == nil {
		t.Fatalf("no estimator after a plan pass: %v", err)
	}
	var live contract.Inventory
	json.Unmarshal([]byte(`{"kind":`+kind+`}`), &live)
	m := contract.MachineView{ID: "xpu-box", Inventory: live}
	anyOS := contract.Variant{Target: contract.ExecutionTarget{Platform: "xpu"}, Cards: 1}
	if e := est.Estimate("new01", "command:serve", "recipe:serve", anyOS, m, 0); e.PeakHost != live.RAMBytes || e.PeakCard != 0 || e.CardSource != contract.MemoryCapacity || e.Duration != time.Minute {
		t.Fatalf("estimate from the imported attempt: host %d, card %d, run %v", e.PeakHost, e.PeakCard, e.Duration)
	}
}

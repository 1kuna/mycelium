package core

import (
	"context"
	"maps"
	"testing"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/store"
)

// survivingBlobs refuses decisions whose files have no second copy yet.
type survivingBlobs struct {
	*fakeBlobs
	pending bool
	policy  contract.Policy
	asked   []contract.OwnedFile
}

func (b *survivingBlobs) Named([]contract.OwnedFile)  {}
func (b *survivingBlobs) UsePolicy(p contract.Policy) { b.policy = p }
func (b *survivingBlobs) Protect(_ context.Context, files []contract.OwnedFile) error {
	b.asked = files
	if b.pending {
		return apiErr(503, contract.CodeFileCopyPending, "still being copied")
	}
	return nil
}

func TestNothingIsDecidedBeforeItsFilesWouldSurvive(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	b := &survivingBlobs{fakeBlobs: e.blobs, pending: true}
	e.cfg.Blobs = b
	e.reopen()
	input, output := ref(1), ref(2)
	e.blobs.add(input, output)
	s := spec("true")
	s.Files, s.Outputs = contract.FileManifest{"in": input}, map[string]string{"out": "out"}
	if _, err := e.q.Submit(e.ctx, contract.SubmitRequest{Spec: s}); code(err) != contract.CodeFileCopyPending {
		t.Fatalf("submitted before its input was safe: %v", err)
	}
	if len(e.q.jobs) != 0 {
		t.Fatal("the refused job exists")
	}
	b.pending = false
	j := e.submit(s)
	r := e.start("m", "s")
	b.pending = true
	outputs := contract.FileManifest{"out": output}
	if err := e.complete("m", "s", r, true, contract.OutcomeAccepted, outputs); code(err) != contract.CodeFileCopyPending {
		t.Fatalf("completed before its output was safe: %v", err)
	}
	if got := e.job(j.ID); got.State != contract.StateRunning {
		t.Fatalf("state %s", got.State)
	}
	b.pending = false
	must(t, e.complete("m", "s", r, true, contract.OutcomeAccepted, outputs))
	if len(b.asked) != 1 || b.asked[0].FileRef != output || !maps.Equal(b.asked[0].For, s.FileOwners()) {
		t.Fatalf("asked for %+v", b.asked)
	}
	if got := e.job(j.ID); got.State != contract.StateSucceeded {
		t.Fatalf("state %s", got.State)
	}
}

// A file keeps everyone it was stored for, whichever came first.
func TestAFileKeepsItsOwners(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	f := ref(1)
	e.blobs.add(f)
	must(t, e.q.FileStored(e.ctx, f))
	for _, at := range []struct {
		project string
		step    time.Duration
	}{{"a", time.Second}, {"b", 0}, {"c", -time.Minute}} { // the clock can step back
		e.clock.Advance(at.step)
		s := spec("true")
		s.Project, s.Files = at.project, contract.FileManifest{"in": f}
		e.submit(s)
	}
	must(t, e.q.FileStored(e.ctx, f))
	files, err := e.q.OwnedFiles()
	must(t, err)
	want := map[string]int{"project:a": 1, "project:b": 1, "project:c": 1}
	if len(files) != 1 || files[0].FileRef != f || !maps.Equal(files[0].For, want) {
		t.Fatalf("files %+v", files)
	}
	var row store.File
	must(t, e.q.read(func(tx *store.Tx) error { _, err := tx.Get(store.Files, f.SHA256, &row); return err }))
	if want := t0.Add(time.Second); !row.Seen.Equal(want) {
		t.Fatalf("seen %s, want %s", row.Seen, want)
	}
}

func TestStorageRules(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	b := &survivingBlobs{fakeBlobs: e.blobs}
	e.cfg.Blobs = b
	e.reopen()
	_, err := e.q.SetPolicy(e.ctx, []byte("version: 1\nprojects:\n  some: {stored_on: [near]}\n  none: {stored_on: []}\n  open: {}\n"), 0)
	must(t, err)
	b.policy = contract.Policy{}
	e.reopen() // the store hears the rules again
	owners := func(projects ...string) map[string]int {
		all := map[string]int{}
		for _, p := range projects {
			maps.Copy(all, contract.Spec{Project: p}.FileOwners())
		}
		return all
	}
	private := contract.Spec{Project: "open", WorkerData: contract.WorkerDataEphemeral}.FileOwners()
	for _, tc := range []struct {
		owners    map[string]int
		near, far bool
	}{
		{owners("some"), true, false},
		{owners("none"), false, false},
		{owners("open"), true, true},
		{owners("open", "some"), true, false},
		{owners("unruled"), true, true},
		{map[string]int{contract.OwnerFleet: 1}, true, true},
		{private, false, false},
	} {
		if near, far := b.policy.Stores(tc.owners, "near"), b.policy.Stores(tc.owners, "far"); near != tc.near || far != tc.far {
			t.Errorf("%v: near %v, far %v", tc.owners, near, far)
		}
	}
}

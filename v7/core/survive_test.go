package core

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"maps"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"mycelium/v7/contract"
	buildenv "mycelium/v7/env"
	"mycelium/v7/files"
	"mycelium/v7/store"
)

// survivingBlobs refuses decisions whose files have no second copy yet.
type survivingBlobs struct {
	*fakeBlobs
	pending bool
	damaged bool
	away    bool // private files can't be kept
	policy  contract.Policy
	asked   []contract.OwnedFile
}

func (b *survivingBlobs) Named([]contract.OwnedFile) {}
func (b *survivingBlobs) Takes(owners map[string]int) error {
	if b.away && owners["private"] != 0 {
		return apiErr(507, contract.CodeFileStaysHome, "not here")
	}
	return nil
}
func (b *survivingBlobs) UsePolicy(p contract.Policy) { b.policy = p }
func (b *survivingBlobs) Protect(_ context.Context, files []contract.OwnedFile) error {
	b.asked = files
	if b.damaged {
		return apiErr(503, contract.CodeFileStoreBusy, "the only copy is damaged")
	}
	if b.pending {
		return apiErr(503, contract.CodeFileCopyPending, "still being copied")
	}
	return nil
}

type sweepDuringProtection struct {
	*files.Store
	afterProtect func()
}

func (b *sweepDuringProtection) Protect(ctx context.Context, refs []contract.OwnedFile) error {
	if err := b.Store.Protect(ctx, refs); err != nil {
		return err
	}
	if b.afterProtect != nil {
		b.afterProtect()
	}
	return nil
}

func TestExtensionRegistrationRacesFileSweep(t *testing.T) {
	for _, tc := range []struct {
		name        string
		finishEarly bool
	}{
		{"condemned", false},
		{"already removed", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := newEnv(t)
			s, err := files.OpenStore(t.TempDir(), 1)
			must(t, err)
			blobs := &sweepDuringProtection{Store: s}
			e.cfg.Blobs, e.cfg.Register = blobs, buildenv.Register
			e.reopen()

			ctx := t.Context()
			data := "extension asset"
			ref := contract.FileRef{SHA256: fmt.Sprintf("%x", sha256.Sum256([]byte(data))), SizeBytes: int64(len(data))}
			upload := func() {
				must(t, blobs.Put(ctx, strings.NewReader(data), ref))
				must(t, e.q.FileStored(ctx, ref))
			}
			upload()
			e.clock.Advance(DefaultFileRetention + time.Hour)
			x := contract.Extension{Files: map[string][]byte{"extension.yaml": []byte(fmt.Sprintf(`name: tool
version: "1"
purpose: use an asset
platforms: [cpu]
run: [cat, asset]
assets:
  asset: {sha256: %s, size_bytes: %d}
`, ref.SHA256, ref.SizeBytes))}}

			finish := func() {
				must(t, blobs.Remove(ctx, ref))
				must(t, e.q.FinishFileSweep(ctx, []contract.FileRef{ref}))
			}
			blobs.afterProtect = func() {
				refs, err := e.q.CondemnFiles(ctx, e.clock.Now().Add(-DefaultFileRetention))
				must(t, err)
				if len(refs) != 1 || refs[0] != ref {
					t.Fatalf("sweep candidates: %v", refs)
				}
				if tc.finishEarly {
					finish()
				}
			}
			_, err = e.q.AddExtension(ctx, x)
			blobs.afterProtect = nil
			if !tc.finishEarly {
				finish()
			}
			present, statErr := blobs.Stat(ctx, ref)
			must(t, statErr)
			if code(err) != contract.CodeFileStoreBusy || !strings.Contains(err.Error(), `"asset" (`+ref.SHA256) || present {
				t.Fatalf("registration returned %v, asset present after sweep: %v", err, present)
			}
			if _, err := e.q.Extension(ctx, "tool@1"); code(err) != "extension_unknown" {
				t.Fatalf("extension lookup after refusal: %v", err)
			}
			if _, err := e.q.AddExtension(ctx, x); code(err) != contract.CodeFileStoreBusy {
				t.Fatalf("registration retried without re-uploading: %v", err)
			}
			upload()
			_, err = e.q.AddExtension(ctx, x)
			must(t, err)
			e.clock.Advance(DefaultFileRetention + time.Hour)
			refs, err := e.q.CondemnFiles(ctx, e.clock.Now().Add(-DefaultFileRetention))
			must(t, err)
			if len(refs) != 0 {
				t.Fatalf("sweep condemned a registered extension's asset: %v", refs)
			}
		})
	}
}

// The queue's machine lost an asset, and the share lacks it or is down. Another
// machine's copy is enough to register. Without one, the answer names the asset,
// and uploading it again is all it takes.
func TestExtensionRegistrationWithoutTheQueuesOwnCopy(t *testing.T) {
	for _, tc := range []struct {
		name            string
		down, elsewhere bool
	}{
		{"share lacks it, a machine has it", false, true},
		{"share down, a machine has it", true, true},
		{"share lacks it, nobody has it", false, false},
		{"share down, nobody has it", true, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			e := newEnv(t)
			root, share := t.TempDir(), filepath.Join(t.TempDir(), "share")
			must(t, os.Mkdir(share, 0o700))
			s, err := files.OpenStore(root, 1)
			must(t, err)
			e.cfg.Blobs = s
			e.reopen()
			s.WithColdTier(share, "", 1, e.q, e.clock, nil)

			ctx, data := t.Context(), "extension asset"
			ref := contract.FileRef{SHA256: fmt.Sprintf("%x", sha256.Sum256([]byte(data))), SizeBytes: int64(len(data))}
			upload := func() {
				must(t, s.Put(ctx, strings.NewReader(data), ref))
				must(t, e.q.FileStored(ctx, ref))
			}
			upload()
			must(t, os.Remove(filepath.Join(root, "blobs", ref.SHA256[:2], ref.SHA256)))
			if tc.down {
				must(t, os.Remove(share))
			}
			if tc.elsewhere {
				held, kept := []contract.FileRef{ref}, []string{ref.SHA256}
				body, err := json.Marshal(contract.Holdings{Machine: "m1", Session: "s1", Version: contract.HoldingsVersion(held, kept), Files: held, Kept: kept,
					Peer: &contract.PeerEndpoint{Port: 1, Pin: ref.SHA256}})
				must(t, err)
				reply := httptest.NewRecorder()
				s.Handler().ServeHTTP(reply, httptest.NewRequest(http.MethodPost, "/api/files/holdings", bytes.NewReader(body)))
				if reply.Code != http.StatusOK {
					t.Fatalf("the machine's report: %d %s", reply.Code, reply.Body)
				}
			}
			x := contract.Extension{Name: "x", Version: "1", Digest: strings.Repeat("a", 64), Assets: contract.FileManifest{"weights.bin": ref}}
			for range 2 { // time alone doesn't bring it back
				_, err = e.q.AddExtension(ctx, x)
				if tc.elsewhere {
					must(t, err)
					return
				}
				if code(err) != contract.CodeFileStoreUnavailable || !strings.Contains(err.Error(), `"weights.bin" (`+ref.SHA256) || !strings.Contains(err.Error(), "myce file put") {
					t.Fatalf("registration without the asset: %v", err)
				}
				e.clock.Advance(24 * time.Hour)
			}
			upload()
			_, err = e.q.AddExtension(ctx, x)
			must(t, err)
		})
	}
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
	x := contract.Extension{Name: "x", Version: "1", Digest: ref(3).SHA256, Assets: contract.FileManifest{"a": input}}
	if _, err := e.q.AddExtension(e.ctx, x); code(err) != contract.CodeFileCopyPending {
		t.Fatalf("registered before its files were safe: %v", err)
	}
	b.pending = false
	_, err := e.q.AddExtension(e.ctx, x)
	must(t, err)
	b.pending = true // registered already
	_, err = e.q.AddExtension(e.ctx, x)
	must(t, err)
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

// Away from home and without the NAS, the queue takes no private file. One that
// was sent goes, unless other work named it. Other jobs go on, and a private
// result waits with its worker.
func TestPrivateFilesWaitForTheirPlace(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	b := &survivingBlobs{fakeBlobs: e.blobs}
	e.cfg.Blobs = b
	e.reopen()
	private := spec("true")
	private.WorkerData, private.Files, private.Outputs = contract.WorkerDataEphemeral, contract.FileManifest{"in": ref(1)}, map[string]string{"out": "out"}
	e.blobs.add(ref(1), ref(2), ref(3), ref(4))
	j := e.submit(private)
	r := e.start("m", "s")

	b.away = true
	for _, f := range []contract.FileRef{ref(2), ref(3), ref(4)} {
		must(t, e.q.FileStored(e.ctx, f))
	}
	open := spec("true")
	open.Files = contract.FileManifest{"in": ref(3)}
	e.submit(open)
	private.Name, private.Files = "late", contract.FileManifest{"in": ref(2), "shared": ref(3)}
	if _, err := e.q.Submit(e.ctx, contract.SubmitRequest{Spec: private}); code(err) != contract.CodeFileStaysHome {
		t.Fatalf("a private file is kept away from home: %v", err)
	}
	outputs := contract.FileManifest{"out": ref(4)}
	if err := e.complete("m", "s", r, true, contract.OutcomeAccepted, outputs); code(err) != contract.CodeFileStaysHome {
		t.Fatalf("a private result is kept away from home: %v", err)
	}
	select {
	case <-e.q.FilesDropped():
	default:
		t.Error("no sweep comes")
	}
	gone, err := e.q.CondemnFiles(e.ctx, time.Time{})
	must(t, err)
	if len(gone) != 2 || slices.Contains(gone, ref(1)) || slices.Contains(gone, ref(3)) {
		t.Errorf("removed: %v", gone)
	}
	e.blobs.expire(gone...)
	must(t, e.q.FinishFileSweep(e.ctx, gone))

	// Its worker learns that without sending the file again, and does so once.
	if err := e.complete("m", "s", r, true, contract.OutcomeAccepted, outputs); code(err) != contract.CodeFileStaysHome {
		t.Fatal(err)
	}
	b.away = false
	if err := e.complete("m", "s", r, true, contract.OutcomeAccepted, outputs); code(err) != contract.CodeFileStoreBusy {
		t.Fatal(err)
	}
	e.blobs.add(ref(4))
	must(t, e.complete("m", "s", r, true, contract.OutcomeAccepted, outputs))
	if got := e.job(j.ID); got.State != contract.StateSucceeded {
		t.Errorf("state %s", got.State)
	}
}

// What another machine hands back is judged by whose it is.
func TestOwnersOfWhatIsHandedBack(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	e.blobs.add(ref(1), ref(2))
	must(t, e.q.FileStored(e.ctx, ref(2)))
	open, private := spec("true"), spec("true")
	open.Files = contract.FileManifest{"in": ref(1)}
	private.Name, private.Project, private.WorkerData = "private", "elsewhere", contract.WorkerDataEphemeral
	e.submit(open)
	e.submit(private)
	for sha, want := range map[string]map[string]int{ref(1).SHA256: open.FileOwners(), ref(2).SHA256: nil, ref(3).SHA256: nil} {
		if got, err := e.q.FileOwners(sha); err != nil || !maps.Equal(got, want) {
			t.Errorf("%s: %v, want %v: %v", sha[:4], got, want, err)
		}
	}
	for project, want := range map[string]map[string]int{open.Project: open.FileOwners(), "elsewhere": private.FileOwners(), "unknown": nil} {
		if got := e.q.ProjectOwners(func(p string) bool { return p == project }); !maps.Equal(got, want) {
			t.Errorf("%s: %v, want %v", project, got, want)
		}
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
	recorded := func() map[contract.FileRef]map[string]int {
		files, err := e.q.OwnedFiles()
		must(t, err)
		all := map[contract.FileRef]map[string]int{}
		for _, f := range files {
			all[f.FileRef] = f.For
		}
		return all
	}
	want := map[string]int{"project:a": 1, "project:b": 1, "project:c": 1}
	if all := recorded(); len(all) != 1 || !maps.Equal(all[f], want) {
		t.Fatalf("files %+v", all)
	}
	var row store.File
	must(t, e.q.read(func(tx *store.Tx) error { _, err := tx.Get(store.Files, f.SHA256, &row); return err }))
	if want := t0.Add(time.Second); !row.Seen.Equal(want) {
		t.Fatalf("seen %s, want %s", row.Seen, want)
	}

	// A release from before owners noted none. The next start finds them in
	// its jobs.
	production, nobodys := ref(2), ref(3)
	e.blobs.add(production, nobodys)
	s := spec("true")
	s.Project, s.Class, s.Files = "d", "production", contract.FileManifest{"in": production}
	e.submit(s)
	_, err := e.q.db.Write(func(tx *store.Tx) error {
		for _, f := range []contract.FileRef{f, production, nobodys} {
			if err := tx.Put(store.Files, f.SHA256, store.File{OwnedFile: contract.OwnedFile{FileRef: f}, Seen: row.Seen}, row.Seen.UnixNano()); err != nil {
				return err
			}
		}
		return nil
	})
	must(t, err)
	e.reopen()
	s = spec("true") // names one before the queue has looked
	s.Project, s.Files = "early", contract.FileManifest{"in": f}
	e.submit(s)
	want["project:early"] = 1
	must(t, e.q.read(func(tx *store.Tx) error { _, err := tx.Get(store.Files, f.SHA256, &row); return err }))
	if (contract.Policy{}).Stores(row.For, "m") {
		t.Fatalf("%v: may go anywhere before anyone knows whose it was", row.For)
	}
	all := recorded()
	if !maps.Equal(all[f], want) || !maps.Equal(all[production], map[string]int{"project:d": 1, "production:d": 1}) || all[nobodys] == nil || len(all[nobodys]) != 0 {
		t.Fatalf("files after the update %+v", all)
	}
	must(t, e.q.read(func(tx *store.Tx) error { _, err := tx.Get(store.Files, f.SHA256, &row); return err }))
	if want := t0.Add(time.Second); !row.Seen.Equal(want) {
		t.Fatalf("seen %s, want %s", row.Seen, want)
	}

	// A project that names it later joins them, even once nobody held it.
	_, err = e.q.db.Write(func(tx *store.Tx) error { return tx.DropFiles(f) })
	must(t, err)
	s = spec("true")
	s.Project, s.Files = "late", contract.FileManifest{"in": f}
	e.submit(s)
	want["project:late"] = 1
	if all := recorded(); !maps.Equal(all[f], want) {
		t.Fatalf("files %+v, want %+v", all[f], want)
	}
}

func TestASubmissionWaitsForItsWheels(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	pending := apiErr(503, contract.CodeFileCopyPending, "still being copied")
	e.q.cfg.CheckInputs = func(context.Context, contract.Spec) []error { return []error{pending} }
	// A receiver hears of a job refused for good, not of one to send again.
	if _, err := e.q.Submit(e.ctx, contract.SubmitRequest{Spec: spec("true"), NotifyTarget: "t"}); code(err) != contract.CodeFileCopyPending {
		t.Fatalf("submitted before its wheels were safe: %v", err)
	}
	if len(e.q.jobs) != 0 {
		t.Fatal("the refused job exists")
	}

	// The time limits of its files and wheels begin at once.
	b := &survivingBlobs{fakeBlobs: e.blobs, pending: true}
	e.q.cfg.Blobs = b
	checked := 0
	e.q.cfg.CheckInputs = func(context.Context, contract.Spec) []error { checked++; return []error{pending} }
	e.blobs.add(ref(5))
	s := spec("true")
	s.Files = contract.FileManifest{"in": ref(5)}
	if _, err := e.q.Submit(e.ctx, contract.SubmitRequest{Spec: s}); code(err) != contract.CodeFileCopyPending || checked != 1 || len(b.asked) != 1 {
		t.Errorf("the wheels waited for the files: %v", err)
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
	production := func(project string) map[string]int {
		return contract.Spec{Project: project, Class: "production"}.FileOwners()
	}
	mixed := production("unruled")
	maps.Copy(mixed, owners("open"))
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
		{production("some"), true, false},
		{production("none"), false, false},
		{production("open"), false, false},
		{production("unruled"), false, false},
		{mixed, false, false},
	} {
		if near, far := b.policy.Stores(tc.owners, "near"), b.policy.Stores(tc.owners, "far"); near != tc.near || far != tc.far {
			t.Errorf("%v: near %v, far %v", tc.owners, near, far)
		}
	}
}

// Releases refuse a rule they don't know, so they get the policy without it.
func TestAnEarlierReleaseOpensAPolicyWithNewerRules(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	// Names defined in a rule that goes are used by others.
	doc := `version: 1
# why
extension_device_holds: [{machine: m, identity: card, digest: ` + ref(1).SHA256 + `}]
projects:
  some: &base {stored_on: &near [near], max_concurrent: 2, classes: {experiment: {allowed_machines: *near}}}
  open: {allowed_machines: *near}
  like: {<<: *base, max_concurrent: 3}
machines: {m: {classes: [&class production]}}
tiers: [*class]
`
	p, err := e.q.SetPolicy(e.ctx, []byte(doc), 0)
	must(t, err)
	p.Warning = "" // about setting it, not part of it
	e.reopen()
	after, text, err := e.q.Policy(e.ctx)
	must(t, err)
	if string(text) != doc || !reflect.DeepEqual(after, p) || len(p.MachineClasses) != 1 || len(p.StoredOn) != 2 {
		t.Fatalf("reopened with %q\n%+v, want %+v", text, after, p)
	}
	older := e.q.policyDoc.YAML
	got, err := parsePolicy([]byte(older))
	must(t, err)
	p.Revision, p.StoredOn, p.MachineClasses = 0, nil, nil
	if !reflect.DeepEqual(got, p) || strings.Contains(older, "stored_on") || strings.Contains(older, "machines: {") || strings.ContainsAny(older, "&*") {
		t.Fatalf("an earlier release reads %q", older)
	}
}

// The worker deletes an item's files before it settles, so nobody can send a
// damaged result again. The item runs again.
func TestAPipelineItemWhoseResultIsLostRunsAgain(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	b := &survivingBlobs{fakeBlobs: e.blobs}
	e.cfg.Blobs = b
	e.reopen()
	f := pipelineOn(e, 1, 0, inventory)
	first := f.pull(f.worker).Tasks[0].Ref
	b.damaged = true
	f.finish(f.worker, first, "")
	b.damaged = false
	again := f.pull(f.worker).Tasks
	if len(again) != 1 || again[0].Ref.Job != first.Job || again[0].Ref.Attempt != first.Attempt+1 {
		t.Fatalf("leased %+v after %+v", again, first)
	}
	f.finish(f.worker, again[0].Ref, "")
	if got := e.job(first.Job); got.State != contract.StateSucceeded {
		t.Fatalf("state %s", got.State)
	}
}

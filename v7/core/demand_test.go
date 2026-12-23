package core

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"modernc.org/sqlite"
	sqlite3 "modernc.org/sqlite/lib"

	"mycelium/v7/contract"
	environment "mycelium/v7/env"
	"mycelium/v7/internal/command"
	"mycelium/v7/internal/paged"
	"mycelium/v7/localfs"
	"mycelium/v7/store"
)

func testDemandReader(t *testing.T, e *executor) *demandReader {
	return &demandReader{clock: contract.SystemClock{}, data: e.data, dir: t.TempDir(), cluster: "test", barrier: func(context.Context) (uint64, uint64, error) {
		root := e.data.Current()
		return root.Index, root.Term, nil
	}}
}

func readWorkerDemand(t *testing.T, e *executor, reply contract.CheckinReply) map[string]string {
	t.Helper()
	if reply.Demand == nil || len(reply.Needed) != 0 {
		t.Fatalf("missing version or inline demand: %v, %d", reply.Demand, len(reply.Needed))
	}
	reader := testDemandReader(t, e)
	out := map[string]string{}
	digest := contract.DemandDigest(*reply.Demand)
	var size int64
	var last string
	for n := int64(0); ; n++ {
		got, err := reader.fetch(t.Context(), *reply.Demand, n)
		must(t, err)
		if got.Pending || got.Manifest.Version != *reply.Demand {
			t.Fatal("unexpected pending or wrong manifest")
		}
		if page := got.Page; page != nil {
			raw, err := json.Marshal(page)
			must(t, err)
			if page.Ordinal != n || len(raw) > contract.DemandPageLimit || page.Digest(digest) != page.Checksum {
				t.Fatal("bad page")
			}
			digest = page.Checksum
			size += int64(len(raw))
			for _, entry := range page.Entries {
				if entry.Key <= last {
					t.Fatal("unordered key")
				}
				last = entry.Key
				out[entry.Key] = entry.Class
			}
		}
		if n+1 >= got.Manifest.Pages {
			if size != got.Manifest.Bytes || digest != got.Manifest.Digest {
				t.Fatal("bad seal")
			}
			t.Logf("delivered %d keys in %d pages, %d bytes", len(out), got.Manifest.Pages, size)
			return out
		}
	}
}
func demandSpec(pieces, files, base int) contract.Spec {
	s := spec("run")
	s.Files = contract.FileManifest{}
	for i := range files {
		s.Files[fmt.Sprintf("input/%04d", i)] = ref(base + i + 1)
	}
	if pieces != 0 {
		s.FanOut = new(contract.FanOut)
		for i := range pieces {
			s.FanOut.Pieces = append(s.FanOut.Pieces, contract.FanOutPiece{Key: fmt.Sprintf("p%03d", i)})
		}
	}
	return s
}

func demandOracle(t *testing.T) *env {
	e := newEnv(t)
	e.q.mu.Lock()
	e.q.planning = true
	e.q.legacyPlacement = true // the replicated executor plans by the committed rules
	e.q.cfg.Variants = environment.Variants
	e.q.cfg.Register = environment.Register
	e.q.mu.Unlock()
	return e
}

func compareDemand(t *testing.T, e *env, r *executor, round uint64) contract.CheckinReply {
	t.Helper()
	reply := checkinCommand(t, r, workerRound(round), 2)
	got := readWorkerDemand(t, r, reply)
	e.q.mu.Lock()
	want := e.q.neededKeys(true)
	wantLive := e.q.neededKeys(false)
	e.q.mu.Unlock()
	must(t, r.data.ReadControl(t.Context(), func(v *paged.View) error {
		gotLive, err := r.planDemand(v)
		if err != nil {
			return err
		}
		if !maps.Equal(gotLive, wantLive) {
			t.Fatalf("live demand differs across %d keys", len(wantLive))
		}
		return nil
	}))
	if !maps.Equal(want, got) {
		for k, v := range want {
			if got[k] != v {
				t.Fatalf("key %s class %q, want %q (%d vs %d)", k, got[k], v, len(got), len(want))
			}
		}
		t.Fatalf("extra claims: %d vs %d", len(got), len(want))
	}
	return reply
}

var demandLimits = paged.Limits{DiskBytes: 4 << 30, SnapshotBytes: 1 << 30, PinnedBytes: 1 << 30, Lifetime: time.Minute}

func TestDemandEnvelope(t *testing.T) {
	t.Parallel()
	// Keep two demand pages and shared-file fan-out here. The release
	// envelope still covers the largest fan-out and final demand.
	testDemandEnvelope(t, []bool{true, false}, [][3]int{{1, 0, 1}, {16, 512, 1}, {0, 16, 7}}, true)
}

func testDemandEnvelope(t *testing.T, seeds []bool, sizes [][3]int, compareEachRound bool) {
	for _, migrated := range seeds {
		for _, size := range sizes {
			pieces, files, submissions := size[0], size[1], size[2]
			t.Run(fmt.Sprintf("seed=%t/%dx%dx%d", migrated, pieces, files, submissions), func(t *testing.T) {
				t.Parallel()
				e := demandOracle(t)
				var r *executor
				if !migrated {
					r = executorWithLimits(t, t.TempDir(), demandLimits)
					commandBase(t, r)
				}
				for i := range submissions {
					s := demandSpec(pieces, files, i*files)
					e.blobs.add(refs(s.Files)...)
					e.submit(s)
					if !migrated {
						_, _, err := workerCommand(t, r, command.Submit, s, 2)
						must(t, err)
						if compareEachRound || i+1 == submissions {
							compareDemand(t, e, r, uint64(i+1))
						}
						must(t, r.data.Collect(t.Context()))
					}
				}
				if migrated {
					dir := t.TempDir()
					r = executorWithLimits(t, dir, demandLimits)
					var peak int64
					var checkpoints int
					measure := func() {
						entries, err := os.ReadDir(dir)
						must(t, err)
						var size int64
						for _, entry := range entries {
							info, err := entry.Info()
							must(t, err)
							size += info.Size()
						}
						checkpoints++
						peak = max(peak, size)
					}
					r.data.SeedCheckpoint = measure
					_, journal, _ := migrateInto(t, e, r)
					must(t, journal.Close())
					root := r.data.Current()
					measure()
					t.Logf("seed root %d bytes, peak database and WAL %d over %d checkpoints", root.Bytes, peak, checkpoints)
					if peak > 512<<20 || checkpoints < 2 {
						t.Fatalf("seed scratch peaked at %d bytes in %d checkpoints", peak, checkpoints)
					}
					must(t, r.data.Close())
					r = executorWithLimits(t, dir, demandLimits)
					if r.data.Current() != root {
						t.Fatal("reopened root differs")
					}
					compareDemand(t, e, r, 1)
				}
				if pieces > 1 {
					must(t, r.data.Read(t.Context(), func(v *paged.View) error {
						var count int
						k := paged.Key{Space: paged.Manifest}
						for {
							rec, err := v.Next(k)
							if err != nil {
								return err
							}
							if rec.Space != paged.Manifest {
								break
							}
							count++
							k = rec.Key
						}
						if count != files {
							t.Fatalf("%d derived rows for %d shared files", count, files)
						}
						return nil
					}))
				}
				checkPools(t, r)
			})
		}
	}
}
func demandBundle(version int) contract.Extension {
	doc := fmt.Sprintf(`name: shared
version: '%d'
purpose: test
variants:
  - target: {os: linux, arch: amd64, platform: cpu}
    environments:
      one: {lock_file: requirements.txt, python: '3.12'}
    execution: {main: {command: [run], environment: one}}
`, version)
	return contract.Extension{Files: map[string][]byte{"extension.yaml": []byte(doc), "requirements.txt": []byte(fmt.Sprintf("# revision %d\n", version))}}
}

func TestDemandTransitions(t *testing.T) {
	t.Parallel()
	for _, migrated := range []bool{true, false} {
		t.Run(fmt.Sprintf("seed=%t", migrated), func(t *testing.T) {
			e := demandOracle(t)
			s := demandSpec(2, 2, 0)
			s.Files[piecePrefix+"p000/input/0000"] = ref(3)
			s.Files[piecePrefix+"p001/input/0000"] = ref(4)
			s.SharedInputs = map[string]contract.SharedInput{"uploaded": {SHA256: ref(5).SHA256, SizeBytes: 5}}
			s.SubmissionKey = "pieces"
			e.blobs.add(ref(1), ref(2), ref(3), ref(4), ref(5))
			original := e.submit(s)
			_, err := e.q.AddExtension(t.Context(), demandBundle(1))
			must(t, err)
			var r *executor
			id := original.ID
			if migrated {
				var journal *store.Journal
				r, journal, _ = migrateCommands(t, e)
				must(t, journal.Close())
			} else {
				r = testExecutor(t, t.TempDir())
				commandBase(t, r)
				_, f := jobCommandAt(t, r, command.Request{Op: command.Submit}, s, workerChoices(r, 2))
				id = derivedID(f.Seed, "job", 0)
				_, _, err = workerCommand(t, r, command.AddExtension, demandBundle(1), 2)
				must(t, err)
			}
			reply := compareDemand(t, e, r, 1)
			first := *reply.Demand
			reader := testDemandReader(t, r)
			var recipe string
			for _, variant := range e.q.exts[e.q.latestExt["shared"]].Variants {
				recipe = variant.Environments["one"].Key
			}
			if recipe == "" {
				t.Fatal("missing recipe")
			}
			pairs := []contract.DemandPair{{Key: contract.FileKey(ref(1))}, {Key: contract.FileKey(ref(3))}, {Key: recipe}, {Key: "image", ProtectionKey: contract.RegisteredImageProtection(recipe)}, {Key: "absent"}}
			answer, err := reader.confirm(t.Context(), contract.DemandRequest{Binding: *reply.Binding, ID: "first", Keys: pairs})
			must(t, err)
			if fmt.Sprint(answer.Held) != "[true true true true false]" {
				t.Fatal(answer.Held)
			}
			_, _, err = workerCommand(t, r, command.Submit, s, 2)
			must(t, err)
			if e.submit(s).ID != original.ID {
				t.Fatal("retry changed job")
			}
			if *compareDemand(t, e, r, 2).Demand != first {
				t.Fatal("retry changed version")
			}
			for i, op := range []command.Op{command.Pause, command.Resume, command.Cancel} {
				var body any
				switch op {
				case command.Pause:
					req := contract.PauseJobRequest{Reason: "hold"}
					_, err = e.q.Pause(t.Context(), original.ID, req)
					body = req
				case command.Resume:
					req := contract.ResumeJobRequest{IfRevision: 1}
					_, err = e.q.Resume(t.Context(), original.ID, req)
					body = req
				case command.Cancel:
					_, err = e.q.Cancel(t.Context(), original.ID)
				}
				must(t, err)
				jobCommandAt(t, r, command.Request{Op: op, First: id}, body, workerChoices(r, 2))
				compareDemand(t, e, r, uint64(i+3))
			}
		})
	}
}

func TestDemandProductionImageEviction(t *testing.T) {
	t.Parallel()
	for _, migrated := range []bool{true, false} {
		t.Run(fmt.Sprintf("seed=%t", migrated), func(t *testing.T) {
			e := demandOracle(t)
			var r *executor
			if !migrated {
				r = testExecutor(t, t.TempDir())
				commandBase(t, r)
			}
			var digests []string
			var pairs []contract.DemandPair
			for version := 1; version <= 2; version++ {
				bundle := demandBundle(version)
				_, err := e.q.AddExtension(t.Context(), bundle)
				must(t, err)
				digest := e.q.latestExt["shared"]
				recipe := e.q.exts[digest].Variants[0].Environments["one"]
				digests = append(digests, digest)
				pairs = append(pairs, contract.DemandPair{
					Key:           fmt.Sprintf("image-%d", version),
					ProtectionKey: contract.RegisteredImageProtection(recipe.Key),
				})
				if !migrated {
					_, _, err = workerCommand(t, r, command.AddExtension, bundle, 2)
					must(t, err)
				}
			}

			// A recently finished production attempt used the historical digest.
			finished := t0.Add(-time.Minute)
			started := finished.Add(-time.Minute)
			j := store.Job{ID: "1111111111111111", State: contract.StateSucceeded, FinishedAt: &finished, Spec: contract.Spec{Class: "production", ExtensionDigest: digests[0], Project: "p"}}
			a := store.Attempt{Ref: contract.AttemptRef{Job: j.ID, Attempt: 1}, Machine: "worker", Session: "first", Class: "production", StartedAt: &started, EndedAt: &finished, Released: true}
			must(t, e.q.write(func(tx *store.Tx) error {
				if err := tx.PutJob(&j); err != nil {
					return err
				}
				return tx.PutAttempt(&a)
			}))
			e.cfg.Register = environment.Register
			e.cfg.Variants = environment.Variants
			e.reopen()
			if migrated {
				var journal *store.Journal
				r, journal, _ = migrateCommands(t, e)
				must(t, journal.Close())
			} else {
				base := r.data.Current()
				next := base.Position
				next.Index++
				next.Sequence++
				must(t, r.data.Update(t.Context(), base, next, func(b *paged.Batch) error {
					_, err := store.EditPaged(b, next.Sequence, t0.UnixNano(), &paged.Cursor{}, func(tx *store.PagedTx) (bool, error) {
						if err := tx.PutJob(&store.PagedJob{Job: j}); err != nil {
							return false, err
						}
						return true, tx.PutAttempt(&store.PagedAttempt{Attempt: a})
					})
					return err
				}))
			}

			reply := compareDemand(t, e, r, 1)
			reader := testDemandReader(t, r)
			answer, err := reader.confirm(t.Context(), contract.DemandRequest{Binding: *reply.Binding, ID: "evict", Keys: pairs})
			must(t, err)
			if len(answer.Held) != 2 || answer.Held[0] || !answer.Held[1] {
				t.Fatalf("historical and selected image protection = %v, want [false true]", answer.Held)
			}
		})
	}
}

func TestDemandEqualRank(t *testing.T) {
	t.Parallel()
	e := demandOracle(t)
	e.blobs.add(ref(1))
	for _, class := range []string{"test", "batch"} {
		s := demandSpec(0, 1, 0)
		s.Class = class
		e.submit(s)
	}
	r, journal, _ := migrateCommands(t, e)
	must(t, journal.Close())
	reply := checkinCommand(t, r, workerRound(1), 2)
	reader := testDemandReader(t, r)
	key := contract.FileKey(ref(1))
	for range 128 {
		e.q.mu.Lock()
		oracle := e.q.neededKeys(true)[key]
		e.q.mu.Unlock()
		standalone := e.checkin("worker", "first").Needed[key]
		got, err := reader.fetch(t.Context(), *reply.Demand, 0)
		must(t, err)
		if oracle != "batch" || standalone != "batch" || got.Page == nil || len(got.Page.Entries) != 1 || got.Page.Entries[0] != (contract.DemandEntry{Key: key, Class: "batch"}) {
			t.Fatalf("oracle %q standalone %q replicated %v", oracle, standalone, got.Page)
		}
	}
}

func TestDemandWALRecoveryBudget(t *testing.T) {
	t.Parallel()
	// Copy the database and WAL before the final connection checkpoints
	// them. The next process must account for recovery before touching either.
	source := filepath.Join(t.TempDir(), "demand.db")
	db, err := openDemand(source)
	must(t, err)
	defer db.Close()
	_, err = db.Exec("PRAGMA journal_mode=WAL; PRAGMA wal_autocheckpoint=0; INSERT INTO pages VALUES(0,zeroblob(65536))")
	must(t, err)
	path := filepath.Join(t.TempDir(), "demand.db")
	for _, suffix := range []string{"", "-wal"} {
		raw, err := os.ReadFile(source + suffix)
		must(t, err)
		must(t, os.WriteFile(path+suffix, raw, 0600))
	}
	before, err := os.Stat(path)
	must(t, err)
	const total = 1 << 40
	floor := localfs.DiskFloor(total)
	low := func(string) (uint64, uint64, error) { return floor + 1, total, nil }
	if failed, err := openDemandWithUsage(path, low); !errors.Is(err, syscall.ENOSPC) {
		if failed != nil {
			failed.Close()
		}
		t.Fatalf("unbudgeted recovery: %v", err)
	}
	after, err := os.Stat(path)
	must(t, err)
	if after.Size() != before.Size() {
		t.Fatal("failed recovery grew the database")
	}
	samples := 0
	recovered, err := openDemandWithUsage(path, func(dir string) (uint64, uint64, error) {
		samples++
		if samples == 1 {
			return total, total, nil
		}
		return low(dir)
	})
	must(t, err)
	defer recovered.Close()
	var size int
	must(t, recovered.QueryRow("SELECT length(data) FROM pages WHERE n=0").Scan(&size))
	if size != 65536 {
		t.Fatal(size)
	}
	if tx, err := recovered.BeginTx(t.Context(), nil); !errors.Is(err, syscall.ENOSPC) {
		if tx != nil {
			tx.Rollback()
		}
		t.Fatalf("reused pre-checkpoint room: %v", err)
	}
	// Enough space to begin, but too little for the attempted growth.
	recovered.usage = func(string) (uint64, uint64, error) { return floor + 4<<20, total, nil }
	tx, err := recovered.BeginTx(t.Context(), nil)
	must(t, err)
	_, err = tx.Exec("INSERT INTO pages VALUES(1,zeroblob(8388608))")
	tx.Rollback()
	var full *sqlite.Error
	if !errors.As(err, &full) || full.Code()&0xff != sqlite3.SQLITE_FULL {
		t.Fatalf("expected SQLITE_FULL, got %v", err)
	}
	recovered.usage = func(string) (uint64, uint64, error) { return total, total, nil }
	tx, err = recovered.BeginTx(t.Context(), nil)
	must(t, err)
	_, err = tx.Exec("INSERT INTO pages VALUES(1,zeroblob(8388608))")
	must(t, err)
	must(t, tx.Commit())
}

// A partially reduced version must survive a restart. The sealed suffix
// remains readable across later writes, including a new registration.
func TestDemandResumeAndConfirm(t *testing.T) {
	t.Parallel()
	e := demandOracle(t)
	s := demandSpec(0, 513, 0)
	e.blobs.add(refs(s.Files)...)
	e.submit(s)
	r, journal, _ := migrateCommands(t, e)
	must(t, journal.Close())
	first := checkinCommand(t, r, workerRound(1), 2)
	reader := testDemandReader(t, r)
	// Only time between page requests is under test control. Registering
	// extensions and collecting old roots can outlast a lease under -race.
	reader.clock = contract.NewFakeClock(time.Now())
	version := *first.Demand
	must(t, r.data.Read(t.Context(), func(v *paged.View) error {
		db, err := openDemand(filepath.Join(reader.dir, "demand.db"))
		must(t, err)
		defer db.Close()
		build := demandBuild{view: v, db: db}
		cursor := demandCursor{After: paged.Key{Space: paged.Demand}, Manifest: contract.DemandManifest{DemandProof: contract.DemandProof{Version: version, Digest: contract.DemandDigest(version)}}}
		for cursor.Page == 0 && cursor.Phase < 2 {
			must(t, build.step(&cursor))
		}
		if cursor.Page != 1 {
			t.Fatal("did not interrupt a shared range")
		}
		return nil
	}))
	// Interrupt again after converting claims into the first page. Reopen
	// after rollback and commit to check both sides of the handoff.
	must(t, r.data.Read(t.Context(), func(v *paged.View) error {
		db, err := openDemand(filepath.Join(reader.dir, "demand.db"))
		must(t, err)
		defer db.Close()
		build := demandBuild{view: v, db: db}
		c, err := readDemandCursor(db)
		must(t, err)
		for c.Phase < 2 {
			must(t, build.step(&c))
		}
		// Another writer consumes the headroom between steps. Refuse even
		// though the database is open, then resume the identical prefix.
		usage := db.usage
		db.usage = func(string) (uint64, uint64, error) {
			const total = 1 << 40
			return localfs.DiskFloor(total) + db.block, total, nil
		}
		if err := build.step(&c); !errors.Is(err, syscall.ENOSPC) {
			t.Fatal("expected disk refusal", err)
		}
		saved, err := readDemandCursor(db)
		must(t, err)
		if saved != c {
			t.Fatal("refusal advanced demand cursor")
		}
		db.usage = usage
		tx, err := db.BeginTx(t.Context(), nil)
		must(t, err)
		interrupted := c
		must(t, sealDemandPage(tx, &interrupted))
		must(t, tx.Rollback())
		must(t, build.step(&c))
		if c.Manifest != interrupted.Manifest || c.Manifest.Pages != 1 {
			t.Fatal("retry changed first page")
		}
		var held bool
		must(t, db.QueryRow("SELECT EXISTS(SELECT 1 FROM claims WHERE key<=?)", c.Last).Scan(&held))
		if held {
			t.Fatal("sealed range still occupies the claims index")
		}
		return nil
	}))
	page, err := reader.fetch(t.Context(), version, 0)
	must(t, err)
	if page.Manifest.Pages != 3 {
		t.Fatal(page.Manifest)
	}
	digest := page.Page.Checksum
	for i := int64(1); i < 3; i++ {
		extension := demandBundle(int(i))
		_, err = e.q.AddExtension(t.Context(), extension)
		must(t, err)
		_, _, err = workerCommand(t, r, command.AddExtension, extension, 2)
		must(t, err)
		recipe := e.q.exts[e.q.latestExt["shared"]].Variants[0].Environments["one"].Key
		req := contract.DemandRequest{ID: fmt.Sprint(i), Binding: *first.Binding, Keys: []contract.DemandPair{
			{Key: contract.FileKey(ref(513))}, {Key: "new image", ProtectionKey: contract.RegisteredImageProtection(recipe)}, {Key: "idle"},
		}}
		answer, err := reader.confirm(t.Context(), req)
		must(t, err)
		if answer.Digest != answer.Checksum(req) || answer.Version == version || fmt.Sprint(answer.Held) != "[true true false]" {
			t.Fatal(answer)
		}
		pending, err := reader.fetch(t.Context(), answer.Version, 0)
		must(t, err)
		if !pending.Pending {
			t.Fatal("preempted active generation")
		}
		must(t, r.data.Collect(t.Context()))
		next, err := reader.fetch(t.Context(), version, i)
		must(t, err)
		if next.Manifest != page.Manifest || next.Page.Digest(digest) != next.Page.Checksum {
			t.Fatal("mixed generations")
		}
		digest = next.Page.Checksum
	}
	if digest != page.Manifest.Digest {
		t.Fatal("bad resumed seal")
	}
	if _, err := reader.fetch(t.Context(), version, 0); !errors.Is(err, contract.ErrStale) {
		t.Fatal("completed generation still pinned", err)
	}
	// A returned member stamps its seal generation on every binding. It
	// must confirm those, and neither it nor a quorum confirms another's.
	sealed := *first.Binding
	sealed.Generation = "sealed"
	req := contract.DemandRequest{ID: "sealed", Binding: sealed, Keys: []contract.DemandPair{{Key: "idle"}}}
	if _, err := reader.confirm(t.Context(), req); !errors.Is(err, contract.ErrStale) {
		t.Fatal("quorum confirmed a sealed binding", err)
	}
	reader.generation = "sealed"
	answer, err := reader.confirm(t.Context(), req)
	must(t, err)
	if fmt.Sprint(answer.Held) != "[false]" {
		t.Fatal(answer)
	}
	req.Binding = *first.Binding
	if _, err := reader.confirm(t.Context(), req); !errors.Is(err, contract.ErrStale) {
		t.Fatal("returned member confirmed a binding from another generation", err)
	}
	compareDemand(t, e, r, 2)
}

func TestDemandCompletedOverride(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	e.q.cfg.Variants = environment.Variants
	s := demandSpec(2, 2, 0)
	s.Files[piecePrefix+"p000/input/0000"] = ref(3)
	s.Files[piecePrefix+"p001/input/0000"] = ref(4)
	e.blobs.add(refs(s.Files)...)
	e.submit(s)
	attempt := e.start("worker", "first")
	e.q.mu.Lock()
	e.q.planning = true
	e.q.mu.Unlock()
	r, journal, _ := migrateCommands(t, e)
	must(t, journal.Close())
	result := contract.AttemptResult{Ref: attempt, Machine: "worker", Session: "first", Released: true, Success: true}
	must(t, e.q.Complete(t.Context(), result))
	_, _, err := workerCommand(t, r, command.Complete, result, 2)
	must(t, err)
	compareDemand(t, e, r, 1)
	e.q.mu.Lock()
	defer e.q.mu.Unlock()
	if len(e.q.neededKeys(true)) != 4 {
		t.Fatal("parent lost an original or completed override")
	}
}

func TestDemandRegisteredVariants(t *testing.T) {
	t.Parallel()
	for _, migrated := range []bool{true, false} {
		t.Run(fmt.Sprintf("seed=%t", migrated), func(t *testing.T) {
			e := demandOracle(t)
			bundle := demandBundle(1)
			bundle.Files["extension.yaml"] = []byte(`name: shared
version: '1'
purpose: test
variants:
  - target: {os: linux, arch: amd64, platform: cpu}
    environments:
      one: {lock_file: requirements.txt, python: '3.12'}
      helper: {build: [sh, '-c', 'mkdir -p {root}/helper']}
    execution:
      main: {command: [run], environment: one}
      sidecars: [{name: helper, environment: helper, command: [sleep, '1'], port: 0}]
`)
			_, err := e.q.AddExtension(t.Context(), bundle)
			must(t, err)
			s := spec()
			s.Extension = "shared"
			s.ModelSnapshots = map[string]contract.ModelSnapshot{"model": {Repo: "fixture/tiny", Revision: strings.Repeat("a", 40), Files: []string{"model.bin"}}}
			j := e.submit(s)
			if len(e.q.variants[j.ID][0].SidecarEnvironments) != 1 {
				t.Fatal("missing sidecar")
			}
			id := j.ID
			var r *executor
			if migrated {
				var journal *store.Journal
				r, journal, _ = migrateCommands(t, e)
				must(t, journal.Close())
			} else {
				r = testExecutor(t, t.TempDir())
				commandBase(t, r)
				_, _, err = workerCommand(t, r, command.AddExtension, bundle, 2)
				must(t, err)
				_, facts := jobCommandAt(t, r, command.Request{Op: command.Submit}, s, workerChoices(r, 2))
				id = derivedID(facts.Seed, "job", 0)
			}
			compareDemand(t, e, r, 1)
			_, err = e.q.AddExtension(t.Context(), demandBundle(2))
			must(t, err)
			_, _, err = workerCommand(t, r, command.AddExtension, demandBundle(2), 2)
			must(t, err)
			compareDemand(t, e, r, 2)
			_, err = e.q.Cancel(t.Context(), j.ID)
			must(t, err)
			jobCommandAt(t, r, command.Request{Op: command.Cancel, First: id}, nil, workerChoices(r, 2))
			compareDemand(t, e, r, 3)
		})
	}
}

func TestDemandContributors(t *testing.T) {
	t.Parallel()
	for _, migrated := range []bool{true, false} {
		t.Run(fmt.Sprintf("seed=%t", migrated), func(t *testing.T) {
			e := demandOracle(t)
			var r *executor
			if !migrated {
				r = testExecutor(t, t.TempDir())
				commandBase(t, r)
			}
			var ids [][2]string
			var round uint64
			for i, class := range contract.JobClasses() {
				s := demandSpec(0, 1, i+1)
				s.Class = class
				s.Files["common"] = ref(1)
				e.blobs.add(refs(s.Files)...)
				id := e.submit(s).ID
				nativeID := id
				if !migrated {
					_, facts := jobCommandAt(t, r, command.Request{Op: command.Submit}, s, workerChoices(r, 2))
					nativeID = derivedID(facts.Seed, "job", 0)
					round++
					compareDemand(t, e, r, round)
				}
				ids = append(ids, [2]string{id, nativeID})
			}
			if migrated {
				var journal *store.Journal
				r, journal, _ = migrateCommands(t, e)
				must(t, journal.Close())
				round++
				compareDemand(t, e, r, round)
			}
			for _, pair := range ids {
				_, err := e.q.Cancel(t.Context(), pair[0])
				must(t, err)
				jobCommandAt(t, r, command.Request{Op: command.Cancel, First: pair[1]}, nil, workerChoices(r, 2))
				round++
				compareDemand(t, e, r, round)
			}
		})
	}
}

// neededKeys ranks live cache demand and optionally protects registrations.
func (q *Queue) neededKeys(protectRegistered bool) map[string]string {
	return q.collectDemand(protectRegistered, nil)
}

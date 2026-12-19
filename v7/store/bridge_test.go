package store

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/internal/paged"
)

var bridgeCluster = [16]byte{8, 9}
var bridgeLimits = paged.Limits{DiskBytes: 512 << 20, SnapshotBytes: 112 << 20, PinnedBytes: 1 << 30, Lifetime: 12 * time.Minute}

// exportStandalone checks the target reader/writer before spending the
// terminal seal. The coordinator supplies that same independent root on
// reopen. A seed alone has no local writer authorization.
func exportStandalone(ctx context.Context, source *paged.Store, dir string, limits paged.Limits, expected paged.Root, writer uint16) error {
	if writer != paged.Format || writer != expected.Version {
		return paged.ErrBase
	}
	if err := CopyPagedSeed(ctx, source, dir, limits, expected); err != nil {
		// A crash may have committed the writer marker before the caller
		// learned the result. Only that exact, still unused export can retry.
		if !errors.Is(err, paged.ErrBase) || source.Current() != expected {
			return err
		}
		prior, openErr := paged.OpenWriter(dir, limits, expected)
		if openErr != nil {
			return errors.Join(err, openErr)
		}
		defer prior.Close()
		if prior.Current() != expected {
			return paged.ErrBase
		}
		return prior.Read(ctx, func(v *paged.View) error { return v.Verify() })
	}
	dst, err := paged.Open(dir, expected.Cluster, limits)
	if err != nil {
		return err
	}
	defer dst.Close()
	return source.Freeze(ctx, func(v *paged.View, check func() error) error {
		if v.Root() != expected {
			return paged.ErrBase
		}
		if err := check(); err != nil {
			return err
		}
		return dst.BindWriter(ctx, expected)
	})
}

func projection(t *testing.T, dir string, limits paged.Limits) *paged.Store {
	t.Helper()
	p, err := paged.Open(dir, bridgeCluster, limits)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := p.Close(); err != nil {
			t.Error(err)
		}
	})
	return p
}

func sourceDigest(t *testing.T, d *DB) [32]byte {
	t.Helper()
	var sum seedDigest
	if err := d.Read(func(tx *Tx) error {
		var err error
		sum, err = queueDigest(t.Context(), tx.tx)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	return sum.ordered
}

func checkProjection(t *testing.T, p *paged.Store, d *DB) {
	t.Helper()
	want := sourceDigest(t, d)
	if err := p.Read(t.Context(), func(v *paged.View) error {
		got, err := PagedDigest(v)
		if err != nil || got != want || v.Root().Sequence != d.Seq() {
			t.Fatalf("logical digest mismatch: %x %x %v", got, want, err)
		}
		return v.Verify()
	}); err != nil {
		t.Fatal(err)
	}
}

func TestBridgeMixedJournal(t *testing.T) {
	ctx := t.Context()
	d := batchDB(t, filepath.Join(t.TempDir(), "db"), time.Unix(100, 0))
	id := "a\x00b"
	large := strings.Repeat("a\x00b", paged.PageSize)
	if _, err := d.w.Exec("INSERT INTO files(rowid,id,data,seen) VALUES(-4,?,?,?), (2,'tie',zeroblob(0),?), (3,'float',x'ff',2.5)", id, []byte(large), large, large); err != nil {
		t.Fatal(err)
	}
	if _, err := d.Write(func(tx *Tx) error {
		if _, err := tx.Append(Logs, "discard", "job", 1); err != nil {
			return err
		}
		_, err := tx.Exec(Logs, "n=?", 1)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	j := startJournal(t, d)
	pin, path := backupSeed(t, j)
	seed, err := OpenSeed(path)
	if err != nil {
		t.Fatal(err)
	}
	defer seed.Close()
	dir := t.TempDir()
	p := projection(t, dir, bridgeLimits)
	if err := seed.ConvertSeed(ctx, p); err != nil {
		t.Fatal(err)
	}
	checkProjection(t, p, d)
	for _, value := range []string{"small", strings.Repeat("z", 2*journalPartBytes)} {
		legacy := prepare(t, d, value[:1], func(tx *Tx) error { return tx.Put(Settings, "receipt", value) })
		if _, err := d.ApplyBatch(legacy); err != nil {
			t.Fatal(err)
		}
	}
	var seen Commit
	d.Subscribe(func(c Commit) { seen = c })
	if _, err := d.Write(func(tx *Tx) error {
		for i := range 24 {
			if err := tx.Put(Settings, "repeat", strings.Repeat("x", 16384)); err != nil {
				return err
			}
			if i%2 == 0 {
				if err := tx.Delete(Settings, "repeat"); err != nil {
					return err
				}
			}
		}
		if tx.batch != nil || len(tx.changes) != 0 || tx.stream.written == 0 {
			t.Fatal("eager journal capture")
		}
		_, err := tx.Append(Ledger, "retained", "job")
		return err
	}); err != nil {
		t.Fatal(err)
	}
	if seen.Seq != 4 || len(seen.Changes) != 37 {
		t.Fatalf("subscriber lost changes: %d %d", seen.Seq, len(seen.Changes))
	}
	raw, err := d.JournalBatch(pin, 4)
	if err != nil || !bytes.HasPrefix(raw[32:], []byte("{\"Effects\":")) {
		t.Fatalf("streamed record: %v", err)
	}
	if err := j.CatchUp(ctx, seed, p); err != nil {
		t.Fatal(err)
	}
	checkProjection(t, p, d)
	if err := p.Close(); err != nil {
		t.Fatal(err)
	}
	p = projection(t, dir, bridgeLimits)
	checkProjection(t, p, d)
	if err := p.Read(ctx, func(v *paged.View) error {
		var ids []int64
		if err := LookupRows(v, Files, "seen", large, func(n int64) error { ids = append(ids, n); return nil }); err != nil {
			return err
		}
		if !reflect.DeepEqual(ids, []int64{-4, 2}) {
			t.Fatalf("index ties: %v", ids)
		}
		var got bytes.Buffer
		if err := CopyColumn(v, Files, -4, "data", &got); err != nil {
			return err
		}
		if got.String() != large {
			t.Fatal("legacy bytes changed")
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := d.Write(func(tx *Tx) error { return tx.Put(Settings, "gap", true) }); err != nil {
		t.Fatal(err)
	}
	if _, err := d.w.Exec("DELETE FROM migration_journal WHERE seq=5"); err != nil {
		t.Fatal(err)
	}
	if err := j.CatchUp(ctx, seed, p); !errors.Is(err, sql.ErrNoRows) || seed.Seq() != 4 || p.Current().Sequence != 4 {
		t.Fatalf("gap advanced: %v", err)
	}
}

func TestBridgeExpiry(t *testing.T) {
	const limit = 6 * journalPartBytes
	d := batchDB(t, filepath.Join(t.TempDir(), "db"), time.Unix(100, 0))
	j, err := d.StartJournalWithLimit(limit)
	if err != nil {
		t.Fatal(err)
	}
	pin, path := backupSeed(t, j)
	seed, err := OpenSeed(path)
	if err != nil {
		t.Fatal(err)
	}
	defer seed.Close()
	write := func(tx *Tx) error { return tx.Put(Settings, "large", strings.Repeat("x", limit)) }
	if _, err := d.w.Exec("CREATE TEMP TRIGGER stop BEFORE DELETE ON migration_pins BEGIN SELECT RAISE(ABORT,'interrupted expiry'); END"); err != nil {
		t.Fatal(err)
	}
	if _, err := d.Write(write); err == nil || d.Seq() != 0 {
		t.Fatalf("torn expiry: %v", err)
	}
	if pins, err := d.SeedPins(); err != nil || !reflect.DeepEqual(pins, []string{pin}) {
		t.Fatalf("lost pin before commit: %v %v", pins, err)
	}
	if _, err := d.w.Exec("DROP TRIGGER stop"); err != nil {
		t.Fatal(err)
	}
	checkJournalBytes(t, d, 0)
	if _, err := d.w.Exec(`CREATE TEMP TRIGGER no_reclaim BEFORE DELETE ON migration_parts
		BEGIN SELECT RAISE(ABORT,'queue writer reclaimed journal parts'); END`); err != nil {
		t.Fatal(err)
	}
	if _, err := d.Write(write); err != nil {
		t.Fatal(err)
	}
	if err := j.ReplayNext(context.Background(), seed); !errors.Is(err, errPublicationExpired) || seed.Seq() != 0 {
		t.Fatalf("expired seed advanced: %v", err)
	}
	if got := checkJournalBytes(t, d, limit); got <= 4*journalPartBytes {
		t.Fatalf("expected more than one reclaim step, retained %d bytes", got)
	}
	if _, err := d.w.Exec("DROP TRIGGER no_reclaim"); err != nil {
		t.Fatal(err)
	}
	// Reclaim the partial sequence at the floor without another write.
	if err := d.reclaimJournal(); err != nil {
		t.Fatal(err)
	}
	checkJournalBytes(t, d, 0)
}

func TestBridgeJournalDamage(t *testing.T) {
	ctx := t.Context()
	d := batchDB(t, filepath.Join(t.TempDir(), "db"), time.Unix(100, 0))
	j := startJournal(t, d)
	_, path := backupSeed(t, j)
	seed, err := OpenSeed(path)
	if err != nil {
		t.Fatal(err)
	}
	defer seed.Close()
	base := sourceDigest(t, seed)
	if _, err := d.Write(func(tx *Tx) error {
		for i := 0; i < 12; i++ {
			if _, err := tx.Append(Logs, strings.Repeat("x", 32768), "job", int64(i)); err != nil {
				return err
			}
		}
		_, err := tx.Exec(Logs, "n<=?", 11)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	var checksum []byte
	if err := d.r.QueryRow("SELECT batch FROM migration_parts WHERE seq=1 AND part=-1").Scan(&checksum); err != nil {
		t.Fatal(err)
	}
	if _, err := d.w.Exec("UPDATE migration_parts SET batch=zeroblob(32) WHERE seq=1 AND part=-1"); err != nil {
		t.Fatal(err)
	}
	if err := j.ReplayNext(ctx, seed); !errors.Is(err, errJournalRecord) || seed.Seq() != 0 || sourceDigest(t, seed) != base {
		t.Fatalf("corrupt batch escaped rollback: %v", err)
	}
	if _, err := d.w.Exec("UPDATE migration_parts SET batch=? WHERE seq=1 AND part=-1", checksum); err != nil {
		t.Fatal(err)
	}
	if err := j.ReplayNext(ctx, seed); err != nil {
		t.Fatal(err)
	}
	if sourceDigest(t, seed) != sourceDigest(t, d) {
		t.Fatal("legacy replay lost rows")
	}
	if _, _, err := inspectSeed(ctx, seed.r); err != nil {
		t.Fatal(err)
	}
}

func TestBridgeReplayCounters(t *testing.T) {
	d := batchDB(t, filepath.Join(t.TempDir(), "db"), time.Unix(100, 0))
	j := startJournal(t, d)
	_, path := backupSeed(t, j)
	seed, err := OpenSeed(path)
	if err != nil {
		t.Fatal(err)
	}
	defer seed.Close()
	base := sourceDigest(t, seed)
	raw := prepare(t, d, "append", func(tx *Tx) error {
		_, err := tx.Append(Logs, "entry", "child", 1)
		return err
	})
	if _, err := d.ApplyBatch(raw); err != nil {
		t.Fatal(err)
	}
	var b writeBatch
	if err := b.decode(raw); err != nil {
		t.Fatal(err)
	}
	b.Counters[Logs]++
	wrong, err := b.encode()
	if err != nil {
		t.Fatal(err)
	}
	replace := func(batch []byte) {
		t.Helper()
		if _, err := d.w.Exec("UPDATE migration_journal SET batch=? WHERE seq=1", batch); err != nil {
			t.Fatal(err)
		}
	}
	replace(wrong)
	err = j.ReplayNext(t.Context(), seed)
	if err == nil || !strings.Contains(err.Error(), "replayed sequence or append counters diverged") ||
		seed.Seq() != 0 || sourceDigest(t, seed) != base {
		t.Fatalf("checksummed counter mismatch escaped rollback: %v", err)
	}
	if _, _, err := inspectSeed(t.Context(), seed.r); err != nil {
		t.Fatal(err)
	}
	replace(raw)
	if err := j.ReplayNext(t.Context(), seed); err != nil || sourceDigest(t, seed) != sourceDigest(t, d) {
		t.Fatalf("retry after counter mismatch: %v", err)
	}
}

func TestBridgeStandaloneCollection(t *testing.T) {
	ctx := t.Context()
	d := batchDB(t, filepath.Join(t.TempDir(), "db"), time.Unix(100, 0))
	_, path := backupSeed(t, startJournal(t, d))
	seed, err := OpenSeed(path)
	if err != nil {
		t.Fatal(err)
	}
	defer seed.Close()
	// Leave 4 MiB of database pages for the live root, a reader and
	// staging. Rewriting a single receipt should reuse retired pages.
	limits := bridgeLimits
	limits.DiskBytes, limits.SnapshotBytes = 24<<20, 2<<20
	src := projection(t, t.TempDir(), limits)
	if err := seed.ConvertSeed(ctx, src); err != nil {
		t.Fatal(err)
	}
	dir, seal := t.TempDir(), src.Current()
	if err := exportStandalone(ctx, src, dir, limits, seal, paged.Format); err != nil {
		t.Fatal(err)
	}
	open := func() *PagedStandalone {
		t.Helper()
		w, err := OpenPagedStandalone(ctx, dir, limits, seal, paged.Format)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { w.Close() })
		return w
	}
	w := open()
	value := func(n byte) []byte { return bytes.Repeat([]byte{n}, 256<<10) }
	put := func(n byte) {
		t.Helper()
		raw := value(n)
		err := w.Write(ctx, int64(n), func(tx *PagedTx) error {
			return tx.Put("receipts", "same", int64(len(raw)), bytes.NewReader(raw))
		})
		if err != nil {
			t.Fatalf("sustained write %d: %v", n, err)
		}
	}
	check := func(v *paged.View, n byte) error {
		row, err := findRow(v, "receipts", "id", "same")
		if err != nil {
			return err
		}
		var got bytes.Buffer
		if err := CopyColumn(v, "receipts", row, "data", &got); err != nil {
			return err
		}
		if !bytes.Equal(got.Bytes(), value(n)) || v.Root().Sequence != uint64(n) {
			t.Fatalf("lost receipt at sequence %d", n)
		}
		return v.Verify()
	}
	put(1)
	if err := w.data.Read(ctx, func(v *paged.View) error {
		for n := byte(2); n <= 24; n++ {
			put(n)
		}
		return check(v, 1)
	}); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	w = open()
	if err := w.data.Read(ctx, func(v *paged.View) error { return check(v, 24) }); err != nil {
		t.Fatal(err)
	}
	db, err := sql.Open("sqlite", sqliteDSN(filepath.Join(dir, "projection.db"), "mode=ro"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	var roots, garbage int
	if err := db.QueryRow(`SELECT (SELECT count(*) FROM generations),
		(SELECT count(*) FROM objects WHERE NOT EXISTS (SELECT 1 FROM facts WHERE object=objects.id))`).Scan(&roots, &garbage); err != nil {
		t.Fatal(err)
	}
	if roots != 1 || garbage != 0 {
		t.Fatalf("retired roots or objects after restart: %d %d", roots, garbage)
	}
	for n := byte(25); n <= 48; n++ {
		put(n)
	}
	if err := w.data.Read(ctx, func(v *paged.View) error { return check(v, 48) }); err != nil {
		t.Fatal(err)
	}
}

func TestOnlineSeedReplay(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	d := batchDB(t, filepath.Join(t.TempDir(), "queue.db"), time.Unix(100, 0))
	check := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	write := func(value string) uint64 {
		seq, err := d.Write(func(tx *Tx) error {
			if value == "" {
				return tx.Delete(Settings, "value")
			}
			return tx.Put(Settings, "value", value)
		})
		check(err)
		return seq
	}
	write("snapshot")
	// Two pieces share one demand bitmap. Refreshing a live piece must
	// replace its contribution without losing or duplicating its sibling.
	parent := Job{ID: "family", State: contract.StateQueued}
	parent.Spec.FanOut = &contract.FanOut{Pieces: []contract.FanOutPiece{{Key: "a"}, {Key: "b"}}}
	a := Job{ID: "first", Parent: parent.ID, Piece: "a", State: contract.StateQueued}
	b := Job{ID: "second", Parent: parent.ID, Piece: "b", State: contract.StateQueued}
	writeJobs := func(jobs ...Job) {
		_, err := d.Write(func(tx *Tx) error {
			for _, job := range jobs {
				if err := tx.PutJob(&job); err != nil {
					return err
				}
			}
			return nil
		})
		check(err)
	}
	writeJobs(parent, a, b)
	j := startJournal(t, d)
	_, path := backupSeed(t, j)
	seed, err := OpenSeed(path)
	check(err)
	dir := t.TempDir()
	p := projection(t, dir, bridgeLimits)
	copying := make(chan struct{})
	resume := make(chan struct{})
	p.SeedCheckpoint = func() {
		p.SeedCheckpoint = nil
		close(copying)
		select {
		case <-resume:
		case <-ctx.Done():
		}
	}
	done := make(chan error, 1)
	ready := make(chan paged.Root, 3)
	go func() {
		done <- j.FollowSeed(ctx, seed, p, func(root paged.Root) error {
			select {
			case ready <- root:
				return nil
			case <-ctx.Done():
				return ctx.Err()
			}
		})
	}()
	select {
	case <-copying:
	case err := <-done:
		t.Fatalf("conversion stopped: %v", err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	a.State = contract.StateRunning
	writeJobs(a)
	write("updated")
	write("")
	last := write("caught up")
	check(seed.waitAfter(ctx, last-1))
	close(resume)
	for {
		select {
		case root := <-ready:
			if root.Index != 1 {
				t.Fatal("catch-up spent a consensus index")
			}
			if root.Sequence < last {
				continue
			}
		case err := <-done:
			t.Fatalf("replay stopped: %v", err)
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
		break
	}
	cancel()
	if err := <-done; !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	checkProjection(t, p, d)
	remoteDir := t.TempDir()
	check(paged.CopySeed(t.Context(), dir, filepath.Join(remoteDir, "projection.db")))
	remote := projection(t, remoteDir, bridgeLimits)
	check(remote.VerifySeedCopy(t.Context()))
	base := remote.Current()
	if base != p.Current() {
		t.Fatal("copy missed publication")
	}
	// Simulate a process exit between durable SQL replay and publication.
	write("")
	check(j.ReplayNext(t.Context(), seed))
	check(seed.Close())
	check(p.Close())
	seed, err = OpenSeed(path)
	check(err)
	defer seed.Close()
	p = projection(t, dir, bridgeLimits)
	check(j.CatchUp(t.Context(), seed, p))
	checkProjection(t, p, d)
	a.State = contract.StateSucceeded
	writeJobs(a)
	write("next")
	check(j.CatchUp(t.Context(), seed, p))
	var patch bytes.Buffer
	check(paged.SendSeed(t.Context(), dir, base, &patch))
	bad := bytes.Clone(patch.Bytes())
	bad[len(bad)-1] ^= 1
	if err := remote.ReceiveSeed(t.Context(), bytes.NewReader(bad)); err == nil || remote.Current() != base {
		t.Fatal("damaged transfer published")
	}
	check(remote.ReceiveSeed(t.Context(), &patch))
	if remote.Current() != p.Current() {
		t.Fatal("destination missed changes")
	}
	checkProjection(t, remote, d)
	rebuilt := projection(t, t.TempDir(), bridgeLimits)
	check(seed.ConvertSeed(t.Context(), rebuilt))
	if rebuilt.Current() != p.Current() {
		t.Fatal("incremental projection differs from full conversion")
	}
}

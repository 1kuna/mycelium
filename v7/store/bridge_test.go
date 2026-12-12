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

	"mycelium/v7/internal/paged"
)

var bridgeCluster = [16]byte{8, 9}
var bridgeLimits = paged.Limits{DiskBytes: 512 << 20, SnapshotBytes: 112 << 20, PinnedBytes: 1 << 30, Lifetime: 12 * time.Minute}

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
	d := batchDB(t, filepath.Join(t.TempDir(), "db"), time.Unix(100, 0))
	j, err := d.StartJournalWithLimit(2 * journalPartBytes)
	if err != nil {
		t.Fatal(err)
	}
	pin, path := backupSeed(t, j)
	seed, err := OpenSeed(path)
	if err != nil {
		t.Fatal(err)
	}
	defer seed.Close()
	write := func(tx *Tx) error { return tx.Put(Settings, "large", strings.Repeat("x", journalPartBytes*2)) }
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
	if _, err := d.Write(write); err != nil {
		t.Fatal(err)
	}
	if err := j.ReplayNext(context.Background(), seed); !errors.Is(err, errPublicationExpired) || seed.Seq() != 0 {
		t.Fatalf("expired seed advanced: %v", err)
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

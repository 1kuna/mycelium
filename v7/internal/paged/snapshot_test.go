package paged

import (
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql/driver"
	"encoding/binary"
	"errors"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"modernc.org/sqlite"

	"mycelium/v7/internal/testhost"
)

func TestPagedSnapshot(t *testing.T) {
	ctx := t.Context()
	src := open(t, t.TempDir())
	key := Key{Space: Fact, Owner: 42}
	value := strings.Repeat("ab\x00", PageSize)
	update(t, src, func(b *Batch) error {
		if err := put(b, key, value); err != nil {
			return err
		}
		for _, kind := range []Space{Configuration, History, Fence, Receipt, Counter, Event, Piece} {
			if err := b.Link(Key{Space: kind, Seq: 1}, 0, key); err != nil {
				return err
			}
		}
		return put(b, Key{Space: Fact, Owner: 41}, "")
	})
	dir := t.TempDir()
	root, err := src.Save(ctx, dir)
	if err != nil || root != src.Current() {
		t.Fatalf("save: %+v %v", root, err)
	}
	raw, err := os.ReadFile(filepath.Join(dir, "snapshot.bin"))
	if err != nil {
		t.Fatal(err)
	}
	if len(raw) > len(value)+2048 {
		t.Fatal("snapshot expanded shared value")
	}
	target := t.TempDir()
	dst := open(t, target)
	base := dst.Current()
	reject := func(data []byte) {
		t.Helper()
		if err := dst.Install(ctx, bytes.NewReader(data)); err == nil || dst.Current() != base {
			t.Fatalf("invalid snapshot published: %v", err)
		}
	}
	reject(raw[:40])
	reject(raw[:PageSize])
	reject(raw[:len(raw)-1])
	reject(append(bytes.Clone(raw), 0))
	forged := func(index int) {
		data := bytes.Clone(raw)
		data[index] ^= 1
		body := data[:len(data)-32]
		sum := sha256.Sum256(body)
		copy(data[len(body):], sum[:])
		reject(data)
	}
	forged(len(magic))                         // cluster
	forged(len(magic) + 16)                    // version
	forged(len(magic) + binary.Size(root) - 1) // logical root
	forged(PageSize)                           // changed value with valid outer checksum
	damaged := bytes.Clone(raw)
	damaged[len(raw)-1] ^= 1
	reject(damaged)
	// Every stream below has a valid transport checksum. The last
	// substitution is an independently produced valid snapshot with the
	// same cluster, index, term and sequence but different logical facts.
	for _, field := range []string{"index", "term", "sequence", "contents"} {
		t.Run(field, func(t *testing.T) {
			altered := root
			data := bytes.Clone(raw)
			switch field {
			case "index":
				altered.Index++
			case "term":
				altered.Term++
			case "sequence":
				altered.Sequence++
			case "contents":
				other := open(t, t.TempDir())
				update(t, other, func(b *Batch) error { return put(b, key, "substitute") })
				folder := t.TempDir()
				var err error
				altered, err = other.Save(ctx, folder)
				if err != nil || altered.Position != root.Position || altered.Digest == root.Digest {
					t.Fatalf("fixture: %+v %v", altered, err)
				}
				data, err = os.ReadFile(filepath.Join(folder, "snapshot.bin"))
				if err != nil {
					t.Fatal(err)
				}
			}
			if _, err := binary.Encode(data[len(magic):], binary.BigEndian, altered); err != nil {
				t.Fatal(err)
			}
			body := data[:len(data)-sha256.Size]
			sum := sha256.Sum256(body)
			copy(data[len(body):], sum[:])
			if err := dst.InstallCommitted(ctx, bytes.NewReader(data), root); !errors.Is(err, ErrBase) || dst.Current() != base {
				t.Fatalf("substitution: %v", err)
			}
		})
	}
	if err := dst.InstallCommitted(ctx, bytes.NewReader(raw), root); err != nil {
		t.Fatal(err)
	}
	if err := dst.Close(); err != nil {
		t.Fatal(err)
	}
	dst = open(t, target)
	if dst.Current() != root {
		t.Fatal("restored root or position changed")
	}
	if err := dst.Collect(ctx); err != nil {
		t.Fatal(err)
	}
	for _, kind := range []Space{Configuration, History, Fence, Receipt, Counter, Event, Piece} {
		checkValue(t, dst, Key{Space: kind, Seq: 1}, value)
	}
	checkValue(t, dst, Key{Space: Fact, Owner: 41}, "")
	if err := dst.Install(ctx, bytes.NewReader(raw)); !errors.Is(err, ErrBase) {
		t.Fatalf("stale install: %v", err)
	}
	if n := scalar(t, dst, "SELECT count(*) FROM objects"); n != 2 {
		t.Fatalf("unreclaimed objects: %d", n)
	}
	checkReleased(t, dst)
}

func TestCompactTailDeletesAndReplaces(t *testing.T) {
	ctx := t.Context()
	source := open(t, t.TempDir())
	key := func(i int) Key { return Key{Space: Fact, Owner: uint64(i * 17)} }
	update(t, source, func(b *Batch) error {
		for i := 1; i < 600; i++ {
			if err := put(b, key(i), "shared"); err != nil {
				return err
			}
		}
		return nil
	})
	var backup bytes.Buffer
	if err := source.WriteBackup(ctx, func(_ context.Context, _ Root, snapshot func(io.Writer) error) error {
		return snapshot(&backup)
	}); err != nil {
		t.Fatal(err)
	}
	seal := source.Current()
	shadow, err := OpenCompact(t.TempDir(), cluster, limits)
	if err != nil {
		t.Fatal(err)
	}
	defer shadow.Close()
	commits := 0
	shadow.SeedCheckpoint = func() { commits++ }
	if err := shadow.RestoreWriter(ctx, &backup, seal, seal); err != nil {
		t.Fatal(err)
	}
	// One small value and its links each use one slot in a bounded write batch.
	const batchRecords = StepPages * PageSize / snapshotBatchUnit
	if want := (599 + batchRecords - 1) / batchRecords; commits != want {
		t.Fatalf("restore committed %d write batches for 599 records, want %d", commits, want)
	}
	update(t, source, func(b *Batch) error {
		for i := 1; i < 600; i += 13 {
			if err := b.Delete(key(i)); err != nil {
				return err
			}
		}
		return put(b, key(403), "replacement")
	})
	update(t, source, func(b *Batch) error { return put(b, key(600), "new edge") })
	if err := source.PrepareIndex(ctx); err != nil {
		t.Fatal(err)
	}
	if err := source.catchUpCompact(ctx, shadow, seal); err != nil {
		t.Fatal(err)
	}
	if shadow.Current() != source.Current() {
		t.Fatal("compact tail published a different root")
	}
	if err := shadow.Read(ctx, func(v *View) error { return v.Verify() }); err != nil {
		t.Fatal(err)
	}
	checkValue(t, shadow, key(403), "replacement")
	checkValue(t, shadow, key(600), "new edge")
}

// Crash inside SQLite statements, including after the switch writes its
// row but before commit. No Go defers or graceful connection closes run.
func TestPagedCrash(t *testing.T) {
	const crash = 42
	key := Key{Space: Fact, Owner: 1}
	if point := os.Getenv("MYCE_PAGED_CRASH"); point != "" {
		sqlite.MustRegisterScalarFunction("crash_now", 0, func(*sqlite.FunctionContext, []driver.Value) (driver.Value, error) {
			os.Exit(crash)
			return nil, nil
		})
		dir := os.Getenv("MYCE_PAGED_DIR")
		s := open(t, dir)
		trigger := func(stmt string) {
			t.Helper()
			if _, err := s.db.Exec(stmt); err != nil {
				t.Fatal(err)
			}
		}
		switch point {
		case "snapshot":
			// TEMP views are connection-local. Save reads committed pages
			// from the read-only pool, so use one connection and permit only
			// the fixture's TEMP schema change before starting the snapshot.
			s.readers.SetMaxOpenConns(1)
			if _, err := s.readers.Exec(`PRAGMA query_only=OFF;
 CREATE TEMP VIEW pages AS SELECT object,n,CASE WHEN n=1 THEN crash_now() ELSE data END AS data FROM main.pages;
 PRAGMA query_only=ON;`); err != nil {
				t.Fatal(err)
			}
			_, err := s.Save(t.Context(), dir)
			t.Fatalf("missed snapshot crash: %v", err)
		case "reclaim":
			trigger(`CREATE TEMP TRIGGER crash AFTER DELETE ON pages WHEN old.n=17 BEGIN SELECT crash_now(); END`)
			t.Fatalf("missed reclaim crash: %v", s.Collect(t.Context()))
		case "install":
			trigger(`CREATE TEMP TRIGGER crash AFTER UPDATE ON active BEGIN SELECT crash_now(); END`)
			f, err := os.Open(filepath.Join(dir, "snapshot.bin"))
			if err != nil {
				t.Fatal(err)
			}
			defer f.Close()
			t.Fatalf("missed install crash: %v", s.Install(t.Context(), f))
		case "staging":
			trigger(`CREATE TEMP TRIGGER crash AFTER INSERT ON pages WHEN new.n=2 BEGIN SELECT crash_now(); END`)
		case "switch":
			trigger(`CREATE TEMP TRIGGER crash AFTER UPDATE ON active BEGIN SELECT crash_now(); END`)
		}
		update(t, s, func(b *Batch) error { return b.Put(key, 0, 4*PageSize, pattern('z')) })
		if point == "published" {
			os.Exit(crash)
		}
		t.Fatal("missed crash")
	}
	for _, point := range []string{"staging", "switch", "published", "snapshot", "install", "reclaim"} {
		t.Run(point, func(t *testing.T) {
			dir := t.TempDir()
			s := open(t, dir)
			old := strings.Repeat("o", 18*PageSize)
			update(t, s, func(b *Batch) error { return put(b, key, old) })
			if point == "snapshot" {
				if _, err := s.Save(t.Context(), dir); err != nil {
					t.Fatal(err)
				}
				old = strings.Repeat("a", 2*PageSize)
				update(t, s, func(b *Batch) error { return put(b, key, old) })
			}
			if point == "install" {
				other := open(t, t.TempDir())
				update(t, other, func(b *Batch) error { return put(b, key, "other") })
				update(t, other, func(b *Batch) error { return put(b, key, "new") })
				if _, err := other.Save(t.Context(), dir); err != nil {
					t.Fatal(err)
				}
			}
			if point == "reclaim" {
				old = "still live"
				update(t, s, func(b *Batch) error { return put(b, key, old) })
			}
			base := s.Current()
			if err := s.Close(); err != nil {
				t.Fatal(err)
			}
			cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestPagedCrash$")
			cmd.Env = append(os.Environ(), "MYCE_PAGED_DIR="+dir, "MYCE_PAGED_CRASH="+point)
			testhost.InheritSlot(cmd)
			out, err := cmd.CombinedOutput()
			var exit *exec.ExitError
			if !errors.As(err, &exit) || exit.ExitCode() != crash {
				t.Fatalf("child: %v %s", err, out)
			}
			s = open(t, dir)
			if point == "published" {
				old = strings.Repeat("z", 4*PageSize)
				if s.Current().Index != base.Index+1 {
					t.Fatal("lost published root")
				}
			} else if s.Current() != base {
				t.Fatal("torn switch")
			}
			checkValue(t, s, key, old)
			if point == "snapshot" {
				saved, err := os.Open(filepath.Join(dir, "snapshot.bin"))
				if err != nil {
					t.Fatal(err)
				}
				defer saved.Close()
				target := open(t, t.TempDir())
				if err := target.Install(t.Context(), saved); err != nil {
					t.Fatal(err)
				}
				checkValue(t, target, key, strings.Repeat("o", 18*PageSize))
				if err := saved.Close(); err != nil {
					t.Fatal(err)
				}
				if savedRoot, err := s.Save(t.Context(), dir); err != nil || savedRoot != base {
					t.Fatalf("snapshot retry: %+v %v", savedRoot, err)
				}
				if _, err := os.Stat(filepath.Join(dir, "snapshot.pending")); !os.IsNotExist(err) {
					t.Fatalf("stale snapshot staging: %v", err)
				}
			}
			if point == "reclaim" {
				// Retry before the old object's remaining pages are swept.
				update(t, s, func(b *Batch) error { return b.Put(Key{Space: History}, 0, 18*PageSize, pattern('o')) })
			}
			if err := s.Collect(t.Context()); err != nil {
				t.Fatal(err)
			}
			if n := scalar(t, s, "SELECT count(*) FROM generations"); n != 1 {
				t.Fatalf("unreclaimed roots: %d", n)
			}
			if err := s.Read(t.Context(), func(v *View) error { return v.Copy(key, io.Discard) }); err != nil {
				t.Fatal(err)
			}
		})
	}
}

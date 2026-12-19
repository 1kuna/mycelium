package store

import (
	"bytes"
	"database/sql/driver"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"modernc.org/sqlite"
	"mycelium/v7/internal/paged"
)

func bridgeManifest() Manifest {
	return Manifest{Cluster: "queue", Membership: []byte("group"), Inventory: strings.NewReader("files")}
}

func TestBridgeCrash(t *testing.T) {
	const crash = 42
	ctx := t.Context()
	now := time.Unix(1000, 0)
	write := func(tx *Tx) error { return tx.Put(Settings, "key", strings.Repeat("x", journalPartBytes)) }
	if point := os.Getenv("MYCE_BRIDGE_CRASH"); point != "" {
		sqlite.MustRegisterScalarFunction("bridge_exit", 0, func(*sqlite.FunctionContext, []driver.Value) (driver.Value, error) {
			os.Exit(crash)
			return nil, nil
		})
		d := batchDB(t, os.Getenv("MYCE_SOURCE_DB"), now)
		j := startJournal(t, d)
		path := os.Getenv("MYCE_COPY_DB")
		dir := os.Getenv("MYCE_BRIDGE_DIR")
		dest := os.Getenv("MYCE_EXPORT_DIR")
		trigger := func(statement string) {
			if _, err := d.w.Exec("CREATE TEMP TRIGGER stop " + statement + " BEGIN SELECT bridge_exit(); END"); err != nil {
				t.Fatal(err)
			}
		}
		switch point {
		case "capture", "expiry":
			if point == "capture" {
				trigger("AFTER INSERT ON migration_parts")
			} else {
				trigger("AFTER DELETE ON migration_pins")
			}
			_, err := d.Write(write)
			t.Fatalf("missed %s: %v", point, err)
		case "binding":
			p := projection(t, dir, bridgeLimits)
			trigger("AFTER INSERT ON migration_members")
			_, err := j.ProvisionProjection(ctx, seedPaths(path), 1, bridgeManifest(), p, bindOnly)
			t.Fatalf("missed binding: %v", err)
		case "conversion", "export":
			stmt := "AFTER INSERT ON pages"
			if point == "export" {
				stmt = "AFTER UPDATE ON active"
			}
			sqlite.RegisterConnectionHook(func(conn sqlite.ExecQuerierContext, dsn string) error {
				if !strings.Contains(dsn, "projection.db") || strings.Contains(dsn, "mode=ro") {
					return nil
				}
				_, err := conn.ExecContext(ctx, "CREATE TEMP TRIGGER stop "+stmt+" BEGIN SELECT bridge_exit(); END", nil)
				return err
			})
			p := projection(t, dir, bridgeLimits)
			if point == "export" {
				t.Fatalf("missed export: %v", exportStandalone(ctx, p, dest, bridgeLimits, p.Current(), paged.Format))
			}
			seed, err := OpenSeed(path)
			if err != nil {
				t.Fatal(err)
			}
			t.Fatalf("missed conversion: %v", seed.ConvertSeed(ctx, p))
		}
		t.Fatal("unknown crash point")
	}
	for _, point := range []string{"capture", "expiry", "conversion", "binding", "export"} {
		t.Run(point, func(t *testing.T) {
			db := filepath.Join(t.TempDir(), "source.db")
			d := batchDB(t, db, now)
			if _, err := d.Write(func(tx *Tx) error { return tx.Put(Settings, "initial", 1) }); err != nil {
				t.Fatal(err)
			}
			limit := DefaultJournalBytes
			if point == "expiry" {
				limit = journalPartBytes
			}
			j, err := d.StartJournalWithLimit(limit)
			if err != nil {
				t.Fatal(err)
			}
			pin, path := backupSeed(t, j)
			dir, dest := t.TempDir(), t.TempDir()
			p := projection(t, dir, bridgeLimits)
			if point == "binding" || point == "export" {
				seed, err := OpenSeed(path)
				if err != nil {
					t.Fatal(err)
				}
				if err := seed.ConvertSeed(t.Context(), p); err != nil {
					t.Fatal(err)
				}
				if err := seed.Close(); err != nil {
					t.Fatal(err)
				}
				if err := j.SealProjection(t.Context(), seedPaths(path), bridgeManifest(), p); err != nil {
					t.Fatal(err)
				}
			}
			if point == "export" {
				target := projection(t, dest, bridgeLimits)
				if err := target.Close(); err != nil {
					t.Fatal(err)
				}
			}
			base := p.Current()
			if err := errors.Join(p.Close(), d.Close()); err != nil {
				t.Fatal(err)
			}
			runCrashChild(t, "TestBridgeCrash", crash, "MYCE_BRIDGE_CRASH="+point, "MYCE_SOURCE_DB="+db, "MYCE_COPY_DB="+path, "MYCE_BRIDGE_DIR="+dir, "MYCE_EXPORT_DIR="+dest)
			d = batchDB(t, db, now)
			j = startJournal(t, d)
			p = projection(t, dir, bridgeLimits)
			if p.Current() != base || d.Seq() != 1 {
				t.Fatal("interruption published a partial generation")
			}
			if pins, err := d.SeedPins(); err != nil || len(pins) != 1 || pins[0] != pin {
				t.Fatalf("interrupted retirement: %v %v", pins, err)
			}
			switch point {
			case "binding":
				if _, err := j.ProvisionProjection(t.Context(), seedPaths(path), 1, bridgeManifest(), p, bindOnly); err != nil {
					t.Fatal(err)
				}
				if pins, err := d.SeedPins(); err != nil || len(pins) != 0 {
					t.Fatalf("completed binding left pin: %v %v", pins, err)
				}
			case "export":
				if w, err := OpenPagedStandalone(t.Context(), dest, bridgeLimits, base, paged.Format); err == nil {
					w.Close()
					t.Fatal("torn export opened")
				}
				if err := exportStandalone(t.Context(), p, dest, bridgeLimits, base, paged.Format); err != nil {
					t.Fatal(err)
				}
				w, err := OpenPagedStandalone(t.Context(), dest, bridgeLimits, base, paged.Format)
				if err != nil {
					t.Fatal(err)
				}
				defer w.Close()
				checkProjection(t, w.data, d)
			default:
				checkJournalBytes(t, d, 0)
				seed, err := OpenSeed(path)
				if err != nil {
					t.Fatal(err)
				}
				defer seed.Close()
				if point != "conversion" {
					if _, err := d.Write(write); err != nil {
						t.Fatal(err)
					}
				}
				err = j.CatchUp(t.Context(), seed, p)
				if point == "expiry" {
					if !errors.Is(err, errPublicationExpired) {
						t.Fatalf("crossed expiry: %v", err)
					}
					return
				}
				if err != nil {
					t.Fatal(err)
				}
				checkProjection(t, p, d)
			}
		})
	}
}

func TestBridgeStandaloneDiff(t *testing.T) {
	ctx := t.Context()
	now := time.Unix(100, 0)
	d := batchDB(t, filepath.Join(t.TempDir(), "source.db"), now)
	j := startJournal(t, d)
	_, path := backupSeed(t, j)
	seed, err := OpenSeed(path)
	if err != nil {
		t.Fatal(err)
	}
	defer seed.Close()
	p := projection(t, t.TempDir(), bridgeLimits)
	if err := seed.ConvertSeed(ctx, p); err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	root := p.Current()
	if err := exportStandalone(ctx, p, dir, bridgeLimits, root, paged.Format); err != nil {
		t.Fatal(err)
	}
	if err := exportStandalone(ctx, p, dir, bridgeLimits, root, paged.Format); err != nil {
		t.Fatalf("retry sealed export: %v", err)
	}
	w, err := OpenPagedStandalone(ctx, dir, bridgeLimits, root, paged.Format)
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	for i := range 2 {
		value := i == 0
		if _, err := d.Write(func(tx *Tx) error {
			if err := tx.Put(Settings, "k\x00y", value); err != nil {
				return err
			}
			_, err := tx.Append(Logs, value, "job", now.UnixNano())
			return err
		}); err != nil {
			t.Fatal(err)
		}
		raw := []byte("false")
		if value {
			raw = []byte("true")
		}
		if err := w.Write(ctx, now.UnixNano(), func(tx *PagedTx) error {
			if err := tx.Put(Settings, "k\x00y", int64(len(raw)), bytes.NewReader(raw)); err != nil {
				return err
			}
			_, err := tx.Append(Logs, int64(len(raw)), bytes.NewReader(raw), "job", now.UnixNano())
			return err
		}); err != nil {
			t.Fatal(err)
		}
		checkProjection(t, w.data, d)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	if other, err := paged.Open(dir, bridgeCluster, bridgeLimits); err == nil {
		other.Close()
		t.Fatal("ordinary seed opened writer")
	}
	forged := root
	forged.Digest[0] ^= 1
	if other, err := OpenPagedStandalone(ctx, dir, bridgeLimits, forged, paged.Format); err == nil {
		other.Close()
		t.Fatal("writer accepted different seal")
	}
	alias := t.TempDir()
	if err := os.Link(filepath.Join(dir, "projection.db"), filepath.Join(alias, "projection.db")); err != nil {
		t.Fatal(err)
	}
	if other, err := OpenPagedStandalone(ctx, alias, bridgeLimits, root, paged.Format); err == nil {
		other.Close()
		t.Fatal("writer accepted alias")
	}
}

func TestBridgeBinding(t *testing.T) {
	ctx := t.Context()
	d := batchDB(t, filepath.Join(t.TempDir(), "source.db"), time.Unix(10, 0))
	if _, err := d.Write(func(tx *Tx) error { return tx.Put(Settings, "key", true) }); err != nil {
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
	if err := j.SealProjection(ctx, seedPaths(path), bridgeManifest(), p); err != nil {
		t.Fatal(err)
	}
	other := bridgeCluster
	other[0]++
	different, err := paged.Open(t.TempDir(), other, bridgeLimits)
	if err != nil {
		t.Fatal(err)
	}
	defer different.Close()
	if err := seed.ConvertSeed(ctx, different); err != nil {
		t.Fatal(err)
	}
	if _, err := j.ProvisionProjection(ctx, seedPaths(path), 1, bridgeManifest(), different, bindOnly); !errors.Is(err, ErrManifest) {
		t.Fatalf("unbound cluster: %v", err)
	}
	base := p.Current()
	if err := p.Update(ctx, base, paged.Position{Index: 2, Term: 1, Sequence: base.Sequence}, func(b *paged.Batch) error {
		return b.Put(columnKey(Settings, 1, 2), 4, 4, strings.NewReader("null"))
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := j.ProvisionProjection(ctx, seedPaths(path), 1, bridgeManifest(), p, bindOnly); !errors.Is(err, ErrManifest) {
		t.Fatalf("changed projection: %v", err)
	}
	if err := seed.ConvertSeed(ctx, p); err != nil {
		t.Fatal(err)
	}
	if err := seed.Close(); err != nil {
		t.Fatal(err)
	}
	_, err = j.ProvisionProjection(ctx, seedPaths(path), 1, bridgeManifest(), p, func(_ *os.Root, _ ReplicaID, bind func() error) error {
		if err := os.Rename(dir, dir+".moved"); err != nil {
			return err
		}
		defer os.Rename(dir+".moved", dir)
		if err := os.Mkdir(dir, 0700); err != nil {
			return err
		}
		defer os.Remove(dir)
		return bind()
	})
	if !errors.Is(err, paged.ErrBase) {
		t.Fatalf("swapped root: %v", err)
	}
	if err := j.AdvanceSeed(pin, 1); err != nil {
		t.Fatalf("binding spent pin: %v", err)
	}
	if _, err := j.ProvisionProjection(ctx, seedPaths(path), 1, bridgeManifest(), p, bindOnly); err != nil {
		t.Fatal(err)
	}
}

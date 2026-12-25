package store

import (
	"bytes"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/internal/quietsql"
)

// The queue has SQLite's write lock from one decision to the next, so another
// program that finds the database can read it and no more. One can still get in
// while a decision ends. The run then ends, and ships nothing of it.
func TestNoOtherProgramWritesToTheRun(t *testing.T) {
	const write = "DELETE FROM settings WHERE id='b'"
	for name, tc := range map[string]struct {
		does    string
		meets   bool // the moment without the lock
		refused bool
		endsRun bool
	}{
		"writes":                      {write, false, true, false},
		"empties the WAL":             {"PRAGMA wal_checkpoint(TRUNCATE)", false, false, false}, // says busy in its row
		"reads":                       {"SELECT * FROM settings; PRAGMA wal_checkpoint", false, false, false},
		"writes in between":           {write + "; PRAGMA wal_checkpoint", true, false, true},
		"writes and empties the WAL":  {write + "; PRAGMA wal_checkpoint(TRUNCATE)", true, false, true},
		"changes its mind in between": {"PRAGMA cache_size=1; PRAGMA cache_spill=1; BEGIN; UPDATE settings SET data=zeroblob(length(data)); ROLLBACK", true, false, false},
	} {
		t.Run(name, func(t *testing.T) {
			var sent []Pages
			_, d := shipped(t, &Shipping{Begin: func() (func(Pages, error) error, error) {
				return func(p Pages, err error) error {
					if err == nil && len(p.No) > 0 {
						sent = append(sent, p)
					}
					return err
				}, nil
			}})
			defer d.Close()
			start, err := os.ReadFile(d.path)
			if err != nil {
				t.Fatal(err)
			}
			save(t, d, "a"+strings.Repeat("x", 100<<10))
			save(t, d, "b")
			before := len(sent)
			if tc.meets { // a decision that has just been committed
				tx, err := d.begin()
				if err == nil {
					err = (&Tx{tx: tx, write: true}).Put(Settings, "d", 1)
				}
				if err := errors.Join(err, tx.Commit()); err != nil {
					t.Fatal(err)
				}
			}
			other := quietsql.Open(sqliteDSN(d.seal, d.path, "mode=rw"))
			other.SetMaxOpenConns(1)
			_, err = other.Exec("PRAGMA busy_timeout=50; " + tc.does)
			if err := other.Close(); err != nil {
				t.Fatal(err)
			}
			if (err != nil) != tc.refused {
				t.Fatalf("the other program: %v", err)
			}
			err = nil
			if tc.meets {
				if err = d.hold(); err == nil {
					var p Pages
					p, err = d.tail.next(d.path)
					sent = append(sent, p)
				}
			}
			if err == nil {
				_, err = d.Write(func(tx *Tx) error { return tx.Put(Settings, "c", 1) })
			}
			if ends := errors.Is(err, errUnsettled); ends != tc.endsRun || !ends && err != nil || ends != (len(sent) == before) {
				t.Fatalf("sent %d: %v", len(sent)-before, err)
			}
			if tc.endsRun {
				<-d.Damaged()
				return
			}
			// What was sent makes the first database the last.
			pages := slices.Collect(slices.Chunk(start, int(sent[0].PageSize)))
			for _, p := range sent {
				for i, no := range p.No {
					for len(pages) < int(no) {
						pages = append(pages, nil)
					}
					pages[no-1] = p.Data[i*int(p.PageSize) : (i+1)*int(p.PageSize)]
				}
				pages = pages[:min(len(pages), int(p.Size))]
			}
			copied := filepath.Join(t.TempDir(), "copy.db")
			if err := os.WriteFile(copied, bytes.Join(pages, nil), 0o600); err != nil {
				t.Fatal(err)
			}
			if seq, err := verifyFile(t.Context(), copied); err != nil || seq != d.Seq() {
				t.Errorf("the copy holds decision %d, the queue %d: %v", seq, d.Seq(), err)
			}
		})
	}
}

// The queue's log must have all that the run builds on: also what another
// program does before the run has the lock, and the run's own new tables.
func TestARunStartsFromWhatTheLogHas(t *testing.T) {
	const change = "DROP INDEX changes_at_seq"
	for name, tc := range map[string]struct {
		does         string
		stays, fails bool
	}{
		"nothing":            {"", true, false},
		"reads":              {"SELECT * FROM settings", false, false},
		"reads and stays":    {"SELECT * FROM settings", true, false},
		"writes":             {change, false, true},
		"writes and stays":   {change, true, true},
		"writes, checkpoint": {change + "; PRAGMA wal_checkpoint(TRUNCATE)", true, true},
	} {
		t.Run(name, func(t *testing.T) {
			pages := 0
			s := &Shipping{Begin: func() (func(Pages, error) error, error) {
				return func(p Pages, err error) error { pages += len(p.No); return err }, nil
			}}
			c := made(t, s)
			other := quietsql.Open(sqliteDSN(sealedBy(t, s.File), s.File, "mode=rw"))
			defer other.Close()
			other.SetMaxOpenConns(1)
			if _, err := other.Exec(tc.does); err != nil {
				t.Fatal(err)
			}
			if !tc.stays {
				other.Close()
			}
			d, err := c.Open(contract.SystemClock{}, s)
			if err == nil {
				defer d.Close()
			}
			if fails := errors.Is(err, errUnsettled); fails != tc.fails || !fails && err != nil || pages != 0 {
				t.Errorf("sent %d pages: %v", pages, err)
			}
		})
	}
	t.Run("new tables", func(t *testing.T) {
		pages := 0
		s := &Shipping{Begin: func() (func(Pages, error) error, error) {
			return func(p Pages, err error) error { pages += len(p.No); return err }, nil
		}}
		c := made(t, s)
		old := quietsql.Open(sqliteDSN(sealedBy(t, s.File), s.File, "mode=rw"))
		_, err := old.Exec(change)
		if err := errors.Join(err, old.Close(), os.Chtimes(s.File, s.Made, s.Made)); err != nil {
			t.Fatal(err)
		}
		d, err := c.Open(contract.SystemClock{}, s)
		if err != nil {
			t.Fatal(err)
		}
		defer d.Close()
		if pages == 0 {
			t.Error("the log hasn't got the index that the start made")
		}
	})
}

// A decision in the WAL that was never shipped ends the run too.
func TestAFailedCommitEndsAShippedRun(t *testing.T) {
	_, d := shipped(t, &Shipping{})
	defer d.Close()
	d.wmu.Lock()
	tx, err := d.begin()
	if err == nil {
		err = tx.Commit() // so that the queue's own fails
	}
	if err == nil {
		err = d.commit(tx, 1)
	}
	d.wmu.Unlock()
	if !errors.Is(err, errUnsettled) {
		t.Error(err)
	}
}

// SQLite reuses the WAL only for a transaction that begins after all of it is
// in the database file.
func TestAShippedRunReusesItsWAL(t *testing.T) {
	_, d := shipped(t, &Shipping{})
	defer d.Close()
	for i := range 40 {
		save(t, d, "a"+strings.Repeat(string(rune('a'+i%26)), 2*checkpointPages<<10))
		for deadline := time.Now().Add(10 * time.Second); ; time.Sleep(time.Millisecond) {
			var busy, written, copied int
			if err := d.r.QueryRow("PRAGMA wal_checkpoint(NOOP)").Scan(&busy, &written, &copied); err != nil {
				t.Fatal(err)
			} else if written-copied < checkpointPages || time.Now().After(deadline) {
				break
			}
		}
	}
	info, err := os.Stat(d.path + "-wal")
	if err != nil {
		t.Fatal(err)
	}
	if size := info.Size(); size > 40<<20 {
		t.Errorf("the WAL grew to %d bytes", size)
	}
}

// A power cut may land between any two steps of turning the log on or off.
func TestTurningTheLogOnOrOffIsCutShort(t *testing.T) {
	path := filepath.Join(t.TempDir(), "queue.db")
	c, err := Take(path)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	try := func(what string, err error) {
		t.Helper()
		if err != nil {
			t.Fatalf("%s: %v", what, err)
		}
	}
	open := func(want string) {
		t.Helper()
		d, err := c.Open(contract.SystemClock{}, nil)
		try("open", err)
		var got string
		try("read", d.Read(func(tx *Tx) error { _, err := tx.Get(Settings, "a", &got); return err }))
		if got != want {
			t.Fatalf("holds %q, want %q", got, want)
		}
		_, err = d.Write(func(tx *Tx) error { return tx.Put(Settings, "a", want+"+") })
		try("write", errors.Join(err, d.Close()))
	}
	open("")

	rewrite := func(from, value string) string {
		t.Helper()
		file, err := c.Rewrite(from, nil)
		try("rewrite", err)
		d, err := openLocked(file, file, contract.SystemClock{}, nil)
		try("open the copy", err)
		_, err = d.Write(func(tx *Tx) error { return tx.Put(Settings, "a", value) })
		try("change the copy", errors.Join(err, d.Close()))
		return file
	}

	// The copy is there, and the link not yet. The file goes on as it was.
	file := rewrite(path, "never")
	try("changing", os.WriteFile(c.changing(), nil, 0o600))
	try("copy", os.Rename(file, c.Copy("1")))
	open("+")
	try("clean up", c.Plain(""))
	open("++")

	// The link is there, and the rest of the move to come.
	try("ship", c.Ship(rewrite(path, "shipped"), "1"))
	try("changing", os.WriteFile(c.changing(), nil, 0o600))
	try("settle", c.Settled())
	if there, err := exists(c.changing()); there || err != nil {
		t.Errorf("a finished move still counts as cut short: %v", err)
	}

	// The file is back in its place, and the folder still there.
	try("mark", recordDamage(c.notes(), errors.New("found")))
	file = rewrite(c.Copy("1"), "plain")
	try("changing", os.WriteFile(c.changing(), nil, 0o600))
	try("rename", os.Rename(file, path))
	try("clean up", c.Plain(""))
	if there, err := exists(path + damagedSuffix); !there {
		t.Errorf("the next start would trust a database that was found damaged: %v", err)
	}
	open("plain")
	if there, _ := exists(c.Dir()); there {
		t.Error("the folder is still there")
	}

	// Two queues, and nothing says which is left over.
	try("ship", c.Ship(rewrite(path, "mine"), "1"))
	try("put another there", errors.Join(os.Remove(path), os.WriteFile(path, []byte("another"), 0o600)))
	if err := c.Plain(""); err == nil {
		t.Error("a queue was thrown away")
	}
}

// shipped opens a queue whose log is the test's.
func shipped(t *testing.T, s *Shipping) (*Claim, *DB) {
	t.Helper()
	c := made(t, s)
	d, err := c.Open(contract.SystemClock{}, s)
	if err != nil {
		t.Fatal(err)
	}
	return c, d
}

func sealedBy(t *testing.T, closed string) *Seal {
	t.Helper()
	seal, err := sealOf(closed)
	if err != nil || seal == nil {
		t.Fatal(seal, err)
	}
	return seal
}

func sealedCopy(c *Claim, seal *Seal) ([]byte, error) {
	file, err := c.Rewrite(c.File(), seal)
	if err != nil {
		return nil, err
	}
	data, err := os.ReadFile(file)
	return data, errors.Join(err, os.RemoveAll(c.staged()))
}

// made makes the database of a run whose log is the test's.
func made(t *testing.T, s *Shipping) *Claim {
	t.Helper()
	c, err := Take(filepath.Join(t.TempDir(), "queue.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { c.Close() })
	d, err := c.Open(contract.SystemClock{}, nil)
	if err == nil {
		err = d.Close()
	}
	var sealed []byte
	if err == nil {
		var seal *Seal
		if seal, err = NewSeal(NewSealKey()); err == nil {
			sealed, err = sealedCopy(c, seal)
		}
	}
	if err != nil {
		t.Fatal(err)
	}
	if s.Begin == nil {
		s.Begin = func() (func(Pages, error) error, error) { return func(_ Pages, err error) error { return err }, nil }
	}
	s.File, s.Settle = filepath.Join(t.TempDir(), "queue.db"), func() func() error { return func() error { return nil } }
	s.Made = time.Unix(1e9, 0)
	if err := errors.Join(c.MakeDir(), os.WriteFile(s.File, sealed, 0o600), os.Chtimes(s.File, s.Made, s.Made)); err != nil {
		t.Fatal(err)
	}
	return c
}

func save(t *testing.T, d *DB, value string) {
	t.Helper()
	if _, err := d.Write(func(tx *Tx) error { return tx.Put(Settings, value[:1], value) }); err != nil {
		t.Fatal(err)
	}
}

// Another program that tries the running queue's database must not take away the
// WAL that the commits are read from.
func TestAnotherReaderLeavesTheWALAlone(t *testing.T) {
	python, err := exec.LookPath("python3")
	if err != nil {
		t.Skip(err)
	}
	_, d := shipped(t, &Shipping{})
	defer d.Close()
	save(t, d, "a"+strings.Repeat("x", 5*checkpointPages<<10))
	save(t, d, "b")
	if out, err := exec.Command(python, "-c", "import sqlite3,sys; c=sqlite3.connect(sys.argv[1]); c.execute('SELECT count(*) FROM meta').fetchall(); c.close()", d.path).CombinedOutput(); err == nil || !strings.Contains(string(out), "file is not a database") {
		t.Fatalf("%v: %s", err, out)
	}
	if _, err := os.Stat(d.path + "-wal"); err != nil {
		t.Error(err)
	}
	save(t, d, "c")
	if err := d.Verify(t.Context()); err != nil {
		t.Error(err)
	}
}

func TestAnotherFolderOfThatNameStays(t *testing.T) {
	c, err := Take(filepath.Join(t.TempDir(), "queue.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	theirs := filepath.Join(c.Dir(), "queue.db")
	if err := errors.Join(os.Mkdir(c.Dir(), 0o700), os.WriteFile(theirs, []byte("theirs"), 0o600), c.Plain("")); err != nil {
		t.Fatal(err)
	}
	if err := c.MakeDir(); err == nil {
		t.Error("the log goes among someone else's files")
	}
	if _, err := os.Stat(theirs); err != nil {
		t.Error(err)
	}
}

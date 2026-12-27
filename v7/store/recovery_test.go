package store

import (
	"bufio"
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/internal/quietsql"
	"mycelium/v7/internal/testhost"

	sqlite3 "modernc.org/sqlite/lib"
)

var errLost = errors.New("disk I/O error")

// faultyCommits is the real driver, except that a commit can report an
// error after it landed, or before it ran.
type faultyCommits struct {
	dsn   string
	fault *string
}

func (c faultyCommits) Driver() driver.Driver { return quietsql.Driver }
func (c faultyCommits) Connect(context.Context) (driver.Conn, error) {
	conn, err := quietsql.Driver.Open(c.dsn)
	if err != nil {
		return nil, err
	}
	return faultyConn{quietsql.Wrap(conn.(quietsql.Conn)), c.fault}, nil
}

type faultyConn struct {
	quietsql.Conn
	fault *string
}

func (c faultyConn) BeginTx(ctx context.Context, opts driver.TxOptions) (driver.Tx, error) {
	if *c.fault == "gone" {
		return nil, errLost
	}
	tx, err := c.Conn.BeginTx(ctx, opts)
	return faultyTx{tx, c.fault}, err
}

func (c faultyConn) QueryContext(ctx context.Context, q string, args []driver.NamedValue) (driver.Rows, error) {
	if *c.fault == "gone" {
		return nil, errLost
	}
	return c.Conn.QueryContext(ctx, q, args)
}

type faultyTx struct {
	driver.Tx
	fault *string
}

func (t faultyTx) Commit() error {
	switch *t.fault {
	case "landed":
		*t.fault = ""
		return errors.Join(t.Tx.Commit(), errLost)
	case "not run":
		*t.fault = ""
		return errLost // the transaction is still open on this connection
	case "sync failed":
		*t.fault = ""
		return syncFailed{}
	case "disk gone":
		*t.fault = "gone"
		return errLost
	}
	return t.Tx.Commit()
}

// syncFailed is SQLite's error when the commit was written but not synced.
// SQLite reads the database as if the commit never ran, while a copy of its
// files opens with the commit in it.
type syncFailed struct{}

func (syncFailed) Error() string { return "disk I/O error (1034)" }
func (syncFailed) Code() int     { return sqlite3.SQLITE_IOERR_FSYNC }

func TestUncertainCommitIsReadBack(t *testing.T) {
	path := filepath.Join(t.TempDir(), "queue.db")
	d := openTest(t, path)
	defer d.Close()
	var fault string
	d.w.Close()
	d.w = sql.OpenDB(faultyCommits{sqliteDSN(nil, path, "mode=rw&_pragma=synchronous(FULL)"), &fault})
	d.w.SetMaxOpenConns(1)
	put := func(v int) (uint64, error) {
		return d.Write(func(tx *Tx) error { return tx.Put(Settings, "k", v) })
	}
	want := func(v int) {
		t.Helper()
		var got int
		if err := d.Read(func(tx *Tx) error { _, err := tx.Get(Settings, "k", &got); return err }); err != nil || got != v {
			t.Fatalf("read %d, want %d: %v", got, v, err)
		}
	}
	first, err := put(1)
	if err != nil {
		t.Fatal(err)
	}
	fault = "landed"
	if seq, err := put(2); err != nil || seq != first+1 {
		t.Fatalf("a saved decision was reported lost: %d %v", seq, err)
	}
	want(2)
	fault = "not run"
	if _, err := put(3); !errors.Is(err, errLost) {
		t.Fatalf("a lost decision was reported saved: %v", err)
	}
	want(2)
	if seq, err := put(4); err != nil || seq != first+2 {
		t.Fatalf("the queue did not recover: %d %v", seq, err)
	}
	want(4)
	stops := func(d *DB) {
		t.Helper()
		if _, err := d.Write(func(tx *Tx) error { return tx.Put(Settings, "k", 5) }); !errors.Is(err, errUnsettled) {
			t.Fatalf("an unknown result was guessed: %v", err)
		}
		select {
		case <-d.Damaged():
		default:
			t.Fatal("the queue kept running with an unknown result")
		}
	}
	fault = "disk gone"
	stops(d)
	d.Close()

	d = openTest(t, path)
	defer d.Close()
	d.w.Close()
	d.w = sql.OpenDB(faultyCommits{sqliteDSN(nil, path, "mode=rw&_pragma=synchronous(FULL)"), &fault})
	d.w.SetMaxOpenConns(1)
	fault = "sync failed"
	stops(d)
}

// The checkpoint, the full check and any reader can hold SQLite's writer lock
// for a moment. A decision waits for it.
func TestWriteWaitsForWriterLock(t *testing.T) {
	path := filepath.Join(t.TempDir(), "queue.db")
	d := openTest(t, path)
	defer d.Close()
	other := quietsql.Open(sqliteDSN(nil, path, "mode=rw&_txlock=immediate"))
	defer other.Close()
	held, err := other.Begin()
	if err != nil {
		t.Fatal(err)
	}
	time.AfterFunc(100*time.Millisecond, func() { held.Rollback() })
	if _, err := d.Write(func(tx *Tx) error { return tx.Put(Settings, "k", 1) }); err != nil {
		t.Fatal(err)
	}
}

// Killed at any moment, the queue keeps every decision it acknowledged and
// opens again. The child's rows are large, so its checkpoint runs nearly
// all the time and most kills land inside one.
func TestKilledWriterKeepsAcknowledgedCommits(t *testing.T) {
	if path := os.Getenv("STORE_TEST_WRITER"); path != "" {
		d := openTest(t, path)
		body := strings.Repeat("x", 200<<10)
		for i := 0; ; i++ {
			seq, err := d.Write(func(tx *Tx) error {
				if _, err := tx.Append(Logs, body, "job", i); err != nil {
					return err
				}
				return tx.Put(Settings, "last", i)
			})
			if err != nil {
				t.Fatal(err)
			}
			fmt.Printf("ack %d\n", seq)
			if i%50 == 49 {
				write(t, d, func(tx *Tx) error { _, err := tx.Expire(Logs, "at<?", i-20); return err })
				if _, err := d.Prune(time.Unix(1<<40, 0), 1000); err != nil {
					t.Fatal(err)
				}
			}
		}
	}
	path := filepath.Join(t.TempDir(), "queue.db")
	var acked uint64
	for round := range 8 {
		cmd := exec.Command(os.Args[0], "-test.run=^TestKilledWriterKeepsAcknowledgedCommits$")
		cmd.Env = append(os.Environ(), "STORE_TEST_WRITER="+path)
		cmd.Stderr = os.Stderr
		testhost.InheritSlot(cmd)
		out, err := cmd.StdoutPipe()
		if err != nil {
			t.Fatal(err)
		}
		if err := cmd.Start(); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			_ = cmd.Process.Kill()
			_ = cmd.Wait()
		})
		lines := bufio.NewScanner(out)
		killed := false
		for n := 0; lines.Scan(); n++ {
			var seq uint64
			if _, err := fmt.Sscanf(lines.Text(), "ack %d", &seq); err != nil {
				t.Fatalf("writer: %s", lines.Text())
			}
			acked = seq
			if n == 20+7*round {
				if err := cmd.Process.Kill(); err != nil {
					t.Fatalf("round %d: kill writer: %v", round, err)
				}
				killed = true
			}
		}
		if err := lines.Err(); err != nil {
			t.Fatalf("round %d: read writer acknowledgements: %v", round, err)
		}
		exit := cmd.Wait()
		if !killed || exit == nil {
			t.Fatalf("round %d: writer exited without a confirmed test kill: %v", round, exit)
		}
		d, err := Open(path, contract.NewFakeClock(time.Unix(1000, 0))) // verifies every row
		if err != nil {
			t.Fatalf("round %d: %v", round, err)
		}
		if d.Seq() < acked {
			t.Fatalf("round %d: acknowledged %d, kept %d", round, acked, d.Seq())
		}
		if err := d.Close(); err != nil {
			t.Fatal(err)
		}
	}
}

// Decisions never checkpoint, so the separate connection must: after each
// burst of commits the WAL starts again instead of growing.
func TestCheckpointKeepsUpWithCommits(t *testing.T) {
	path := filepath.Join(t.TempDir(), "queue.db")
	d := openTest(t, path)
	defer d.Close()
	generation := func() string { // the header changes when SQLite starts the WAL again
		f, err := os.Open(path + "-wal")
		if err != nil {
			t.Fatal(err)
		}
		defer f.Close()
		var header [32]byte
		if _, err := io.ReadFull(f, header[:]); err != nil {
			t.Fatal(err)
		}
		return string(header[:])
	}
	body := strings.Repeat("x", 100<<10)
	for burst := range 3 {
		before := generation()
		for range 100 {
			write(t, d, func(tx *Tx) error { return tx.Put(Settings, "k", body) })
		}
		for deadline := time.Now().Add(30 * time.Second); generation() == before; time.Sleep(time.Millisecond) {
			if time.Now().After(deadline) {
				t.Fatalf("burst %d: the WAL was never reused", burst)
			}
			write(t, d, func(tx *Tx) error { return tx.Put(Settings, "k", 1) })
		}
	}
}

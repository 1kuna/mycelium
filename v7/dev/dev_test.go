//go:build darwin || linux

package dev

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"mycelium/v7/cli"
	"mycelium/v7/contract"
	"mycelium/v7/runtime"
)

// The test binary doubles as `myce` inside the dev session, and as the
// runtime's attempt supervisor for the real workers.
func TestMain(m *testing.M) {
	runtime.RunChild()
	if os.Getenv("V7DEV_AS_MYCE") == "1" {
		os.Exit(cli.Main(os.Args[1:], os.Stdin, os.Stdout, os.Stderr))
	}
	os.Exit(m.Run())
}

// The acceptance command, on the real queue, API, workers and runner with
// fake inventory: inside myce dev, myce run returns a verified output file
// the shell then reads.
func TestDevRunsCommandAndFetchesVerifiedOutput(t *testing.T) {
	exe, _ := os.Executable()
	bin := t.TempDir()
	os.Symlink(exe, filepath.Join(bin, "myce"))
	t.Setenv("PATH", bin+string(os.PathListSeparator)+os.Getenv("PATH"))
	t.Setenv("V7DEV_AS_MYCE", "1")
	t.Setenv(contract.EnvJoin, "/nonexistent/ambient-joining-file") // must not reach the child
	t.Chdir(t.TempDir())
	var out, errOut bytes.Buffer
	code := Session(context.Background(), []string{"--", "sh", "-c", `myce run --out o --output r.txt -- sh -c "echo hi > r.txt" && cat o/r.txt`}, strings.NewReader(""), &out, &errOut)
	want := "Mycelium dev: temporary local queue · 2 fake workers · stops when the command exits\nhi\n"
	if code != 0 || out.String() != want {
		t.Fatalf("exit %d\nstdout %q\nstderr %s", code, out.String(), errOut.String())
	}
	if strings.Contains(out.String()+errOut.String(), "MYCE_TOKEN=") {
		t.Fatal("the dev token was printed")
	}
}

func TestDevExitCodeAndUsage(t *testing.T) {
	var out bytes.Buffer
	if code := Session(context.Background(), []string{"--workers", "1", "--", "sh", "-c", "exit 7"}, strings.NewReader(""), &out, &out); code != 7 {
		t.Fatalf("exit %d: %s", code, out.String())
	}
	if code := Session(context.Background(), []string{"sh"}, strings.NewReader(""), io.Discard, &out); code != 2 {
		t.Fatalf("missing -- gave exit %d", code)
	}
}

func TestDevClockAdvancesAndFiresTimers(t *testing.T) {
	c := &Clock{}
	before := c.Now()
	fired := c.After(time.Hour)
	srvReq, _ := http.NewRequest("POST", "/api/dev/clock/advance", strings.NewReader(`{"seconds":7200}`))
	rec := &recorder{header: http.Header{}}
	c.Handler().ServeHTTP(rec, srvReq)
	select {
	case <-fired:
	case <-time.After(time.Second):
		t.Fatal("an advance past a timer did not fire it")
	}
	if c.Now().Sub(before) < 2*time.Hour || rec.status != 0 {
		t.Fatalf("now moved %s, status %d", c.Now().Sub(before), rec.status)
	}
	bad, _ := http.NewRequest("POST", "/api/dev/clock/advance", strings.NewReader(`{"seconds":-1}`))
	c.Handler().ServeHTTP(rec, bad)
	if rec.status != 400 {
		t.Fatalf("negative advance status %d", rec.status)
	}
}

type recorder struct {
	header http.Header
	status int
}

func (r *recorder) Header() http.Header         { return r.header }
func (r *recorder) Write(b []byte) (int, error) { return len(b), nil }
func (r *recorder) WriteHeader(s int)           { r.status = s }

// The queue opens the database its install names, whatever its file name
// (a staged cutover import), never a fresh queue.db beside it.
func TestQueueOpensTheConfiguredDatabase(t *testing.T) {
	dir := t.TempDir()
	db := filepath.Join(dir, "imported.db")
	n, err := NewQueue(QueueConfig{DB: db, Clock: contract.SystemClock{}})
	if err != nil {
		t.Fatal(err)
	}
	n.Close()
	if _, err := os.Stat(db); err != nil {
		t.Fatalf("configured database not opened: %v", err)
	}
	if _, err := os.Stat(filepath.Join(dir, "queue.db")); !os.IsNotExist(err) {
		t.Fatal("opened queue.db instead of the configured database")
	}
}

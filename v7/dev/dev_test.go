//go:build darwin || linux

package dev

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"os"
	"os/exec"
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

func TestDevResolvesAndPlacesJobThatNeedsTar(t *testing.T) {
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	bin := t.TempDir()
	if err := os.Symlink(exe, filepath.Join(bin, "myce")); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", bin+string(os.PathListSeparator)+os.Getenv("PATH"))
	t.Setenv("V7DEV_AS_MYCE", "1")
	t.Chdir(t.TempDir())
	if err := os.WriteFile("adapter.yaml", []byte(`project: example
entries:
  archive:
    needs: {tools: [tar]}
    source: {directory: input}
    run:
      command: [sh, -ec, "echo archived > payload.txt; tar -cf result.tar payload.txt"]
    outputs: {result.tar: results}
`), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir("input", 0o700); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	var out, errOut bytes.Buffer
	code := Session(ctx, []string{"--workers", "1", "--", "sh", "-ec", `
myce spec check --resolve --entry archive adapter.yaml > preview.json
grep 'verified after submission' preview.json
myce run --adapter adapter.yaml --entry archive --wait --out result
tar -xOf result/result.tar payload.txt
myce spec check --resolve --entry archive adapter.yaml > verified.json
grep '"reason": "eligible"' verified.json
`}, strings.NewReader(""), &out, &errOut)
	if code != 0 || !strings.Contains(out.String(), "\narchived\n") {
		t.Fatalf("exit %d\nstdout %s\nstderr %s", code, &out, &errOut)
	}
}

func TestDevRetriesUsingVerifiedSourceDigest(t *testing.T) {
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	bin := t.TempDir()
	if err := os.Symlink(exe, filepath.Join(bin, "myce")); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", bin+string(os.PathListSeparator)+os.Getenv("PATH"))
	t.Setenv("V7DEV_AS_MYCE", "1")
	t.Chdir(t.TempDir())
	git := func(args ...string) string {
		t.Helper()
		out, err := exec.Command("git", args...).CombinedOutput()
		if err != nil {
			t.Fatalf("git %v: %v\n%s", args, err, out)
		}
		return strings.TrimSpace(string(out))
	}
	write := func(name, body string) {
		t.Helper()
		if err := os.WriteFile(name, []byte(body), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	git("init", "-q")
	write("payload.sh", `set -eu
test ! -e .myce-source.tar
if [ "$MYCE_ATTEMPT" = 1 ]; then
    exec sleep 60
fi
test "$MYCE_ATTEMPT" = 2
printf '%s\n' "$MYCE_SOURCE_DIGEST" > digest.txt
`)
	git("add", "payload.sh")
	git("-c", "user.name=Test", "-c", "user.email=test@example.com", "-c", "commit.gpgsign=false", "commit", "-qm", "payload")
	write("adapter.yaml", `project: example
entries:
  proof:
    source: {git: `+git("rev-parse", "HEAD")+`}
    run:
      command: [sh, payload.sh]
      env: {MYCE_SOURCE_DIGEST: authored-value}
    outputs: {digest.txt: results}
`)
	ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
	defer cancel()
	var out, errOut bytes.Buffer
	code := Session(ctx, []string{"--", "sh", "-ec", `
myce run --adapter adapter.yaml --entry proof > receipt.json
job=$(sed -n 's/.*"job_id":"\([^"]*\)".*/\1/p' receipt.json)
test -n "$job"
set -- .mycelium/receipts/*/receipt.json
test "$#" = 1
test -f "$1"
test ! -e "${1%/*}/source.tar"
await_state() {
    for i in $(seq 1 150); do
        state=$(myce status "$job" --json)
        case "$state" in
            *'"state":"'"$1"'"'*) return 0 ;;
        esac
        sleep 0.1
    done
    printf 'wanted %s, latest status: %s\n' "$1" "$state" >&2
    return 1
}
await_state running
myce pause "$job" --yield --confirm-restart --project example --reason "retry from queue source"
await_state paused
myce resume "$job"
myce wait "$job" --timeout 30s
myce result "$job" --out result
`}, strings.NewReader(""), &out, &errOut)
	if code != 0 {
		t.Fatalf("exit %d\nstdout %s\nstderr %s", code, &out, &errOut)
	}
	data, err := os.ReadFile("receipt.json")
	if err != nil {
		t.Fatal(err)
	}
	var receipt struct {
		Spec contract.Spec `json:"spec"`
	}
	if err := json.Unmarshal(data, &receipt); err != nil {
		t.Fatal(err)
	}
	want := receipt.Spec.Files[contract.SourceBundle].SHA256
	got, err := os.ReadFile("result/digest.txt")
	if err != nil {
		t.Fatal(err)
	}
	if len(want) != 64 || strings.TrimSpace(string(got)) != want {
		t.Fatalf("payload digest %q, receipt digest %q", got, want)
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

//go:build darwin || linux

package dev

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"mycelium/v7/api"
	"mycelium/v7/cli"
	"mycelium/v7/contract"
	"mycelium/v7/runtime"
)

func TestResultTransferResumesAfterQueueRestart(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	cfg := QueueConfig{DB: filepath.Join(t.TempDir(), "queue.db"), Clock: contract.NewFakeClock(time.Now()),
		API: api.Options{Token: "fixture"}}
	openQueue := func() *QueueNode {
		t.Helper()
		n, err := NewQueue(cfg)
		if err != nil {
			t.Fatal(err)
		}
		return n
	}
	n := openQueue()
	body := []byte("verified bytes across a restart")
	ref := contract.FileRef{SHA256: fmt.Sprintf("%x", sha256.Sum256(body)), SizeBytes: int64(len(body))}
	if err := n.Blobs.Put(ctx, bytes.NewReader(body), ref); err != nil {
		n.Close()
		t.Fatal(err)
	}
	listen := func(addr string) net.Listener {
		t.Helper()
		l, err := net.Listen("tcp", addr)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { l.Close() })
		return l
	}
	listener := listen("127.0.0.1:0")
	addr := listener.Addr().String()
	const prefix = 8
	path := "/api/files/blobs/" + ref.SHA256
	stream := make(chan net.Conn, 1)
	first := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/api/jobs/fixture" {
			json.NewEncoder(w).Encode(contract.Job{ID: "fixture", State: contract.StateSucceeded,
				OutputRefs: contract.FileManifest{"result": ref}})
			return
		}
		if r.URL.Path != path {
			n.Handler.ServeHTTP(w, r)
			return
		}
		// Send only the prefix before the test closes the listener and stream.
		conn, rw, err := http.NewResponseController(w).Hijack()
		if err != nil {
			t.Error(err)
			return
		}
		fmt.Fprintf(rw, "HTTP/1.1 200 OK\r\nContent-Length: %d\r\n\r\n%s", len(body), body[:prefix])
		if err := rw.Flush(); err != nil {
			t.Error(err)
		}
		stream <- conn
	})}
	go first.Serve(listener)
	t.Cleanup(func() { first.Close() })
	queueClosed := false
	t.Cleanup(func() {
		if !queueClosed {
			n.Close()
		}
	})
	var notice bytes.Buffer
	out := t.TempDir()
	done := make(chan int, 1)
	go func() {
		done <- cli.Main([]string{"result", "fixture", "--out", out, "--queue", "http://" + addr,
			"--token", cfg.API.Token, "--joining-file", ""}, strings.NewReader(""), io.Discard, &notice)
	}()
	select {
	case conn := <-stream:
		first.Close()
		conn.Close()
	case <-ctx.Done():
		t.Fatal("download never started")
	}
	if err := n.Close(); err != nil {
		t.Fatal(err)
	}
	queueClosed = true
	// Leave the listener down longer than the four-second stall window.
	select {
	case code := <-done:
		t.Fatalf("download exited %d while the queue was down: %s", code, &notice)
	case <-time.After(5 * time.Second):
	}
	reopened := openQueue()
	t.Cleanup(func() { reopened.Close() })
	restarted := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == path && r.Header.Get("Range") != "bytes=8-" {
			t.Errorf("download did not resume: Range = %q", r.Header.Get("Range"))
		}
		reopened.Handler.ServeHTTP(w, r)
	})}
	go restarted.Serve(listen(addr))
	t.Cleanup(func() { restarted.Close() })
	select {
	case code := <-done:
		if code != 0 {
			t.Fatalf("download exited %d: %s", code, &notice)
		}
	case <-ctx.Done():
		t.Fatal("download did not finish")
	}
	got, err := os.ReadFile(filepath.Join(out, "result"))
	if err != nil || !bytes.Equal(got, body) {
		t.Fatalf("download = %q, error %v", got, err)
	}
	if got := notice.String(); strings.Count(got, "\n") != 1 || !strings.Contains(got, "restarting; retrying") {
		t.Fatalf("notice = %q", got)
	}
}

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

// The command returns while both members are still holding a shared lock.
// A disposable queue has no successor to adopt them after Session returns.
func TestDevShutdownReapsMainAndSidecar(t *testing.T) {
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	t.Chdir(t.TempDir())
	if err := os.Symlink(exe, "myce"); err != nil {
		t.Fatal(err)
	}
	t.Setenv("V7DEV_AS_MYCE", "1")
	script := `mkfifo main helper
cat > member.py <<'PY'
import fcntl, sys, time
lock = open(__file__)
fcntl.flock(lock, fcntl.LOCK_SH)
with open(sys.argv[1], "w") as ready:
    print("ready", file=ready)
time.sleep(45)
PY
cat > job.yaml <<YAML
name: service
project: fixture
run:
  command: [python3, "$PWD/member.py", "$PWD/main"]
  sidecars:
    - name: helper
      command: [python3, "$PWD/member.py", "$PWD/helper"]
YAML
./myce submit job.yaml
read -r main < main
read -r helper < helper
`
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	var out, errOut bytes.Buffer
	if code := Session(ctx, []string{"--workers", "1", "--", "sh", "-ec", script}, nil, &out, &errOut); code != 0 {
		t.Fatalf("exit %d\nstdout %s\nstderr %s", code, &out, &errOut)
	}
	if ctx.Err() != nil {
		t.Fatal("dev shutdown waited for the fixtures to time out")
	}
	lock, err := os.Open("member.py")
	if err != nil {
		t.Fatal(err)
	}
	defer lock.Close()
	if err := syscall.Flock(int(lock.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		t.Fatalf("dev session returned with a live job member: %v", err)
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

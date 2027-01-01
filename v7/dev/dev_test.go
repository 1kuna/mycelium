//go:build darwin || linux

package dev

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"mycelium/v7/api"
	"mycelium/v7/cli"
	"mycelium/v7/contract"
	"mycelium/v7/contract/pinned"
	"mycelium/v7/env"
	"mycelium/v7/internal/testhost"
	"mycelium/v7/localfs"
	"mycelium/v7/runtime"
	"mycelium/v7/worker"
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
	const prefix = 8
	path := "/api/files/blobs/" + ref.SHA256
	stream := make(chan net.Conn, 1)
	first := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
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
	})
	var current atomic.Value
	current.Store(first)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		current.Load().(http.HandlerFunc).ServeHTTP(w, r)
	}))
	defer server.Close()
	addr := server.Listener.Addr().String()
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
		current.Store(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			// Keep ownership of the address, but drop every request while the queue is down.
			conn, _, err := http.NewResponseController(w).Hijack()
			if err != nil {
				t.Error(err)
				return
			}
			conn.Close()
		}))
		conn.Close()
	case <-ctx.Done():
		t.Fatal("download never started")
	}
	if err := n.Close(); err != nil {
		t.Fatal(err)
	}
	queueClosed = true
	if other, err := net.Listen("tcp", addr); err == nil {
		other.Close()
		t.Fatal("another listener could claim the queue address during its outage")
	}
	// Leave the queue down longer than the four-second stall window.
	select {
	case code := <-done:
		t.Fatalf("download exited %d while the queue was down: %s", code, &notice)
	case <-time.After(5 * time.Second):
	}
	reopened := openQueue()
	t.Cleanup(func() { reopened.Close() })
	current.Store(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == path && r.Header.Get("Range") != "bytes=8-" {
			t.Errorf("download did not resume: Range = %q", r.Header.Get("Range"))
		}
		reopened.Handler.ServeHTTP(w, r)
	}))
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
	runtime.RunTestChild()
	RunProbeChild()
	if len(os.Args) == 3 && os.Args[1] == "crash-harness" {
		go func() {
			var trigger [1]byte
			if n, _ := os.Stdin.Read(trigger[:]); n == 1 {
				panic("fixture harness crash")
			}
		}()
		os.Exit(Session(context.Background(), []string{"--workers", "1", "--", "sh", "-ec", os.Args[2]}, nil, os.Stdout, os.Stderr))
	}
	if os.Getenv("V7DEV_AS_MYCE") == "1" {
		os.Exit(cli.Main(os.Args[1:], os.Stdin, os.Stdout, os.Stderr))
	}
	os.Exit(testhost.Run(m))
}

// useDevCLI puts the test binary on PATH as myce for the dev session.
func useDevCLI(t *testing.T) {
	t.Helper()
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
}

func TestDevStatusKeepsPlacementWaitAfterStart(t *testing.T) {
	useDevCLI(t)
	t.Chdir(t.TempDir())
	var out, notices bytes.Buffer
	ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
	defer cancel()
	code := Session(ctx, []string{"--workers", "1", "--fake-cards", "1", "--", "sh", "-ec", `
cat > job.yaml <<'YAML'
name: holder
project: fixture
needs: {platform: fake}
advanced: {exclusive: device}
run: {command: [sleep, "8"]}
YAML

holder=$(myce submit job.yaml)
status_until() {
  while :; do
    text=$(myce status "$1" 2>/dev/null)
    case "$text" in *"$2"*) printf '%s\n' "$text"; return;; esac
    sleep 0.1
  done
}
until myce status "$holder" --json | grep -q '"started_at"'; do sleep 0.1; done
sed -e 's/holder/waiter/' -e 's/"8"/"3"/' job.yaml > waiter.yaml
job=$(myce submit waiter.yaml)
until myce status "$job" --json | grep -q '"reason":"waiting_for_room"'; do sleep 0.1; done
printf 'Before: '
myce status "$job" 2>/dev/null
printf 'Started: '
status_until "$job" 'Last wait: waiting for room'
myce wait "$job" --timeout 20s >/dev/null
printf 'Finished: '
myce status "$job" | grep -F 'Last wait: waiting for room'
myce status "$job" --json | grep -q '"last_wait_reason":"waiting_for_room"'
if myce status "$holder" --json | grep -q '"last_wait_reason"'; then
  echo 'Unexpected previous wait for the job that started immediately' >&2
  exit 1
fi
`}, nil, &out, &notices)
	if code != 0 {
		t.Fatalf("exit %d\nstdout:\n%s\nstderr:\n%s", code, &out, &notices)
	}
	t.Log(out.String())
}

func TestDevReturnPreservesCallerDeletion(t *testing.T) {
	useDevCLI(t)
	t.Chdir(t.TempDir())
	var out, notices bytes.Buffer
	code := Session(t.Context(), []string{"--workers", "1", "--", "sh", "-ec", `
git init -q
printf 'original\n' > answer.txt
printf 'original\n' > edited.txt
printf 'original\n' > unchanged.txt
printf 'original\n' > missing.txt
git add answer.txt edited.txt unchanged.txt missing.txt
git -c user.name=Test -c user.email=test@example.invalid commit -qm fixture
rm missing.txt
job=$(myce run --lock none --id-only -- sh -ec '
  grep -Fx original answer.txt
  test ! -e missing.txt
  echo remote > answer.txt
  echo remote > edited.txt
  echo remote > unchanged.txt
  echo remote > missing.txt
  echo new > new.txt
')
echo "submitted $job"
rm answer.txt
echo local > edited.txt
mkdir nested
(cd nested; myce wait "$job" --timeout 30s)
test "$(cat edited.txt)" = local
test "$(cat unchanged.txt)" = remote
test "$(cat missing.txt)" = remote
test "$(cat new.txt)" = new
aside=".mycelium/results/$job"
test "$(cat "$aside/edited.txt")" = remote
if [ -e answer.txt ]; then
  echo "deleted path recreated with: $(cat answer.txt)" >&2
  exit 1
fi
test "$(cat "$aside/answer.txt")" = remote
`}, nil, &out, &notices)
	if code != 0 {
		t.Fatalf("exit %d\nstdout:\n%s\nstderr:\n%s", code, &out, &notices)
	}
	t.Log(out.String())
}

func TestDevPortableTrackedOnly(t *testing.T) {
	useDevCLI(t)
	t.Chdir(t.TempDir())
	var out, notices bytes.Buffer
	code := Session(t.Context(), []string{"--workers", "1", "--", "sh", "-ec", `
base=$PWD
export FIXTURE="$base/project" REAL_GIT="$(command -v git)"
mkdir -p bin project/.mycelium project/tests project/fixtures project/helpers
cd project
git init -q
cat >.mycelium/adapter.yaml <<'YAML'
project: fixture
tracked_only: true
entries:
  check:
    run: {command: [sh, probe.sh]}
    outputs: {received.txt: results}
  selected:
    source: {git: HEAD, paths: [probe.sh, edited.txt, tests/, tests/picked.local]}
    run: {command: [sh, probe.sh, tests/picked.local]}
    outputs: {received.txt: results}
YAML
printf '*.local\n' >.gitignore
printf 'ignored input\n' >ignored.local
ln -s ignored.local linked
printf 'directory input\n' >fixtures/document.local
printf 'before\n' >edited.txt
printf 'import helpers\n' >report.py
printf 'tracked module\n' >helpers/readme.txt
cat >probe.sh <<'SH'
set -eu
find . -type f | sort >received.txt
cat edited.txt >>received.txt
while [ "$#" -gt 0 ]; do
  cat "${1#--opt=}" >>received.txt
  shift
done
SH
git add -- .
git -c user.name=Test -c user.email=test@example.invalid commit -qm fixture
printf 'edited tracked content\n' >edited.txt
printf 'example database\n' >records.db
printf 'example document\n' >tests/notes.txt
printf 'example test\n' >tests/new_test.py
printf 'explicit source file\n' >tests/picked.local
git add -N tests/new_test.py
printf 'example outside file\n' >"$base/outside.txt"
printf '# local module\n' >helpers/__init__.py
cat >"$base/bin/git" <<'SH'
#!/bin/sh
if [ -n "${GIT_INDEX_FILE:-}" ] && [ "${3:-}" = add ] && [ "${4:-}" = -u ]; then
  printf 'created during snapshot\n' >"$FIXTURE/during.txt"
fi
exec "$REAL_GIT" "$@"
SH
chmod +x "$base/bin/git"

reject() {
  file=$1
  shift
  code=0
  myce run --lock none --id-only -- "$@" >"$base/refused" 2>"$base/reason" || code=$?
  test "$code" = 64
  test ! -s "$base/refused"
  grep -F "$file" "$base/reason"
}
reject ignored.local sh probe.sh --opt=ignored.local
reject linked sh probe.sh --opt=linked
reject tests/new_test.py sh probe.sh tests/new_test.py
reject outside.txt sh probe.sh --opt=../outside.txt
reject ignored.local sh probe.sh '--opt={}' ::: edited.txt ignored.local
reject helpers/__init__.py python3 report.py

verify() {
  label=$1 job=$2
  myce wait "$job" --timeout 30s >/dev/null
  myce result "$job" --out "$base/$label"
  received="$base/$label/received.txt"
  grep -Fx 'edited tracked content' "$received"
  if grep -Ex '\./(records.db|tests/notes.txt|during.txt|helpers/__init__.py)' "$received"; then
    exit 1
  fi
  printf '%s job %s\n' "$label" "$job"
}
job=$(PATH="$base/bin:$PATH" myce run --lock none --id-only --output received.txt -- sh probe.sh 2>"$base/left")
test -f during.txt
grep -F 'Unstaged new files stay here. Use git add FILE or --input FILE=FILE' "$base/left"
verify unstaged "$job"
if grep -Fx './tests/new_test.py' "$received"; then exit 1; fi
job=$(myce run --entry check --id-only 2>"$base/left")
grep -F 'Unstaged new files stay here' "$base/left"
verify entry "$job"
if grep -Ex '\./tests/(new_test.py|picked.local)' "$received"; then exit 1; fi

git add tests/new_test.py
job=$(myce run --lock none --id-only --output received.txt --input ignored.local \
  --input fixtures -- sh probe.sh --opt=ignored.local fixtures/document.local)
verify staged "$job"
grep -Fx './tests/new_test.py' "$received"
grep -Fx 'ignored input' "$received"
grep -Fx 'directory input' "$received"

job=$(myce run --entry selected --id-only 2>"$base/left")
grep -F 'Unstaged new files stay here' "$base/left"
verify selected-paths "$job"
grep -Fx './tests/new_test.py' "$received"
grep -Fx 'explicit source file' "$received"

printf 'tracked_only: [\n' >.mycelium/adapter.yaml
reject 'cannot parse .mycelium/adapter.yaml' sh probe.sh
printf 'project: fixture\ntracked_only: "true"\n' >.mycelium/adapter.yaml
reject 'cannot unmarshal !!str' sh probe.sh
rm .mycelium/adapter.yaml
mkdir .mycelium/adapter.yaml
reject 'cannot read .mycelium/adapter.yaml' sh probe.sh
`}, nil, &out, &notices)
	if code != 0 {
		t.Fatalf("exit %d\n%s\n%s", code, &out, &notices)
	}
	t.Log(out.String())
}

// The acceptance command, on the real queue, API, workers and runner with
// fake inventory: inside myce dev, myce run returns a verified output file
// the shell then reads.
func TestDevRunsCommandAndFetchesVerifiedOutput(t *testing.T) {
	useDevCLI(t)
	t.Setenv(contract.EnvJoin, "/nonexistent/ambient-joining-file") // must not reach the child
	t.Setenv("MYCE_DEV_SESSION_ROOT", "/nonexistent/outer-session")
	t.Chdir(t.TempDir())
	var out, errOut bytes.Buffer
	code := Session(t.Context(), []string{"--", "sh", "-ec", `
test -d "$MYCE_DEV_SESSION_ROOT"
if MYCE_TOKEN= myce status >incomplete 2>&1; then exit 1; fi
grep -q 'incomplete dev session' incomplete
MYCE_NOTIFY=unregistered myce run --out o --output r.txt -- sh -ec 'test -z "$MYCE_DEV_SESSION_ROOT"; echo hi > r.txt'
cat o/r.txt
job=$(myce run --detach --output r.txt -- sh -c "echo later > r.txt")
myce wait "$job" --timeout 30s >/dev/null
myce result "$job" --out detached
cat detached/r.txt
`}, strings.NewReader(""), &out, &errOut)
	want := "Mycelium dev: temporary local queue · 2 fake workers · stops when the command exits\nhi\nlater\n"
	if code != 0 || out.String() != want {
		t.Fatalf("exit %d\nstdout %q\nstderr %s", code, out.String(), errOut.String())
	}
	if strings.Contains(out.String()+errOut.String(), "MYCE_TOKEN=") {
		t.Fatal("the dev token was printed")
	}
	out.Reset()
	errOut.Reset()
	code = Session(t.Context(), []string{"--workers", "1", "--", "sh", "-ec", `
mkdir input
echo source >input/source.txt
cat > adapter.yaml <<'YAML'
project: example
entries:
  storage:
    source: {directory: input}
    run:
      command: [sh, -c, "echo kept > r.txt"]
    outputs: {r.txt: results}
YAML
myce run --adapter adapter.yaml --entry storage > receipt.json
job=$(sed -n 's/.*"job_id":"\([^"]*\)".*/\1/p' receipt.json)
myce status "$job" --json >/dev/null
myce wait "$job" --timeout 30s
myce status "$job" --json > finished.json
myce result "$job" --out verified
cat verified/r.txt
`}, nil, &out, &errOut)
	if code != 0 || !strings.Contains(out.String(), "kept\n") {
		t.Fatalf("adapter run, status and fetch: exit %d\n%s\n%s", code, &out, &errOut)
	}
	body, err := os.ReadFile("finished.json")
	if err != nil {
		t.Fatal(err)
	}
	if err := pinned.Check(pinned.Job, body); err != nil {
		t.Fatal(err)
	}
	incomplete := bytes.Replace(body, []byte(`"preparation_seconds"`), []byte(`"other_seconds"`), 1)
	if pinned.Check(pinned.Job, incomplete) == nil {
		t.Fatal("job schema accepted incomplete worker setup")
	}
	badStart := bytes.Replace(body, []byte(`"worker_started_at":`), []byte(`"worker_started_at":42,"unused":`), 1)
	if pinned.Check(pinned.Job, badStart) == nil {
		t.Fatal("job schema accepted a numeric worker start")
	}
	var finished contract.Job
	if err := json.Unmarshal(body, &finished); err != nil {
		t.Fatal(err)
	}
	if finished.WorkerStartedAt == nil || finished.StartedAt == nil {
		t.Fatal("missing worker command start or queue receipt")
	}
	if setup := finished.WorkerSetup; setup == nil || setup.StagingSeconds+setup.PreparationSeconds <= 0 ||
		setup.Phases.SlowestInput.Bytes == 0 || setup.Phases.SlowestInput.Total <= 0 {
		t.Fatalf("missing worker timing in finished status: %+v", setup)
	}
	if timing := finished.ResultTiming; timing == nil || timing.CommandSeconds == nil || *timing.CommandSeconds <= 0 || timing.UploadSeconds <= 0 ||
		timing.WorkerFinishSeconds < 0 || timing.QueueFinishSeconds < 0 {
		t.Fatalf("missing or invalid result timing in finished status: %+v", timing)
	}
}

// The command returns while both members are still holding a shared lock.
// A disposable queue has no successor to adopt them after Session returns.
func TestDevShutdownReapsMainAndSidecar(t *testing.T) {
	for _, cause := range []string{"return", "kill", "panic"} {
		t.Run(cause, func(t *testing.T) { testDevShutdown(t, cause) })
	}
}

// A project's own tests can run myce dev inside a Mycelium job. The worker of
// that job keeps it under the folder that jobs never read, and the dev jobs
// still see the project and its temporary files.
func TestDevInsideAJobSeesThatJobsFiles(t *testing.T) {
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	home := t.TempDir()
	installed := filepath.Join(home, ".local", "share", "mycelium", "worker")
	job := filepath.Join(installed, "v7", "attempts", "outer-1")
	for _, dir := range []string{"work", "tmp", "scratch"} {
		if err := os.MkdirAll(filepath.Join(job, dir), 0o700); err != nil {
			t.Fatal(err)
		}
	}
	for path, text := range map[string]string{filepath.Join(job, "work", "input"): "project file", filepath.Join(installed, "credential"): "secret"} {
		if err := os.WriteFile(path, []byte(text), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	t.Chdir(filepath.Join(job, "work"))
	if err := os.Symlink(exe, "myce"); err != nil {
		t.Fatal(err)
	}
	t.Setenv("V7DEV_AS_MYCE", "1")
	t.Setenv("HOME", home)
	t.Setenv("TMPDIR", filepath.Join(job, "tmp"))
	t.Setenv(contract.EnvScratch, filepath.Join(job, "scratch"))
	script := `cat > job.yaml <<YAML
name: inner
project: fixture
run: {command: [sh, -c, 'cat "$PWD/input" > "$PWD/seen"; cat "` + installed + `/credential" >> "$PWD/seen"; true']}
YAML
./myce wait "$(./myce submit job.yaml)"`
	ctx, cancel := testhost.Context(t)
	defer cancel()
	var out, errOut bytes.Buffer
	if code := Session(ctx, []string{"--workers", "1", "--", "sh", "-ec", script}, nil, &out, &errOut); code != 0 {
		t.Fatalf("exit %d\nstdout %s\nstderr %s", code, &out, &errOut)
	}
	if seen, err := os.ReadFile("seen"); err != nil || string(seen) != "project file" {
		t.Fatalf("the inner job saw %q, %v", seen, err)
	}
}

func testDevShutdown(t *testing.T, cause string) {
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
./myce submit job.yaml >/dev/null
read -r main < main
read -r helper < helper
`
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	if cause == "return" {
		var out, errOut bytes.Buffer
		if code := Session(ctx, []string{"--workers", "1", "--", "sh", "-ec", script}, nil, &out, &errOut); code != 0 {
			t.Fatalf("exit %d\nstdout %s\nstderr %s", code, &out, &errOut)
		}
	} else {
		crashDevHarness(t, ctx, exe, script, cause)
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

func crashDevHarness(t *testing.T, ctx context.Context, exe, script, cause string) {
	tmp := t.TempDir()
	t.Setenv("TMPDIR", tmp)
	cmd := exec.CommandContext(ctx, exe, "crash-harness", script+"echo started\nexec sleep 45")
	trigger, err := cmd.StdinPipe()
	if err != nil {
		t.Fatal(err)
	}
	out, writer, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	defer out.Close()
	defer writer.Close()
	var stderr bytes.Buffer
	cmd.Stdout, cmd.Stderr, cmd.WaitDelay = writer, &stderr, 5*time.Second
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	writer.Close()
	defer func() {
		if cmd.ProcessState == nil {
			cmd.Process.Kill()
			cmd.Wait()
		}
	}()
	if err := out.SetReadDeadline(time.Now().Add(25 * time.Second)); err != nil {
		t.Fatal(err)
	}
	lines := bufio.NewScanner(out)
	if !lines.Scan() || !strings.HasPrefix(lines.Text(), "Mycelium dev:") || !lines.Scan() || lines.Text() != "started" {
		t.Fatalf("harness never reached both members: %v", lines.Err())
	}
	states := mustGlob(t, filepath.Join(tmp, "myce-dev-*", "workers", "fake-1", "state"))
	if len(states) != 1 {
		t.Fatalf("worker state: %v", states)
	}
	runner := runtime.New(runtime.Config{StateRoot: states[0]}).(*runtime.Runner)
	if gone, err := worker.AttemptTreesExited(states[0], runner); err != nil || gone {
		t.Fatalf("expected live custody before crash: gone=%v err=%v", gone, err)
	}
	// A cold worker can still have its inventory probe mounted while
	// the command runs. Check the actual mount path before and after.
	cache := filepath.Join(filepath.Dir(states[0]), "cache", "environments")
	probeDirs := filepath.Join(env.ProjectWheelCache(cache), "builds", "*", "work")
	viewProbes := filepath.Join(states[0], "attempts", ".view-probe-*")
	for _, path := range mustGlob(t, probeDirs) {
		volume, volumeErr := localfs.Device(path)
		parent, parentErr := localfs.Device(filepath.Dir(path))
		if volumeErr == nil && parentErr == nil && parent != volume {
			t.Log("storage probe mounted at harness crash")
		}
	}
	deadline := time.Now().Add(10 * time.Second)
	if cause == "kill" {
		err = cmd.Process.Kill()
	} else {
		_, err = trigger.Write([]byte{1})
	}
	if err != nil {
		t.Fatal(err)
	}
	if err := cmd.Wait(); err == nil {
		t.Fatal("expected abrupt harness exit")
	}
	if cause == "kill" && cmd.ProcessState.Sys().(syscall.WaitStatus).Signal() != syscall.SIGKILL ||
		cause == "panic" && !strings.Contains(stderr.String(), "panic: fixture harness crash") {
		t.Fatalf("unexpected harness exit: %v", cmd.ProcessState)
	}
	// Both the command and its supervisor inherit stdout. Require EOF
	// and independently verify the attempt supervisor's entire tree.
	if err := out.SetReadDeadline(deadline); err != nil {
		t.Fatal(err)
	}
	if lines.Scan() || lines.Err() != nil {
		t.Fatalf("dev command still holds stdout: %v", lines.Err())
	}
	for time.Now().Before(deadline) {
		if gone, err := worker.AttemptTreesExited(states[0], runner); err != nil {
			t.Fatal(err)
		} else if gone && len(mustGlob(t, probeDirs)) == 0 && len(mustGlob(t, viewProbes)) == 0 {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatal("attempt tree or storage probe outlived the shutdown bound")
}

func mustGlob(t *testing.T, pattern string) []string {
	t.Helper()
	matches, err := filepath.Glob(pattern)
	if err != nil {
		t.Fatal(err)
	}
	return matches
}

func TestDevResolvesAndPlacesJobThatNeedsTar(t *testing.T) {
	useDevCLI(t)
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
	useDevCLI(t)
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

func sessionWithStart(ctx context.Context, args []string, stdin io.Reader, stdout, stderr io.Writer, start func(Options) (Running, error)) (int, error) {
	return sessionWithListener(ctx, args, stdin, stdout, stderr, start, net.Listen)
}

func TestDevWorkerFailureBeforeReadinessReturnsAndCleansUp(t *testing.T) {
	workerErr := errors.New("fixture worker failed")
	closed := make(chan struct{})
	done := make(chan error, 1)
	go func() {
		code, err := sessionWithStart(t.Context(), []string{"--", "unused"}, nil, io.Discard, io.Discard,
			func(Options) (Running, error) {
				return Running{
					Handler: http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
						_, _ = io.WriteString(w, `{"machines":[]}`)
					}),
					Workers: func(context.Context, string) error { return workerErr },
					Close:   func() error { close(closed); return nil },
				}, nil
			})
		if code != 1 {
			done <- fmt.Errorf("startup returned exit %d, want 1: %v", code, err)
			return
		}
		done <- err
	}()
	select {
	case err := <-done:
		if !errors.Is(err, workerErr) {
			t.Fatalf("startup returned %v, want %v", err, workerErr)
		}
	case <-time.After(30 * time.Second):
		t.Fatal("startup hung after the worker stopped")
	}
	select {
	case <-closed:
	default:
		t.Fatal("test queue did not close")
	}
}

// Standalone worker fixtures own the same teardown as Session once
// their disposable queue and worker have both stopped.
func disposableWorkerDir(t *testing.T) string {
	t.Helper()
	root := t.TempDir()
	t.Cleanup(func() {
		if err := localfs.RemoveTree(root); err != nil {
			t.Error(err)
		}
	})
	return root
}

func TestDevRemovesRestrictedWorkDirectory(t *testing.T) {
	t.Setenv("TMPDIR", disposableWorkerDir(t))
	var root string
	startErr := errors.New("generated startup failure")
	code, err := sessionWithStart(t.Context(), []string{"--", "unused"}, nil, io.Discard, io.Discard, func(o Options) (Running, error) {
		root = o.Root
		dir := filepath.Join(root, "work")
		if err := os.MkdirAll(filepath.Join(dir, "incompat", "volatile"), 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.Chmod(dir, 0); err != nil {
			t.Fatal(err)
		}
		return Running{}, startErr
	})
	if code != 1 || !errors.Is(err, startErr) || errors.Is(err, os.ErrPermission) {
		t.Fatalf("startup failure returned code %d and error %v", code, err)
	}
	if _, err := os.Lstat(root); !os.IsNotExist(err) {
		t.Fatalf("temporary root remains: %v", err)
	}
}

func TestDevReportsFailureToRemoveItsTemporaryRoot(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root bypasses the generated directory permission failure")
	}
	// The session can repair permissions within its own tree only.
	parent := t.TempDir()
	t.Setenv("TMPDIR", parent)
	t.Cleanup(func() {
		if err := os.Chmod(parent, 0o700); err != nil {
			t.Error(err)
		}
	})
	startErr := errors.New("generated startup failure")
	code, err := sessionWithStart(t.Context(), []string{"--", "unused"}, nil, io.Discard, io.Discard, func(o Options) (Running, error) {
		if err := os.Chmod(parent, 0o500); err != nil {
			t.Fatal(err)
		}
		return Running{}, startErr
	})
	if code != 1 || !errors.Is(err, startErr) || !errors.Is(err, os.ErrPermission) {
		t.Fatalf("temporary-root failure returned code %d and error %v", code, err)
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

func TestDevClockDropsTimersAfterRealTimeExpiry(t *testing.T) {
	c := &Clock{}
	select {
	case <-c.After(time.Millisecond):
	case <-time.After(time.Second):
		t.Fatal("timer did not fire")
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if len(c.timers) != 0 {
		t.Fatalf("expired timers retained: %d", len(c.timers))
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

type failedDevListener struct {
	net.Listener
	err error
}

func (l failedDevListener) Accept() (net.Conn, error) { return nil, l.err }

func TestDevReportsListenerFailureAfterBind(t *testing.T) {
	listenerErr := errors.New("generated listener failure")
	closed := false
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	code, err := sessionWithListener(ctx, []string{"--", "unused"}, nil, io.Discard, io.Discard,
		func(Options) (Running, error) {
			return Running{
				Handler: http.NotFoundHandler(),
				Workers: func(ctx context.Context, _ string) error { <-ctx.Done(); return nil },
				Close:   func() error { closed = true; return nil },
			}, nil
		}, func(network, addr string) (net.Listener, error) {
			l, err := net.Listen(network, addr)
			if err != nil {
				return nil, err
			}
			return failedDevListener{l, listenerErr}, nil
		})
	if code != 1 || !errors.Is(err, listenerErr) || !closed {
		t.Fatalf("listener failure returned code %d, error %v, queue closed %t", code, err, closed)
	}
}

func TestDevMaintenanceAndPauseControls(t *testing.T) {
	useDevCLI(t)
	t.Chdir(t.TempDir())
	var out, stderr bytes.Buffer
	ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
	defer cancel()
	code := Session(ctx, []string{"--workers", "1", "--", "sh", "-ec", `
unset CLAUDE_CODE_SESSION_ID CODEX_SESSION_ID CODEX_THREAD_ID T3CODE_THREAD_ID
myce host off fake-1 --reason "shared hold fixture" >/dev/null
export CLAUDE_CODE_SESSION_ID=11111111-1111-4111-8111-111111111111
if myce host on fake-1 > shared 2> advice; then exit 1; fi
grep -q '"off":"shared hold fixture"' shared
grep -q 'shell or older client' advice
id=$(sed -n 's/.*"id":"\([^"]*\)".*/\1/p' shared)
test -n "$id"
myce host on fake-1 --hold "$id" >/dev/null
(unset CLAUDE_CODE_SESSION_ID
 export CODEX_THREAD_ID=22222222-2222-4222-8222-222222222222
 myce host off fake-1 --reason "Codex parent" >/dev/null
 (export CLAUDE_CODE_SESSION_ID=11111111-1111-4111-8111-111111111111
  myce host off fake-1 --reason "Claude child" > nested
  grep -q '2 maintenance holds' nested
  myce host on fake-1 > parent
  grep -q '"off":"Codex parent"' parent)
 myce host on fake-1 >/dev/null)
(myce host off fake-1 --reason "Claude parent" >/dev/null
 (export T3CODE_THREAD_ID='delegated-task:fixture/private-name'
  myce host off fake-1 --reason "T3 child" > nested
  grep -q '2 maintenance holds' nested
  grep -q 'T3 session' nested
  if grep -q 'private-name' nested; then exit 1; fi
  myce host on fake-1 > parent
  grep -q '"off":"Claude parent"' parent)
 myce host on fake-1 >/dev/null)
myce host off fake-1 --reason "maintenance A" --wait > first
myce host off fake-1 --reason "maintenance A" > retry
id=$(sed -n 's/.*"id":"\([^"]*\)".*/\1/p' first)
test -n "$id"
grep -q "$id" retry
export CODEX_THREAD_ID=22222222-2222-4222-8222-222222222222
myce host off fake-1 --reason "maintenance B" > second
grep -q '"off":"2 maintenance holds"' second
grep -q 'maintenance A' second
grep -q 'maintenance B' second
myce status | grep -q '2 maintenance holds'
(export CODEX_THREAD_ID=33333333-3333-4333-8333-333333333333
 if myce host on fake-1 > unchanged 2> advice; then exit 1; fi)
grep -q '"off":"2 maintenance holds"' unchanged
grep -q 'Claude 11111111-1111-4111-8111-111111111111' advice
grep -q 'Codex 22222222-2222-4222-8222-222222222222' advice
grep -q 'since ' advice
grep -q 'If this is yours from an earlier session, run .*myce host on fake-1 --hold ' advice
grep -q 'Otherwise leave it.' advice
unset CODEX_THREAD_ID
myce host on fake-1 > partial
grep -q '"off":"maintenance B"' partial
if grep -q 'maintenance A' partial; then exit 1; fi
cat > split.yaml <<'YAML'
name: split
project: example
run:
  command: [echo]
fan_out:
  pieces:
    - {key: one, args: [one]}
    - {key: two, args: [two]}
YAML
job=$(myce submit split.yaml)
piece=$(myce status "$job" --json | sed -n 's/.*"children":\["\([^"]*\)".*/\1/p')
test -n "$piece"
myce pause "$piece" --project example --reason "piece check" >/dev/null
myce pause "$job" --project example --reason "first deadline" --until 2098-01-01T00:00:00Z >/dev/null
myce pause "$job" --project example --reason "extended deadline" --until 2099-01-01T00:00:00Z > extended
grep -q '2099-01-01' extended
myce resume "$piece" > inherited
grep -q '"state":"paused"' inherited
grep -q 'extended deadline' inherited
export CODEX_THREAD_ID=22222222-2222-4222-8222-222222222222
myce host on fake-1 > open
if grep -q '"off":' open; then exit 1; fi
myce resume "$job" >/dev/null
myce wait "$job" --timeout 20s
`}, nil, &out, &stderr)
	if code != 0 {
		t.Fatalf("exit %d\n%s%s", code, &out, &stderr)
	}
}

func TestDevTimedHostHold(t *testing.T) {
	useDevCLI(t)
	t.Chdir(t.TempDir())
	var out, stderr bytes.Buffer
	code := Session(t.Context(), []string{"--workers", "1", "--", "sh", "-ec", `
echo 'version: 1
projects:
  known:
    classes:
      test: {allowed_machines: [other]}' > rules.yaml
myce policy set rules.yaml --if-revision 0 >/dev/null
myce run --portable=false --project clone --class test -- sh -c 'echo before-clone-ran'
myce host off fake-1 --until 2099-01-01T00:00:00Z --reason guest --only kept --only guest/eval,guest/ci,'*/interactive' > created
id=$(sed -n 's/.*"id":"\([^"]*\)".*/\1/p' created)
test -n "$id"
myce host status fake-1 | grep -q "$id"
mkdir source
cat > adapter.yaml <<'YAML'
project: clone
entries:
  check:
    source: {directory: source}
    run:
      command: [sh, -c, "echo after-lift"]
YAML
myce run --adapter adapter.yaml --entry check > receipt
grep -q "$id" receipt
grep -q 2099-01-01 receipt
job=$(sed -n 's/.*"job_id":"\([^"]*\)".*/\1/p' receipt)
myce status "$job" > status
cat status
grep -q "$id" status
grep -Eq '2099-01-01|2098-12-31' status
myce run --portable=false --project kept --class test -- sh -c 'echo kept-ran'
myce run --portable=false --project guest --class eval -- sh -c 'echo guest-ran'
myce run --portable=false --project guest --class ci -- sh -c 'echo ci-ran'
myce host on fake-1 --hold "$id" >/dev/null
myce wait "$job" --timeout 30s
`}, nil, &out, &stderr)
	t.Logf("exit %d\n%s%s", code, &out, &stderr)
	if code != 0 || !strings.Contains(out.String(), "after-lift") {
		t.Fail()
	}
}

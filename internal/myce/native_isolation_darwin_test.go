package myce

import (
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestNativeIsolationModelCredentialOverlap(t *testing.T) {
	work, cache := t.TempDir(), t.TempDir()
	w := Worker{CacheRoot: cache, ServiceConfig: &ServiceConfig{JoiningFile: filepath.Join(cache, "joining.json")}}
	cmd := exec.Command("/usr/bin/true")
	cmd.Dir = work
	if err := w.isolateNativeCommand(cmd, work, work, nil, nil, false); err == nil || !strings.Contains(err.Error(), "runtime_overlap") {
		t.Fatal("model read grant exposing worker authority accepted", err)
	}
}

func TestNativeIsolationSiblingAndControl(t *testing.T) {
	setWorkerSession(t)
	w := recoveryWorker(t)
	api := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprint(w, `{"ok":true,"start_gate":1}`)
	}))
	defer api.Close()
	// Use the existing worker fixture transport for launch authorization; the
	// endpoint below is a separate real local control listener for the payload.
	_, controlPort, _ := net.SplitHostPort(strings.TrimPrefix(api.URL, "http://"))
	short, err := os.MkdirTemp("/tmp", "myce-isolation-")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(short)
	socket := filepath.Join(short, "control.sock")
	listener, err := net.Listen("unix", socket)
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	install := t.TempDir()
	credential := filepath.Join(install, "joining.json")
	if err := os.WriteFile(credential, []byte("synthetic-worker-credential"), 0600); err != nil {
		t.Fatal(err)
	}
	w.ServiceConfig = &ServiceConfig{Config: filepath.Join(install, "config.json"), Credentials: filepath.Join(install, "credentials.json"), JoiningFile: credential}
	root, err := w.openStore()
	if err != nil {
		t.Fatal(err)
	}
	defer root.close()
	start := func(command string, env map[string]string) (*process, *workerStore) {
		t.Helper()
		job := recoveryJob(t, []string{"/bin/sh", "-c", command})
		job.Spec.Isolation = "sandboxed"
		job.Spec.Resumable = false
		job.Spec.Logs = "keep"
		job.Spec.Run.Env = env
		store, err := newAttemptStore(root, job)
		if err != nil {
			t.Fatal(err)
		}
		p, err := startAfterFixtureInputs(t, w, store, job)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { p.deliver(w.Clock.Now(), workerStop{kill: true}) })
		return p, store
	}
	sibling, siblingStore := start(`printf sibling > secret; printf sibling > "$TMPDIR/secret"; touch ready; while :; do sleep 0.05; done`, nil)
	siblingWork := sibling.job.Spec.Run.Workdir
	await(t, func() bool {
		select {
		case finish := <-sibling.done:
			out, _ := os.ReadFile(filepath.Join(siblingStore.dir, siblingStore.state.Log))
			t.Fatalf("sibling exited: %+v\n%s", finish, out)
		default:
		}
		_, err := os.Stat(filepath.Join(siblingWork, "ready"))
		return err == nil
	})
	defer func() {
		sibling.deliver(w.Clock.Now(), workerStop{kill: true})
		select {
		case f := <-sibling.done:
			if f.err != nil || f.result.ReleasePending {
				t.Errorf("sibling cleanup: %+v", f)
			}
		case <-time.After(testWaitTimeout):
			t.Error("sibling cleanup timed out")
		}
	}()
	for _, path := range []string{filepath.Join(siblingWork, "secret"), filepath.Join(siblingWork, ".tmp", "secret"), credential} {
		if _, err := os.ReadFile(path); err != nil {
			t.Fatal("probe target unavailable", err)
		}
	}
	for _, target := range []struct{ network, address string }{{"unix", socket}, {"tcp", strings.TrimPrefix(api.URL, "http://")}} {
		conn, err := net.DialTimeout(target.network, target.address, time.Second)
		if err != nil {
			t.Fatal("control fixture unavailable", err)
		}
		conn.Close()
	}
	attack, store := start(`
failures=0
for path in "$SIBLING_WORK/secret" "$SIBLING_WORK/.tmp/secret" "$WORKER_CREDENTIAL"; do
  if cat "$path" >/dev/null 2>&1; then echo "read escaped: $path"; failures=$((failures+1)); fi
done
if /usr/bin/nc -z -w 1 -U "$CONTROL_SOCKET" 2>/dev/null; then echo socket-escaped; failures=$((failures+1)); fi
if /usr/bin/nc -z -w 1 127.0.0.1 "$CONTROL_PORT" 2>/dev/null; then echo control-escaped; failures=$((failures+1)); fi
if printf poisoned >>"$MYCE_USAGE_FILE" 2>/dev/null; then echo usage-file-writable; failures=$((failures+1)); fi
if [ -n "$MYCE_TOKEN$MYCE_QUEUE$SSH_AUTH_SOCK$DBUS_SESSION_BUS_ADDRESS" ]; then echo env-escaped; failures=$((failures+1)); fi
printf own > own
printf own > "$TMPDIR/own"
test "$(cd "$TMPDIR" && pwd -P)" = "$(pwd -P)/.tmp" || { echo temp-not-private; failures=$((failures+1)); }
test "$failures" = 0 && echo isolation-passed
`, map[string]string{"SIBLING_WORK": siblingWork, "WORKER_CREDENTIAL": credential, "CONTROL_SOCKET": socket, "CONTROL_PORT": controlPort, "TMPDIR": "/tmp/ignored-authored-temp", "MYCE_USAGE_FILE": credential})
	select {
	case finish := <-attack.done:
		out, _ := os.ReadFile(filepath.Join(store.dir, store.state.Log))
		if finish.err != nil || !finish.result.Success || finish.result.ReleasePending || !strings.Contains(string(out), "isolation-passed") {
			t.Fatalf("attack result: %+v\n%s", finish, out)
		}
	case <-time.After(testWaitTimeout):
		t.Fatal("attack job timed out")
	}
	if _, err := os.Stat(filepath.Join(attack.job.Spec.Run.Workdir, "own")); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(attack.job.Spec.Run.Workdir, ".tmp", "own")); err != nil {
		t.Fatal(err)
	}
	if data, err := os.ReadFile(credential); err != nil || string(data) != "synthetic-worker-credential" {
		t.Errorf("authored MYCE_USAGE_FILE widened the write grant: %v", err)
	}
}

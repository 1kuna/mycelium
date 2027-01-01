package scenario

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"mycelium/v7/contract"
)

func TestPackageBuildCannotReadRunningJobFiles(t *testing.T) {
	t.Parallel()
	requireNativeBuildVolume(t)
	l := newLive(t)
	const machine = "fake-1"
	l.stopWorker(machine)
	l.workers[machine].native = true
	l.startWorker(machine)
	l.awaitBound(machine)
	l.eventually("the native worker qualifies isolated builds", func() bool {
		view, err := l.node.Queue.View(l.ctx)
		if err != nil {
			t.Fatal(err)
		}
		for _, m := range view.Machines {
			if m.ID == machine {
				switch why := m.Inventory.IsolatedEnvironmentBuilds; why {
				case "ready":
					return true
				case "", "worker has no isolated build runtime", contract.IsolatedBuildProbePending:
					return false
				default:
					t.Fatalf("native worker could not qualify isolated builds: %s", why)
				}
			}
		}
		return false
	})

	resident := sized(command("sh", "-ec", "printf synthetic > live-input; while [ ! -f finish ]; do sleep 0.05; done", l.marker), 1)
	resident.AllowedMachines = []string{machine}
	running := l.submit(resident)
	work := filepath.Join(l.workers[machine].node.StateRoot, "attempts", running.ID+"-1", "work")
	l.eventually("the resident writes its input", func() bool {
		data, _ := os.ReadFile(filepath.Join(work, "live-input"))
		return string(data) == "synthetic"
	})
	finish := sync.OnceFunc(func() {
		if err := os.WriteFile(filepath.Join(work, "finish"), nil, 0600); err != nil {
			t.Error(err)
		}
	})
	defer finish()

	probe := make(chan string, 1)
	var archive []byte
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/fixture-1.0.tar.gz":
			http.ServeContent(w, r, "fixture-1.0.tar.gz", time.Time{}, bytes.NewReader(archive))
		case "/denied", "/visible":
			select {
			case probe <- r.URL.Path:
			default:
			}
			w.WriteHeader(http.StatusNoContent)
		default:
			http.NotFound(w, r)
		}
	}))
	url := "http://" + srv.Listener.Addr().String()
	backend := fmt.Sprintf(`
import pathlib
import urllib.request

def build_wheel(*args, **kwargs):
    try:
        pathlib.Path(%q).read_bytes()
    except (FileNotFoundError, PermissionError):
        observation = "denied"
    else:
        observation = "visible"
    urllib.request.urlopen(%q + "/" + observation, timeout=5).close()
    raise RuntimeError("fixture installer finished its probe")
`, filepath.Join(work, "live-input"), url)
	archive = sourcePackage(t, backend)
	srv.Start()
	defer srv.Close()
	version, err := exec.CommandContext(l.ctx, "python3", "-I", "-c", "import sys; print('%d.%d' % sys.version_info[:2])").Output()
	if err != nil {
		t.Fatal(err)
	}
	s := sized(command("true"), 1)
	s.AllowedMachines = []string{machine}
	s.Environment = contract.Environment{Backend: "uv", LockFile: "requirements.txt", Python: strings.TrimSpace(string(version)),
		Files: map[string][]byte{"requirements.txt": fmt.Appendf(nil, "fixture @ %s/fixture-1.0.tar.gz --hash=sha256:%s\n", srv.URL, refOf(string(archive)).SHA256)}}
	build := l.submit(s)
	select {
	case observation := <-probe:
		if observation != "/denied" {
			t.Fatal("isolated package build could read the running job's fixture")
		}
	case <-time.After(60 * time.Second):
		got := l.job(build.ID)
		t.Fatalf("package backend never ran: %s (%s) %q", got.State, got.DiagnosticCode, got.Reason)
	}
	if l.job(running.ID).State != contract.StateRunning {
		t.Fatal("the resident stopped before the build probe")
	}
	finish()
	l.finishes(running.ID)
}

func requireNativeBuildVolume(t *testing.T) {
	t.Helper()
	unavailable := func(reason string) {
		t.Helper()
		if os.Getenv("MYCE_TEST_REQUIRE_FUSE") == "1" {
			t.Fatal(reason)
		}
		t.Skip(reason)
	}
	data, err := os.ReadFile("/proc/self/status")
	if err != nil {
		t.Fatal(err)
	}
	if bytes.Contains(data, []byte("NoNewPrivs:\t1\n")) {
		unavailable("the enclosing sandbox prevents mounting package build volumes")
	}
	for _, name := range []string{"bwrap", "fuse2fs", "fusermount3", "mke2fs"} {
		if _, err := exec.LookPath(name); err != nil {
			unavailable("package build isolation requires " + name)
		}
	}
}

func sourcePackage(t *testing.T, backend string) []byte {
	t.Helper()
	var archive bytes.Buffer
	z := gzip.NewWriter(&archive)
	w := tar.NewWriter(z)
	for name, contents := range map[string]string{
		"pyproject.toml": "[build-system]\nrequires=[]\nbuild-backend='backend'\nbackend-path=['.']\n[project]\nname='fixture'\nversion='1.0'\n",
		"backend.py":     backend,
		"PKG-INFO":       "Metadata-Version: 2.2\nName: fixture\nVersion: 1.0\n",
	} {
		if err := w.WriteHeader(&tar.Header{Name: "fixture-1.0/" + name, Mode: 0600, Size: int64(len(contents))}); err != nil {
			t.Fatal(err)
		}
		if _, err := w.Write([]byte(contents)); err != nil {
			t.Fatal(err)
		}
	}
	if err := errors.Join(w.Close(), z.Close()); err != nil {
		t.Fatal(err)
	}
	return archive.Bytes()
}

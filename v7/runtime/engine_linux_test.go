package runtime

import (
	"encoding/json"
	"fmt"
	"io"
	"mycelium/v7/contract"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

func TestEngineProof(t *testing.T) {
	var e engineProxy
	id := strings.Repeat("a", 64)
	for _, tc := range []struct {
		path string
		code int
		id   string
		want int
	}{
		{"/containers/create", 409, id, 0},
		{"/containers/start", 201, id, 0},
		{"/v1.48/containers/create", 201, id[:12], 0},
		{"/v1.48/containers/create", 201, id, 1},
		{"/v5.3.1/libpod/containers/create", 201, strings.Repeat("b", 64), 2},
	} {
		req, _ := http.NewRequest("POST", "http://localhost"+tc.path, nil)
		body := fmt.Sprintf(`{"Id":%q}`, tc.id)
		r := &http.Response{Request: req, StatusCode: tc.code, Body: io.NopCloser(strings.NewReader(body))}
		if err := e.observe(r); err != nil {
			t.Fatal(err)
		}
		got, _ := io.ReadAll(r.Body)
		if string(got) != body || len(e.ledger.IDs) != tc.want {
			t.Fatal(tc, e.ledger)
		}
	}
}

func TestEngineAdoption(t *testing.T) {
	image := os.Getenv("MYCE_TEST_ENGINE_IMAGE")
	if image == "" {
		t.Skip("requires an isolated local engine with a busybox image")
	}
	for _, engine := range []string{"docker", "podman", "compose"} {
		t.Run(engine, func(t *testing.T) {
			binary := engine
			if binary == "compose" {
				binary = "docker"
			}
			if err := exec.Command(binary, "image", "inspect", image).Run(); err != nil {
				t.Skip(err)
			}
			script := engine + ` run -d --rm "$IMAGE" sh -c 'dd if=/dev/zero of=/dev/shm/data bs=1M count=40; sleep 90' >id`
			if engine == "compose" {
				script = `printf 'services:\n  payload:\n    image: %s\n    command: ["sh","-c","dd if=/dev/zero of=/dev/shm/data bs=1M count=40; sleep 90"]\n' "$IMAGE" >compose.yaml
docker compose -p "test$$" up -d
docker compose -p "test$$" ps -q >id`
			}
			s := spec(t, "set -e\n"+script+"\ntouch ready; exec sleep 90")
			s.Env["IMAGE"] = image
			data, _ := json.Marshal(s)
			self, _ := os.Executable()
			cmd := exec.Command(self)
			cmd.Env = append(os.Environ(), "RUNTIME_TEST_ROLE=worker", "RUNTIME_TEST_SPEC="+string(data), "RUNTIME_TEST_SLICE="+testSlice())
			out, err := cmd.Output()
			if err != nil {
				t.Fatal(err)
			}
			var c contract.Custody
			if err = json.Unmarshal(out, &c); err != nil {
				t.Fatal(err)
			}
			proc, err := New(Config{Slice: testSlice()}).Adopt(t.Context(), c, os.Stderr, 0)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { proc.Kill() })
			done := proc.Done()
			waitFor(t, "engine", func() bool {
				select {
				case x := <-done:
					t.Fatal(x)
				default:
				}
				_, err := os.Stat(filepath.Join(s.Dirs.Work, "ready"))
				return err == nil
			})
			b, _ := os.ReadFile(filepath.Join(s.Dirs.Work, "id"))
			id := strings.TrimSpace(string(b))
			if !fullID.MatchString(id) {
				t.Fatalf("id %q", id)
			}
			defer exec.Command(binary, "rm", "-f", id).Run()
			r, err := proc.Reading()
			t.Logf("reading %+v err %v", r, err)
			if !strings.Contains(r.Containers, "Counting") {
				t.Fatal(r.Containers)
			}
			waitFor(t, "container RAM", func() bool { r, _ = proc.Reading(); return r.Footprint["ram"] >= 40<<20 })
			t.Logf("RAM %d, CPU %g, disk %+v", r.Footprint["ram"], r.CPUSeconds, r.Disk)
			if err := proc.Terminate(); err != nil {
				t.Fatal(err)
			}
			waitExitOf(t, proc)
		})
	}
}

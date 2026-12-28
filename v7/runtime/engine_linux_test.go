package runtime

import (
	"crypto/rand"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"mycelium/v7/contract"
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

// Launch through a worker that exits, then sample through its replacement.
func engineJob(t *testing.T, binary, script string) (*process, string) {
	t.Helper()
	image := os.Getenv("MYCE_TEST_ENGINE_IMAGE")
	if image == "" {
		t.Skip("requires an isolated engine")
	}
	s := spec(t, "set -e\n"+script+"\nexec sleep 90")
	s.Env["IMAGE"] = image
	s.MemoryLimit = 96 << 20
	data, _ := json.Marshal(s)
	self, _ := os.Executable()
	cmd := exec.Command(self)
	cmd.Env = append(os.Environ(), "RUNTIME_TEST_ROLE=worker", "RUNTIME_TEST_SPEC="+string(data), "RUNTIME_TEST_SLICE="+testSlice())
	out, err := cmd.Output()
	if err != nil {
		t.Fatal(err)
	}
	var custody contract.Custody
	if err = json.Unmarshal(out, &custody); err != nil {
		t.Fatal(err)
	}
	proc, err := New(Config{Slice: testSlice()}).Adopt(t.Context(), custody, os.Stderr, 0)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { proc.Kill() })
	var id string
	waitFor(t, "container", func() bool {
		b, _ := os.ReadFile(filepath.Join(s.Dirs.Work, "id"))
		id = strings.TrimSpace(string(b))
		if !proc.(*process).LiveTree() {
			t.Fatal("engine command failed")
		}
		return fullID.MatchString(id)
	})
	t.Cleanup(func() { exec.Command(binary, "rm", "-f", id).Run() })
	return proc.(*process), id
}

func TestEngineAdoption(t *testing.T) {
	const run = ` run -d --rm --shm-size=160m "$IMAGE" sh -c 'dd if=/dev/zero of=/dev/shm/data bs=1M count=110; sleep 90' >id`
	for _, binary := range []string{"docker", "podman"} {
		t.Run(binary, func(t *testing.T) {
			p, _ := engineJob(t, binary, binary+run)
			waitFor(t, "container RAM", func() bool { r, _ := p.Reading(); return r.ContainerRAM >= 110<<20 && !r.Incomplete })
			time.Sleep(2 * capPeriod)
			if !p.LiveTree() {
				t.Fatal("container triggered the process cap")
			}
			p.Terminate()
			waitExitOf(t, p)
		})
	}
}

func TestEngineSeparation(t *testing.T) {
	image := os.Getenv("MYCE_TEST_ENGINE_IMAGE")
	if image == "" {
		t.Skip("requires isolated Docker")
	}
	foreign, err := exec.Command("docker", "run", "--rm", "-d", image, "sleep", "90").Output()
	if err != nil {
		t.Fatal(err)
	}
	outside := strings.TrimSpace(string(foreign))
	defer exec.Command("docker", "rm", "-f", outside).Run()
	a, id := engineJob(t, "docker", `docker run --rm -d "$IMAGE" sleep 90 >id`)
	b, other := engineJob(t, "docker", `printf 'services:\n  payload:\n    image: %s\n    command: ["sleep","90"]\n' "$IMAGE" >compose.yaml
docker compose -p "test$$" up -d
docker compose -p "test$$" ps -q >id`)
	for p, want := range map[*process]string{a: id, b: other} {
		path := filepath.Join(p.plan.EngineDir, "docker.sock")
		l, err := p.ledger(path)
		if err != nil || len(l.IDs) != 1 || l.IDs[0] != want {
			t.Fatal(l, err)
		}
		if exec.Command("docker", "-H", "unix://"+path, "ps").Run() == nil {
			t.Fatal("accepted outside client")
		}
	}
	a.Terminate()
	waitExitOf(t, a)
	if engineGroup(id, false) == nil || engineGroup(other, false) == nil || engineGroup(outside, false) == nil {
		t.Fatal("cancellation stopped a container")
	}
	b.Terminate()
	waitExitOf(t, b)
}

func TestEngineBuild(t *testing.T) {
	if os.Getenv("MYCE_TEST_ENGINE_IMAGE") == "" {
		t.Skip("requires isolated Docker")
	}
	image := "fixture-" + strings.ToLower(rand.Text())
	defer exec.Command("docker", "image", "rm", image).Run()
	s := spec(t, `set -e
echo payload >payload
printf 'FROM scratch\nCOPY payload /payload\n' >Dockerfile
docker build -t "$TAG" .
touch built; exec sleep 60`)
	s.Env["TAG"] = image
	s.Logs = os.Stderr
	proc := start(t, New(Config{Slice: testSlice()}), s).(*process)
	waitFor(t, "build", func() bool {
		_, err := os.Stat(filepath.Join(s.Dirs.Work, "built"))
		return err == nil || !proc.LiveTree()
	})
	r := Readings(t.Context(), []contract.Process{proc})[0]
	if !r.Incomplete || r.Clean || !strings.Contains(r.Containers, "outside") {
		t.Fatal(r)
	}
	proc.Terminate()
	waitExitOf(t, proc)
}

func TestEngineCUDA(t *testing.T) {
	image := os.Getenv("MYCE_TEST_ENGINE_IMAGE")
	if image == "" || os.Getenv("MYCE_TEST_CUDA") == "" {
		t.Skip("requires an isolated CUDA engine and image")
	}
	s := spec(t, `set -e
id=$(docker create --gpus all --entrypoint python3 "$IMAGE" -c 'import torch,time; x=torch.empty((1024,1024,256),device="cuda"); print(x.numel()*x.element_size(),flush=True); time.sleep(60)')
trap 'docker rm -f "$id" >/dev/null 2>&1 || true' EXIT TERM
docker start -a "$id" > cuda.out &
wait $!
touch ready
exec sleep 60`)
	s.Env["IMAGE"] = image
	s.Devices = []contract.Device{{ID: "cuda:0", Platform: "cuda", Selector: "0", Identity: "000f:01:00.0", Unified: true}}
	proc := start(t, New(Config{Slice: testSlice()}), s).(*process)
	t.Cleanup(func() { _ = proc.Terminate(); waitExitOf(t, proc) })
	waitFor(t, "CUDA allocation", func() bool {
		b, _ := os.ReadFile(filepath.Join(s.Dirs.Work, "cuda.out"))
		return strings.Contains(string(b), "1073741824") || !proc.LiveTree()
	})
	r, err := proc.Reading()
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("CUDA container reading: %+v", r)
	if r.Footprint["ram"] < 1<<30 || r.Footprint["cuda:0"] != 0 {
		t.Fatalf("unified CUDA memory was not charged to RAM: %+v", r.Footprint)
	}
}

func TestEngineSelection(t *testing.T) {
	for _, key := range []string{"DOCKER_HOST", "DOCKER_CONTEXT", "CONTAINER_HOST"} {
		env := key + "=explicit"
		p := &plan{Members: []member{{Env: []string{env}}}}
		engineEnv(p)
		useEngines(p)
		if p.EngineDir != "" || !p.ExternalEngine || len(p.main().Env) != 1 || p.main().Env[0] != env {
			t.Fatalf("overrode %s", key)
		}
	}
	p := &plan{Policy: policy{Sandbox: true}, Members: []member{{}}}
	engineEnv(p)
	if p.EngineDir != "" {
		t.Fatal("sandbox gained host engine access")
	}
}

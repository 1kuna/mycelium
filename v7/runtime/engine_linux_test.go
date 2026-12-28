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

func TestEngineSeparation(t *testing.T) {
	image := os.Getenv("MYCE_TEST_ENGINE_IMAGE")
	if image == "" {
		t.Skip("requires an isolated Docker engine with a busybox image")
	}
	foreign, err := exec.Command("docker", "run", "--rm", "-d", image, "sleep", "90").Output()
	if err != nil {
		t.Fatal(err)
	}
	outside := strings.TrimSpace(string(foreign))
	defer exec.Command("docker", "rm", "-f", outside).Run()
	type active struct {
		p  *process
		id string
	}
	launch := func() active {
		s := spec(t, `set -e
docker run --rm -d "$IMAGE" sh -c 'trap "exit 0" TERM; while :; do sleep 0.1; done' >id
touch ready
exec sleep 90`)
		s.Env["IMAGE"] = image
		s.Logs = os.Stderr
		proc := start(t, New(Config{Slice: testSlice()}), s).(*process)
		waitFor(t, "container ready", func() bool {
			_, err := os.Stat(filepath.Join(s.Dirs.Work, "ready"))
			return err == nil || !proc.LiveTree()
		})
		data, _ := os.ReadFile(filepath.Join(s.Dirs.Work, "id"))
		id := strings.TrimSpace(string(data))
		if !fullID.MatchString(id) {
			t.Fatal("container missing")
		}
		t.Cleanup(func() { exec.Command("docker", "rm", "-f", id).Run() })
		return active{proc, id}
	}
	a, b := launch(), launch()
	for _, j := range []active{a, b} {
		path := filepath.Join(j.p.plan.EngineDir, "docker.sock")
		l, err := j.p.ledger(path)
		if err != nil || len(l.IDs) != 1 || l.IDs[0] != j.id {
			t.Fatal(l, err)
		}
		if err := exec.Command("docker", "-H", "unix://"+path, "ps").Run(); err == nil {
			t.Fatal("accepted outside client")
		}
	}
	if err := a.p.Terminate(); err != nil {
		t.Fatal(err)
	}
	waitExitOf(t, a.p)
	for until := time.Now().Add(5 * time.Second); engineGroup(a.id, false) != nil; {
		if time.Now().After(until) {
			t.Fatal("cancelled job left a running container")
		}
		time.Sleep(20 * time.Millisecond)
	}
	if engineGroup(outside, false) == nil || engineGroup(b.id, false) == nil {
		t.Fatal("unrelated container ended")
	}
	b.p.Terminate()
	waitExitOf(t, b.p)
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
	r, err := proc.Reading()
	if err != nil || !strings.Contains(r.Containers, "outside") {
		t.Fatal(r.Containers, err)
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
docker run --rm --gpus all --entrypoint python3 "$IMAGE" -c 'import torch,time; x=torch.empty((1024,1024,256),device="cuda"); print(x.numel()*x.element_size(),flush=True); time.sleep(60)' > cuda.out
touch ready
exec sleep 60`)
	s.Env["IMAGE"] = image
	s.Devices = []contract.Device{{ID: "cuda:0", Platform: "cuda", Selector: "0", Identity: "0000000F:01:00.0"}}
	proc := start(t, New(Config{Slice: testSlice()}), s).(*process)
	t.Cleanup(func() {
		id, _ := os.ReadFile(filepath.Join(s.Dirs.Work, "id"))
		if len(id) > 0 {
			_ = exec.Command("docker", "rm", "-f", strings.TrimSpace(string(id))).Run()
		}
	})
	waitFor(t, "CUDA allocation", func() bool {
		b, _ := os.ReadFile(filepath.Join(s.Dirs.Work, "cuda.out"))
		return strings.Contains(string(b), "1073741824") || !proc.LiveTree()
	})
	r, err := proc.Reading()
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("CUDA container reading: %+v", r)
	if r.Footprint["cuda:0"] < 1<<30 {
		t.Fatalf("container CUDA memory was not charged: %+v", r.Footprint)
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
	p.Policy.Sandbox = false
	p.EngineDir = t.TempDir() // already exists: supervisor cannot claim this folder
	defer superviseEngines(p, io.Discard)()
	useEngines(p)
	if len(p.main().Env) != 0 {
		t.Fatal("redirected to a missing socket")
	}
}

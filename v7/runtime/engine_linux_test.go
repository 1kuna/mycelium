package runtime

import (
	"crypto/rand"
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
	id := strings.Repeat("a", 64)
	for _, tc := range []struct {
		path           string
		code           int
		id             string
		owned, unknown bool
	}{
		{"/containers/create", 502, id, false, true},
		{"/containers/create", 409, id, false, false},
		{"/containers/start", 201, id, false, false},
		{"/v1.48/containers/create", 201, id[:12], false, true},
		{"/v1.48/containers/create", 201, id, true, false},
		{"/v5.3.1/libpod/containers/create", 201, id, true, false},
	} {
		var e engineProxy
		req, _ := http.NewRequest("POST", "http://localhost"+tc.path, nil)
		body := fmt.Sprintf(`{"Id":%q}`, tc.id)
		r := &http.Response{Request: req, StatusCode: tc.code, Body: io.NopCloser(strings.NewReader(body))}
		err := e.observe(r)
		got, _ := io.ReadAll(r.Body)
		if err != nil || string(got) != body || (len(e.ledger.IDs) > 0) != tc.owned || e.ledger.Unknown != tc.unknown {
			t.Fatal(tc, e.ledger, err)
		}
	}
}

// Launch through a worker that exits, then sample through its replacement.
func engineJob(t *testing.T, binary, script string, devices ...contract.Device) (*process, string) {
	t.Helper()
	s := spec(t, "set -e\n"+script+"\nexec sleep 90")
	s.Env["IMAGE"] = os.Getenv("MYCE_TEST_ENGINE_IMAGE")
	s.MemoryLimit = 96 << 20
	s.Devices = devices
	custody := workerCustody(t, s)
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
	if os.Getenv("MYCE_TEST_ENGINE_IMAGE") == "" {
		t.Skip("requires isolated engines")
	}
	const run = ` run -d --rm --shm-size=160m "$IMAGE" sh -c 'dd if=/dev/zero of=/dev/shm/data bs=1M count=110; sleep 90' >id`
	for _, binary := range []string{"docker", "podman"} {
		t.Run(binary, func(t *testing.T) {
			p, _ := engineJob(t, binary, binary+run)
			waitFor(t, "container RAM", func() bool { r, _ := p.Reading(); return r.ContainerUse["ram"] >= 110<<20 && !r.Incomplete })
			time.Sleep(2 * capPeriod)
			if !p.LiveTree() {
				t.Fatal("container triggered the process cap")
			}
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
	tag := "fixture-" + strings.ToLower(rand.Text())
	defer exec.Command("docker", "image", "rm", tag).Run()
	a, id := engineJob(t, "docker", `echo payload >payload
printf 'FROM scratch\nCOPY payload /payload\n' >Dockerfile
docker build -t `+tag+` .
docker run --rm -d "$IMAGE" sleep 90 >id`)
	if r := Readings(t.Context(), []contract.Process{a})[0]; !r.Incomplete || r.Clean || !strings.Contains(r.Containers, "outside") {
		t.Fatal(r)
	}
	b, other := engineJob(t, "docker", `printf 'services:\n  payload:\n    image: %s\n    command: ["sleep","90"]\n' "$IMAGE" >compose.yaml
docker compose -p "test$$" up -d
docker compose -p "test$$" ps -q >id`)
	for p, want := range map[*process]string{a: id, b: other} {
		path := filepath.Join(p.plan.EngineDir, "docker.sock")
		var l engineLedger
		err := engineGet(p, path, "/myce/ledger", time.Second, &l)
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
	pci := os.Getenv("MYCE_TEST_CUDA_PCI")
	if pci == "" || os.Getenv("MYCE_TEST_ENGINE_IMAGE") == "" {
		t.Skip("requires a unified CUDA device and local PyTorch image")
	}
	p, _ := engineJob(t, "docker", `docker run --pull never --rm -d --gpus all --entrypoint python3 "$IMAGE" -c 'import torch,time; x=torch.ones((1024,1024,256),device="cuda"); time.sleep(60)' >id`,
		contract.Device{ID: "cuda:0", Platform: "cuda", Selector: "0", Identity: pci, Unified: true})
	waitFor(t, "CUDA in RAM", func() bool {
		r, err := p.Reading()
		if err != nil || !p.LiveTree() {
			t.Fatal(r, err)
		}
		return r.ContainerUse["ram"] >= 1<<30 && r.Footprint["ram"] >= r.ContainerUse["ram"] && r.Releasable("ram") < 96<<20 && len(r.Footprint) == 1
	})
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

package dev

import (
	"context"
	"crypto/sha256"
	"fmt"
	"mycelium/v7/api"
	"mycelium/v7/client"
	"mycelium/v7/contract"
	"mycelium/v7/core"
	"mycelium/v7/files"
	"mycelium/v7/internal/testhost"
	"mycelium/v7/pour"
	"mycelium/v7/probe"
	"mycelium/v7/runtime"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"
)

type trProbe struct{ contract.Prober }

func (p trProbe) Inventory(ctx context.Context) (contract.Inventory, error) {
	i, e := p.Prober.Inventory(ctx)
	i.Sandbox = append(i.Sandbox, contract.SandboxMoves)
	return i, e
}

type trProc struct{ contract.Process }

func (trProc) Moves() bool { return true }

type trRunner struct {
	contract.Runner
	root, name string
}

func (r trRunner) Start(ctx context.Context, s contract.ProcessSpec) (contract.Process, error) {
	fmt.Println("start", r.name, s.Ref, "copy enabled", s.Save != "")
	if s.Save == "" {
		return nil, fmt.Errorf("no save dir")
	}
	s.Env["TR_DIR"] = s.Save
	s.Env["TR_ROOT"] = r.root
	s.Env["TR_MACHINE"] = r.name
	p, e := r.Runner.Start(ctx, s)
	if e != nil {
		return nil, e
	}
	return trProc{p}, nil
}

type trTransfer struct {
	contract.Transfer
	root, name string
}

func (x trTransfer) Get(ctx context.Context, f contract.FileRef, to string) error {
	a, _ := os.OpenFile(x.root+"/fetch", os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0600)
	fmt.Fprintln(a, time.Now().UnixNano(), x.name, f.SizeBytes)
	a.Close()
	return x.Transfer.Get(ctx, f, to)
}

type trPlan struct{ ready chan string }

func (p trPlan) Plan(s contract.Snapshot) contract.Plan {
	o := pour.New().Plan(s)
	for _, j := range s.Jobs {
		if j.Copy != nil {
			if m := o.Standby[j.ID]; m != "" && j.Copy.Missing[m] == 0 && len(s.Machines) == 3 {
				select {
				case p.ready <- m:
				default:
				}
			}
		}
	}
	return o
}

const trialCode = `import os,pathlib,hashlib,json,time,fcntl,signal
root=pathlib.Path(os.environ["TR_ROOT"])
name=os.environ["TR_MACHINE"]
lock=open(root/"lock","a")
try: fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
except BlockingIOError:
 (root/"overlap").touch()
 raise
d=pathlib.Path(os.environ["TR_DIR"])
key="generation-1/program.zst"
p=d/key
with open(root/"runs","a") as a: print(name,time.time_ns(),os.getpid(),p.exists(),file=a)
if not p.exists():
 p.parent.mkdir(parents=True,exist_ok=True)
 b=bytes(range(256))*4096
 p.write_bytes(b)
 tmp=d/"marker.tmp"
 tmp.write_text(json.dumps(dict(protocol="checkpoint-local-files-v1",myce_checkpoint=dict(generation=1,save_seconds=0.001,files={key:dict(size_bytes=len(b),sha256=hashlib.sha256(b).hexdigest())}))))
 tmp.rename(d/"generation.json")
 signal.pause()
else:
 pathlib.Path("result").write_bytes(p.read_bytes()+b" done")
`

func TestCopyTrial(t *testing.T) {
	must := func(e error) {
		t.Helper()
		if e != nil {
			t.Fatal(e)
		}
	}
	ctx, cancel := context.WithTimeout(t.Context(), 70*time.Second)
	defer cancel()
	if name := os.Getenv("TR_NAME"); name != "" {
		root, url := os.Getenv("TR_BASE"), os.Getenv("TR_URL")
		c, e := client.New(client.Config{Queue: url, Token: "fixture"})
		must(e)
		node := contract.NodeConfig{Host: name, Roles: []string{"worker"}, Queue: url, Role: "node", MovesJobs: true, StateRoot: filepath.Join(root, name, "state"), CacheRoot: filepath.Join(root, name, "cache")}
		must(RunWorker(ctx, WorkerConfig{Node: node, API: c, Transfer: trTransfer{files.NewTransfer(url, "fixture", nil), root, name}, Prober: trProbe{probe.Fake(8, 32, nil)}, Runner: trRunner{runtime.New(runtime.Config{StateRoot: node.StateRoot, Disposable: true}), root, name}, Clock: contract.SystemClock{}, Version: Version, disposable: true}))
		return
	}
	root := t.TempDir()
	ready := make(chan string, 1)
	planners["trial"] = func() contract.Planner { return trPlan{ready} }
	n, e := NewQueue(QueueConfig{Planner: "trial", DB: filepath.Join(root, "queue.db"), Clock: contract.SystemClock{}, Retention: core.DefaultFileRetention, API: api.Options{Token: "fixture"}})
	must(e)
	done := make(chan error, 1)
	go func() { done <- n.Run(ctx) }()
	srv := httptest.NewServer(n.Handler)
	defer func() { cancel(); <-done; srv.Close(); n.Close() }()
	c, e := client.New(client.Config{Queue: srv.URL, Token: "fixture"})
	must(e)
	workers := map[string]*exec.Cmd{}
	for _, name := range []string{"a", "b", "c"} {
		cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestCopyTrial$", "-test.v")
		cmd.Stdout = os.Stdout
		cmd.Stderr = os.Stderr
		cmd.Env = append(os.Environ(), "TR_NAME="+name, "TR_BASE="+root, "TR_URL="+srv.URL)
		testhost.InheritSlot(cmd)
		must(cmd.Start())
		workers[name] = cmd
		defer func() {
			if cmd.ProcessState == nil {
				cmd.Process.Kill()
				cmd.Wait()
			}
		}()
	}
	job, e := c.Submit(ctx, contract.Spec{Name: "trial", Project: "p", Run: contract.RunSpec{Command: []string{"python3", "-c", trialCode}}, Outputs: map[string]string{"result": "result"}, Needs: contract.ResourceNeeds{Platform: contract.Platform{Required: []string{"cpu"}}}}, "")
	must(e)
	read := func(f string) string { b, _ := os.ReadFile(root + "/" + f); return string(b) }
	var want string
	select {
	case want = <-ready:
	case <-time.After(32 * time.Second):
		j, _ := c.Job(ctx, job.ID, "")
		t.Fatal("not ready", j.State, j.Reason, j.Machine, j.Starts, j.Hold, read("runs"), read("fetch"))
	}
	var src, dst string
	var start, resume int64
	var pid, pid2 int
	var first, restored bool
	_, e = fmt.Sscan(read("runs"), &src, &start, &pid, &first)
	must(e)
	fmt.Println("predicted", want, "source", src)
	cut := time.Now()
	must(workers[src].Process.Kill())
	workers[src].Wait()
	for tick := time.NewTicker(200 * time.Millisecond); ; {
		select {
		case <-ctx.Done():
			t.Fatal("timeout", read("runs"), read("fetch"))
		case <-tick.C:
		}
		j, e := c.Job(ctx, job.ID, "")
		must(e)
		if !j.State.Terminal() {
			continue
		}
		fmt.Println("ended", j.State, j.Reason, j.Starts, j.Attempt, read("runs"), read("fetch"))
		_, e = fmt.Sscan(read("runs"), &src, &start, &pid, &first, &dst, &resume, &pid2, &restored)
		must(e)
		buf := make([]byte, 1<<20)
		for i := range buf {
			buf[i] = byte(i)
		}
		sum := fmt.Sprintf("%x", sha256.Sum256(append(buf, []byte(" done")...)))
		if _, e := os.Stat(root + "/overlap"); !os.IsNotExist(e) || dst != want || !restored || first || j.Starts != 2 || j.OutputRefs["result"].SHA256 != sum {
			t.Fatal("incorrect", j.OutputRefs)
		}
		fmt.Println("cut", cut.UnixNano(), "resumed after", time.Duration(resume-cut.UnixNano()), "output SHA256", sum)
		return
	}
}

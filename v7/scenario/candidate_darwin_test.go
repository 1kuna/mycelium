package scenario

import (
	"encoding/json"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"golang.org/x/sys/unix"

	"mycelium/v7/client"
	"mycelium/v7/contract"
	"mycelium/v7/install"
)

// A job as people send them: a built environment, staged files, saves and a
// result. It counts to its first argument, one save a step.
const candidateJob = `
import json, sys, time
import idna
from checkpoint import Checkpoint
c = Checkpoint()
folder = c.load_files()
step = json.loads((folder / "state.json").read_text())["step"] if folder else 0
while step < int(sys.argv[1]):
    step += 1
    time.sleep(1)
    with c.save_files(expected_bytes=64) as f:
        (f / "state.json").write_text(json.dumps({"step": step}))
open("result.txt", "w").write(str(step))
`

// What only a file's owner may do to the staged files.
const candidateOwner = `
/bin/chmod 0600 staged/input
/usr/bin/touch -t 202001010000 staged/input
/usr/bin/git init -q staged
/usr/bin/git -C staged add input
echo ran > result.txt
`

// role is one process of the candidate's own fleet.
type role struct {
	t    *testing.T
	args []string
	path string // the service PATH, not this package's with its fake uv
	log  string
	cmd  *exec.Cmd
}

func (r *role) start(binary string) {
	r.t.Helper()
	out, err := os.OpenFile(r.log, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0600)
	if err != nil {
		r.t.Fatal(err)
	}
	defer out.Close()
	r.cmd = exec.Command(binary, r.args...)
	r.cmd.Env = append(os.Environ(), "PATH="+r.path)
	r.cmd.Stdout, r.cmd.Stderr = out, out
	if err := r.cmd.Start(); err != nil {
		r.t.Fatal(err)
	}
}

func (r *role) stop(sig syscall.Signal) {
	if r.cmd != nil {
		r.cmd.Process.Signal(sig)
		r.cmd.Wait()
		r.cmd = nil
	}
}

// link carries the worker's connections to the queue until it is cut.
type link struct {
	mu    sync.Mutex
	cut   bool
	conns map[net.Conn]bool
}

func (l *link) serve(in net.Listener, queue string) {
	for {
		a, err := in.Accept()
		if err != nil {
			return
		}
		b, err := net.Dial("tcp", queue)
		if err != nil {
			a.Close()
			continue
		}
		l.mu.Lock()
		if l.cut {
			a.Close()
			b.Close()
		} else {
			l.conns[a], l.conns[b] = true, true
			for _, pair := range [][2]net.Conn{{a, b}, {b, a}} {
				go func() {
					io.Copy(pair[0], pair[1])
					a.Close()
					b.Close()
				}()
			}
		}
		l.mu.Unlock()
	}
}

func (l *link) set(cut bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.cut = cut
	for c := range l.conns {
		c.Close()
	}
	clear(l.conns)
}

func freeAddress(t *testing.T) string {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	return l.Addr().String()
}

// TestCandidate runs the binary about to be released on a spare Mac, beside
// the installed worker, before any other machine gets it. It has its own
// queue, state and disk image, and otherwise this Mac's worker configuration.
// A fleet on the installed release upgrades with work running, then loses its
// connection, both processes and its disk space. scripts/v7-deploy.py runs it.
func TestCandidate(t *testing.T) {
	candidate := os.Getenv("MYCE_CANDIDATE")
	if candidate == "" {
		t.Skip("MYCE_CANDIDATE names no release binary to prove")
	}
	node, err := client.ReadInstalled("")
	if err != nil {
		t.Fatal(err)
	}
	root, err := os.MkdirTemp("/private/tmp", "myce-candidate-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(root) })
	// Job accounts reach the attempts through root, so what only the worker
	// may read has its own folder.
	if err := os.Chmod(root, 0755); err != nil {
		t.Fatal(err)
	}
	disk, private := filepath.Join(root, "disk"), filepath.Join(root, "private")
	if err := os.Mkdir(private, 0700); err != nil {
		t.Fatal(err)
	}
	command := func(name string, args ...string) {
		t.Helper()
		if out, err := exec.Command(name, args...).CombinedOutput(); err != nil {
			t.Fatalf("%s: %v\n%s", name, err, out)
		}
	}
	// The image takes space only as it is written, and reports 60 GB: more
	// than a Mac worker keeps free.
	image := filepath.Join(root, "disk.sparseimage")
	command("/usr/bin/hdiutil", "create", "-quiet", "-size", "60g", "-type", "SPARSE", "-fs", "APFS", "-volname", filepath.Base(root), image)
	command("/usr/bin/hdiutil", "attach", "-quiet", "-nobrowse", "-owners", "on", "-mountpoint", disk, image)
	t.Cleanup(func() { exec.Command("/usr/bin/hdiutil", "detach", "-quiet", "-force", disk).Run() })

	// A job's launcher is the worker's own binary, which must not sit beside
	// the live worker's files.
	installed := filepath.Join(root, "installed")
	command("/bin/cp", "-c", filepath.Join(filepath.Dir(node.StateRoot), "myce"), installed)

	write := func(name string, v any) string {
		t.Helper()
		path := filepath.Join(private, name)
		data, ok := v.(string)
		if !ok {
			raw, err := json.Marshal(v)
			if err != nil {
				t.Fatal(err)
			}
			data = string(raw)
		}
		if err := os.WriteFile(path, []byte(data), 0600); err != nil {
			t.Fatal(err)
		}
		return path
	}
	const token = "candidate-token"
	address := freeAddress(t)
	proxy, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer proxy.Close()
	wire := &link{conns: map[net.Conn]bool{}}
	go wire.serve(proxy, address)

	node.Host, node.Queue = "candidate", "http://"+proxy.Addr().String()
	node.Credentials, node.JoiningFile = write("credentials", contract.EnvToken+"="+token+"\n"), ""
	node.StateRoot, node.CacheRoot = filepath.Join(disk, "worker"), filepath.Join(disk, "worker", "cache")
	node.NASRoot, node.StorageDisk, node.StorageRole, node.StorageGB = "", "", "", 0
	state := filepath.Join(private, "queue")
	if err := os.Mkdir(state, 0700); err != nil {
		t.Fatal(err)
	}
	if _, _, err := install.TemporaryIdentity(state); err != nil {
		t.Fatal(err)
	}
	queue := &role{t: t, path: node.Path, log: filepath.Join(private, "queue.log"), args: []string{"queue", "--config", write("queue.json", contract.NodeConfig{
		Host: "candidate-queue", Roles: []string{"queue"}, Queue: "http://" + address, Listen: address, Credentials: node.Credentials,
		StateRoot: state, CacheRoot: state, DB: filepath.Join(state, "queue.db")})}}
	worker := &role{t: t, path: node.Path, log: filepath.Join(private, "worker.log"), args: []string{"join", "--config", write("worker.json", node)}}
	t.Cleanup(func() {
		worker.stop(syscall.SIGTERM)
		queue.stop(syscall.SIGTERM)
		if t.Failed() {
			for _, r := range []*role{queue, worker} {
				log, _ := os.ReadFile(r.log)
				t.Logf("%s:\n%s", r.args[0], log[max(0, len(log)-6000):])
			}
		}
	})

	l := &live{t: t, ctx: t.Context(), root: root}
	if l.c, err = client.New(client.Config{Queue: "http://" + address, Token: token}); err != nil {
		t.Fatal(err)
	}
	// ready waits for a check-in from the worker process just started.
	ready := func() {
		t.Helper()
		since := time.Now()
		l.eventually("the worker checks in", time.Minute, func() bool {
			var status struct {
				Machines []struct {
					LastSeen time.Time `json:"last_seen"`
				} `json:"machines"`
			}
			return l.c.Call(l.ctx, http.MethodGet, "/api/status?sections=machines", nil, &status) == nil &&
				len(status.Machines) == 1 && status.Machines[0].LastSeen.After(since)
		})
	}
	put := func(path string) contract.FileRef {
		t.Helper()
		ref, err := l.c.PutPath(l.ctx, path)
		if err != nil {
			t.Fatal(err)
		}
		return ref
	}
	queue.start(installed)
	l.eventually("the queue answers", 30*time.Second, func() bool {
		return l.c.Call(l.ctx, http.MethodGet, "/api/status", nil, nil) == nil
	})
	worker.start(installed)
	ready()

	repo, _ := filepath.Abs("../..")
	files := contract.FileManifest{
		"job.py":        put(write("job.py", candidateJob)),
		"checkpoint.py": put(filepath.Join(repo, "clients/python/src/mycelium/checkpoint.py")),
		"staged/input":  put(write("input", "fixture")),
	}
	count := func(name string, steps int) contract.Job {
		t.Helper()
		return l.submit(contract.Spec{Name: name, Project: "candidate", Resumable: true, CheckpointPolicy: "local_files", Files: files,
			Run:         contract.RunSpec{Command: []string{"python", "job.py", strconv.Itoa(steps)}},
			Environment: contract.Environment{Backend: "uv", Python: "3.12", LockFile: "requirements.txt", Files: map[string][]byte{"requirements.txt": []byte("idna==3.10\n")}},
			Needs:       contract.ResourceNeeds{Platform: contract.Platform{Required: []string{"cpu"}}, HostMemoryGB: 1},
			Outputs:     map[string]string{"result.txt": "result.txt"}})
	}
	plain := func(name, script string) contract.Job {
		t.Helper()
		return l.submit(contract.Spec{Name: name, Project: "candidate", Files: files, Run: contract.RunSpec{Command: []string{"/bin/sh", "-ec", script}},
			Needs:   contract.ResourceNeeds{Platform: contract.Platform{Required: []string{"cpu"}}},
			Outputs: map[string]string{"result.txt": "result.txt"}})
	}
	fail := func(j contract.Job) {
		t.Helper()
		logs, _ := l.c.Logs(l.ctx, j.ID, 0)
		t.Fatalf("%s: %s after %d starts: %s, hold %+v\n%+v", j.Spec.Name, j.State, j.Starts, j.Reason, j.Hold, logs)
	}
	// saves waits until the job has saved twice, so it is well under way.
	saves := func(j contract.Job) {
		t.Helper()
		l.eventually("the job saves", 5*time.Minute, func() bool {
			now := l.job(j.ID)
			if now.State.Terminal() || now.Hold != nil && now.Hold.Owner != contract.OwnerMycelium {
				fail(now)
			}
			return now.ResumeFiles != nil && now.ResumeFiles.Generation >= 2
		})
	}
	// once: the job succeeded, and nothing that happened to the fleet made
	// its command run a second time.
	once := func(j contract.Job, result string) {
		t.Helper()
		l.finishes(j.ID, 5*time.Minute) // the live worker may be using this Mac
		done := l.job(j.ID)
		if done.State != contract.StateSucceeded || done.Starts != 1 || strings.TrimSpace(l.result(done)) != result {
			fail(done)
		}
	}
	step := func(name string) { t.Logf("%s %s", time.Now().Format(time.TimeOnly), name) }

	step("upgrade with a job running")
	running := count("upgraded", 25)
	saves(running)
	queue.stop(syscall.SIGTERM)
	queue.start(candidate)
	worker.stop(syscall.SIGTERM)
	worker.start(candidate)
	ready()
	step("lose the connection for ten seconds")
	wire.set(true)
	time.Sleep(10 * time.Second)
	wire.set(false)
	ready()
	once(running, "25")
	once(plain("owner", candidateOwner), "ran")

	step("kill the worker and the queue with a job running")
	running = count("killed", 12)
	saves(running)
	worker.stop(syscall.SIGKILL)
	queue.stop(syscall.SIGKILL)
	queue.start(candidate)
	worker.start(candidate)
	ready()
	once(running, "12")

	step("fill the disk with a job running and another waiting")
	running = plain("full", "echo ran > result.txt; sleep 8")
	l.eventually("the job runs", 30*time.Second, func() bool { return l.job(running.ID).State == contract.StateRunning })
	filler := filepath.Join(disk, "filler")
	fill(t, filler)
	waiting := plain("waited", "echo ran > result.txt")
	time.Sleep(10 * time.Second) // the running job ends on the full disk
	if j := l.job(waiting.ID); j.State != contract.StateQueued {
		fail(j)
	}
	if err := os.Remove(filler); err != nil {
		t.Fatal(err)
	}
	once(running, "ran")
	once(waiting, "ran")
	step("done")
}

// fill reserves what is left of path's volume, without writing it.
func fill(t *testing.T, path string) {
	t.Helper()
	f, err := os.Create(path)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	for size := int64(64 << 30); size >= 4096; {
		if unix.FcntlFstore(f.Fd(), unix.F_PREALLOCATE, &unix.Fstore_t{Flags: unix.F_ALLOCATEALL, Posmode: unix.F_PEOFPOSMODE, Length: size}) != nil {
			size /= 2
		}
	}
	var s unix.Statfs_t
	if err := unix.Statfs(path, &s); err != nil {
		t.Fatal(err)
	}
	t.Logf("%d MiB free", s.Bavail*uint64(s.Bsize)>>20)
}

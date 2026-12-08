//go:build darwin || linux

package dev

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"mycelium/v7/cli"
	"mycelium/v7/contract"
)

// The test binary doubles as `myce` inside the dev session.
func TestMain(m *testing.M) {
	if os.Getenv("V7DEV_AS_MYCE") == "1" {
		cli.Authoring.Command = func(o contract.Overrides, cmd []string, gpu string, cpu int, project, class, name string) (contract.Spec, error) {
			return contract.Spec{Name: "sh", Project: project, SubmissionKey: o.Key, Run: contract.RunSpec{Command: cmd}}, nil
		}
		os.Exit(cli.Main(os.Args[1:], os.Stdin, os.Stdout, os.Stderr))
	}
	os.Exit(m.Run())
}

// stack stands in for core, api and the workers: an in-memory queue whose
// fake-device workers run each job's command for real.
type stack struct {
	mu       sync.Mutex
	token    string
	machines []contract.CompactMachine
	jobs     map[string]*contract.Job
	order    []string
	blobs    map[string][]byte
	changed  chan struct{}
}

func (s *stack) notify() { close(s.changed); s.changed = make(chan struct{}) }

func (s *stack) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path == "/api/ping" {
		w.Write([]byte(`{"version":1,"queue_progress":{}}`))
		return
	}
	if r.Header.Get("Authorization") != "Bearer "+s.token {
		w.WriteHeader(401)
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	parts := strings.Split(strings.Trim(r.URL.Path, "/"), "/")
	switch {
	case r.URL.Path == "/api/status":
		json.NewEncoder(w).Encode(contract.CompactStatus{Machines: s.machines})
	case r.Method == "POST" && r.URL.Path == "/api/jobs":
		var spec contract.Spec
		json.NewDecoder(r.Body).Decode(&spec)
		id := fmt.Sprintf("job%029d", len(s.jobs)+1)
		s.jobs[id] = &contract.Job{ID: id, State: contract.StateQueued, Spec: spec, Revision: 1}
		s.order = append(s.order, id)
		s.notify()
		json.NewEncoder(w).Encode(s.jobs[id])
	case r.URL.Path == "/api/wait":
		var req contract.WaitRequest
		json.NewDecoder(r.Body).Decode(&req)
		for deadline := time.Now().Add(time.Second); ; {
			j := s.jobs[req.IDs[0]]
			if j.Revision > req.After[j.ID] || time.Now().After(deadline) {
				json.NewEncoder(w).Encode(contract.WaitReply{Jobs: []contract.WaitState{{ID: j.ID, State: j.State, Revision: j.Revision}}})
				return
			}
			ch := s.changed
			s.mu.Unlock()
			select {
			case <-ch:
			case <-time.After(100 * time.Millisecond):
			}
			s.mu.Lock()
		}
	case len(parts) == 4 && parts[2] == "blobs":
		b := s.blobs[parts[3]]
		w.Header().Set("ETag", `"`+parts[3]+`"`)
		w.Header().Set("Content-Length", strconv.Itoa(len(b)))
		w.Write(b)
	case len(parts) == 4 && parts[3] == "logs":
		w.Write([]byte("[]"))
	case len(parts) == 3 && parts[1] == "jobs":
		json.NewEncoder(w).Encode(s.jobs[parts[2]])
	default:
		w.WriteHeader(404)
	}
}

// work is one fake worker: it registers, then runs queued jobs in a
// scratch folder and stores their declared outputs.
func (s *stack) work(ctx context.Context, name string) {
	s.mu.Lock()
	s.machines = append(s.machines, contract.CompactMachine{ID: name, Kind: "fake", State: "available"})
	s.mu.Unlock()
	for {
		s.mu.Lock()
		var job *contract.Job
		for _, id := range s.order {
			if j := s.jobs[id]; j.State == contract.StateQueued {
				job, j.State, j.Machine = j, contract.StateRunning, name
				break
			}
		}
		ch := s.changed
		s.mu.Unlock()
		if job == nil {
			select {
			case <-ctx.Done():
				return
			case <-ch:
			}
			continue
		}
		dir, _ := os.MkdirTemp("", "fake-attempt-")
		cmd := exec.CommandContext(ctx, job.Spec.Run.Command[0], job.Spec.Run.Command[1:]...)
		cmd.Dir, cmd.Env = dir, []string{"PATH=" + os.Getenv("PATH")}
		err := cmd.Run()
		s.mu.Lock()
		job.State, job.Revision = contract.StateSucceeded, job.Revision+1
		if err != nil {
			job.State, job.ExitCode = contract.StateFailed, new(int)
			*job.ExitCode = cmd.ProcessState.ExitCode()
		}
		for out := range job.Spec.Outputs {
			b, _ := os.ReadFile(filepath.Join(dir, out))
			sum := sha256.Sum256(b)
			ref := contract.FileRef{SHA256: hex.EncodeToString(sum[:]), SizeBytes: int64(len(b))}
			s.blobs[ref.SHA256] = b
			job.OutputRefs = contract.FileManifest{out: ref}
		}
		s.notify()
		s.mu.Unlock()
		os.RemoveAll(dir)
	}
}

func fakeStart(ctx context.Context, o Options) (Running, error) {
	s := &stack{token: o.Token, jobs: map[string]*contract.Job{}, blobs: map[string][]byte{}, changed: make(chan struct{})}
	mux := http.NewServeMux()
	mux.Handle("/api/dev/", o.Dev)
	mux.Handle("/", s)
	return Running{Handler: mux, Close: func() error { return nil }, Workers: func(ctx context.Context, queue string) error {
		var wg sync.WaitGroup
		for i := range o.Workers {
			wg.Go(func() { s.work(ctx, fmt.Sprintf("fake-%d", i+1)) })
		}
		wg.Wait()
		return nil
	}}, nil
}

// The acceptance command: inside myce dev, myce run returns a verified
// output file the shell then reads.
func TestDevRunsCommandAndFetchesVerifiedOutput(t *testing.T) {
	Start = fakeStart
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

func TestDevExitCodeAndUsage(t *testing.T) {
	Start = fakeStart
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

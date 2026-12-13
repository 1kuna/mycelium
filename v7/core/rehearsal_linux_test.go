package core

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"mycelium/v7/client"
	"mycelium/v7/contract"
	environment "mycelium/v7/env"
	"mycelium/v7/files"
	"mycelium/v7/install"
	"mycelium/v7/internal/memberfs"
	"mycelium/v7/plan"
	"mycelium/v7/probe"
	"mycelium/v7/runtime"
	"mycelium/v7/shared"
	"mycelium/v7/store"
	"mycelium/v7/worker"

	pb "go.etcd.io/raft/v3/raftpb"
)

// The worker uses the test binary as its real attempt supervisor.
func TestMain(m *testing.M) {
	runtime.RunChild()
	os.Exit(m.Run())
}

type voterBoot struct {
	Root  string
	Dir   string
	ID    store.ReplicaID
	Peers [4]string // indexed by Raft member, zero unused
}

// Each voter owns its sockets, Raft loop and two SQLite files. A blocked
// send to the victim cannot delay a message to the surviving peer.
type trialTransport struct {
	out  [4]chan []byte
	stop context.CancelFunc
}

func (p *trialTransport) Disconnect() { p.stop() }

func (p *trialTransport) Send(to uint64, data []byte) {
	select {
	case p.out[to] <- data:
	default: // bounded loss, Raft retries
	}
}

func (p *trialTransport) sendLoop(ctx context.Context, c *http.Client, to uint64, url string) {
	for {
		select {
		case <-ctx.Done():
			return
		case data := <-p.out[to]:
			req, err := http.NewRequestWithContext(ctx, "POST", url, bytes.NewReader(data))
			if err != nil {
				panic(err)
			}
			if res, err := c.Do(req); err == nil {
				res.Body.Close()
			}
		}
	}
}

func trialConfig() Config {
	return Config{
		Clock: contract.SystemClock{}, Planner: plan.New(), Register: register, LegacyFingerprint: legacy,
		Variants: func(s contract.Spec, e *contract.Extension) ([]contract.Variant, error) {
			return []contract.Variant{{Target: contract.ExecutionTarget{OS: "linux", Platform: "cpu"}, CPUCores: 1, FirstRunHost: 1 << 30}}, nil
		},
	}
}

// A test-only RPC surface for the implemented routes. Like voters.open,
// load the real term image without opening the production completeness gate.
type trialVoter struct {
	driver *shared.Driver
	mu     sync.Mutex
	image  *Leader
}

func (v *trialVoter) current(ctx context.Context) (*Leader, error) {
	v.mu.Lock()
	defer v.mu.Unlock()
	term := v.driver.LeaderTerm()
	if term == 0 {
		return nil, shared.ErrUnavailable
	}
	if v.image != nil && v.image.term == term {
		return v.image, nil
	}
	l, err := loadLeader(ctx, trialConfig(), v.driver, term)
	if err == nil {
		v.image = l
	}
	return l, err
}

func (v *trialVoter) serve(ctx context.Context, method string, body io.Reader) (any, error) {
	l, err := v.current(ctx)
	if err != nil {
		return nil, err
	}
	dec := json.NewDecoder(body)
	switch method {
	case "submit":
		var r contract.SubmitRequest
		if err := dec.Decode(&r); err != nil {
			return nil, err
		}
		return l.Submit(WithOperationID(ctx, r.Spec.SubmissionKey), r)
	case "checkin":
		var r contract.Checkin
		if err := dec.Decode(&r); err != nil {
			return nil, err
		}
		return l.Checkin(ctx, r)
	case "complete":
		var r contract.AttemptResult
		if err := dec.Decode(&r); err != nil {
			return nil, err
		}
		return nil, l.Complete(ctx, r)
	case "view":
		view, err := l.View(ctx)
		return view.Jobs, err
	}
	return nil, errors.New("unknown rehearsal method")
}

func TestVoterProcess(t *testing.T) {
	if os.Getenv("MYCE_TEST_VOTER") == "" {
		return
	}
	var boot voterBoot
	if err := json.NewDecoder(os.Stdin).Decode(&boot); err != nil {
		t.Fatal(err)
	}
	socket := os.NewFile(3, "voter")
	listener, err := net.FileListener(socket)
	socket.Close()
	if err != nil {
		t.Fatal(err)
	}
	cert, pin, err := install.LoadIdentity(install.IdentityPath(boot.Root))
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	link := &trialTransport{stop: cancel}
	c := &http.Client{Transport: client.PinnedTransport(pin), Timeout: 2 * time.Second}
	id := boot.ID.Member
	for member, url := range boot.Peers {
		if member != 0 && uint64(member) != id {
			link.out[member] = make(chan []byte, shared.MaxDecisionFrames)
			go link.sendLoop(ctx, c, uint64(member), fmt.Sprintf("%s/step/%d", url, id))
		}
	}
	d, err := shared.OpenDriver(filepath.Join(boot.Dir, "log.db"), filepath.Join(boot.Dir, "queue.db"), shared.Config{ReplicaID: boot.ID,
		Clock: contract.SystemClock{}, Transport: link, LocalTimeout: 5 * time.Second, CommitTimeout: 5 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	v := trialVoter{driver: d}
	mux := http.NewServeMux()
	mux.HandleFunc("POST /step/{from}", func(w http.ResponseWriter, r *http.Request) {
		from, err := strconv.ParseUint(r.PathValue("from"), 10, 64)
		frame, readErr := io.ReadAll(http.MaxBytesReader(w, r.Body, 1<<20))
		if err != nil || readErr != nil || d.Step(from, frame) != nil {
			w.WriteHeader(http.StatusBadRequest)
		}
	})
	mux.HandleFunc("POST /{method}", func(w http.ResponseWriter, r *http.Request) {
		value, err := v.serve(r.Context(), r.PathValue("method"), r.Body)
		if errors.Is(err, shared.ErrUnavailable) {
			w.WriteHeader(http.StatusServiceUnavailable)
		} else if code(err) == contract.CodeMachineSessionConflict {
			w.WriteHeader(http.StatusConflict)
		} else if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
		} else {
			json.NewEncoder(w).Encode(value)
		}
	})
	server := &http.Server{Handler: http.StripPrefix("/"+boot.ID.Cluster, mux)}
	// As in QueueNode.Run, schedule independently. A worker gives its
	// heartbeat one period, not a check-in plus expiry and planning commits.
	go func() {
		for {
			select {
			case <-ctx.Done():
				return
			case <-time.After(busyPeriod):
			}
			leader, err := v.current(ctx)
			if err == nil {
				err = leader.Tick(ctx)
			}
			if err != nil && !errors.Is(err, shared.ErrUnavailable) {
				t.Errorf("scheduler: %v", err)
				server.Close()
				return
			}
		}
	}()
	go func() {
		ticker := time.NewTicker(75 * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				server.Close()
				return
			case <-ticker.C:
				if err := d.Tick(); err != nil {
					t.Log(err)
					return
				}
			}
		}
	}()
	t.Fatal(server.Serve(tls.NewListener(listener, &tls.Config{Certificates: []tls.Certificate{cert}})))
}

type trialCluster struct {
	id        string
	peers     [4]string
	processes [4]*exec.Cmd
	client    *http.Client
}

func startTrial(t *testing.T) *trialCluster {
	t.Helper()
	root := t.TempDir()
	_, pin, err := install.TemporaryIdentity(root)
	if err != nil {
		t.Fatal(err)
	}
	c := &trialCluster{id: rand.Text(), client: &http.Client{Transport: client.PinnedTransport(pin), Timeout: 6 * time.Second}}
	t.Cleanup(c.client.CloseIdleConnections)
	e := newEnv(t)
	source := e.q.db
	journal, err := source.StartJournal()
	if err != nil {
		t.Fatal(err)
	}
	var sockets [4]*os.File
	conf := pb.ConfState{Voters: []uint64{1, 2, 3}}
	for _, id := range conf.Voters {
		listener, err := net.Listen("tcp", "localhost:0")
		if err != nil {
			t.Fatal(err)
		}
		c.peers[id] = "https://" + listener.Addr().String() + "/" + c.id
		sockets[id], err = listener.(*net.TCPListener).File()
		listener.Close()
		if err != nil {
			t.Fatal(err)
		}
		defer sockets[id].Close()
	}
	cluster := c.id
	if err := shared.Seal(journal, cluster, conf, strings.NewReader(cluster)); err != nil {
		t.Fatal(err)
	}
	for _, member := range conf.Voters {
		dir := t.TempDir()
		paths := memberfs.Paths{Log: filepath.Join(dir, "log.db"), Queue: filepath.Join(dir, "queue.db")}
		if _, err := journal.BackupSeed(t.Context(), paths); err != nil {
			t.Fatal(err)
		}
		id, err := shared.Provision(journal, paths, cluster, member, conf, strings.NewReader(cluster))
		if err != nil {
			t.Fatal(err)
		}
		config, err := json.Marshal(voterBoot{Root: root, Dir: dir, ID: id, Peers: c.peers})
		if err != nil {
			t.Fatal(err)
		}
		cmd := exec.Command(os.Args[0], "-test.run=^TestVoterProcess$")
		cmd.Stdin = bytes.NewReader(config)
		cmd.Env = append(os.Environ(), "MYCE_TEST_VOTER=1")
		cmd.ExtraFiles = []*os.File{sockets[member]}
		cmd.Stdout, cmd.Stderr = os.Stderr, os.Stderr
		if err := cmd.Start(); err != nil {
			t.Fatal(err)
		}
		c.processes[member] = cmd
		t.Cleanup(func() {
			if cmd.ProcessState == nil {
				cmd.Process.Kill()
				cmd.Wait()
			}
		})
	}
	return c
}

// Retry the same serialized request through an election. The worker owns
// uncertain check-in retries and marks the next delivery stale.
func (c *trialCluster) call(ctx context.Context, method string, in, out any) (int, error) {
	data, err := json.Marshal(in)
	if err != nil {
		return 0, err
	}
	retry := time.NewTicker(50 * time.Millisecond)
	defer retry.Stop()
	for {
		for member, peer := range c.peers[1:] {
			req, err := http.NewRequestWithContext(ctx, "POST", peer+"/"+method, bytes.NewReader(data))
			if err != nil {
				return 0, err
			}
			res, err := c.client.Do(req)
			if err != nil {
				// A refused connection delivered nothing. If a check-in
				// could have arrived, let the worker retry its frozen round.
				var op *net.OpError
				if method == "checkin" && !(errors.As(err, &op) && op.Op == "dial") {
					return 0, err
				}
				continue
			}
			if res.StatusCode == http.StatusServiceUnavailable {
				res.Body.Close()
				continue
			}
			defer res.Body.Close()
			if res.StatusCode == http.StatusConflict {
				return 0, &contract.APIError{Code: contract.CodeMachineSessionConflict}
			}
			if res.StatusCode != http.StatusOK {
				msg, _ := io.ReadAll(res.Body)
				return 0, fmt.Errorf("%s: %s", method, msg)
			}
			return member + 1, json.NewDecoder(res.Body).Decode(out)
		}
		select {
		case <-ctx.Done():
			return 0, fmt.Errorf("%s: %w", method, ctx.Err())
		case <-retry.C:
		}
	}
}

type runningCommand struct {
	member int
	job    string
}

type trialWorker struct {
	contract.WorkerAPI
	cluster   *trialCluster
	lost      *contract.Checkin
	running   chan runningCommand
	completed chan contract.AttemptResult
}

func (a *trialWorker) Checkin(ctx context.Context, c contract.Checkin) (contract.CheckinReply, error) {
	var reply contract.CheckinReply
	member, err := a.cluster.call(ctx, "checkin", c, &reply)
	if err != nil {
		return contract.CheckinReply{}, err
	}
	for _, r := range c.Attempts {
		if r.Phase == contract.PhaseRunning && r.Started {
			select {
			case a.running <- runningCommand{member, r.Ref.Job}:
			default:
			}
		}
	}
	// Lose a committed start reply. Retry the same round, then let the
	// next fresh round recover the offer. Replay it again after the kill.
	if a.lost == nil && find(reply, contract.ActStart) != nil {
		a.lost = &c
		return contract.CheckinReply{}, io.ErrUnexpectedEOF
	}
	return reply, nil
}

func (a *trialWorker) Complete(ctx context.Context, r contract.AttemptResult) error {
	if _, err := a.cluster.call(ctx, "complete", r, new(any)); err != nil {
		return err
	}
	a.completed <- r
	return nil
}

func startTrialWorker(t *testing.T, c *trialCluster) *trialWorker {
	t.Helper()
	a := &trialWorker{cluster: c, running: make(chan runningCommand, 1), completed: make(chan contract.AttemptResult, 16)}
	root, cache := t.TempDir(), t.TempDir()
	sweep := files.NewSweeper()
	runner := runtime.New(runtime.Config{StateRoot: root})
	transfer := files.NewTransfer("", "", nil)
	cfg := worker.Config{
		Cluster: c.id, Node: contract.NodeConfig{Host: "worker", StateRoot: root, CacheRoot: cache},
		API: a, Runner: runner, Clock: contract.SystemClock{}, Prober: probe.Fake(1, 8, nil),
		Envs: environment.New(filepath.Join(cache, "env"), sweep, runner), Sweeper: sweep, Transfer: transfer,
		Stager: files.NewStager(filepath.Join(cache, "inputs"), "", transfer, sweep), Collect: files.Collect,
		Publish: func(ref contract.AttemptRef, dir, session string) worker.Publisher {
			return files.NewPublisher(transfer, a, "worker", session, dir, ref)
		},
	}
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- worker.Run(ctx, cfg) }()
	t.Cleanup(func() {
		cancel()
		if err := <-done; err != nil {
			t.Error(err)
		}
	})
	return a
}

func TestVoterFailover(t *testing.T) {
	for offset, role := range []string{"leader", "first-follower", "second-follower"} {
		t.Run(role, func(t *testing.T) {
			setup := time.Now()
			c := startTrial(t)
			t.Logf("provision and launch voters: %v", time.Since(setup))
			ledger := filepath.Join(t.TempDir(), "starts")
			gate := ledger + ".gate"
			if err := syscall.Mkfifo(gate, 0600); err != nil {
				t.Fatal(err)
			}
			release, err := os.OpenFile(gate, os.O_RDWR, 0)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { release.Close() })
			// Serial backups and provisioning use the package deadline.
			// Budget the workload from its first request.
			ctx, cancel := context.WithTimeout(t.Context(), 70*time.Second)
			defer cancel()
			var serving int
			submit := func(key string) contract.Job {
				t.Helper()
				// Append from the actual command, independently of queue counters.
				s := spec("/bin/sh", "-ec", `echo "$MYCE_JOB_ID/$MYCE_ATTEMPT" >> "$1"
if [ "$3" = held ]; then read -r proceed < "$2"; fi`, "trial", ledger, gate, key)
				s.Logs, s.SubmissionKey = "none", key
				var j contract.Job
				member, err := c.call(ctx, "submit", contract.SubmitRequest{Spec: s}, &j)
				if err != nil {
					t.Fatal(err)
				}
				serving = member
				return j
			}
			before := submit("before")
			a := startTrialWorker(t, c)
			t.Cleanup(func() { fmt.Fprintln(release, "release") })
			awaitResult := func() contract.AttemptResult {
				t.Helper()
				select {
				case r := <-a.completed:
					if !r.Success {
						t.Fatalf("command failed: %+v", r)
					}
					return r
				case <-ctx.Done():
					t.Fatal("workload did not finish")
					return contract.AttemptResult{}
				}
			}
			first := awaitResult()
			if first.Ref.Job != before.ID {
				t.Fatal("missing first completion")
			}
			held := submit("held")
			var leader int
			for leader == 0 {
				select {
				case live := <-a.running:
					if live.job == held.ID {
						leader = live.member
					}
				case <-ctx.Done():
					t.Fatal("worker did not start the held command")
				}
			}
			queued := submit("queued")
			if serving != leader {
				t.Fatal("leader changed before the requested failure")
			}
			if queued.State != contract.StateQueued || a.lost == nil {
				t.Fatalf("missing queued work or lost reply: %+v", queued)
			}
			victim := (leader-1+offset)%3 + 1
			cmd := c.processes[victim]
			started := time.Now()
			if err := cmd.Process.Kill(); err != nil {
				t.Fatal(err)
			}
			if err := cmd.Wait(); err == nil || cmd.ProcessState.Sys().(syscall.WaitStatus).Signal() != syscall.SIGKILL {
				t.Fatalf("voter did not die by SIGKILL: %v", err)
			}
			// A new write must commit with only the pair, while the worker
			// still owns its first command. Never restart the victim.
			after := submit("after")
			recovery := time.Since(started)
			var jobs []contract.Job
			survivor, err := c.call(ctx, "view", nil, &jobs)
			if err != nil {
				t.Fatal(err)
			}
			if survivor == victim || len(jobs) != 4 {
				t.Fatalf("pair lost committed work: voter %d, jobs %+v", survivor, jobs)
			}
			states := make(map[string]contract.JobState)
			for _, j := range jobs {
				states[j.ID] = j.State
			}
			if states[before.ID] != contract.StateSucceeded || states[held.ID] != contract.StateRunning ||
				states[queued.ID] != contract.StateQueued || states[after.ID] != contract.StateQueued {
				t.Fatalf("lost acknowledged state before replay: %v", states)
			}
			if retry := submit("queued"); retry.ID != queued.ID {
				t.Fatal("lost acknowledged submission across voter death")
			}
			if _, err := c.call(ctx, "complete", first, new(any)); err != nil {
				t.Fatalf("lost completion receipt across voter death: %v", err)
			}
			// The original round is now stale. It must never mint a new start.
			var stale contract.CheckinReply
			if _, err := c.call(ctx, "checkin", *a.lost, &stale); code(err) != contract.CodeMachineSessionConflict || len(stale.Directives) > 0 {
				t.Fatalf("expected stale round refusal: %+v %v", stale, err)
			}
			if _, err := fmt.Fprintln(release, "release"); err != nil {
				t.Fatal(err)
			}
			want := []string{before.ID + "/1", held.ID + "/1", queued.ID + "/1", after.ID + "/1"}
			for range len(want) - 1 {
				awaitResult()
			}
			if _, err = c.call(ctx, "view", nil, &jobs); err != nil {
				t.Fatal(err)
			}
			if len(jobs) != len(want) {
				t.Fatalf("lost jobs: %+v", jobs)
			}
			for _, j := range jobs {
				if j.State != contract.StateSucceeded || j.Starts != 1 || j.Attempt != 1 || j.Losses != 0 || j.InfrastructureRetries != 0 {
					t.Fatalf("incorrect final accounting: %+v", j)
				}
			}
			data, err := os.ReadFile(ledger)
			if err != nil {
				t.Fatal(err)
			}
			got := strings.Fields(string(data))
			slices.Sort(got)
			slices.Sort(want)
			if !slices.Equal(got, want) {
				t.Fatalf("command entries %v, want %v", got, want)
			}
			t.Logf("leader=%d killed=%d pid=%d serving=%d kill-to-commit=%v succeeded=%d commands=%d", leader, victim, cmd.Process.Pid, survivor, recovery, len(jobs), len(got))
		})
	}
}

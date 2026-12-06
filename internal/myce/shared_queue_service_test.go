package myce

import (
	"bytes"
	"context"
	"errors"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"syscall"
	"testing"
	"time"
)

type serviceMember struct {
	cmd    *exec.Cmd
	url    string
	log    string
	client Client
}

// startServiceMember runs the installed-service command line of a member:
// `myce queue --shared-authority DSN --shared-authority-password-file FILE`,
// listening on the LAN address and advertising it to the other members.
func startServiceMember(t *testing.T, binary, dir, name string, pg *remoteProofPostgres) *serviceMember {
	t.Helper()
	probe, err := net.Listen("tcp", net.JoinHostPort(pg.address, "0"))
	if err != nil {
		t.Fatal(err)
	}
	address := probe.Addr().String()
	probe.Close()
	m := &serviceMember{url: "http://" + address, log: filepath.Join(dir, name+".log")}
	m.cmd = exec.Command(binary, "queue", "--listen", address, "--queue", m.url, "--discovery=false",
		"--db", filepath.Join(dir, name, "queue.db"), "--checkpoints", filepath.Join(dir, "checkpoints"), "--file-store", filepath.Join(dir, "files"),
		"--shared-authority", pg.dsn, "--shared-authority-password-file", pg.passwordFile)
	// The service wrapper supplies the fleet token through the environment.
	m.cmd.Env = append(os.Environ(), "MYCE_TOKEN="+proofToken, "MYCE_SHARED_QUEUE_PG_DSN=", "PGPASSWORD=")
	runServiceMember(t, name, m)
	return m
}

func runServiceMember(t *testing.T, name string, m *serviceMember) {
	t.Helper()
	log, err := os.Create(m.log)
	if err != nil {
		t.Fatal(err)
	}
	m.cmd.Stdout, m.cmd.Stderr = log, log
	if err := m.cmd.Start(); err != nil {
		log.Close()
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = m.cmd.Process.Signal(syscall.SIGTERM)
		done := make(chan struct{})
		go func() {
			_ = m.cmd.Wait()
			close(done)
		}()
		select {
		case <-done:
		case <-time.After(10 * time.Second):
			_ = m.cmd.Process.Kill()
			<-done
		}
		log.Close()
		if t.Failed() {
			data, _ := os.ReadFile(m.log)
			t.Logf("%s log:\n%s", name, data)
		}
	})
	m.client = Client{URL: m.url, Token: proofToken, HTTP: &http.Client{Timeout: 5 * time.Second}, singleAttempt: true}
	proofEventually(t, name+" listens", func() bool {
		res, err := m.client.HTTP.Get(m.url + "/api/ping")
		if err != nil {
			return false
		}
		res.Body.Close()
		return true
	})
}

// installServiceMember rehearses the member runbook against disposable storage.
// Fake only the service manager, then start the published binary once.
func installServiceMember(t *testing.T, binary, dir, single string, pg *remoteProofPostgres) *serviceMember {
	t.Helper()
	probe, err := net.Listen("tcp", net.JoinHostPort(pg.address, "0"))
	if err != nil {
		t.Fatal(err)
	}
	address := probe.Addr().String()
	joining, err := net.Listen("tcp", net.JoinHostPort(pg.address, "0"))
	probe.Close()
	if err != nil {
		t.Fatal(err)
	}
	joiningAddress := joining.Addr().String()
	joining.Close()

	home := t.TempDir()
	m := &serviceMember{url: "http://" + address, log: filepath.Join(home, "member.log")}
	startProofWorker(t, Client{URL: m.url, Token: proofToken}, home)
	c, err := PlanInstall("queue", home, "", dir, m.url, "proof-member", Detection{OS: runtime.GOOS, Arch: runtime.GOARCH})
	if err != nil {
		t.Fatal(err)
	}
	c.Listen, c.DiscoveryListen = address, joiningAddress
	c.Checkpoints = filepath.Join(dir, "checkpoints")
	c.FileStore = filepath.Join(dir, "files")
	c.SharedAuthority, c.SharedAuthorityPasswordFile = pg.dsn, pg.passwordFile
	if err := os.MkdirAll(c.State, 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(c.State, ".myce-format"), []byte("v3\n"), 0600); err != nil {
		t.Fatal(err)
	}
	identity, err := LoadJoiningIdentity(single + ".joining")
	if err != nil {
		t.Fatal(err)
	}
	if err := exec.Command("cp", "-Rp", single+".joining", c.DB+".joining").Run(); err != nil {
		t.Fatal(err)
	}

	// The catalog already lives on the shared mount and all members can
	// resolve the lock and its companion from this single tree.
	c.EnvironmentCatalog = filepath.Join(dir, "catalog", "environments.yaml")
	lockDir := filepath.Join(filepath.Dir(c.EnvironmentCatalog), "locks", "tools")
	if err := os.MkdirAll(lockDir, 0700); err != nil {
		t.Fatal(err)
	}
	catalog := "environments:\n  tools:\n    cpu:\n      backend: uv\n      python: '3.12'\n      lock_file: locks/tools/uv.lock\n"
	if err := os.WriteFile(c.EnvironmentCatalog, []byte(catalog), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(lockDir, "uv.lock"), []byte("version = 1\n"), 0600); err != nil {
		t.Fatal(err)
	}

	manager := fakeInstallManager(c)
	if runtime.GOOS == "darwin" {
		loaded := false
		manager = func(_ context.Context, name string, args ...string) ([]byte, error) {
			if name == "launchctl" && args[0] == "bootstrap" {
				loaded = true
			}
			if name == "launchctl" && args[0] == "print" {
				if loaded && args[1] == (installUnit{path: c.Service}).target() {
					return []byte("state = running\n"), nil
				}
				return nil, installTestExit(113)
			}
			return nil, nil
		}
	}
	_, err = previewInstall(t.Context(), c, binary, proofToken, manager)
	if diag := pathDiagnostic(err); diag == nil || diag.Cause != "companion_absent" || diag.Companion != "pyproject.toml" {
		t.Fatalf("dry run should identify the missing lock companion, got %v", err)
	}
	if err := os.WriteFile(filepath.Join(lockDir, "pyproject.toml"), []byte("[project]\nname = 'proof'\nversion = '0'\n"), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := previewInstall(t.Context(), c, binary, proofToken, manager); err != nil {
		t.Fatalf("member dry run: %v", err)
	}
	if err := Install(t.Context(), c, binary, proofToken, manager); err != nil {
		t.Fatalf("fresh member install: %v", err)
	}
	m.cmd = exec.Command(c.Binary, "service", "--config", c.Config)
	m.cmd.Env = append(os.Environ(), "MYCE_TOKEN=", "MYCE_QUEUE=", "MYCE_SHARED_QUEUE_PG_DSN=", "PGPASSWORD=")
	runServiceMember(t, "installed member on first start", m)
	invite := Invitation{Version: 1, Fingerprint: identity.Fingerprint(), Token: proofToken}
	pinned, err := invite.Client("https://" + joiningAddress)
	if err != nil {
		t.Fatal(err)
	}
	defer pinned.HTTP.CloseIdleConnections()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	if err := pinned.probeJoining(ctx); err != nil {
		t.Fatalf("first start did not serve the original joining identity: %v", err)
	}
	return m
}

// processExposes reports whether a member's command line, or its environment
// where the OS shows it, contains secret.
func processExposes(t *testing.T, pid int, secret string) bool {
	t.Helper()
	argv, err := exec.Command("ps", "-ww", "-o", "command=", "-p", strconv.Itoa(pid)).Output()
	if err != nil {
		t.Fatal(err)
	}
	if bytes.Contains(argv, []byte(secret)) {
		return true
	}
	var environment []byte
	if runtime.GOOS == "linux" {
		environment, err = os.ReadFile("/proc/" + strconv.Itoa(pid) + "/environ")
	} else {
		environment, err = exec.Command("ps", "-E", "-ww", "-o", "command=", "-p", strconv.Itoa(pid)).Output()
	}
	if err != nil || !bytes.Contains(environment, []byte("MYCE_TOKEN=")) {
		t.Logf("process environment is not visible here; checked the command line only")
		return false
	}
	return bytes.Contains(environment, []byte(secret))
}

// Members installed as services on two hosts share a PostgreSQL authority on
// a third address with a password file. They wait for cutover, coordinate,
// forward over the LAN, survive the coordinator's loss, and never expose the
// password to argv, the environment, logs or a job.
func TestSharedQueueMemberServiceRemoteAuthority(t *testing.T) {
	pg := startRemoteProofPostgres(t)
	binary := proofCLI(t)
	authority := pg.authority(t)
	dir := t.TempDir()
	single := filepath.Join(dir, "single", "queue.db")
	q, err := Open(single, filepath.Join(dir, "checkpoints"), RealClock{}, WithFileStore(filepath.Join(dir, "files"), 1<<30, true))
	if err != nil {
		t.Fatal(err)
	}
	if err := q.Close(); err != nil {
		t.Fatal(err)
	}

	first := startServiceMember(t, binary, dir, "first", pg)
	// Members installed before cutover must leave the authority empty.
	time.Sleep(2500 * time.Millisecond) // More than two renewal intervals.
	if turn, err := authority.current(t.Context()); err != nil || turn.number != 0 || turn.head != 0 {
		t.Fatalf("a member took the empty authority before cutover: %+v, %v", turn, err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	result, err := SharedQueueCutover(ctx, SharedQueueMigration{Postgres: pg.dsn, PostgresPasswordFile: pg.passwordFile, Database: single,
		Checkpoints: filepath.Join(dir, "checkpoints"), FileStore: filepath.Join(dir, "files"), Clock: RealClock{}})
	if err != nil || result.Sequence == 0 {
		t.Fatalf("cutover against the remote authority: %+v, %v", result, err)
	}
	var turn sharedQueueTurn
	proofEventually(t, "first member coordinates", func() bool {
		turn, err = authority.current(t.Context())
		return err == nil && turn.ready && turn.endpoint == first.url
	})
	// The worker uses its freshly installed member, which forwards to the
	// coordinator over the LAN.
	second := installServiceMember(t, binary, dir, single, pg)
	s := proofSpec("environment")
	seed := filepath.Join(dir, "seed")
	if err := os.WriteFile(seed, []byte("seed"), 0600); err != nil {
		t.Fatal(err)
	}
	ref, err := IdentifyFile(seed)
	if err != nil {
		t.Fatal(err)
	}
	if err := second.client.uploadPath(ctx, seed, ref, ""); err != nil {
		t.Fatal(err)
	}
	s.Files = FileManifest{"seed": ref}
	s.Outputs = map[string]string{"result.txt": "results"}
	s.Run.Command = []string{"/bin/sh", "-c", "env > result.txt"}
	job := proofSubmit(t, second.client, s)
	proofJobState(t, second.client, job.ID, proofSucceeded)
	dest := filepath.Join(dir, "environment.txt")
	if err := second.client.DownloadResult(ctx, job.ID, "result.txt", dest); err != nil {
		t.Fatal(err)
	}
	environment, err := os.ReadFile(dest)
	if err != nil || !bytes.Contains(environment, []byte("PATH=")) {
		t.Fatalf("job environment = %q, %v", environment, err)
	}
	for _, secret := range []string{pg.password, proofToken, pg.passwordFile} {
		if bytes.Contains(environment, []byte(secret)) {
			t.Fatal("the job inherited the authority password, its file or the fleet token")
		}
	}

	// The coordinator's host goes away. The other member takes over and an
	// external client with both endpoints keeps working.
	_ = first.cmd.Process.Signal(syscall.SIGKILL)
	proofEventually(t, "second member coordinates", func() bool {
		next, err := authority.current(t.Context())
		return err == nil && next.ready && next.endpoint == second.url && next.number > turn.number
	})
	external, err := NewMultiEndpointClient(first.url+","+second.url, proofToken)
	if err != nil {
		t.Fatal(err)
	}
	if got, err := external.GetJob(ctx, job.ID); err != nil || got.State != "succeeded" {
		t.Fatalf("external client after coordinator loss: %+v, %v", got, err)
	}
	if err := second.client.DownloadResult(ctx, job.ID, "result.txt", dest); err != nil {
		t.Fatalf("installed member did not serve the shared file store after takeover: %v", err)
	}
	if processExposes(t, second.cmd.Process.Pid, pg.password) {
		t.Fatal("the member's command line or environment contains the password")
	}
	for _, m := range []*serviceMember{first, second} {
		data, err := os.ReadFile(m.log)
		if err != nil || bytes.Contains(data, []byte(pg.password)) {
			t.Fatalf("member log contains the password or is unreadable: %v", err)
		}
	}
	var refusal *HTTPError
	unauthenticated := second.client
	unauthenticated.Token = "wrong"
	if err := unauthenticated.Call(ctx, http.MethodGet, "/api/ping", nil, nil); !errors.As(err, &refusal) || refusal.Status != http.StatusUnauthorized {
		t.Fatalf("wrong fleet token = %v", err)
	}
}

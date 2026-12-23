//go:build darwin || linux

package dev

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/http/httptrace"
	"net/url"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"mycelium/v7/api"
	"mycelium/v7/client"
	"mycelium/v7/contract"
	"mycelium/v7/files"
	"mycelium/v7/install"
	"mycelium/v7/internal/membertest"
	"mycelium/v7/internal/paged"
	"mycelium/v7/internal/testhost"
	"mycelium/v7/shared"
	"mycelium/v7/store"
)

func TestMemberForwardsUploadAdmission(t *testing.T) {
	data := bytes.Repeat([]byte("x"), 512<<10)
	deadline, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	store := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Has("stored") {
			w.WriteHeader(http.StatusNotFound) // another sender already finished
			return
		}
		body, err := io.ReadAll(r.Body)
		if err != nil || !bytes.Equal(body, data) {
			t.Errorf("forwarded %d bytes: %v", len(body), err)
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	defer store.Close()
	target, err := url.Parse(store.URL)
	if err != nil {
		t.Fatal(err)
	}
	routes := memberRoutes{local: 2, storage: 1, peers: map[uint64]*memberPeer{
		1: {target: target, transport: store.Client().Transport.(*http.Transport)},
	}}
	member := httptest.NewServer(routes.handler(nil, http.NotFoundHandler()))
	defer member.Close()
	// A proxy must withhold permission even for a small body that an
	// early Close would otherwise try to drain.
	for _, tc := range []struct {
		query  string
		body   []byte
		status int
		grants int32
	}{
		{"?stored", data[:4096], http.StatusNotFound, 0},
		{"?stored", data, http.StatusNotFound, 0},
		{"", data, http.StatusNoContent, 1},
	} {
		var grants atomic.Int32
		ctx := httptrace.WithClientTrace(deadline, &httptrace.ClientTrace{Got100Continue: func() { grants.Add(1) }})
		req, err := http.NewRequestWithContext(ctx, http.MethodPatch, member.URL+contract.RouteUploads+"same"+tc.query, bytes.NewReader(tc.body))
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Expect", "100-continue")
		req.Header.Set("X-Myce-Join-Upload", "1")
		res, err := http.DefaultClient.Do(files.AwaitUpload(req))
		if err != nil {
			t.Fatal(err)
		}
		res.Body.Close()
		if res.StatusCode != tc.status || grants.Load() != tc.grants {
			t.Errorf("%d bytes, want %d: %s, %d upload grants", len(tc.body), tc.status, res.Status, grants.Load())
		}
	}
}

func TestInstalledQueueMembers(t *testing.T) {
	const release = "v7.2.0"
	workers := buildReleaseWorkers(t, release)
	ctx, cancel := testhost.Context(t)
	defer cancel()
	check := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	clock := contract.SystemClock{}
	owner := t.TempDir()
	db := filepath.Join(owner, "queue.db")
	live, err := NewQueue(QueueConfig{DB: db, Clock: clock, API: api.Options{Token: "test"}})
	check(err)
	cluster := [16]byte{2}
	pub, signer, err := ed25519.GenerateKey(rand.Reader)
	check(err)
	var certs [3]tls.Certificate
	var addresses [3][3]string
	var listeners []net.Listener
	// Voters rebind their configured ports during the rolling restart.
	// Keep them off the loopback address used by httptest and concurrent
	// packages on Linux, where the whole 127/8 range is available.
	voterAddress := "127.0.0.1:0"
	if runtime.GOOS == "linux" {
		voterAddress = "127.0.0.2:0"
	}
	for i := range certs {
		certs[i] = membertest.Identity(t, shared.PeerName(cluster, uint64(i+1)), uint64(i+1))
		for j := range certs {
			l, err := net.Listen("tcp", voterAddress)
			check(err)
			listeners = append(listeners, l)
			addresses[i][j] = l.Addr().String()
		}
	}
	for _, l := range listeners {
		check(l.Close())
	}
	var bases [3]string
	var nodes [3]*QueueNode
	var servers [3]*httptest.Server
	var clients [3]*client.Client
	var done [3]chan error
	var shutdown [3]context.CancelFunc
	var public atomic.Pointer[http.Handler]
	front := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		if h := public.Load(); h != nil {
			(*h).ServeHTTP(w, req)
		} else {
			http.Error(w, "voter restarting", http.StatusServiceUnavailable)
		}
	}))
	defer front.Close()
	restarts := make(chan int, 3)
	var versions [3]string
	for i, cert := range certs {
		base := owner
		if i != 0 {
			base = t.TempDir()
		}
		bases[i] = base
		dir := filepath.Join(base, "member")
		if i == 0 {
			dir = filepath.Join(base, "staging")
		}
		check(os.Mkdir(dir, 0700))
		write := func(name string, data []byte) { t.Helper(); check(os.WriteFile(filepath.Join(dir, name), data, 0600)) }
		config := memberConfig{SealKey: pub, StoreMember: 1, APIListen: addresses[i][i], BulkBytesPerSecond: 64 << 20, Limits: paged.Limits{DiskBytes: 512 << 20, SnapshotBytes: 128 << 20, PinnedBytes: 128 << 20, Lifetime: time.Minute}}
		der, err := x509.MarshalPKCS8PrivateKey(cert.PrivateKey)
		check(err)
		write("member.key", pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: der}))
		write("member.crt", pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: cert.Certificate[0]}))
		for j, peer := range certs {
			if i == j {
				continue
			}
			write(fmt.Sprintf("peer-%d.der", j+1), peer.Certificate[0])
			config.Peers = append(config.Peers, memberAddress{uint64(j + 1), addresses[i][j], addresses[j][i], addresses[j][j]})
		}
		plan := enrollmentPlan{Source: db, Member: uint64(i + 1), Voters: [3]uint64{1, 2, 3}, Cluster: cluster, Config: config}
		issuer := filepath.Join(owner, "member")
		if i == 0 {
			check(saveDecision(filepath.Join(dir, "enrollment.json"), plan))
			write("inventory", []byte("inventory"))
			write("return.key", signer.Seed())
			serve, stop := context.WithCancel(ctx)
			defer stop()
			check(live.followQueue(serve, func() error {
				if err := EnrollQueue(ctx, dir, "copy", nil, io.Discard); err != nil {
					return err
				}
				if err := live.Queue.SetSetting(ctx, "during-copy", []byte("true")); err != nil {
					return err
				}
				if err := saveDecision(filepath.Join(dir, "cutover.json"), cluster); err != nil {
					return err
				}
				stop()
				return nil
			}))
			check(live.Close())
			check(os.Rename(dir, issuer))
			check(EnrollQueue(ctx, issuer, "local", nil, io.Discard))
			stale, err := store.Open(db, clock)
			check(err)
			if _, err := stale.Write(func(tx *store.Tx) error { return tx.Put(store.Settings, "stale", true) }); err == nil {
				t.Fatal("retired standalone accepted a write")
			}
			check(stale.Close())
		} else {
			plan.Source = ""
			check(saveDecision(filepath.Join(dir, "enrollment.json"), plan))
			check(os.Mkdir(filepath.Join(dir, "projection"), 0700))
			image, err := os.ReadFile(filepath.Join(issuer, "transfer.db"))
			check(err)
			write("projection/projection.db", image)
			src, dst := net.Pipe()
			received := make(chan error, 1)
			go func() {
				defer dst.Close()
				received <- EnrollQueue(ctx, dir, "receive", dst, dst)
			}()
			sendErr := EnrollQueue(ctx, issuer, "send", src, src)
			src.Close()
			check(errors.Join(sendErr, <-received))
			// JSON can finish exactly at a decoder buffer boundary. A
			// synchronous pipe then deadlocks sending the trailing newline
			// against the peer's nonce. Use buffered loopback like the voters.
			listener, err := net.Listen("tcp", "127.0.0.1:0")
			check(err)
			local, err := net.Dial("tcp", listener.Addr().String())
			check(err)
			remote, err := listener.Accept()
			check(err)
			check(listener.Close())
			result := make(chan error, 1)
			go func() {
				defer remote.Close()
				result <- EnrollQueue(ctx, dir, "accept", remote, remote)
			}()
			var transcript bytes.Buffer
			err = EnrollQueue(ctx, issuer, fmt.Sprintf("issue=%d", i+1), local, io.MultiWriter(local, &transcript))
			local.Close()
			check(errors.Join(err, <-result))
			if i == 1 {
				clone := t.TempDir()
				check(saveDecision(filepath.Join(clone, "enrollment.json"), plan))
				check(os.CopyFS(filepath.Join(clone, "projection"), os.DirFS(filepath.Join(dir, "projection"))))
				if err := EnrollQueue(ctx, clone, "accept", &transcript, io.Discard); !errors.Is(err, shared.ErrInvalidBootstrap) {
					t.Fatalf("replayed enrollment: %v", err)
				}
				if _, err := os.Stat(filepath.Join(clone, "raft.db")); !errors.Is(err, os.ErrNotExist) {
					t.Fatal("duplicate voter log")
				}
			}

		}
	}
	start := func(i int) {
		base := bases[i]
		node, err := NewQueue(QueueConfig{DB: filepath.Join(base, "queue.db"), Clock: clock, API: api.Options{Token: "test"}})
		check(err)
		if node.RemoteMember() != (i != 0) {
			t.Fatal("wrong member listener role")
		}
		nodes[i] = node
		t.Cleanup(func() {
			if node.data == nil {
				return
			}
			if err := node.Close(); err != nil {
				t.Error(err)
			}
		})
		exe := filepath.Join(base, "myce")
		self := &install.Self{Running: versions[i], Exe: exe, Restart: func() { restarts <- i }}
		node.ConfigureRelease(self)
		opts := node.cfg.API
		opts.Release = versions[i]
		_, opts.Fleet = install.Handlers(node.Queue, "", "test", self)
		handler := node.HandlerWith(opts)
		if i == 0 {
			public.Store(&handler)
		}
		server := httptest.NewServer(handler)
		servers[i] = server
		t.Cleanup(server.Close)
		clients[i], err = client.New(client.Config{Queue: server.URL, Token: "test"})
		check(err)
		result := make(chan error, 1)
		done[i] = result
		scope, stop := context.WithCancel(ctx)
		shutdown[i] = stop
		go func() { result <- node.Run(scope) }()
	}
	for i := range bases {
		versions[i] = "v7.1.0"
		check(os.WriteFile(filepath.Join(bases[i], "myce"), []byte("old"), 0755))
		start(i)
	}
	stopServices := func() {
		for _, stop := range shutdown {
			stop()
		}
		for i, result := range done {
			done[i] = nil
			if result == nil {
				continue
			}
			if err := <-result; err != nil && !errors.Is(err, context.Canceled) {
				t.Error(err)
			}
		}

	}
	defer stopServices()
	select {
	case <-nodes[0].routes.member.FirstLeader():
	case <-nodes[1].routes.member.FirstLeader():
	case <-nodes[2].routes.member.FirstLeader():
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	for i := range nodes {
		announced, err := clients[i].QueueCluster(ctx)
		check(err)
		if !announced.Valid() || !announced.SealKey.Equal(pub) {
			t.Fatal("cluster pin")
		}
		_, err = clients[i].Checkin(ctx, contract.Checkin{Machine: "worker"})
		var refusal *contract.APIError
		if !errors.As(err, &refusal) || refusal.Code != contract.CodeClusterRequired {
			t.Fatalf("legacy round: %v", err)
		}
		inv := contract.Inventory{Kind: contract.MachineKind{OS: "linux", Arch: "amd64", Platforms: []string{"cpu"}}, LogicalCPUs: 8, RAMBytes: 32 << 30, Fingerprint: "fp", Sandbox: []string{"bwrap"}}
		c := contract.Checkin{Machine: "worker", Session: "first", Ledger: "ledger", LedgerComplete: true, Round: uint64(i + 1),
			Inventory: &inv, Sample: contract.Sample{At: time.Now(), FreeCPUs: 8,
				Pools: []contract.Pool{{Name: "ram", CapacityBytes: inv.RAMBytes, FreeBytes: 30 << 30}}}}
		reply, err := clients[i].Checkin(ctx, c)
		check(err)
		if reply.Binding == nil || reply.Binding.Round != c.Round || reply.Binding.Cluster != announced.Cluster {
			t.Fatalf("wrong check-in binding %+v", reply.Binding)
		}
	}

	// Approve through the public endpoint. Replace and reopen each actual
	// voter on the same storage and sockets, with the leader last.
	artifact := []byte("signed queue binary")
	if workers != nil {
		workers.start(ctx, front.URL)
		artifact, err = os.ReadFile(workers.next)
		check(err)
	}
	publisher := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.Write(artifact) }))
	defer publisher.Close()
	manifest := install.Manifest{Version: release, WorkerProtocol: contract.WorkerProtocol}
	for _, target := range install.Targets {
		manifest.Artifacts = append(manifest.Artifacts, install.Artifact{OS: target.OS, Arch: target.Arch,
			File: "myce-" + target.OS + "-" + target.Arch, Size: int64(len(artifact)), SHA256: fmt.Sprintf("%x", sha256.Sum256(artifact))})
	}
	signManifest := func(manifest install.Manifest) []byte {
		raw, err := json.Marshal(manifest)
		check(err)
		signed, err := json.Marshal(install.Signed{Manifest: raw, Signature: ed25519.Sign(signer, raw)})
		check(err)
		return signed
	}
	approval := install.Approval{Origin: publisher.URL, Key: pub, Signed: signManifest(manifest), Provision: true,
		CACert: string(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: publisher.Certificate().Raw}))}
	leader := int(nodes[0].routes.member.Leader()) - 1
	retrySpec := contract.Spec{Name: "submission retry", Project: "fixture", SubmissionKey: "release-retry",
		AllowedMachines: []string{"worker"}, Isolation: "sandboxed",
		Needs: contract.ResourceNeeds{Platform: contract.Platform{Required: []string{"cpu"}}, HostMemoryGB: 0.125},
		Run:   contract.RunSpec{Command: []string{"true"}}}
	beforeRestart, err := clients[leader].Submit(ctx, retrySpec, "")
	check(err)
	// Exercise the same guarded CLI used by the deploy driver against the
	// existing API, both before and after the signed return to one writer.
	const nextRelease = "v7.3.0"
	manifest.Version = nextRelease
	der, err := x509.MarshalPKIXPublicKey(pub)
	check(err)
	dir := t.TempDir()
	releaseFile, keyFile := filepath.Join(dir, "release.json"), filepath.Join(dir, "public.pem")
	check(os.WriteFile(releaseFile, signManifest(manifest), 0600))
	check(os.WriteFile(keyFile, pem.EncodeToMemory(&pem.Block{Type: "PUBLIC KEY", Bytes: der}), 0600))
	t.Setenv(contract.EnvJoin, "")
	guardedApproval := func(queue string) (int, string) {
		var stderr bytes.Buffer
		code := install.Main([]string{"release", "approve", "--standalone-only",
			"--release-manifest", releaseFile, "--release-key", keyFile, "--release-url", publisher.URL,
			"--queue", queue, "--token", "test"}, io.Discard, &stderr)
		return code, stderr.String()
	}
	if code, stderr := guardedApproval(clients[leader].Queue()); code == 0 || !strings.Contains(stderr, "mixed-version voter upgrade path") {
		t.Fatalf("guarded approval on three voters: exit %d, %s", code, stderr)
	}

	approved := make(chan error, 1)
	if workers == nil {
		go func(c *client.Client) { approved <- c.Call(ctx, "POST", "/api/fleet/release", approval, nil) }(clients[leader])
	} else {
		workers.approval = approval
		workers.rejectBadSignature(ctx)
		go func() { approved <- workers.approveWithoutReply(ctx) }()
	}
	for position := 0; position < 3; position++ {
		select {
		case i := <-restarts:
			if (position == 2) != (i == leader) || versions[i] == release {
				t.Fatal("out of order voter restart", position, i)
			}
			if position == 2 && approved != nil {
				check(<-approved)
			}
			if i == 0 {
				public.Store(nil)
			}
			installed, err := os.ReadFile(filepath.Join(bases[i], "myce"))
			check(err)
			if !bytes.Equal(installed, artifact) {
				t.Fatal("wrong voter artifact")
			}
			shutdown[i]()
			err = <-done[i]
			done[i] = nil
			if err != nil && !errors.Is(err, context.Canceled) {
				t.Fatal(err)
			}
			check(nodes[i].Close())
			nodes[i].data = nil
			if i != leader {
				// A read barrier must succeed with this follower stopped.
				_, err := clients[leader].Status(ctx, "sections=machines")
				check(err)
			}
			versions[i] = release
			start(i)
		case err := <-approved:
			check(err)
			approved = nil
			position--
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
	select {
	case <-nodes[0].routes.member.FirstLeader():
	case <-nodes[1].routes.member.FirstLeader():
	case <-nodes[2].routes.member.FirstLeader():
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	var successor *QueueNode
	for i, node := range nodes {
		if node.routes.member.LeaderTerm() != 0 {
			restart, err := node.routes.release.Converge(ctx, node.Queue)
			// The voter that restarted last may still be rejoining.
			for err != nil && ctx.Err() == nil {
				time.Sleep(50 * time.Millisecond)
				restart, err = node.routes.release.Converge(ctx, node.Queue)
			}
			check(err)
			if restart {
				t.Fatal("extra restart")
			}
			retry, err := clients[i].Submit(ctx, retrySpec, "")
			check(err)
			if retry.ID != beforeRestart.ID {
				t.Fatalf("submission retry across leader restart returned %q, want %q", retry.ID, beforeRestart.ID)
			}
			_, err = clients[i].Cancel(ctx, retry.ID)
			check(err)
			successor = node
			value, err := node.Queue.Setting(ctx, contract.SettingRelease)
			check(err)
			var held install.Release
			check(json.Unmarshal(value, &held))
			if len(held.Targets) != len(install.Targets) {
				t.Fatal("worker targets missing")
			}
			break
		}
	}
	if successor == nil {
		t.Fatal("no elected leader")
	}
	if workers != nil {
		workers.finish(ctx, release)
	}
	// Join request handlers and background services while Raft can still
	// commit resolutions for proposals whose callers were canceled.
	front.Close()
	for _, server := range servers {
		server.Close()
	}
	stopServices()
	member := successor.routes.member
	root, err := member.Barrier(ctx, member.LeaderTerm())
	check(err)
	var dirs []string
	for _, node := range nodes {
		check(node.data.AwaitIndex(ctx, root.Index))
		dirs = append(dirs, filepath.Join(filepath.Dir(node.cfg.DB), "member"))
	}
	for _, node := range nodes {
		check(node.Close())
		node.data = nil
	}
	var stage, vote bytes.Buffer
	check(ReturnQueue(t.Context(), dirs[0], "stage", nil, &stage))
	check(ReturnQueue(t.Context(), dirs[1], "vote", &stage, &vote))
	if reopened, err := NewQueue(nodes[1].cfg); err == nil {
		reopened.Close()
		t.Fatal("retired voter reopened")
	}
	check(ReturnQueue(t.Context(), dirs[0], "commit", &vote, io.Discard))
	// Complete the signed retirement and bind this physical writer.
	initial, err := NewQueue(nodes[0].cfg)
	check(err)
	check(initial.Close())
	// Offline approval uses the key held by the retired writer and can be retried.
	const offline = "v7.2.1"
	manifest.Version = offline
	upgrade := func() error {
		raw, err := json.Marshal(map[string]any{"previous": release, "origin": publisher.URL + "/" + offline, "signed": signManifest(manifest)})
		check(err)
		return UpgradeQueue(t.Context(), dirs[0], offline, bytes.NewReader(raw))
	}
	if err := upgrade(); err == nil || !strings.Contains(err.Error(), "differs from signed release") {
		t.Fatalf("wrong upgrade executable: %v", err)
	}
	execPath, err := os.Executable()
	check(err)
	binary, err := os.ReadFile(execPath)
	check(err)
	digest := fmt.Sprintf("%x", sha256.Sum256(binary))
	for i := range manifest.Artifacts {
		manifest.Artifacts[i].SHA256 = digest
		manifest.Artifacts[i].Size = int64(len(binary))
	}
	check(upgrade())
	check(upgrade())
	returned, err := NewQueue(nodes[0].cfg)
	check(err)
	t.Cleanup(func() {
		if returned.data != nil {
			check(returned.Close())
		}
	})
	offlineSetting, err := returned.Queue.Setting(t.Context(), contract.SettingRelease)
	check(err)
	var staged install.Release
	check(json.Unmarshal(offlineSetting, &staged))
	if staged.Manifest.Version != offline || len(staged.Targets) != 0 {
		t.Fatal("offline approval must withhold worker targets until startup")
	}
	opts := returned.cfg.API
	_, opts.Fleet = install.Handlers(returned.Queue, "", "test", nil)
	single := httptest.NewServer(returned.HandlerWith(opts))
	defer single.Close()
	before := returned.data.Current()
	if code, stderr := guardedApproval(single.URL); code != 0 {
		t.Fatalf("guarded approval after signed return: exit %d, %s", code, stderr)
	}
	if after := returned.data.Current(); after.Index != before.Index+1 {
		t.Fatalf("approval should be the only write, advanced by %d positions", after.Index-before.Index)
	}
	approvedRelease, err := returned.Queue.Setting(t.Context(), contract.SettingRelease)
	check(err)
	var held install.Release
	check(json.Unmarshal(approvedRelease, &held))
	if held.Manifest.Version != nextRelease {
		t.Fatalf("returned writer approved %q, expected %q", held.Manifest.Version, nextRelease)
	}
	report := contract.Checkin{Machine: "worker", Session: "first", Ledger: "ledger", LedgerComplete: true, Round: 4}
	first, err := returned.Queue.Checkin(t.Context(), report)
	check(err)
	if first.Seal == nil || !first.Seal.Valid(pub, returned.cluster.Cluster, 1) {
		t.Fatal("terminal seal missing")
	}
	report.TerminalGeneration = first.Seal.Generation
	reply, err := returned.Queue.Checkin(t.Context(), report)
	check(err)
	if reply.Binding == nil || reply.Binding.Round != 4 || reply.Binding.Generation != first.Seal.Generation {
		t.Fatal("failed to advance returned queue")
	}
	check(returned.Close())
	returned.data = nil
	restarted, err := NewQueue(nodes[0].cfg)
	check(err)
	defer restarted.Close()
	value, err := restarted.Queue.Setting(t.Context(), "during-copy")
	check(err)
	if string(value) != "true" {
		t.Fatalf("lost the write after the initial copy: %q", value)
	}
	repeated, err := restarted.Queue.Checkin(t.Context(), report)
	check(err)
	if repeated.Binding == nil || repeated.Binding.Generation != first.Seal.Generation || repeated.Binding.Round != report.Round {
		t.Fatal("lost terminal generation on restart")
	}
}

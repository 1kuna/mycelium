//go:build darwin || linux

package dev

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"mycelium/v7/api"
	"mycelium/v7/client"
	"mycelium/v7/contract"
	"mycelium/v7/internal/memberfs"
	"mycelium/v7/internal/membertest"
	"mycelium/v7/internal/paged"
	"mycelium/v7/shared"
	"mycelium/v7/store"
)

func TestInstalledQueueMembers(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
	defer cancel()
	check := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	clock := contract.SystemClock{}
	source, err := store.Open(filepath.Join(t.TempDir(), "queue.db"), clock)
	check(err)
	defer source.Close()
	journal, err := source.StartJournal()
	check(err)
	defer journal.Close()
	cluster := [16]byte{2}
	pub, signer, err := ed25519.GenerateKey(rand.Reader)
	check(err)
	var certs [3]tls.Certificate
	var addresses [3][3]string
	var listeners []net.Listener
	for i := range certs {
		certs[i] = membertest.Identity(t, shared.PeerName(cluster, uint64(i+1)), uint64(i+1))
		for j := range certs {
			l, err := net.Listen("tcp", "127.0.0.1:0")
			check(err)
			listeners = append(listeners, l)
			addresses[i][j] = l.Addr().String()
		}
	}
	for _, l := range listeners {
		check(l.Close())
	}
	var nodes [3]*QueueNode
	var clients [3]*client.Client
	var done []chan error
	for i, cert := range certs {
		base := t.TempDir()
		dir := filepath.Join(base, "member")
		check(os.Mkdir(dir, 0700))
		write := func(name string, data []byte) { t.Helper(); check(os.WriteFile(filepath.Join(dir, name), data, 0600)) }
		paths := memberfs.Paths{Queue: filepath.Join(dir, "queue.db"), Log: filepath.Join(dir, "raft.db")}
		_, err := journal.BackupSeed(ctx, paths)
		check(err)
		seed, err := store.OpenSeed(paths.Queue)
		check(err)
		config := memberConfig{SealKey: pub, StoreMember: 1, APIListen: addresses[i][i], BulkBytesPerSecond: 64 << 20, Limits: paged.Limits{DiskBytes: 512 << 20, SnapshotBytes: 128 << 20, PinnedBytes: 128 << 20, Lifetime: time.Minute}}
		check(os.Mkdir(filepath.Join(dir, "projection"), 0700))
		data, err := paged.Open(filepath.Join(dir, "projection"), cluster, config.Limits)
		check(err)
		check(seed.ConvertSeed(ctx, data))
		check(seed.Close())
		config.Seed = data.Current()
		enrollment := shared.Enrollment{Paths: paths, Data: data, Voters: [3]uint64{1, 2, 3}}
		if i == 0 {
			check(enrollment.Seal(ctx, journal, strings.NewReader("inventory")))
		}
		config.Identity, err = enrollment.Provision(ctx, journal, uint64(i+1), strings.NewReader("inventory"))
		check(err)
		check(data.Close())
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
		raw, err := json.Marshal(config)
		check(err)
		write("member.json", raw)
		if i == 0 {
			write("return.key", signer.Seed())
		}
		node, err := NewQueue(QueueConfig{DB: filepath.Join(base, "queue.db"), Clock: clock, API: api.Options{Token: "test"}})
		check(err)
		nodes[i] = node
		t.Cleanup(func() {
			if node.data == nil {
				return
			}
			if err := node.Close(); err != nil {
				t.Error(err)
			}
		})
		server := httptest.NewServer(node.Handler)
		t.Cleanup(server.Close)
		clients[i], err = client.New(client.Config{Queue: server.URL, Token: "test"})
		check(err)
		result := make(chan error, 1)
		done = append(done, result)
		go func() { result <- node.Run(ctx) }()
	}
	stopServices := func() {
		cancel()
		for _, result := range done {
			if err := <-result; err != nil && !errors.Is(err, context.Canceled) {
				t.Error(err)
			}
		}
		done = nil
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

	stopServices()
	var at uint64
	for _, node := range nodes {
		at = max(at, node.data.Current().Index)
	}
	var dirs []string
	for _, node := range nodes {
		check(node.data.AwaitIndex(t.Context(), at))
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
	returned, err := NewQueue(nodes[0].cfg)
	check(err)
	defer returned.Close()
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
}

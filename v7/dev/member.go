package dev

import (
	"context"
	"crypto/ed25519"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"mycelium/v7/api"
	"mycelium/v7/contract"
	"mycelium/v7/core"
	"mycelium/v7/install"
	"mycelium/v7/internal/paged"
	"mycelium/v7/shared"
	"mycelium/v7/store"
)

// The identity and genesis root are emitted by enrollment. Peer certificates
// are public pins. Only the local member has its private key.
type memberConfig struct {
	APIListen          string
	StoreMember        uint64
	SealKey            ed25519.PublicKey
	Identity           store.ReplicaID
	Seed               paged.Root
	Limits             paged.Limits
	Peers              []memberAddress
	BulkBytesPerSecond int64
}

type returnRecord struct {
	Root paged.Root
	Seal contract.TerminalSeal
}

func (r returnRecord) valid(file memberConfig) bool {
	return file.StoreMember == file.Identity.Member && r.Seal.Generation == file.Identity.Generation &&
		r.Seal.Valid(file.SealKey, file.Identity.Cluster, 1) && r.Seal.Root == r.Root.Digest &&
		r.Seal.Index == r.Root.Index && r.Seal.Term == r.Root.Term && r.Seal.Sequence == r.Root.Sequence &&
		r.Root.Cluster == file.Seed.Cluster && r.Root.FollowsWriterSeal(r.Root)
}

type memberAddress struct {
	Member                      uint64
	Listen, Address, APIAddress string
}

func (n *QueueNode) Replicated() bool { return n.routes != nil }

// SharesFiles reports that other machines run members of this queue. A
// worker on one of them shares its file with a member that never answers it.
func (n *QueueNode) SharesFiles() bool { return n.routes != nil && len(n.routes.peers) > 0 }

// RemoteMember serves only the authenticated member transport. The
// joining identity and the public file endpoints stay on the store owner.
func (n *QueueNode) RemoteMember() bool {
	return n.routes != nil && n.routes.remoteStore()
}

func (n *QueueNode) openAuthority(ctx context.Context, config core.Config) (Authority, error) {
	dir := filepath.Join(filepath.Dir(config.DB), "member")
	if _, err := os.Stat(dir); errors.Is(err, os.ErrNotExist) {
		q, err := core.Open(config)
		if err != nil {
			return nil, err
		}
		base := filepath.Dir(config.DB)
		n.backup = &queueBackup{backupSource: plainBackup{q, filepath.Join(base, "queue-backup.staging"), config.Clock}, clock: config.Clock, dir: base}
		return q, nil
	} else if err != nil {
		return nil, err
	}
	raw, err := os.ReadFile(filepath.Join(dir, "member.json"))
	if err != nil {
		return nil, err
	}
	var file memberConfig
	if err := json.Unmarshal(raw, &file); err != nil {
		return nil, err
	}
	if _, err := os.Stat(filepath.Join(filepath.Dir(dir), moveEnded)); err == nil {
		if err := checkNotMoved(dir); err != nil {
			return nil, err
		}
	}
	n.cluster = &contract.QueueCluster{Cluster: file.Identity.Cluster, SealKey: file.SealKey}
	if !n.cluster.Valid() {
		return nil, shared.ErrInvalidBootstrap
	}
	if raw, err := os.ReadFile(filepath.Join(dir, "retired.json")); err == nil {
		var record returnRecord
		if err := json.Unmarshal(raw, &record); err != nil {
			return nil, err
		}
		if file.StoreMember != file.Identity.Member || record.Seal.Generation != file.Identity.Generation {
			return nil, shared.ErrUnavailable
		}
		projection := filepath.Join(dir, "projection")
		if !record.valid(file) {
			return nil, shared.ErrInvalidBootstrap
		}
		// The signed receipt fences replicated startup before changing the
		// local role. Resume here if power failed between those two commits.
		if data, err := paged.Open(projection, file.Seed.Cluster, file.Limits); err == nil {
			err = shared.CheckStopped(filepath.Join(dir, "raft.db"), file.Identity, record.Root)
			if err == nil {
				err = data.RetireWriter(ctx, record.Root)
			}
			if err = errors.Join(err, data.Close()); err != nil {
				return nil, err
			}
		} else if !errors.Is(err, paged.ErrBase) {
			return nil, err
		}
		m, data, err := core.OpenReturnedMember(ctx, file.Identity, record.Root, record.Seal, *n.cluster, projection, dir, file.Limits, config, api.Alerts, install.OrderedSetting)
		if err != nil {
			if next, _ := paged.WriterEnded(projection); next != "" {
				return nil, fmt.Errorf("this queue ended and moves to queue %s: finish with myce queue move --apply %s", next, config.DB)
			}
			return nil, err
		}
		n.data = data
		n.backup = &queueBackup{backupSource: pagedBackup{data, record.Root, config.Clock}, clock: config.Clock, dir: filepath.Dir(config.DB)}
		return m, nil
	} else if !errors.Is(err, os.ErrNotExist) {
		return nil, err
	}
	cert, err := tls.LoadX509KeyPair(filepath.Join(dir, "member.crt"), filepath.Join(dir, "member.key"))
	if err != nil {
		return nil, err
	}
	c := shared.MemberConfig{
		ReplicaID: file.Identity, Seed: file.Seed, Log: filepath.Join(dir, "raft.db"),
		Clock: config.Clock, Identity: cert, Tick: 100 * time.Millisecond,
		LocalTimeout: 3 * time.Second, CommitTimeout: 5 * time.Second,
		ReplayFixed: time.Second, ReplayStep: time.Millisecond,
		BulkBytesPerSecond: file.BulkBytesPerSecond, SnapshotBytes: file.Limits.SnapshotBytes,
	}
	for _, p := range file.Peers {
		raw, err := os.ReadFile(filepath.Join(dir, fmt.Sprintf("peer-%d.der", p.Member)))
		if err != nil {
			return nil, err
		}
		pin, err := x509.ParseCertificate(raw)
		if err != nil {
			return nil, err
		}
		c.Peers = append(c.Peers, shared.Peer{Member: p.Member, Certificate: pin, Listen: p.Listen, Address: p.Address})
	}
	routes, err := newMemberRoutes(file, c)
	if err != nil {
		return nil, err
	}
	n.routes = routes
	if routes.remoteStore() {
		config.Blobs = remoteBlobs{Blobs: config.Blobs, routes: routes}
		config.CheckInputs = routes.checkInputs
	}
	data, err := paged.Open(filepath.Join(dir, "projection"), file.Seed.Cluster, file.Limits)
	if err != nil {
		return nil, err
	}
	// A concurrent retirement may have published while we opened the projection.
	if _, err := os.Lstat(filepath.Join(dir, "retired.json")); !errors.Is(err, os.ErrNotExist) {
		return nil, errors.Join(shared.ErrUnavailable, err, data.Close())
	}
	m, err := core.OpenMember(ctx, c, data, dir, config, api.Alerts, install.OrderedSetting)
	if err != nil {
		return nil, errors.Join(err, data.Close())
	}
	routes.member = m
	n.data = data
	return m, nil
}

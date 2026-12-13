package dev

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"

	"mycelium/v7/contract"
	"mycelium/v7/internal/paged"
	"mycelium/v7/localfs"
	"mycelium/v7/shared"
	"mycelium/v7/store"
)

type retirement struct {
	Member    uint64
	Root      paged.Root
	Signature []byte
}

func saveDecision(path string, value any) error {
	data, err := json.Marshal(value)
	if err != nil {
		return err
	}
	if old, err := os.ReadFile(path); err == nil {
		if !bytes.Equal(old, data) {
			return shared.ErrInvalidBootstrap
		}
		return localfs.SyncParent(path)
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	f, err := os.CreateTemp(filepath.Dir(path), ".decision-")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	_, err = f.Write(data)
	if err = errors.Join(err, f.Sync(), f.Close()); err != nil {
		return err
	}
	if err = os.Link(f.Name(), path); err != nil {
		return err
	}
	return localfs.SyncParent(path)
}

// ReturnQueue runs with the service stopped. A vote is durable before the
// signed receipt leaves the member. The storage member signs a terminal
// generation only with a matching peer vote and its own permanent fence.
func ReturnQueue(ctx context.Context, dir, phase string, in io.Reader, out io.Writer) error {
	raw, err := os.ReadFile(filepath.Join(dir, "member.json"))
	if err != nil {
		return err
	}
	var c memberConfig
	if err := json.Unmarshal(raw, &c); err != nil {
		return err
	}
	data, err := paged.Open(filepath.Join(dir, "projection"), c.Seed.Cluster, c.Limits)
	if err != nil {
		return err
	}
	defer data.Close()
	root := data.Current()
	if err := shared.CheckStopped(filepath.Join(dir, "raft.db"), c.Identity, root); err != nil {
		return err
	}
	target := filepath.Join(dir, "returned")
	id := c.Identity.Member
	g := contract.TerminalGeneration{Cluster: c.Identity.Cluster, Term: root.Term, Index: root.Index, Root: root.Digest, Sequence: root.Sequence, Generation: c.Identity.Generation}
	switch phase {
	case "stage":
		if id != c.StoreMember {
			return shared.ErrInvalidBootstrap
		}
		if err := os.MkdirAll(target, 0700); err != nil {
			return err
		}
		if err := store.ExportStandalone(ctx, data, target, c.Limits, root, paged.Format); err != nil {
			return err
		}
		return json.NewEncoder(out).Encode(g)
	case "vote":
		if id == c.StoreMember {
			return shared.ErrInvalidBootstrap
		}
		var requested contract.TerminalGeneration
		if err := json.NewDecoder(in).Decode(&requested); err != nil {
			return err
		}
		g.Generation = requested.Generation
		if requested != g || g.Generation == "" {
			return shared.ErrInvalidBootstrap
		}
		cert, err := tls.LoadX509KeyPair(filepath.Join(dir, "member.crt"), filepath.Join(dir, "member.key"))
		if err != nil {
			return err
		}
		key, ok := cert.PrivateKey.(ed25519.PrivateKey)
		if !ok {
			return shared.ErrInvalidBootstrap
		}
		vote := retirement{id, root, ed25519.Sign(key, g.SigningBytes())}
		if err := saveDecision(filepath.Join(dir, "retired.json"), vote); err != nil {
			return err
		}
		return json.NewEncoder(out).Encode(vote)
	case "commit":
		if id != c.StoreMember {
			return shared.ErrInvalidBootstrap
		}
		var vote retirement
		if err := json.NewDecoder(in).Decode(&vote); err != nil {
			return err
		}
		if vote.Member == id || vote.Root != root {
			return shared.ErrInvalidBootstrap
		}
		var verified bool
		for _, peer := range c.Peers {
			if vote.Member != peer.Member {
				continue
			}
			der, err := os.ReadFile(filepath.Join(dir, fmt.Sprintf("peer-%d.der", peer.Member)))
			if err != nil {
				return err
			}
			cert, err := x509.ParseCertificate(der)
			if err != nil {
				return err
			}
			pub, ok := cert.PublicKey.(ed25519.PublicKey)
			verified = ok && ed25519.Verify(pub, g.SigningBytes(), vote.Signature)
		}
		if !verified {
			return shared.ErrInvalidBootstrap
		}
		candidate, err := paged.OpenWriter(target, c.Limits, root)
		if err != nil {
			return err
		}
		defer candidate.Close()
		if candidate.Current() != root {
			return paged.ErrBase
		}
		if err := candidate.PrepareIndex(ctx); err != nil {
			return err
		}
		key, err := os.ReadFile(filepath.Join(dir, "return.key"))
		if err != nil {
			return err
		}
		if len(key) != ed25519.SeedSize {
			return shared.ErrInvalidBootstrap
		}
		signer := ed25519.NewKeyFromSeed(key)
		if !signer.Public().(ed25519.PublicKey).Equal(c.SealKey) {
			return shared.ErrInvalidBootstrap
		}
		seal := contract.TerminalSeal{TerminalGeneration: g, Signature: ed25519.Sign(signer, g.SigningBytes())}
		return saveDecision(filepath.Join(dir, "retired.json"), returnRecord{Root: root, Seal: seal})
	default:
		return errors.New("expected stage, vote or commit")
	}
}

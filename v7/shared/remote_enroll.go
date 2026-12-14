package shared

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"encoding/json"
	"io"
	"os"

	"mycelium/v7/internal/memberfs"
	"mycelium/v7/internal/paged"
	"mycelium/v7/store"
)

// The operator connects the two ends over an authenticated, private
// duplex stream. Only the destination opens its log. A recorded exchange
// cannot publish a second copy because each staged log has a fresh nonce.
type stagedMember struct {
	Identity store.ReplicaID
	Seed     paged.Root
	Voters   [3]uint64
}

func (s stagedMember) receipt(nonce [32]byte) []byte {
	b, _ := json.Marshal(s)
	return append(append([]byte("mycelium/enrollment/v1"), nonce[:]...), b...)
}

func (e Enrollment) ProvisionRemote(ctx context.Context, j *store.Journal, member uint64, inventory io.Reader, signer ed25519.PrivateKey, in io.Reader, out io.Writer) (store.ReplicaID, error) {
	m, _, err := e.manifest(member, inventory)
	if err != nil {
		return store.ReplicaID{}, err
	}
	if member == 0 || len(signer) != ed25519.PrivateKeySize {
		return store.ReplicaID{}, ErrInvalidBootstrap
	}
	offer := stagedMember{Seed: e.Data.Current(), Voters: e.Voters}
	return j.ProvisionProjection(ctx, e.Paths, member, m, e.Data, func(_ *os.Root, id store.ReplicaID, bind func() error) error {
		offer.Identity = id
		enc := json.NewEncoder(out)
		dec := json.NewDecoder(io.LimitReader(in, 4096))
		if err := enc.Encode(offer); err != nil {
			return err
		}
		var nonce [32]byte
		if err := dec.Decode(&nonce); err != nil {
			return err
		}
		if nonce == [32]byte{} || e.Data.Current() != offer.Seed {
			return ErrInvalidBootstrap
		}
		if err := bind(); err != nil {
			return err
		}
		if err := enc.Encode(ed25519.Sign(signer, offer.receipt(nonce))); err != nil {
			return err
		}
		var installed store.ReplicaID
		if err := dec.Decode(&installed); err != nil {
			return err
		}
		if installed != id {
			return ErrInvalidBootstrap
		}
		return nil
	})
}

func (e Enrollment) AcceptRemote(ctx context.Context, member uint64, key ed25519.PublicKey, in io.Reader, out io.Writer) (store.ReplicaID, error) {
	var offer stagedMember
	enc := json.NewEncoder(out)
	dec := json.NewDecoder(io.LimitReader(in, 8192))
	if err := dec.Decode(&offer); err != nil {
		return store.ReplicaID{}, err
	}
	id := offer.Identity
	m, conf, err := e.manifest(member, nil)
	if err != nil {
		return store.ReplicaID{}, err
	}
	if len(key) != ed25519.PublicKeySize || !id.Valid() || id.Member != member || id.Cluster != m.Cluster || id.SealedSeq != offer.Seed.Sequence || offer.Voters != e.Voters {
		return store.ReplicaID{}, ErrInvalidBootstrap
	}
	root, err := memberfs.OpenLog(e.Paths.Log)
	if err != nil {
		return store.ReplicaID{}, err
	}
	defer root.Close()
	err = e.Data.Freeze(ctx, func(v *paged.View, check func() error) error {
		if v.Root() != offer.Seed {
			return ErrInvalidBootstrap
		}
		if err := v.Verify(); err != nil {
			return err
		}
		return publishLog(e.Paths, conf)(root, id, func() error {
			var nonce [32]byte
			var reply []byte
			rand.Read(nonce[:])
			if err := enc.Encode(nonce); err != nil {
				return err
			}
			if err := dec.Decode(&reply); err != nil {
				return err
			}
			if !ed25519.Verify(key, offer.receipt(nonce), reply) {
				return ErrInvalidBootstrap
			}
			return check()
		})
	})
	if err != nil {
		return store.ReplicaID{}, err
	}
	return id, enc.Encode(id)
}

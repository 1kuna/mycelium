package store

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"io"
	"os"

	"mycelium/v7/internal/memberfs"
	"mycelium/v7/internal/paged"
)

// Seal and ProvisionReplica consume the inventory inside their own
// sequence checks. Revalidate the frozen projection at that exact point.
type projectionInventory struct {
	data  *bytes.Reader
	check func() error
}

func (r projectionInventory) Read(p []byte) (int, error) {
	if err := r.check(); err != nil {
		return 0, err
	}
	return r.data.Read(p)
}

func (j *Journal) projectionManifest(ctx context.Context, paths memberfs.Paths, m Manifest, v *paged.View, check func() error) (Manifest, error) {
	seed, err := OpenSeed(paths.Queue)
	if err != nil {
		return Manifest{}, err
	}
	defer seed.Close()
	pin, want, err := inspectSeed(ctx, seed.r)
	if err != nil {
		return Manifest{}, err
	}
	if seed.Seq() != v.Root().Sequence {
		return Manifest{}, ErrManifest
	}
	// Confirm the original seed against the authoritative source before
	// comparing the independent projection, including all row IDs.
	if err := j.db.Read(func(t *Tx) error {
		var live bool
		if err := t.tx.QueryRowContext(ctx, "SELECT EXISTS(SELECT 1 FROM migration_pins WHERE id=? AND id<>'')", pin).Scan(&live); err != nil {
			return err
		}
		if !live {
			return publicationExpired()
		}
		source, err := queueDigest(ctx, t.tx)
		if err != nil {
			return err
		}
		if source != want {
			return ErrManifest
		}
		return nil
	}); err != nil {
		return Manifest{}, err
	}
	if err := v.Verify(); err != nil {
		return Manifest{}, err
	}
	if first, err := v.Next(paged.Key{}); err != nil || first.Space != paged.Column {
		return Manifest{}, errors.Join(ErrManifest, err)
	}
	got, err := PagedDigest(v)
	if err != nil || got != want.ordered {
		return Manifest{}, errors.Join(ErrManifest, err)
	}
	fingerprint, err := m.fingerprint()
	if err != nil {
		return Manifest{}, err
	}
	root := v.Root()
	h := sha256.New()
	io.WriteString(h, "mycelium/paged-seal/v1")
	h.Write(fingerprint[:])
	h.Write(got[:])
	h.Write(root.Cluster[:])
	binary.Write(h, binary.BigEndian, root.Version)
	binary.Write(h, binary.BigEndian, root.Sequence)
	h.Write(root.Digest[:])
	m.Inventory = projectionInventory{data: bytes.NewReader(h.Sum(nil)), check: func() error {
		if j.db.Seq() != root.Sequence {
			return ErrManifest
		}
		return check()
	}}
	return m, nil
}

// SealProjection and ProvisionProjection retain the same source ledger,
// issuance, directory checks and non-reusable pin as legacy provisioning.
func (j *Journal) SealProjection(ctx context.Context, paths memberfs.Paths, m Manifest, p *paged.Store) error {
	return p.Freeze(ctx, func(v *paged.View, check func() error) error {
		bound, err := j.projectionManifest(ctx, paths, m, v, check)
		if err != nil {
			return err
		}
		return j.Seal(bound)
	})
}

func (j *Journal) ProvisionProjection(ctx context.Context, paths memberfs.Paths, member uint64, m Manifest, p *paged.Store, publish PublishLog) (ReplicaID, error) {
	if publish == nil {
		return ReplicaID{}, ErrManifest
	}
	var id ReplicaID
	err := p.Freeze(ctx, func(v *paged.View, check func() error) error {
		bound, err := j.projectionManifest(ctx, paths, m, v, check)
		if err != nil {
			return err
		}
		id, err = j.ProvisionReplica(paths, member, bound, func(root *os.Root, id ReplicaID, bind func() error) error {
			return publish(root, id, func() error {
				if err := check(); err != nil {
					return err
				}
				return bind()
			})
		})
		return err
	})
	return id, err
}

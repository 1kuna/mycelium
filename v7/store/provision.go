package store

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"database/sql"
	"encoding/binary"
	"errors"
	"fmt"
	"io"

	"mycelium/v7/contract"
	"mycelium/v7/internal/memberfs"
)

var (
	ErrManifest    = errors.New("store: bootstrap manifest mismatch")
	ErrMemberSpent = errors.New("store: member identity already spent")
)

// Manifest describes one independent observation of the private inventory
// and initial membership. The source and each candidate supply their own
// streams. Inventory contains the canonical, nonempty inventory bytes.
type Manifest struct {
	Cluster    string
	Membership []byte
	Inventory  io.Reader
}

func (m Manifest) fingerprint() ([32]byte, error) {
	if m.Cluster == "" || len(m.Cluster) > MaxIdentityBytes || len(m.Membership) == 0 || m.Inventory == nil {
		return [32]byte{}, ErrManifest
	}
	inventory := sha256.New()
	n, err := io.Copy(inventory, m.Inventory)
	if err != nil || n == 0 {
		return [32]byte{}, errors.Join(ErrManifest, err)
	}
	// Fixed-width fields keep the digest unambiguous across encodings.
	cluster := sha256.Sum256([]byte(m.Cluster))
	membership := sha256.Sum256(m.Membership)
	h := sha256.New()
	h.Write([]byte("mycelium/bootstrap/v1"))
	h.Write(cluster[:])
	h.Write(membership[:])
	h.Write(inventory.Sum(nil))
	return [32]byte(h.Sum(nil)), nil
}

func manifestDigest(fingerprint [32]byte, seq uint64, queue [32]byte) [32]byte {
	data := binary.BigEndian.AppendUint64(fingerprint[:], seq)
	return sha256.Sum256(append(data, queue[:]...))
}

func provisionHold(err error) error {
	reason := contract.Reason{
		Code: contract.ReasonCustodyUnconfirmed, Owner: contract.OwnerOperator,
		Detail: fmt.Sprintf("Member provisioning stopped: %v", err),
		Clears: "An unused member ID and an independently verified inventory match the source seal.",
		Next:   "Preserve the existing member. Verify the sealed source and inventory, then provision a fresh member ID.",
	}
	return &memberfs.BootstrapHold{Hold: reason.Hold(), Cause: err}
}

// Seal records the source authority's digest once per cluster. A retry may
// confirm the same seal, but neither a handoff nor StopJournal may replace it.
func (j *Journal) Seal(m Manifest) error {
	d := j.db
	d.migration.RLock()
	defer d.migration.RUnlock()
	if d.owner != j {
		return errJournalOwner
	}
	seq := d.Seq()
	fingerprint, err := m.fingerprint()
	if err != nil {
		return provisionHold(err)
	}
	var digest [32]byte
	if err := d.Read(func(t *Tx) error {
		current, err := t.Sequence()
		if err != nil {
			return err
		}
		if current != seq {
			return provisionHold(ErrManifest)
		}
		queue, err := queueDigest(context.Background(), t.tx)
		if err != nil {
			return err
		}
		digest = manifestDigest(fingerprint, seq, queue.ordered)
		return nil
	}); err != nil {
		return err
	}
	return d.updateJournal(func(tx *sql.Tx) error {
		if d.seq != seq {
			return provisionHold(ErrManifest)
		}
		if _, err := tx.Exec("INSERT INTO migration_seals VALUES(?,?,?) ON CONFLICT(cluster) DO NOTHING", m.Cluster, seq, digest[:]); err != nil {
			return err
		}
		var matches bool
		if err := tx.QueryRow("SELECT sealed_seq=? AND manifest=? FROM migration_seals WHERE cluster=?", seq, digest[:], m.Cluster).Scan(&matches); err != nil {
			return err
		}
		if !matches {
			return provisionHold(ErrManifest)
		}
		return nil
	})
}

// ProvisionReplica issues a generation only for a confirmed seed matching
// the independently persisted source seal. The caller supplies no identity
// bytes from either of the member databases.
func (j *Journal) ProvisionReplica(paths memberfs.Paths, member uint64, m Manifest) (ReplicaID, error) {
	fingerprint, err := m.fingerprint()
	if err != nil {
		return ReplicaID{}, provisionHold(err)
	}
	id := ReplicaID{Cluster: m.Cluster, Member: member, Generation: rand.Text()}
	var expected []byte
	err = j.db.r.QueryRow(`SELECT sealed_seq,manifest FROM migration_seals
		WHERE cluster=? AND typeof(manifest)='blob' AND length(manifest)=?`, id.Cluster, sha256.Size).Scan(&id.SealedSeq, &expected)
	if errors.Is(err, sql.ErrNoRows) {
		return ReplicaID{}, provisionHold(ErrManifest)
	}
	if err != nil {
		return ReplicaID{}, err
	}
	id.Manifest = [32]byte(expected)
	digest := func(queue [32]byte) [32]byte {
		return manifestDigest(fingerprint, id.SealedSeq, queue)
	}
	if err := j.bindReplica(paths, id, digest, openSeedAt, (*sql.Tx).Commit); err != nil {
		return ReplicaID{}, err
	}
	return id, nil
}

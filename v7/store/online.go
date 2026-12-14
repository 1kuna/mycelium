package store

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"database/sql"
	"encoding/binary"
	"os"
	"strconv"

	"mycelium/v7/internal/paged"
)

// The initial conversion verified the source and all projected columns.
// Subsequent roots are derived from committed, checksummed changes only.
// Bind the final root to the same source ledger used by offline enrollment.
func onlineDigest(m Manifest, root paged.Root) ([32]byte, error) {
	fingerprint, err := m.fingerprint()
	if err != nil {
		return [32]byte{}, err
	}
	data, err := binary.Append([]byte("mycelium/online/v1"), binary.BigEndian, root)
	if err != nil {
		return [32]byte{}, err
	}
	return manifestDigest(fingerprint, root.Sequence, sha256.Sum256(data)), nil
}

// FinishSeed runs after the follower joins, with the original seed and
// source still open. A racing standalone publication invalidates the seal.
func (j *Journal) FinishSeed(ctx context.Context, seed *DB, data *paged.Store, m Manifest) error {
	if err := j.CatchUp(ctx, seed, data); err != nil {
		return err
	}
	var pin string
	if err := seed.r.QueryRowContext(ctx, "SELECT pin FROM seed_pin WHERE singleton=1").Scan(&pin); err != nil {
		return err
	}
	root := data.Current()
	if err := data.CheckSeed(ctx, root, pin); err != nil {
		return err
	}
	digest, err := onlineDigest(m, root)
	if err != nil {
		return err
	}
	j.db.migration.Lock()
	defer j.db.migration.Unlock()
	if j.db.owner != j {
		return errJournalOwner
	}
	return data.Freeze(ctx, func(v *paged.View, check func() error) error {
		if v.Root() != root {
			return ErrManifest
		}
		return j.db.updateJournal(func(tx *sql.Tx) error {
			if j.db.seq != root.Sequence {
				return ErrManifest
			}
			if err := check(); err != nil {
				return err
			}
			res, err := tx.ExecContext(ctx, `DELETE FROM migration_pins WHERE id=? AND id<>'' AND applied=?
    AND EXISTS(SELECT 1 FROM migration_seeds WHERE id=? AND published=1)
    AND NOT EXISTS(SELECT 1 FROM migration_cleanup WHERE id=?)`, pin, root.Sequence, pin, pin)
			if err != nil {
				return err
			}
			if n, err := res.RowsAffected(); err != nil || n != 1 {
				return publicationExpired()
			}
			_, err = tx.ExecContext(ctx, "INSERT INTO migration_seals VALUES(?,?,?)", m.Cluster, root.Sequence, digest[:])
			return err
		})
	})
}

// IssueSeed spends each vote exactly once. Fence even a previously opened
// standalone connection in the transaction that spends the first vote.
func (j *Journal) IssueSeed(ctx context.Context, member uint64, m Manifest, data *paged.Store, log *os.Root, publish PublishLog) (ReplicaID, error) {
	root := data.Current()
	digest, err := onlineDigest(m, root)
	if err != nil {
		return ReplicaID{}, err
	}
	id := ReplicaID{Cluster: m.Cluster, Member: member, Generation: rand.Text(), Manifest: digest, SealedSeq: root.Sequence}
	if err := id.Validate(); err != nil {
		return ReplicaID{}, err
	}
	j.db.migration.Lock()
	defer j.db.migration.Unlock()
	if j.db.owner != j {
		return ReplicaID{}, errJournalOwner
	}
	err = data.Freeze(ctx, func(v *paged.View, check func() error) error {
		if v.Root() != root {
			return ErrManifest
		}
		return publish(log, id, func() error {
			return j.db.updateJournal(func(tx *sql.Tx) error {
				if err := check(); err != nil {
					return err
				}
				var matches bool
				if err := tx.QueryRowContext(ctx, "SELECT EXISTS(SELECT 1 FROM migration_seals WHERE cluster=? AND sealed_seq=? AND manifest=?)", id.Cluster, id.SealedSeq, digest[:]).Scan(&matches); err != nil {
					return err
				}
				if !matches || j.db.seq != root.Sequence {
					return ErrManifest
				}
				res, err := tx.ExecContext(ctx, "INSERT INTO migration_members VALUES(?,?,?) ON CONFLICT DO NOTHING", id.Cluster, strconv.FormatUint(member, 10), id.Generation)
				if err != nil {
					return err
				}
				if n, err := res.RowsAffected(); err != nil || n != 1 {
					return ErrMemberSpent
				}
				_, err = tx.ExecContext(ctx, `CREATE TRIGGER IF NOT EXISTS queue_handed_off BEFORE INSERT ON meta
     WHEN NEW.key='seq' BEGIN SELECT RAISE(ABORT,'queue handed off'); END;`)
				return err
			})
		})
	})
	return id, err
}

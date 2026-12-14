package store

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"

	"mycelium/v7/contract"
	"mycelium/v7/internal/memberfs"
)

// ReplicaID binds one member to the verified bootstrap manifest. SealedSeq
// is the final standalone sequence, independent of the advancing apply cursor.
type ReplicaID struct {
	Cluster    string
	Member     uint64
	Generation string
	Manifest   [sha256.Size]byte
	SealedSeq  uint64
}

const MaxIdentityBytes = 256

var ErrIdentityLimit = errors.New("store: replica identity exceeds byte limit")

func (id ReplicaID) Validate() error {
	if len(id.Cluster) > MaxIdentityBytes || len(id.Generation) > MaxIdentityBytes {
		return fmt.Errorf("%w: cluster and generation each allow %d bytes", ErrIdentityLimit, MaxIdentityBytes)
	}
	if id.Cluster == "" || id.Generation == "" || id.Member == 0 || id.Manifest == [sha256.Size]byte{} {
		return errors.New("store: missing replica identity")
	}
	return nil
}

func (id ReplicaID) Valid() bool { return id.Validate() == nil }

// Position is local to a queue copy. Barriers advance it without consuming
// a queue sequence. The sequence beside it binds both cursors on recovery.
type Position struct {
	Index, Term uint64
}

var errSeedBound = errors.New("store: seed already bound to a Raft member")

// Keep the seed application ID so standalone startup stays fenced. Check
// the binding inside every unindexed replay too: an already-open seed
// handle must lose write access as soon as provisioning commits.
func checkSeed(q interface{ QueryRow(string, ...any) *sql.Row }) error {
	var bound bool
	if err := q.QueryRow("SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE name='raft_applied')").Scan(&bound); err != nil {
		return err
	}
	if bound {
		var cluster, member string
		if err := q.QueryRow("SELECT cluster,member FROM raft_applied WHERE id=1").Scan(&cluster, &member); err != nil {
			return errors.Join(errSeedBound, err)
		}
		reason := contract.Reason{
			Code: contract.ReasonCustodyUnconfirmed, Owner: contract.OwnerOperator,
			Detail: fmt.Sprintf("This queue is already provisioned for member %s in cluster %q.", member, cluster),
			Clears: "The original queue and log match the assigned member and issued generation.",
			Next:   "Verify the original queue and log against the source issuance record and seal. If both match the assigned member, continue with the next member. Otherwise keep activation closed and recover the original member.",
		}
		return &memberfs.BootstrapHold{Hold: reason.Hold(), Cause: errSeedBound}
	}
	return nil
}

func (j *Journal) bindReplica(paths memberfs.Paths, id ReplicaID, digest func([32]byte) [32]byte,
	openSeed func(*os.Root, string) (*DB, error), publish PublishLog, commit func(*sql.Tx) error) error {
	j.db.migration.Lock()
	defer j.db.migration.Unlock()
	if j.db.owner != j {
		return errJournalOwner
	}
	if err := id.Validate(); err != nil {
		return err
	}
	path, roots, err := openSeedRoots(paths)
	if err != nil {
		return err
	}
	defer roots.Close()
	parent := roots.Queue
	directory, err := seedDirectoryID(parent)
	if err != nil {
		return err
	}
	info, err := parent.Lstat(filepath.Base(path))
	if err != nil {
		return err
	}
	if !info.Mode().IsRegular() {
		return errors.New("store: expected a regular seed file")
	}
	// Verify in the transaction that consumes the seed below.
	d, err := openSeed(parent, filepath.Base(path))
	if err != nil {
		return err
	}
	defer d.Close()
	if d.seq != id.SealedSeq {
		return provisionHold(fmt.Errorf("%w: seed is at the wrong sequence", ErrManifest))
	}
	tx, err := d.w.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err := d.checkBase(tx); err != nil {
		return err
	}
	ctx := context.Background()
	pin, seed, err := verifySeed(ctx, tx)
	if err != nil {
		return err
	}
	if digest(seed.ordered) != id.Manifest {
		return provisionHold(ErrManifest)
	}
	if err := j.db.Read(func(t *Tx) error {
		source, err := queueDigest(ctx, t.tx)
		if err != nil {
			return err
		}
		if source.ordered != seed.ordered {
			return provisionHold(fmt.Errorf("%w: seed differs from sealed source", ErrManifest))
		}
		return nil
	}); err != nil {
		return err
	}
	custody, err := memberfs.Custody(parent, "queue", filepath.Base(path), info)
	if err != nil {
		return err
	}
	if _, err := tx.Exec("DROP TABLE IF EXISTS seed_delta; DROP TABLE seed_pin"); err != nil {
		return err
	}
	if _, err := tx.Exec(`CREATE TABLE raft_applied(
		id INTEGER PRIMARY KEY CHECK(id=1), cluster TEXT NOT NULL, member TEXT NOT NULL,
		generation TEXT NOT NULL, manifest BLOB NOT NULL, sealed_seq INTEGER NOT NULL,
		idx INTEGER NOT NULL, term INTEGER NOT NULL, seq INTEGER NOT NULL, custody TEXT NOT NULL)`); err != nil {
		return err
	}
	if _, err := tx.Exec("INSERT INTO raft_applied VALUES(1,?,?,?,?,?,1,1,?,?)",
		id.Cluster, strconv.FormatUint(id.Member, 10), id.Generation, id.Manifest[:], id.SealedSeq, d.seq, custody); err != nil {
		return err
	}
	// Stage the whole binding before release. Commit the source first so
	// recovery never needs a marker that has already disappeared. A crash
	// between commits leaves an unbound, retired copy requiring a new seed.
	retire := func(source *sql.Tx) error {
		if j.db.seq != id.SealedSeq {
			return provisionHold(fmt.Errorf("%w: source moved past the seed seal", ErrManifest))
		}
		// Recovery can still unlink a pending publication after its pin
		// disappears. Never let it mistake a bound replica for an expired seed.
		var pending bool
		if err := source.QueryRow("SELECT EXISTS(SELECT 1 FROM migration_cleanup WHERE id=? OR path=?)", pin, path).Scan(&pending); err != nil {
			return err
		}
		if pending {
			return provisionHold(errSeedCleanup)
		}
		// Verification can take long enough for either directory to move.
		// Recheck both probed roots and the exact seed before retiring its pin.
		if err := checkSeedDirectory(roots.Log, paths.Log); err != nil {
			return memberfs.StorageHold("log", filepath.Dir(paths.Log), err)
		}
		if paths.Queue != path {
			if err := checkSeedDirectory(parent, paths.Queue); err != nil {
				return memberfs.StorageHold("queue", filepath.Dir(paths.Queue), err)
			}
		}
		if err := checkSeedDirectory(parent, path); err != nil {
			return memberfs.StorageHold("queue", parent.Name(), err)
		}
		current, err := parent.Lstat(filepath.Base(path))
		if err != nil || !os.SameFile(info, current) {
			return memberfs.StorageHold("queue", parent.Name(), errors.Join(errSeedDirectory, err))
		}
		result, err := source.Exec(`DELETE FROM migration_pins WHERE id=? AND id<>''
			AND id IN (SELECT id FROM migration_seeds WHERE path=? AND directory=? AND published=1)`, pin, path, directory)
		if err != nil {
			return err
		}
		n, err := result.RowsAffected()
		if err != nil {
			return err
		}
		if n != 1 {
			return publicationExpired()
		}
		// Spend the member and generation with the pin, before the seed
		// commit. Even a crash between databases cannot recycle a vote.
		claim, err := source.Exec(`INSERT INTO migration_members(cluster,member,generation)
			VALUES(?,?,?) ON CONFLICT DO NOTHING`, id.Cluster, strconv.FormatUint(id.Member, 10), id.Generation)
		if err != nil {
			return err
		}
		if n, err := claim.RowsAffected(); err != nil {
			return err
		} else if n != 1 {
			return provisionHold(ErrMemberSpent)
		}
		return j.db.trimJournal(source)
	}
	spent := false
	err = publish(roots.Log, id, func() error {
		if err := j.db.updateJournal(retire); err != nil {
			return err
		}
		spent = true
		return commit(tx)
	})
	if spent && err != nil {
		return provisionHold(errors.Join(ErrMemberSpent, err))
	}
	// An occupied log may belong to a member already issued by this source.
	// Consult the ledger before advising a retry with the same ID.
	if errors.Is(err, os.ErrExist) {
		var issued bool
		if lookupErr := j.db.r.QueryRow("SELECT EXISTS(SELECT 1 FROM migration_members WHERE cluster=? AND member=?)",
			id.Cluster, strconv.FormatUint(id.Member, 10)).Scan(&issued); lookupErr != nil {
			return provisionHold(errors.Join(lookupErr, os.ErrExist))
		}
		if issued {
			return provisionHold(errors.Join(ErrMemberSpent, os.ErrExist))
		}
	}
	if !spent && err == nil {
		return errors.New("store: log publisher skipped seed binding")
	}
	return err
}

// OpenReplica resumes a bound copy without running any local migrations.
func OpenReplica(path string, id ReplicaID, clock contract.Clock) (*DB, Position, error) {
	root, err := os.OpenRoot(filepath.Dir(path))
	if err != nil {
		return nil, Position{}, err
	}
	defer root.Close()
	return OpenReplicaAt(root, filepath.Base(path), id, clock)
}

// OpenReplicaAt resumes the queue through the root probed by the coordinator.
func OpenReplicaAt(root *os.Root, name string, id ReplicaID, clock contract.Clock) (*DB, Position, error) {
	if err := id.Validate(); err != nil {
		return nil, Position{}, err
	}
	if clock == nil {
		return nil, Position{}, errors.New("store: replica requires a valid identity and clock")
	}
	d, err := openMemberAt(root, name, clock, replica)
	if err != nil {
		return nil, Position{}, err
	}
	custody, err := memberfs.Custody(root, "queue", name, d.seed.identity)
	if err != nil {
		return nil, Position{}, errors.Join(err, d.Close())
	}
	var p Position
	var original bool
	err = d.w.QueryRow(`SELECT idx,term,custody=? FROM raft_applied WHERE id=1 AND idx>0 AND term>0
		AND cluster=? AND member=? AND generation=? AND manifest=? AND sealed_seq=? AND seq=?`,
		custody, id.Cluster, strconv.FormatUint(id.Member, 10), id.Generation, id.Manifest[:], id.SealedSeq, d.seq).Scan(&p.Index, &p.Term, &original)
	if err == nil && !original {
		err = memberfs.CopyHold("queue")
	}
	if err != nil {
		d.Close()
		return nil, Position{}, err
	}
	return d, p, nil
}

// ApplyEntry installs exactly one committed normal entry. Empty entries
// advance the local position only and return a zero receipt.
func (d *DB) ApplyEntry(p Position, data []byte) (Receipt, error) {
	if d.role != replica || p.Index <= 1 || p.Term == 0 {
		return Receipt{}, errors.New("store: invalid replica or log position")
	}
	return d.apply(data, &p)
}

func (p Position) advance(tx *sql.Tx, base, seq uint64) error {
	result, err := tx.Exec(`UPDATE raft_applied SET idx=?,term=?,seq=?
		WHERE id=1 AND idx=? AND term<=? AND seq=?`, p.Index, p.Term, seq, p.Index-1, p.Term, base)
	if err != nil {
		return err
	}
	if n, err := result.RowsAffected(); err != nil || n != 1 {
		return errors.New("store: noncontiguous replica apply")
	}
	return nil
}

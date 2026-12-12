package store

import (
	"crypto/sha256"
	"database/sql"
	"errors"
	"strconv"

	"mycelium/v7/contract"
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

func (id ReplicaID) Valid() bool {
	return id.Cluster != "" && id.Member != 0 && id.Generation != "" && id.Manifest != [sha256.Size]byte{}
}

// Position is local to a queue copy. Barriers advance it without consuming
// a queue sequence. The sequence beside it binds both cursors on recovery.
type Position struct {
	Index, Term uint64
}

// Keep the seed application ID so standalone startup stays fenced. Check
// the binding inside every unindexed replay too: an already-open seed
// handle must lose write access as soon as BindReplica commits.
func checkSeed(q interface{ QueryRow(string, ...any) *sql.Row }) error {
	var bound bool
	if err := q.QueryRow("SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE name='raft_applied')").Scan(&bound); err != nil {
		return err
	}
	if bound {
		return errors.New("store: seed already bound to a Raft member")
	}
	return nil
}

// BindReplica binds a marked seed at the expected final sequence to one
// member at the initial log position (index 1, term 1). Only the migration
// coordinator can establish that the supplied seed and manifest match.
func BindReplica(path string, id ReplicaID) error {
	if !id.Valid() {
		return errors.New("store: missing replica identity")
	}
	d, err := OpenSeed(path)
	if err != nil {
		return err
	}
	defer d.Close()
	if d.seq != id.SealedSeq {
		return errors.New("store: seed is at the wrong sequence")
	}
	tx, err := d.w.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err := d.checkBase(tx); err != nil {
		return err
	}
	if _, err := tx.Exec("DROP TABLE IF EXISTS seed_pin"); err != nil {
		return err
	}
	if _, err := tx.Exec(`CREATE TABLE raft_applied(
		id INTEGER PRIMARY KEY CHECK(id=1), cluster TEXT NOT NULL, member TEXT NOT NULL,
		generation TEXT NOT NULL, manifest BLOB NOT NULL, sealed_seq INTEGER NOT NULL,
		idx INTEGER NOT NULL, term INTEGER NOT NULL, seq INTEGER NOT NULL)`); err != nil {
		return err
	}
	if _, err := tx.Exec("INSERT INTO raft_applied VALUES(1,?,?,?,?,?,1,1,?)",
		id.Cluster, strconv.FormatUint(id.Member, 10), id.Generation, id.Manifest[:], id.SealedSeq, d.seq); err != nil {
		return err
	}
	return tx.Commit()
}

// OpenReplica resumes a bound copy without running any local migrations.
func OpenReplica(path string, id ReplicaID, clock contract.Clock) (*DB, Position, error) {
	if !id.Valid() || clock == nil {
		return nil, Position{}, errors.New("store: replica requires a valid identity and clock")
	}
	d, err := open(path, clock, replica)
	if err != nil {
		return nil, Position{}, err
	}
	var p Position
	err = d.w.QueryRow(`SELECT idx,term FROM raft_applied WHERE id=1 AND idx>0 AND term>0
		AND cluster=? AND member=? AND generation=? AND manifest=? AND sealed_seq=? AND seq=?`,
		id.Cluster, strconv.FormatUint(id.Member, 10), id.Generation, id.Manifest[:], id.SealedSeq, d.seq).Scan(&p.Index, &p.Term)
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

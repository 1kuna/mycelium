package shared

import (
	"bytes"
	"crypto/rand"
	"crypto/sha256"
	"errors"
	"fmt"
	"slices"
	"time"

	pb "go.etcd.io/raft/v3/raftpb"
)

type bootState struct {
	cfg         Config
	log         *logStore
	incarnation uint64
	counter     uint64
	rejoining   bool
	probe       []byte
	probeUntil  time.Time
	send        func(pb.Message) error
}

// Persist a new incarnation on every boot. The driver also waits for
// committed entries to apply before sending recovery probes.
func (b *bootState) beginBoot() error {
	tx, err := b.log.db.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if _, err := tx.Exec(`CREATE TABLE IF NOT EXISTS boot(
		id INTEGER PRIMARY KEY CHECK(id=1), incarnation INTEGER NOT NULL CHECK(typeof(incarnation)='integer'))`); err != nil {
		return err
	}
	if err := tx.QueryRow(`INSERT INTO boot VALUES(1,1)
		ON CONFLICT(id) DO UPDATE SET incarnation=incarnation+1 RETURNING incarnation`).Scan(&b.incarnation); err != nil {
		return err
	}
	b.rejoining = slices.Contains(b.log.conf.Voters, b.cfg.Member)
	return tx.Commit()
}

// Send one full, incompressible frame per peer per deadline. A small
// packet passing through a damaged link cannot authorize a campaign.
func (b *bootState) probeVoters() {
	now := b.cfg.Clock.Now()
	if now.Before(b.probeUntil) {
		return
	}
	b.counter++
	sum := sha256.Sum256(fmt.Appendf(nil, "%s/%d/%d/%d", b.cfg.Cluster, b.cfg.Member, b.incarnation, b.counter))
	b.probe = sum[:]
	b.probeUntil = now.Add(b.cfg.CommitTimeout)
	padding := make([]byte, maxAppendFrame)
	rand.Read(padding)
	for _, id := range b.log.conf.Voters {
		if id != b.cfg.Member {
			msg := pb.Message{
				Type: pb.MsgApp, From: b.cfg.Member, To: id, Context: b.probe,
				Entries: []pb.Entry{{Data: padding}},
			}
			msg.Entries[0].Data = padding[:len(padding)-(msg.Size()-maxAppendFrame)]
			// A disconnected peer cannot release the fence. Try it again next deadline.
			_ = b.send(msg)
		}
	}
}

func (b *bootState) handleProbe(m pb.Message) error {
	if !slices.Contains(b.log.conf.Voters, m.From) || !slices.Contains(b.log.conf.Voters, b.cfg.Member) {
		return errors.New("shared: recovery probe requires voters")
	}
	switch {
	case m.Type == pb.MsgApp && len(m.Entries) == 1 && len(m.Context) == sha256.Size && m.Size() == maxAppendFrame:
		_ = b.send(pb.Message{Type: pb.MsgAppResp, From: b.cfg.Member, To: m.From, Context: m.Context})
		return nil
	case m.Type == pb.MsgAppResp && len(m.Context) != 0 && !m.Reject:
		if b.rejoining && bytes.Equal(m.Context, b.probe) && b.cfg.Clock.Now().Before(b.probeUntil) {
			b.rejoining = false
			b.probe = nil
		}
		return nil
	default:
		return errors.New("shared: invalid zero-term message")
	}
}

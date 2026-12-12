package shared

import (
	"bytes"
	"errors"
	"fmt"
	"slices"

	pb "go.etcd.io/raft/v3/raftpb"
)

// Fence every boot. A watchdog cannot rely on writing a withdrawal marker
// while the disk is stuck. This FULL-sync write and any replay of committed
// entries must complete under the local deadline before we can send probes.
func (n *Node) beginBoot() error {
	tx, err := n.log.db.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if _, err := tx.Exec(`CREATE TABLE IF NOT EXISTS boot(
		id INTEGER PRIMARY KEY CHECK(id=1), incarnation INTEGER NOT NULL CHECK(typeof(incarnation)='integer'))`); err != nil {
		return err
	}
	if err := tx.QueryRow(`INSERT INTO boot VALUES(1,1)
		ON CONFLICT(id) DO UPDATE SET incarnation=incarnation+1 RETURNING incarnation`).Scan(&n.boot); err != nil {
		return err
	}
	n.rejoining = slices.Contains(n.log.conf.Voters, n.cfg.Member)
	return tx.Commit()
}

func (n *Node) nextContext() []byte {
	n.counter++
	return fmt.Appendf(nil, "%s/%d/%d/%d", n.cfg.Cluster, n.cfg.Member, n.boot, n.counter)
}

// Reserve term zero on the wire for transport probes. Exercise the same
// data-bearing append and acknowledgement paths as replication, even when
// all voters have restarted and there is no leader yet. Neither the probe
// nor its echo is a Raft message or can advance a log, term or commit.
func (n *Node) probeVoters() error {
	now := n.cfg.Clock.Now()
	if !now.Before(n.probeUntil) {
		n.probe = n.nextContext()
		n.probeUntil = now.Add(n.cfg.CommitTimeout)
	}
	for _, id := range n.log.conf.Voters {
		if id != n.cfg.Member {
			msg := pb.Message{From: n.cfg.Member, To: id, Type: pb.MsgApp, Entries: []pb.Entry{{Data: n.probe}}}
			if err := n.send(msg); err != nil {
				return err
			}
		}
	}
	return nil
}

func (n *Node) handleProbe(m pb.Message) error {
	if !slices.Contains(n.log.conf.Voters, m.From) || !slices.Contains(n.log.conf.Voters, n.cfg.Member) {
		return errors.New("shared: recovery probe requires voters")
	}
	switch {
	case m.Type == pb.MsgApp && len(m.Entries) == 1 && len(m.Entries[0].Data) != 0:
		return n.send(pb.Message{Type: pb.MsgAppResp, From: n.cfg.Member, To: m.From, Context: m.Entries[0].Data})
	case m.Type == pb.MsgAppResp && len(m.Context) != 0 && !m.Reject:
		if n.rejoining && bytes.Equal(m.Context, n.probe) && n.cfg.Clock.Now().Before(n.probeUntil) {
			n.rejoining = false
			n.probe = nil
		}
		return nil
	default:
		return errors.New("shared: invalid zero-term message")
	}
}

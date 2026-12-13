package shared

import (
	"bytes"
	"crypto/sha256"
	"errors"
	"go.etcd.io/raft/v3"
	"io"
	"mycelium/v7/internal/paged"
	"os"
	"path/filepath"
	"testing"

	pb "go.etcd.io/raft/v3/raftpb"
	"mycelium/v7/internal/command"
)

func segmentFixture(t *testing.T) (transferID, pb.Entry, []byte) {
	t.Helper()
	var raw, encoded bytes.Buffer
	body := bytes.Repeat([]byte("y"), 4*command.Fragment+1)
	in, err := command.Capture(&raw, command.Request{Op: command.Submit, Body: bytes.NewReader(body), Length: int64(len(body))})
	if err != nil {
		t.Fatal(err)
	}
	if err := in.Encode(&encoded, &raw, command.Facts{Executor: command.WriterExecutor, Canonicalizer: 1, BaseIndex: 1, BaseTerm: 1, Index: 2, Term: 2, Steps: 3, Verdict: 1}); err != nil {
		t.Fatal(err)
	}
	entry := pb.Entry{Index: 2, Term: 2, Data: encoded.Next(command.DescriptorSize())}
	id := transferID{Cluster: [16]byte{1}, From: 1, To: 2, Boot: [16]byte{1}, Connection: [16]byte{2}, SendingTerm: 3, PreviousIndex: 1, PreviousTerm: 1, Index: 2, Term: 2, Length: uint64(encoded.Len()), Descriptor: sha256.Sum256(entry.Data)}
	return id, entry, encoded.Bytes()
}

func TestCommandSegment(t *testing.T) {
	root, err := os.OpenRoot(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()
	store := segments{root: root}
	id, entry, data := segmentFixture(t)
	begin := func() *segmentTransfer {
		t.Helper()
		r, err := store.receive(id, entry)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(r.abort)
		return r
	}
	send := func(r *segmentTransfer, data []byte) {
		t.Helper()
		for len(data) > 0 {
			n := min(command.Fragment, len(data))
			if err := r.fragment(id, r.offset, data[:n]); err != nil {
				t.Fatal(err)
			}
			data = data[n:]
		}
	}
	r := begin()
	send(r, data[:100])
	if _, err := r.finish(t.Context()); !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Fatal(err)
	}
	r = begin()
	if err := r.fragment(id, 1, data[:100]); err == nil {
		t.Fatal("accepted gap")
	}
	r = begin()
	bad := bytes.Clone(data)
	bad[len(bad)-1] ^= 1
	send(r, bad)
	if _, err := r.finish(t.Context()); !errors.Is(err, command.ErrIntegrity) {
		t.Fatal(err)
	}
	if _, err := store.pin(entry.Data); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("published partial")
	}
	for range 2 {
		r = begin()
		stale := id
		stale.Connection[0]++
		if err := r.fragment(stale, 0, data[:1]); !errors.Is(err, command.ErrIntegrity) {
			t.Fatal(err)
		}
		send(r, data)
		pin, err := r.finish(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		_, _, err = pin.decode(io.Discard, entry.Data)
		if err != nil {
			t.Fatal(err)
		}
		if err := pin.Close(); err != nil {
			t.Fatal(err)
		}
	}
	if len(store.pins) != 0 {
		t.Fatal("reader pin leaked")
	}
}

func TestPrepareJointQuorum(t *testing.T) {
	_, entry, _ := segmentFixture(t)
	conf := pb.ConfState{Voters: []uint64{1, 2, 3}, VotersOutgoing: []uint64{1, 3, 4}, Learners: []uint64{5}}
	base := paged.Root{Position: paged.Position{Index: 1, Term: 1}}
	r, err := reservePosition(base, 1, 2, conf, entry.Data)
	if err != nil {
		t.Fatal(err)
	}
	proposals := 0
	propose := func() error {
		return r.propose(2, 1, func() error { return nil }, func(data []byte) error {
			proposals++
			if !bytes.Equal(data, entry.Data) {
				t.Fatal("descriptor changed")
			}
			return nil
		})
	}
	for _, peer := range []uint64{2, 1, 2} {
		if err := r.confirm(peer, r.want); err != nil {
			t.Fatal(err)
		}
		if propose() == nil || proposals != 0 {
			t.Fatal("ordered without both majorities")
		}
	}
	bad := r.want
	bad.Descriptor[0] ^= 1
	if r.confirm(4, bad) == nil || r.confirm(5, r.want) == nil || propose() == nil || proposals != 0 {
		t.Fatal("accepted learner or dissenter")
	}
	if err := r.confirm(4, r.want); err != nil {
		t.Fatal(err)
	}
	if propose() != nil || propose() == nil || proposals != 1 {
		t.Fatal("expected exactly one proposal")
	}
}

func TestSegmentRecovery(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "raft.db")
	id := testReplicaID(1)
	if err := bootstrapLog(logPaths(path), id, pb.ConfState{Voters: []uint64{1, 2, 3}}); err != nil {
		t.Fatal(err)
	}
	root, err := os.OpenRoot(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()
	log, err := openLog(path, id)
	if err != nil {
		t.Fatal(err)
	}
	if err := log.enableSegments(root); err != nil {
		t.Fatal(err)
	}
	transfer, entry, data := segmentFixture(t)
	rd := raft.Ready{HardState: pb.HardState{Term: 3, Commit: 2}, Entries: []pb.Entry{entry}}
	if log.persist(rd) == nil || log.last != 1 {
		t.Fatal("durable ack without segment")
	}
	r, err := log.segments.receive(transfer, entry)
	if err != nil {
		t.Fatal(err)
	}
	for len(data) > 0 {
		n := min(command.Fragment, len(data))
		if err := r.fragment(transfer, r.offset, data[:n]); err != nil {
			t.Fatal(err)
		}
		data = data[n:]
	}
	pin, err := r.finish(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if err := log.persist(rd); err != nil {
		t.Fatal(err)
	}
	if err := errors.Join(pin.Close(), log.db.Close()); err != nil {
		t.Fatal(err)
	}
	log, err = openLog(path, id)
	if err != nil {
		t.Fatal(err)
	}
	defer log.db.Close()
	if err := log.enableSegments(root); err != nil {
		t.Fatal(err)
	}
	if err := root.Remove(segmentName(entry.Data)); err != nil {
		t.Fatal(err)
	}
	if log.enableSegments(root) == nil {
		t.Fatal("admitted missing committed segment")
	}
}

package shared

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"io"
	"os"
	"path/filepath"
	"testing"

	"go.etcd.io/raft/v3"
	pb "go.etcd.io/raft/v3/raftpb"

	"mycelium/v7/internal/command"
	"mycelium/v7/internal/paged"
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
		r, err := store.receive(t.Context(), id, entry)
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
	expired, cancel := context.WithCancel(t.Context())
	partial, err := store.receive(expired, id, entry)
	if err != nil {
		t.Fatal(err)
	}
	send(partial, data[:100])
	if _, err := store.receive(t.Context(), id, entry); !errors.Is(err, ErrUnavailable) {
		t.Fatal("second partial admitted")
	}
	cancel()
	partial.abort()
	if _, err := partial.finish(); err == nil {
		t.Fatal("expired transfer accepted")
	}
	r := begin()
	send(r, data)
	if err := r.file.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := r.finish(); err == nil {
		t.Fatal("sync failure acknowledged")
	}
	r = begin()
	send(r, data[:100])
	if _, err := r.finish(); !errors.Is(err, io.ErrUnexpectedEOF) {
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
	if _, err := r.finish(); !errors.Is(err, command.ErrIntegrity) {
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
		pin, err := r.finish()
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
	log, err := openCommandLog(root, filepath.Base(path), id)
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
	r, err := log.segments.receive(t.Context(), transfer, entry)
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
	pin, err := r.finish()
	if err != nil {
		t.Fatal(err)
	}
	if err := log.persist(rd); err != nil {
		t.Fatal(err)
	}
	if err := errors.Join(pin.Close(), log.db.Close()); err != nil {
		t.Fatal(err)
	}
	log, err = openCommandLog(root, filepath.Base(path), id)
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

func TestSegmentReplacement(t *testing.T) {
	m := newRehearsalMember(t, 1)
	entry, body := m.prepare(t, 2, "first")
	m.receive(t, 2, entry, body, 2)
	if err := m.log.persist(raft.Ready{Entries: []pb.Entry{entry}, HardState: pb.HardState{Term: 2, Commit: 1}}); err != nil {
		t.Fatal(err)
	}
	// Stop after the durable append but before its response. A malformed
	// replacement must roll back both the suffix and its reclamation.
	m.reopen(t)
	replacement := raft.Ready{Entries: []pb.Entry{{Index: 2, Term: 3}, {Index: 4, Term: 3}}, HardState: pb.HardState{Term: 3, Commit: 2}}
	if m.log.persist(replacement) == nil {
		t.Fatal("accepted log gap")
	}
	m.reopen(t)
	pin, err := m.files.pin(entry.Data)
	if err != nil {
		t.Fatal(err)
	}
	replacement.Entries = replacement.Entries[:1]
	if err := m.log.persist(replacement); err != nil {
		t.Fatal(err)
	}
	if err := m.log.reclaimSegments(); err != nil {
		t.Fatal(err)
	}
	if _, err := m.root.Stat(pin.name); err != nil {
		t.Fatal("reclaimed a pinned send", err)
	}
	if err := pin.Close(); err != nil {
		t.Fatal(err)
	}
	if err := m.log.reclaimSegments(); err != nil {
		t.Fatal(err)
	}
	if _, err := m.root.Stat(pin.name); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("retained conflicting suffix", err)
	}
	m.reopen(t)
	if term, err := m.log.Term(2); err != nil || term != 3 {
		t.Fatalf("term %d: %v", term, err)
	}
}

func TestStaleSegmentCompletion(t *testing.T) {
	m := newRehearsalMember(t, 2)
	o, err := newCommandOwner(t.Context(), 2, m.log, m.preparedMember)
	if err != nil {
		t.Fatal(err)
	}
	defer o.disconnect()
	entry, data := m.prepare(t, 2, "first")
	msg := pb.Message{Type: pb.MsgApp, From: 1, To: 2, Term: 2, Index: 1, LogTerm: 1, Entries: []pb.Entry{entry}}
	id, err := transferFor(m.data.Current().Cluster, [16]byte{1}, [16]byte{2}, msg)
	if err != nil {
		t.Fatal(err)
	}
	o.connect(id.From, id.Boot, id.Connection)
	transfer, err := m.files.receive(t.Context(), id, entry)
	if err != nil {
		t.Fatal(err)
	}
	defer transfer.abort()
	if err := transfer.fragment(id, 0, data); err != nil {
		t.Fatal(err)
	}
	pin, err := transfer.finish()
	if err != nil {
		t.Fatal(err)
	}
	o.connect(id.From, id.Boot, [16]byte{3})
	if o.staged(id, pin) == nil || o.append(msg, id, pin) == nil || o.raw.HasReady() {
		t.Fatal("stale completion stepped")
	}
}

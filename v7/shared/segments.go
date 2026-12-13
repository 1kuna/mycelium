package shared

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"
	"os"
	"sync"

	pb "go.etcd.io/raft/v3/raftpb"
	"mycelium/v7/internal/command"
)

// The descriptor contains the whole-input digest, field boundaries and
// choices. The segment contains just its canonical framed chunks. Different
// reservations for identical input cannot borrow each other's partials.
func segmentName(descriptor []byte) string {
	digest := sha256.Sum256(descriptor)
	return "segment-" + hex.EncodeToString(digest[:])
}

type transferID struct {
	Cluster                                               [16]byte
	From, To                                              uint64
	Boot, Connection                                      [16]byte
	SendingTerm, PreviousIndex, PreviousTerm, Index, Term uint64
	Length                                                uint64
	Descriptor                                            [32]byte
}

func (id transferID) matches(entry pb.Entry) bool {
	if entry.Index != id.Index || entry.Term != id.Term || id.Index != id.PreviousIndex+1 || id.PreviousTerm > id.Term || id.Term > id.SendingTerm ||
		id.From == 0 || id.To == 0 || id.Cluster == [16]byte{} || id.Boot == [16]byte{} || id.Connection == [16]byte{} || id.Descriptor != sha256.Sum256(entry.Data) {
		return false
	}
	in, f, err := command.Inspect(entry.Data)
	if err != nil || f.Index != id.Index || f.Term != id.Term || f.BaseIndex != id.PreviousIndex || f.BaseTerm != id.PreviousTerm || f.Steps == 0 {
		return false
	}
	length, err := in.SegmentSize()
	return err == nil && length == id.Length
}

// One pinned log directory per member. The owner serializes reference
// changes with the durable suffix. Sends hold an open descriptor and pin.
type segments struct {
	root *os.Root
	mu   sync.Mutex
	pins map[string]int
}

type segmentPin struct {
	owner *segments
	name  string
	file  *os.File
}

func (s *segments) pin(data []byte) (*segmentPin, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	name := segmentName(data)
	f, err := s.root.Open(name)
	if err != nil {
		return nil, err
	}
	if s.pins == nil {
		s.pins = make(map[string]int)
	}
	s.pins[name]++
	return &segmentPin{owner: s, name: name, file: f}, nil
}

func (p *segmentPin) Close() error {
	s := p.owner
	s.mu.Lock()
	defer s.mu.Unlock()
	s.pins[p.name]--
	if s.pins[p.name] == 0 {
		delete(s.pins, p.name)
	}
	return p.file.Close()
}

func (p *segmentPin) decode(dst io.Writer, data []byte) (command.Input, command.Facts, error) {
	return command.Decode(dst, io.MultiReader(bytes.NewReader(data), io.NewSectionReader(p.file, 0, command.MaxRecord+1)))
}

type segmentTransfer struct {
	id      transferID
	entry   pb.Entry
	owner   *segments
	file    *os.File
	pending string
	offset  uint64
}

func (s *segments) receive(id transferID, entry pb.Entry) (*segmentTransfer, error) {
	if !id.matches(entry) {
		return nil, command.ErrIntegrity
	}
	pending := "receiving-" + rand.Text()
	file, err := s.root.OpenFile(pending, os.O_CREATE|os.O_EXCL|os.O_RDWR, 0600)
	if err != nil {
		return nil, err
	}
	entry.Data = bytes.Clone(entry.Data)
	return &segmentTransfer{id: id, entry: entry, owner: s, file: file, pending: pending}, nil
}

func (r *segmentTransfer) abort() {
	if r.file != nil {
		r.file.Close()
		r.file = nil
		r.owner.root.Remove(r.pending)
	}
}

func (r *segmentTransfer) fragment(id transferID, offset uint64, data []byte) error {
	if id != r.id || r.file == nil {
		return command.ErrIntegrity
	}
	if offset != r.offset || len(data) == 0 || len(data) > maxAppendFrame || uint64(len(data)) > id.Length-r.offset {
		r.abort()
		return command.ErrFormat
	}
	if _, err := r.file.Write(data); err != nil {
		r.abort()
		return err
	}
	r.offset += uint64(len(data))
	return nil
}

// finish runs on the disk lane. The owner must compare id with the
// current connection and reservation again when consuming this result.
func (r *segmentTransfer) finish(ctx context.Context) (*segmentPin, error) {
	defer r.abort()
	if r.file == nil || r.offset != r.id.Length {
		return nil, io.ErrUnexpectedEOF
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := r.file.Sync(); err != nil {
		return nil, err
	}
	if _, _, err := command.Decode(io.Discard, io.MultiReader(bytes.NewReader(r.entry.Data), io.NewSectionReader(r.file, 0, command.MaxRecord+1))); err != nil {
		return nil, err
	}
	if err := r.file.Close(); err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	s := r.owner
	name := segmentName(r.entry.Data)
	err := s.root.Link(r.pending, name)
	if err != nil && !errors.Is(err, os.ErrExist) {
		return nil, err
	}
	existed := err != nil
	dir, err := s.root.Open(".")
	if err != nil {
		return nil, err
	}
	if err := errors.Join(dir.Sync(), dir.Close()); err != nil {
		return nil, err
	}
	pin, err := s.pin(r.entry.Data)
	if err != nil {
		return nil, err
	}
	if existed {
		if _, _, err := pin.decode(io.Discard, r.entry.Data); err != nil {
			pin.Close()
			return nil, err
		}
	}
	return pin, nil
}

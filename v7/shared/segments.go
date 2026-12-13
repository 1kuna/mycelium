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
	"strings"
	"sync"

	"go.etcd.io/raft/v3"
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
	if entry.Type != pb.EntryNormal || entry.Index != id.Index || entry.Term != id.Term || id.Index != id.PreviousIndex+1 || id.PreviousTerm > id.Term || id.Term > id.SendingTerm ||
		id.From == 0 || id.To == 0 || id.Cluster == [16]byte{} || id.Boot == [16]byte{} || id.Connection == [16]byte{} || id.Descriptor != sha256.Sum256(entry.Data) {
		return false
	}
	in, f, err := command.Inspect(entry.Data)
	if err != nil || f.Index != id.Index || f.Term != id.Term || f.BaseIndex != id.PreviousIndex || f.BaseTerm != id.PreviousTerm || f.Steps == 0 || f.Verdict != 1 {
		return false
	}
	length, err := in.SegmentSize()
	return err == nil && length == id.Length
}

// One pinned log directory per member. The owner serializes reference
// changes with the durable suffix. Sends hold an open descriptor and pin.
type segments struct {
	root      *os.Root
	track     func(string, uint64) error
	mu        sync.Mutex
	pins      map[string]int
	receiving map[uint64]bool
	reserved  uint64
}

type segmentPin struct {
	owner    *segments
	name     string
	file     *os.File
	transfer transferID
}

func (s *segments) pin(data []byte) (*segmentPin, error) {
	return s.pinName(segmentName(data))
}

func (s *segments) pinName(name string) (*segmentPin, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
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
	mu      sync.Mutex
	ctx     context.Context
	stop    func() bool
	id      transferID
	entry   pb.Entry
	owner   *segments
	file    *os.File
	pending string
	offset  uint64
}

func (s *segments) receive(ctx context.Context, id transferID, entry pb.Entry) (*segmentTransfer, error) {
	if !id.matches(entry) {
		return nil, command.ErrIntegrity
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	s.mu.Lock()
	if s.receiving[id.From] || len(s.receiving) >= maxMembers || id.Length > 4*command.MaxRecord-s.reserved {
		s.mu.Unlock()
		return nil, ErrUnavailable
	}
	if s.receiving == nil {
		s.receiving = map[uint64]bool{}
	}
	s.receiving[id.From] = true
	s.reserved += id.Length
	s.mu.Unlock()
	pending := "receiving-" + rand.Text()
	file, err := s.root.OpenFile(pending, os.O_CREATE|os.O_EXCL|os.O_RDWR, 0600)
	if err != nil {
		s.release(id)
		return nil, err
	}
	entry.Data = bytes.Clone(entry.Data)
	r := &segmentTransfer{ctx: ctx, id: id, entry: entry, owner: s, file: file, pending: pending}
	r.mu.Lock()
	r.stop = context.AfterFunc(ctx, r.abort)
	r.mu.Unlock()
	return r, nil
}

func (s *segments) release(id transferID) {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.receiving, id.From)
	s.reserved -= id.Length
}

func (r *segmentTransfer) abort() {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.discard()
}

func (r *segmentTransfer) discard() {
	if r.file != nil {
		r.stop()
		r.owner.release(r.id)
		r.file.Close()
		r.file = nil
		r.owner.root.Remove(r.pending)
	}
}

func (r *segmentTransfer) fragment(id transferID, offset uint64, data []byte) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if id != r.id || r.file == nil || r.ctx.Err() != nil {
		return command.ErrIntegrity
	}
	if offset != r.offset || len(data) == 0 || len(data) > maxAppendFrame || uint64(len(data)) > id.Length-r.offset {
		r.discard()
		return command.ErrFormat
	}
	if _, err := r.file.Write(data); err != nil {
		r.discard()
		return err
	}
	r.offset += uint64(len(data))
	return nil
}

// finish runs on the disk lane. The owner must compare id with the
// current connection and reservation again when consuming this result.
func (r *segmentTransfer) finish() (*segmentPin, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	defer r.discard()
	ctx := r.ctx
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
	if err := (logStage{root: s.root}).syncParent((*os.File).Sync); err != nil {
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
	if err := ctx.Err(); err != nil {
		pin.Close()
		return nil, err
	}
	if s.track != nil {
		if err := s.track(name, r.id.Index); err != nil {
			pin.Close()
			return nil, err
		}
	}
	pin.transfer = r.id
	return pin, nil
}

// The disk lane serializes this with persist and recordCheckpoint.
// A failed unlink leaves the durable work item for the next pass.
func (s *logStore) reclaimSegments() error {
	rows, err := s.db.Query("SELECT name FROM obsolete ORDER BY name LIMIT 64")
	if err != nil {
		return err
	}
	var names []string
	for rows.Next() {
		var name string
		if err := rows.Scan(&name); err != nil {
			rows.Close()
			return err
		}
		names = append(names, name)
	}
	if err := errors.Join(rows.Err(), rows.Close()); err != nil {
		return err
	}
	for _, name := range names {
		if !ownedSegmentName(name) || strings.HasPrefix(name, "receiving-") {
			return command.ErrIntegrity
		}
		var err error
		files := s.segments
		files.mu.Lock()
		held := files.pins[name] != 0
		if !held {
			err = files.root.Remove(name)
		}
		files.mu.Unlock()
		if held {
			continue
		}
		if err != nil && !errors.Is(err, os.ErrNotExist) {
			return err
		}
		if _, err := s.db.Exec("DELETE FROM obsolete WHERE name=?", name); err != nil {
			return err
		}
	}
	return nil
}

// Startup runs before accepting any transfers. Recover the durable log
// and validation pins first. Private generations contain their own
// complete results, so only the log and checkpoint need original bytes.
func (s *logStore) recoverStaging() error {
	dir, err := s.segments.root.Open(".")
	if err != nil {
		return err
	}
	defer dir.Close()
	for {
		names, err := dir.Readdirnames(64)
		if err == io.EOF {
			return nil
		}
		if err != nil {
			return err
		}
		for _, name := range names {
			if !ownedSegmentName(name) {
				continue
			}
			switch {
			case strings.HasPrefix(name, "receiving-"):
			case strings.HasPrefix(name, "checkpoint-segment-"):
				if !raft.IsEmptySnap(s.checkpoint) && name == checkpointName(s.checkpoint) {
					continue
				}
			case strings.HasPrefix(name, "segment-"):
				var used bool
				if err := s.db.QueryRow("SELECT EXISTS(SELECT 1 FROM bodies WHERE name=?)", name).Scan(&used); err != nil {
					return err
				}
				if used {
					continue
				}
			default:
				continue
			}
			if err := s.segments.root.Remove(name); err != nil && !errors.Is(err, os.ErrNotExist) {
				return err
			}
		}
	}
}

func ownedSegmentName(name string) bool {
	if value, ok := strings.CutPrefix(name, "receiving-"); ok {
		return len(value) == 26 && strings.Trim(value, "ABCDEFGHIJKLMNOPQRSTUVWXYZ234567") == ""
	}
	if strings.HasPrefix(name, "checkpoint-") {
		name = strings.TrimSuffix(strings.TrimPrefix(name, "checkpoint-"), ".pending")
	}
	digest, ok := strings.CutPrefix(name, "segment-")
	return ok && len(digest) == sha256.Size*2 && strings.Trim(digest, "0123456789abcdef") == ""
}

func (s *segments) probe() error {
	name := "receiving-" + rand.Text()
	f, err := s.root.OpenFile(name, os.O_CREATE|os.O_EXCL|os.O_RDWR, 0600)
	if err != nil {
		return err
	}
	defer s.root.Remove(name)
	var page [4096]byte
	rand.Read(page[:])
	_, err = f.Write(page[:])
	if err := errors.Join(err, f.Sync(), f.Close()); err != nil {
		return err
	}
	return (logStage{root: s.root}).syncParent((*os.File).Sync)
}

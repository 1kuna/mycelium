package shared

import (
	"context"
	"crypto/rand"
	"encoding/binary"
	"errors"
	"io"
	"net"
	"os"
	"time"

	pb "go.etcd.io/raft/v3/raftpb"

	"mycelium/v7/internal/command"
)

// Network deadlines use the operating system's clock. The queue's
// decision clock never participates in connection or bandwidth budgets.
type peerLimits struct {
	progress                      time.Duration
	bytesPerSecond, snapshotBytes int64
}

func (l peerLimits) valid() bool {
	return l.progress > 0 && l.bytesPerSecond > 0 && l.snapshotBytes > 0
}

const peerPacingChunk = 32 << 10

type peerStream struct {
	conn   net.Conn
	limits peerLimits
	buffer []byte
}

func (s *peerStream) renew(pacing time.Duration) error {
	return s.conn.SetDeadline(time.Now().Add(pacing).Add(s.limits.progress))
}

func (s *peerStream) pace(bytes int) time.Duration {
	return time.Duration(int64(bytes) * int64(time.Second) / s.limits.bytesPerSecond)
}

// Each offset credits one fragment only. Paying before reading the next
// fragment bounds the sender's lead even if the remote disk stalls.
func (s *peerStream) sendFile(ctx context.Context, src *os.File, size uint64) error {
	for offset := uint64(0); offset < size; {
		if err := s.renew(0); err != nil {
			return err
		}
		var credit uint64
		if err := binary.Read(s.conn, binary.BigEndian, &credit); err != nil {
			return err
		}
		if credit != offset {
			return command.ErrIntegrity
		}
		part := s.buffer[:min(uint64(len(s.buffer)), size-offset)]
		if _, err := src.ReadAt(part, int64(offset)); err != nil {
			return err
		}
		// Pace within a credit as well as between credits. A complete
		// bulk frame queued at once can monopolize a wireless uplink.
		start := time.Now()
		for pos := 0; pos < len(part); {
			end := min(pos+peerPacingChunk, len(part))
			if err := s.renew(0); err != nil {
				return err
			}
			if _, err := s.conn.Write(part[pos:end]); err != nil {
				return err
			}
			pos = end
			due := start.Add(s.pace(pos))
			if delay := time.Until(due); delay > 0 {
				select {
				case <-ctx.Done():
					return ctx.Err()
				case <-time.After(delay):
				}
			}
		}
		offset += uint64(len(part))
	}
	return nil
}

func (s *peerStream) receiveFile(size uint64, write func(uint64, []byte) error) error {
	// The sender can still be paying for the preceding chunk when the
	// receiver grants credit or asks for the next bytes.
	pacing := s.pace(peerPacingChunk)
	for offset := uint64(0); offset < size; {
		if err := s.renew(pacing); err != nil {
			return err
		}
		if err := binary.Write(s.conn, binary.BigEndian, offset); err != nil {
			return err
		}
		part := s.buffer[:min(uint64(len(s.buffer)), size-offset)]
		for pos := 0; pos < len(part); {
			end := min(pos+peerPacingChunk, len(part))
			if err := s.renew(pacing); err != nil {
				return err
			}
			if _, err := io.ReadFull(s.conn, part[pos:end]); err != nil {
				return err
			}
			pos = end
		}
		if err := write(offset, part); err != nil {
			return err
		}
		offset += uint64(len(part))
	}
	return nil
}

func (s *peerStream) send(ctx context.Context, files *segments, p peerPacket) error {
	if err := s.renew(0); err != nil {
		return err
	}
	if err := p.write(s.conn); err != nil {
		return err
	}
	h := p.header
	switch {
	case h.Type == pb.MsgSnap:
		var snap pb.Snapshot
		if err := snap.Unmarshal(p.data); err != nil {
			return err
		}
		pin, err := files.pinName(checkpointName(snap))
		if err != nil {
			return err
		}
		defer pin.Close()
		info, err := pin.file.Stat()
		if err != nil {
			return err
		}
		if info.Size() <= 0 || info.Size() > s.limits.snapshotBytes {
			return ErrFrameTooLarge
		}
		if err := binary.Write(s.conn, binary.BigEndian, uint64(info.Size())); err != nil {
			return err
		}
		return s.sendFile(ctx, pin.file, uint64(info.Size()))
	case h.Type == pb.MsgApp && h.Term != 0 && h.EntryType == pb.EntryNormal && len(p.data) > 0:
		in, _, err := command.Inspect(p.data)
		if err != nil {
			return err
		}
		size, err := in.SegmentSize()
		if err != nil {
			return err
		}
		pin, err := files.pin(p.data)
		if err != nil {
			return err
		}
		defer pin.Close()
		return s.sendFile(ctx, pin.file, size)
	}
	return nil
}

// Receive into a private file before handing the owner any snapshot.
// The existing install lane checks membership, canonical bytes and root
// before changing the durable log boundary.
type receivedSnapshot struct {
	*os.File
	files *segments
	name  string
}

func (r *receivedSnapshot) Close() error {
	return errors.Join(r.File.Close(), r.files.root.Remove(r.name))
}

func (s *peerStream) snapshot(files *segments) (io.ReadCloser, error) {
	var size uint64
	if err := binary.Read(s.conn, binary.BigEndian, &size); err != nil {
		return nil, err
	}
	if size == 0 || size > uint64(s.limits.snapshotBytes) {
		return nil, ErrFrameTooLarge
	}
	name := "receiving-" + rand.Text()
	f, err := files.root.OpenFile(name, os.O_RDWR|os.O_CREATE|os.O_EXCL, 0600)
	if err != nil {
		return nil, err
	}
	dst := &receivedSnapshot{f, files, name}
	err = s.receiveFile(size, func(offset uint64, data []byte) error {
		_, err := f.WriteAt(data, int64(offset))
		return err
	})
	if err != nil {
		dst.Close()
		return nil, err
	}
	return dst, nil
}

func (s *peerStream) receive(ctx context.Context, files *segments, cluster [16]byte, event *peerEvent) error {
	m := event.message
	if m.Type == pb.MsgSnap {
		root, err := checkpointRoot(*m.Snapshot)
		if err != nil || root.Cluster != cluster {
			return command.ErrIntegrity
		}
		event.snapshot, err = s.snapshot(files)
		return err
	}
	if m.Type != pb.MsgApp || m.Term == 0 || len(m.Entries) == 0 || m.Entries[0].Type != pb.EntryNormal || len(m.Entries[0].Data) == 0 {
		return nil
	}
	id, err := transferFor(cluster, event.boot, event.connection, m)
	if err != nil {
		return err
	}
	transfer, err := files.receive(ctx, id, m.Entries[0])
	if err != nil {
		return err
	}
	defer transfer.abort()
	err = s.receiveFile(id.Length, func(offset uint64, data []byte) error { return transfer.fragment(id, offset, data) })
	if err != nil {
		return err
	}
	event.pin, err = transfer.finish()
	return err
}

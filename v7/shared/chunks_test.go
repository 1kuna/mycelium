package shared

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"mycelium/v7/api"
	"mycelium/v7/contract"
	"mycelium/v7/env"
	"mycelium/v7/files"
	"mycelium/v7/store"

	pb "go.etcd.io/raft/v3/raftpb"
)

// Drive the real HTTP decoder, extension validator, captured SQLite write
// and Raft transport without depending on the unfinished core authority.
type registrationQueue struct {
	contract.Queue
	m      *network
	leader *Node
	id     string
}

func (q *registrationQueue) AddExtension(ctx context.Context, in contract.Extension) (contract.ExtensionRegistration, error) {
	ext, err := env.Register(in)
	if err != nil {
		return contract.ExtensionRegistration{}, err
	}
	q.id = ext.Digest
	r, err := q.leader.Write(ctx, q.leader.LeaderTerm(), store.Operation{ID: q.id}, func(tx *store.Tx) ([]byte, error) {
		return nil, tx.Put(store.Extensions, q.id, store.RegisteredExtension{Extension: ext, RegistrationOrder: 2})
	})
	if err != nil {
		return contract.ExtensionRegistration{}, err
	}
	q.m.drain()
	_, err = r.Wait()
	return contract.ExtensionRegistration{OK: err == nil}, err
}

func TestMaxRegistrationHTTP(t *testing.T) {
	m := queueCluster(t)
	q := &registrationQueue{m: m, leader: m.campaign()}
	blobs, err := files.OpenStore(t.TempDir(), 1)
	if err != nil {
		t.Fatal(err)
	}
	h := api.Handler(q, blobs, api.Options{Token: "test"})
	doc := []byte("name: demo\nversion: '1'\npurpose: Max request\nplatforms: [cpu]\nrun: [python]\n")
	prefix := `{"files":{"extension.yaml":"` + base64.StdEncoding.EncodeToString(doc) + `","payload":"`
	const suffix = `"}}`
	space := contract.MaxRequestBody - len(prefix) - len(suffix)
	// Stream the largest whole base64 value and pad the request to the
	// last accepted byte. No second request-sized test buffer is needed.
	block := strings.Repeat("A", 1<<20)
	body := []io.Reader{strings.NewReader(prefix)}
	for remaining := space / 4 * 4; remaining > 0; remaining -= len(block) {
		body = append(body, strings.NewReader(block[:min(remaining, len(block))]))
	}
	body = append(body, strings.NewReader(suffix+strings.Repeat(" ", space%4)))
	req := httptest.NewRequest(http.MethodPost, "/api/extensions", io.MultiReader(body...))
	req.Header.Set("Authorization", "Bearer test")
	w := httptest.NewRecorder()
	h.ServeHTTP(w, req)
	if w.Code != http.StatusOK {
		t.Fatalf("maximum HTTP registration failed: %d %s", w.Code, w.Body.String())
	}
	for _, peer := range m.peers[1:4] {
		var row store.RegisteredExtension
		err := peer.node.queue.Read(func(tx *store.Tx) error {
			_, err := tx.Get(store.Extensions, q.id, &row)
			return err
		})
		if err != nil || row.Digest != q.id || len(row.Files["payload"]) != space/4*3 ||
			bytes.Count(row.Files["payload"], []byte{0}) != space/4*3 {
			t.Fatalf("member %d lost maximum registration: %v", peer.id.Member, err)
		}
	}
}

func TestChunkedRegistration(t *testing.T) {
	m := queueCluster(t)
	leader := m.campaign()
	lock := bytes.Repeat([]byte(" "), 1<<20)
	copy(lock, "version = 1\n")
	// Register two versions with the largest supported lock. Each row
	// carries it in both the bundle and recipe, and again in history.
	for version := 1; version <= 2; version++ {
		doc := fmt.Sprintf(`name: demo
version: "%d"
purpose: Exercise a bundled lock
variants:
  - target: {os: linux, arch: amd64, platform: cpu}
    environments:
      run: {lock_file: uv.lock, python: "3.12"}
    execution:
      main: {command: [python], environment: run}
  - target: {os: linux, arch: arm64, platform: cpu}
    environments: {run: {lock_file: uv.lock, python: "3.12"}}
    execution: {main: {command: [python], environment: run}}
  - target: {os: darwin, arch: arm64, platform: cpu}
    environments: {run: {lock_file: uv.lock, python: "3.12"}}
    execution: {main: {command: [python], environment: run}}
  - target: {os: windows, arch: amd64, platform: cpu}
    environments: {run: {lock_file: uv.lock, python: "3.12"}}
    execution: {main: {command: [python], environment: run}}
`, version)
		ext, err := env.Register(contract.Extension{Files: map[string][]byte{
			"extension.yaml": []byte(doc), "uv.lock": lock, "pyproject.toml": []byte("[project]\nname = 'demo'\n"),
		}})
		if err != nil {
			t.Fatal(err)
		}
		seq := uint64(version + 1)
		op := store.Operation{ID: ext.Digest, Digest: sha256.Sum256([]byte(doc))}
		index := leader.log.last + 1
		r, err := leader.Write(t.Context(), leader.LeaderTerm(), op, func(tx *store.Tx) ([]byte, error) {
			row := store.RegisteredExtension{Extension: ext, RegistrationOrder: seq}
			return []byte("registered"), tx.Put(store.Extensions, ext.Digest, row)
		})
		if err != nil {
			t.Fatal(err)
		}
		m.drain()
		if reply, err := r.Wait(); err != nil || reply.Seq != seq || reply.Replayed {
			t.Fatalf("maximum lock registration %d: %v", version, err)
		}
		for _, peer := range m.peers[1:] {
			n := peer.node
			entries, err := n.log.Entries(index, index+1, maxDecisionBytes)
			if err != nil || len(entries) != 1 || len(entries[0].Data) >= 2*len(lock) || bytes.Count(entries[0].Data, lock) != 1 ||
				n.log.last != index || n.applied != index || n.queue.Seq() != seq {
				t.Fatalf("member %d did not commit one complete registration: %v", peer.id.Member, err)
			}
			var got store.RegisteredExtension
			err = n.queue.Read(func(tx *store.Tx) error {
				_, err := tx.Get(store.Extensions, ext.Digest, &got)
				return err
			})
			if err != nil || got.RegistrationOrder != seq || len(got.Variants) != 4 || !bytes.Equal(got.Files["uv.lock"], lock) {
				t.Fatalf("member %d lost registration bytes: %v", peer.id.Member, err)
			}
			for _, variant := range got.Variants {
				if !bytes.Equal(variant.Environments["run"].Files["uv.lock"], lock) {
					t.Fatalf("member %d lost lock for %v", peer.id.Member, variant.Target)
				}
			}
		}
		retry, err := leader.Write(t.Context(), leader.LeaderTerm(), op, neverExecute)
		if err != nil {
			t.Fatal(err)
		}
		m.drain()
		if reply, err := retry.Wait(); err != nil || !reply.Replayed || string(reply.Value) != "registered" ||
			reply.Seq != seq || leader.log.last != index {
			t.Fatalf("lost registration receipt: %+v %v", reply, err)
		}
	}
}

// Capture only the outgoing proposal, so any reply to a prefix is visible.
func (m *network) chunkedProposal(leader *Node, value string) map[uint64][]packet {
	m.t.Helper()
	m.propose(leader, value)
	frames := make(map[uint64][]packet)
	for _, p := range m.queue {
		if p.kind == pb.MsgApp {
			if len(p.data) > maxAppendFrame {
				m.t.Fatal("chunk exceeded the probed frame size")
			}
			frames[p.to] = append(frames[p.to], p)
		}
	}
	m.queue = nil
	return frames
}

func (m *network) deliverFrames(frames []packet) {
	m.t.Helper()
	for _, p := range frames {
		if err := m.deliver(p); err != nil {
			m.t.Fatal(err)
		}
	}
}

type beforeReply struct {
	Transport
	check func()
}

func (b beforeReply) Send(to uint64, data []byte) {
	b.check()
	b.Transport.Send(to, data)
}

func TestChunkCrashAndCatchup(t *testing.T) {
	m := cluster(t)
	leader := m.campaign()
	value := strings.Repeat("x", maxChunkBytes+2*maxAppendFrame)
	frames := m.chunkedProposal(leader, value)
	last := leader.log.last
	// Voter 2 crashes partway through the second chunk. Its surviving
	// tail must neither restore an incomplete log nor produce an ack.
	f := frames[2]
	m.deliverFrames(f[:len(f)-1])
	voter := m.peers[2].node
	if voter.partial == nil || len(voter.partial.data) <= maxChunkBytes || voter.log.last != last-1 || len(m.queue) != 0 {
		t.Fatal("partial decision reached the voter log or generated an acknowledgement")
	}
	m.stop(2)
	m.start(2)
	m.deliverFrames(f[len(f)-1:])
	if n := m.peers[2].node; n.partial != nil || n.log.last != last-1 || len(m.queue) != 0 {
		t.Fatal("restarted voter accepted a tail without its prefix")
	}
	third := m.peers[3].node
	third.cfg.Transport = beforeReply{third.cfg.Transport, func() {
		entries, err := third.log.Entries(last, last+1, maxDecisionBytes)
		if err != nil || len(entries) != 1 || string(entries[0].Data) != value {
			t.Fatalf("replied before persisting the entire decision: %v", err)
		}
	}}
	m.deliverFrames(frames[3])
	if len(m.queue) != 1 || m.queue[0].kind != pb.MsgAppResp || m.queue[0].link.from != 3 {
		t.Fatal("complete decision missing its append acknowledgement")
	}
	// Lose the reply and restart the acknowledging voter. Its own log
	// must suffice to elect it and repair voter 2 after losing the leader.
	m.queue = nil
	m.stop(3)
	m.start(3)
	entries, err := m.peers[3].node.log.Entries(last, last+1, maxDecisionBytes)
	if err != nil || len(entries) != 1 || string(entries[0].Data) != value {
		t.Fatalf("acknowledging voter lost the batch on restart: %v", err)
	}
	m.check(1)
	m.stop(1)
	if next := m.successor(); next.cfg.Member != 3 {
		t.Fatal("a voter missing chunks won the election")
	}
	m.check(2, value)
	m.start(1)
	m.advance(4)
	m.check(1, value)
}

func TestLeaderChangeDuringChunks(t *testing.T) {
	m := cluster(t)
	old := m.campaign()
	value := strings.Repeat("a", maxChunkBytes+maxAppendFrame)
	frames := m.chunkedProposal(old, value)
	for _, id := range []uint64{2, 3} {
		f := frames[id]
		m.deliverFrames(f[:len(f)-1])
	}
	if len(m.queue) != 0 {
		t.Fatal("incomplete voter acknowledged the previous leader")
	}
	m.stop(1)
	next := m.successor()
	m.check(2)
	replacement := strings.Repeat("b", len(value))
	m.propose(next, replacement)
	// A delayed final frame arrives from the old term after the election.
	for _, id := range []uint64{2, 3} {
		f := frames[id]
		if err := m.peers[id].node.Step(1, f[len(f)-1].data); err != nil {
			t.Fatal(err)
		}
	}
	m.drain()
	m.start(1)
	m.advance(4)
	m.check(1, replacement)
}

func TestChunkIntegrityAndBounds(t *testing.T) {
	m := cluster(t)
	leader := m.campaign()
	follower := m.peers[2].node
	last := follower.log.last
	data := make([]byte, maxChunkBytes+maxAppendFrame)
	sum := sha256.Sum256(data)
	// Alter the first chunk's checksum, then try one byte crossing its
	// declared boundary. Both must fail before accepting the next chunk.
	for _, overflow := range []bool{false, true} {
		for offset := 0; offset < maxChunkBytes; {
			part := leader.appendFrame(2, sum[:], offset, len(data), data[offset:])
			if offset == 0 && !overflow {
				part.Context[sha256.Size] ^= 1
			}
			offset += len(part.Entries[0].Data)
			if offset == maxChunkBytes && overflow {
				part.Entries[0].Data = append(part.Entries[0].Data, 0)
			}
			wire, err := part.Marshal()
			if err != nil {
				t.Fatal(err)
			}
			err = follower.Step(1, wire)
			if offset < maxChunkBytes {
				if err != nil {
					t.Fatal(err)
				}
				continue
			}
			if err == nil || overflow && !errors.Is(err, ErrDecisionTooLarge) || follower.partial != nil ||
				follower.log.last != last || len(m.queue) != 0 {
				t.Fatalf("accepted invalid chunk (overflow=%v): %v", overflow, err)
			}
		}
	}
}

func TestChunkedDecisionCap(t *testing.T) {
	m := cluster(t)
	leader := m.campaign()
	voter := m.peers[2].node
	last := voter.log.last
	term := leader.LeaderTerm()
	// Short IDs leave spare header space. A sender cannot use it to
	// exceed the proposal limit, even with valid chunk and message hashes.
	const limit = 2*contract.MaxRequestBody - appendHeaderBytes
	data := make([]byte, limit+1)
	for _, size := range []int{limit + 1, limit} {
		msg := pb.Message{Type: pb.MsgApp, From: 1, To: 2, Term: term, LogTerm: term, Index: last, Commit: last,
			Entries: []pb.Entry{{Index: last + 1, Term: term, Data: data[:size]}}}
		if err := leader.send(msg); err != nil {
			t.Fatal(err)
		}
		frames := m.queue
		if len(frames) == 0 || len(frames) > MaxDecisionFrames {
			t.Fatalf("maximum decision needs %d frames, queue holds %d", len(frames), MaxDecisionFrames)
		}
		m.queue = nil
		m.deliverFrames(frames[:len(frames)-1])
		err := m.deliver(frames[len(frames)-1])
		if size > limit {
			if !errors.Is(err, ErrDecisionTooLarge) || voter.log.last != last || len(m.queue) != 0 {
				t.Fatalf("oversized entry escaped the decision cap: %v", err)
			}
		} else if err != nil || voter.log.last != last+1 || len(m.queue) != 1 {
			t.Fatalf("maximum decision did not reach the log: %v", err)
		}
	}
}

package store

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"errors"
	"io"
	"math/bits"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/internal/paged"
)

const ProductionRetention = 7 * 24 * time.Hour

const (
	DemandJobs uint64 = iota + 1
	DemandLatest
	DemandUse
)

// DemandSource stores only the identity of an immutable recipe or file
// range. Mutable job progress and worker samples cannot change its digest.
type DemandSource struct {
	ID, Class, Digest    string
	Manifest, Dependency uint64
	Members              [33]byte
	Order                uint64
	Expiry               int64
}

func (j *PagedJob) ManifestOwner() uint64 {
	if j.ManifestRef != 0 {
		return j.ManifestRef
	}
	return j.SpecRef
}

func demandKey(group uint64, id string) paged.Key {
	h := sha256.Sum256([]byte(id))
	return paged.Key{Space: paged.Demand, Owner: group, Seq: binary.BigEndian.Uint64(h[:]), Ordinal: binary.BigEndian.Uint64(h[8:])}
}

func DemandRoot(v *paged.View) ([32]byte, error) {
	key := paged.Key{Space: paged.Demand}
	var raw bytes.Buffer
	if err := v.Copy(key, &raw); errors.Is(err, paged.ErrMissing) {
		return [32]byte{}, nil
	} else if err != nil || raw.Len() != 32 {
		return [32]byte{}, errors.Join(err, paged.ErrCorrupt)
	}
	return [32]byte(raw.Bytes()), nil
}

func expiryKey(at int64, id string) paged.Key {
	key := demandKey(DemandUse, id)
	return paged.Key{Space: paged.Expiry, Owner: uint64(at) ^ signBit, Seq: key.Seq, Ordinal: key.Ordinal}
}

func DemandWindow(v *paged.View, at int64) (last, next int64, err error) {
	key := paged.Key{Space: paged.Expiry, Owner: uint64(at) ^ signBit, Seq: ^uint64(0), Ordinal: ^uint64(0)}
	prior, err := v.Predecessor(key)
	if err != nil && err != io.EOF {
		return 0, 0, err
	}
	if prior.Space == paged.Expiry {
		last = int64(prior.Owner ^ signBit)
	}
	later, err := v.Next(key)
	if err != nil && err != io.EOF {
		return 0, 0, err
	}
	if later.Space == paged.Expiry {
		next = int64(later.Owner ^ signBit)
	}
	return last, next, nil
}

func updateDemand(b *paged.Batch, group uint64, src DemandSource, remove bool) error {
	key := src.key(group)
	v := b.View()
	var old DemandSource
	var prior bytes.Buffer
	err := v.Copy(key, &prior)
	if err == nil {
		if json.Unmarshal(prior.Bytes(), &old) != nil || old.ID != src.ID || old.key(group) != key {
			return paged.ErrCorrupt
		}
		if !remove && (old == src || group == DemandLatest && old.Order > src.Order || group == DemandUse && old.Expiry >= src.Expiry) {
			return nil
		}
		if group == DemandUse {
			if err := b.Delete(expiryKey(old.Expiry, src.ID)); err != nil {
				return err
			}
		}
	} else if !errors.Is(err, paged.ErrMissing) {
		return err
	} else if remove {
		return nil
	}
	root, err := DemandRoot(v)
	if err != nil {
		return err
	}
	// XOR is over unique, domain-separated leaf hashes, so the logical
	// root is independent of seed order and of intermediate revisions.
	toggle := func(raw []byte) {
		h := sha256.New()
		binary.Write(h, binary.BigEndian, key)
		h.Write(raw)
		for i, x := range h.Sum(nil) {
			root[i] ^= x
		}
	}
	if prior.Len() != 0 {
		toggle(prior.Bytes())
	}
	if remove {
		if err := b.Delete(key); err != nil {
			return err
		}
	} else {
		raw, err := json.Marshal(src)
		if err != nil {
			return err
		}
		toggle(raw)
		if err := b.Put(key, 0, int64(len(raw)), bytes.NewReader(raw)); err != nil {
			return err
		}
		if group == DemandUse {
			if err := b.Link(expiryKey(src.Expiry, src.ID), 0, key); err != nil {
				return err
			}
		}
	}
	return b.Put(paged.Key{Space: paged.Demand}, 0, 32, bytes.NewReader(root[:]))
}

func (s DemandSource) key(group uint64) paged.Key {
	if group != DemandJobs {
		return demandKey(group, s.ID)
	}
	s.Members = [33]byte{}
	raw, _ := json.Marshal(s)
	return demandKey(group, string(raw))
}

// Bit zero is the independent parent. Up to 256 children share one
// immutable range per class and resolved dependency version.
func (s DemandSource) Contributes(piece uint64) bool {
	return piece <= 256 && s.Members[piece/8]&(1<<(piece%8)) != 0
}

func (s DemandSource) Contributors() int {
	n := 0
	for _, mask := range s.Members {
		n += bits.OnesCount8(mask)
	}
	return n
}

func (s DemandSource) setMember(b *paged.Batch, piece uint64, add bool) error {
	if piece > 256 {
		return paged.ErrCorrupt
	}
	key := s.key(DemandJobs)
	var raw bytes.Buffer
	err := b.View().Copy(key, &raw)
	if err == nil {
		var prior DemandSource
		if json.Unmarshal(raw.Bytes(), &prior) != nil {
			return paged.ErrCorrupt
		}
		s.Members = prior.Members
		if prior != s {
			return paged.ErrCorrupt
		}
	} else if !errors.Is(err, paged.ErrMissing) {
		return err
	}
	if add == s.Contributes(piece) {
		return paged.ErrCorrupt
	}
	s.Members[piece/8] ^= 1 << (piece % 8)
	return updateDemand(b, DemandJobs, s, s.Contributors() == 0)
}

func indexDemandJob(b *paged.Batch, j *PagedJob) error {
	src := DemandSource{ID: j.ID, Class: j.Spec.Class, Digest: j.Spec.ExtensionDigest, Manifest: j.ManifestOwner(), Dependency: j.DependencyRef}
	if j.PieceNumber != 0 {
		src.ID = j.Parent
	}
	key := demandKey(DemandJobs, j.ID)
	key.Space = paged.DemandMember
	var old DemandSource
	var raw bytes.Buffer
	err := b.View().Copy(key, &raw)
	live := NeedsInputs(j.State)
	if err == nil {
		if json.Unmarshal(raw.Bytes(), &old) != nil {
			return paged.ErrCorrupt
		}
		if live && old == src {
			return nil
		}
		if err := old.setMember(b, j.PieceNumber, false); err != nil {
			return err
		}
		if !live {
			return b.Delete(key)
		}
	} else if !errors.Is(err, paged.ErrMissing) {
		return err
	}
	if !live {
		return nil
	}
	if err := src.setMember(b, j.PieceNumber, true); err != nil {
		return err
	}
	data, err := json.Marshal(src)
	if err != nil {
		return err
	}
	return b.Put(key, 0, int64(len(data)), bytes.NewReader(data))
}

func NeedsInputs(state contract.JobState) bool {
	return state == contract.StateQueued || state == contract.StateRunning || state == contract.StateStopping
}

func LatestRegistration(v *paged.View, name string) (string, error) {
	var data bytes.Buffer
	if err := v.Copy(demandKey(DemandLatest, name), &data); err != nil {
		return "", err
	}
	var src DemandSource
	if err := json.Unmarshal(data.Bytes(), &src); err != nil || src.ID != name || src.Digest == "" {
		return "", paged.ErrCorrupt
	}
	return src.Digest, nil
}

func IndexRegistration(b *paged.Batch, name, digest string, order uint64) error {
	return updateDemand(b, DemandLatest, DemandSource{ID: name, Digest: digest, Order: order}, false)
}

func indexUse(b *paged.Batch, digest string, ended time.Time) error {
	if digest == "" {
		return nil
	}
	return updateDemand(b, DemandUse, DemandSource{ID: digest, Digest: digest, Expiry: ended.Add(ProductionRetention).UnixNano()}, false)
}

func (t *PagedTx) productionUse(a *PagedAttempt) error {
	if a.StartedAt == nil || a.EndedAt == nil {
		return nil
	}
	v := t.b.View()
	k, err := PagedData(v, Jobs, a.Ref.Job)
	if err != nil {
		return err
	}
	control := paged.Key{Space: paged.JobSpec, Owner: k.Seq, Seq: 1}
	r, err := v.Seek(control)
	if err != nil && err != io.EOF {
		return err
	}
	if r.Key == control {
		k = control
	}
	var j PagedJob
	var raw bytes.Buffer
	if err := v.Copy(k, &raw); err != nil {
		return err
	}
	if err := json.Unmarshal(raw.Bytes(), &j); err != nil {
		return err
	}
	if j.Spec.Class != "production" {
		return nil
	}
	return indexUse(t.b, j.Spec.ExtensionDigest, *a.EndedAt)
}

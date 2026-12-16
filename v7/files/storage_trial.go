package files

import (
	"context"
	"errors"
	"fmt"
	"hash"
	"io"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"

	"mycelium/v7/contract"
)

// StorageTrial rehearses roles on disposable roots only. Its inventory and
// route changes stand in for future replicated metadata. It never joins a
// queue, touches an installed worker or treats a cache as a durable copy.
type StorageTrial struct {
	mu       sync.Mutex   // topology and catalog only
	writers  sync.Mutex   // serialize disposable copies, never check-ins
	bases    []*trialBase // preferred order: authorized NAS, steady, part-time
	required int
	revision uint64 // catalog changes during learner coverage verification
	epoch    context.Context
	cancel   context.CancelFunc
	objects  map[string]trialObject // final SHA or "prefix/"+upload SHA
	budget   *NASCopyBudget
}

type trialObject struct {
	ref    contract.FileRef
	copies []*trialBase
}

type trialBase struct {
	baseRoute
	*baseRoot
	online, voter, learner bool
}

func NewStorageTrial(root, layout string, hosts []string) (*StorageTrial, error) {
	want := map[string]int{"single": 1, "three": 3, "nas": 5, "part-time": 5}
	if len(hosts) == 0 || len(hosts) != want[layout] {
		return nil, errors.New("simulated storage needs single (1), three (3), nas (5) or part-time (5) workers")
	}
	t := &StorageTrial{required: 1, objects: make(map[string]trialObject),
		budget: NewNASCopyBudget(4*mib, contract.SystemClock{})}
	t.epoch, t.cancel = context.WithCancel(context.Background())
	if layout == "nas" {
		hosts = append([]string{"nas"}, hosts...)
	}
	voters := 0
	for i, host := range hosts {
		worker := contract.Inventory{Role: "node", Personal: layout == "part-time" && i >= 3}
		if err := t.add(root, host, worker); err != nil {
			t.Close()
			return nil, err
		}
		if layout != "single" && host != "nas" && voters < 3 {
			t.bases[i].voter = true
			voters++
		}
	}
	return t, nil
}

func (t *StorageTrial) Close() error {
	t.cancel()
	var err error
	for _, b := range t.bases {
		err = errors.Join(err, b.root.Close())
	}
	return err
}

// Under mu. Cancel an in-flight copy even while waiting for a rate permit.
func (t *StorageTrial) invalidate() {
	t.cancel()
	t.epoch, t.cancel = context.WithCancel(context.Background())
}

// Bringing a second independent base online raises the requirement before
// starting backfill, including tus prefixes.
func (t *StorageTrial) add(root, host string, worker contract.Inventory) error {
	if !cleanName(host) || filepath.Base(host) != host {
		return errors.New("invalid simulated machine")
	}
	path := filepath.Join(root, host)
	candidate := StorageRoot{Role: "state", Path: path, Pool: "pool/" + host, Backing: []string{"disk/" + host}}
	if worker.Personal {
		// Both personal machines in the fixture have offered a disk.
		candidate.Role = "offer"
	} else if host == "nas" {
		candidate.Role, candidate.Mount = "share", root
	}
	layout := StorageLayout{Worker: worker, Roots: []StorageRoot{candidate}}
	if err := layout.discover(); err != nil {
		return err
	}
	base := layout.Roots[len(layout.Roots)-1]
	if base.Role == "state" {
		return errors.New("no eligible base")
	}
	if err := os.MkdirAll(path, 0700); err != nil {
		return err
	}
	b, _, err := openBase(path, "", "")
	if err != nil {
		return err
	}
	route := baseRoute{host, base.Pool, base.Backing}
	t.mu.Lock()
	for _, other := range t.bases {
		if route.independent(other.baseRoute) {
			t.required = 2
		}
	}
	t.bases = append(t.bases, &trialBase{baseRoute: route, baseRoot: b, online: true})
	t.invalidate()
	t.mu.Unlock()
	return t.backfill()
}

// Off only changes routing. Do not probe, wake or hold a sleeping machine.
func (t *StorageTrial) SetOnline(host string, online bool) error {
	t.mu.Lock()
	defer t.mu.Unlock()
	for _, b := range t.bases {
		if b.host == host {
			if b.online != online {
				b.online = online
				t.invalidate()
			}
			return nil
		}
	}
	return errors.New("unknown storage host")
}

func (t *StorageTrial) Warning() string {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.required == 1 {
		return "One copy · no failover"
	}
	var exposed int64
	for _, obj := range t.objects {
		if len(available(obj.copies)) < t.required {
			exposed += obj.ref.SizeBytes
		}
	}
	if exposed > 0 {
		return fmt.Sprintf("%d bytes below required coverage", exposed)
	}
	return ""
}

func available(bases []*trialBase) []*trialBase {
	var live []*trialBase
	for _, b := range bases {
		if b.online {
			live = append(live, b)
		}
	}
	return live
}

func trialName(key string) string {
	return strings.Replace(key, "prefix/", "upload-", 1)
}

func (t *StorageTrial) open(key string) (*trialRead, error) {
	t.mu.Lock()
	obj, ok := t.objects[key]
	epoch := t.epoch
	live := available(obj.copies)
	t.mu.Unlock()
	if !ok {
		return nil, nil
	}
	for _, b := range live {
		if epoch.Err() != nil {
			return nil, unavailable()
		}
		f, err := b.read(trialName(key), obj.ref)
		if err == nil {
			t.mu.Lock()
			current := epoch.Err() == nil && t.objects[key].ref == obj.ref
			t.mu.Unlock()
			if current {
				return f, nil
			}
			f.Close()
		}
	}
	return nil, unavailable()
}

func (t *StorageTrial) backfill() error {
	t.writers.Lock()
	defer t.writers.Unlock()
	t.mu.Lock()
	var keys []string
	for key, obj := range t.objects {
		if len(available(obj.copies)) < t.required {
			keys = append(keys, key)
		}
	}
	t.mu.Unlock()
	for _, key := range keys {
		f, err := t.open(key)
		if err != nil {
			return err
		}
		t.mu.Lock()
		ref := t.objects[key].ref
		t.mu.Unlock()
		if err := errors.Join(t.copy(key, f, ref, ref.SizeBytes), f.Close()); err != nil {
			return err
		}
	}
	return nil
}

func (t *StorageTrial) publish(key, path string, ref contract.FileRef, offset int64) error {
	t.writers.Lock()
	defer t.writers.Unlock()
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer f.Close()
	return t.copy(key, f, ref, offset)
}

func (t *StorageTrial) forget(key string) {
	t.writers.Lock()
	defer t.writers.Unlock()
	t.mu.Lock()
	epoch, live := t.epoch, available(t.bases)
	delete(t.objects, key)
	t.revision++
	t.mu.Unlock()
	removeTrialCopies(epoch, live, key)
}

func removeTrialCopies(epoch context.Context, live []*trialBase, key string) {
	for _, b := range live {
		if epoch.Err() == nil && b.check(0) == nil {
			_ = b.root.Remove(trialName(key))
		}
	}
}

// The caller holds writers. Snapshot routes before disk I/O and fence
// every chunk and the final publication against Off and role changes.
func (t *StorageTrial) copy(key string, f io.ReaderAt, ref contract.FileRef, offset int64) error {
	upload, partial := strings.CutPrefix(key, "prefix/")
	if !validSHA(upload) || !partial && key != ref.SHA256 {
		return ErrIntegrity
	}
	t.mu.Lock()
	epoch, required, live := t.epoch, t.required, available(t.bases)
	previous := t.objects["prefix/"+upload]
	t.mu.Unlock()
	if len(live) < required {
		return unavailable()
	}
	var copies []*trialBase
	for _, b := range live {
		if epoch.Err() != nil {
			return unavailable()
		}
		if len(copies) > 0 && !b.independent(copies[0].baseRoute) {
			continue
		}
		hasPrefix := slices.Contains(previous.copies, b)
		if partial {
			var start int64
			if hasPrefix {
				start = min(previous.ref.SizeBytes, offset)
			}
			if err := b.appendPrefix(epoch, trialName(key), f, start, ref, t.budget); err != nil {
				continue
			}
		} else {
			// Promote the complete prefix without copying it. A retry may
			// find the link already present. copy reopens and verifies it.
			if hasPrefix && previous.ref == ref {
				if err := b.check(0); err != nil {
					continue
				}
				if err := b.root.Link(trialName("prefix/"+key), key); err != nil && !errors.Is(err, os.ErrExist) {
					continue
				}
			}
			reader := io.NewSectionReader(f, 0, ref.SizeBytes)
			if err := b.copy(epoch, reader, ref, t.budget); err != nil {
				continue
			}
		}
		copies = append(copies, b)
		if len(copies) == required {
			break
		}
	}
	t.mu.Lock()
	if epoch.Err() != nil || len(copies) != required {
		t.mu.Unlock()
		return unavailable()
	}
	t.objects[key] = trialObject{ref, copies}
	t.revision++
	if !partial {
		delete(t.objects, "prefix/"+key)
	}
	t.mu.Unlock()
	if !partial && len(previous.copies) > 0 {
		removeTrialCopies(epoch, live, "prefix/"+key)
	}
	return nil
}

// AdmitLearner runs the seed/catch-up rehearsal without excluding serving
// work. Recheck trust, coverage, custody and capacity at the transition.
func (t *StorageTrial) AdmitLearner(host string, trusted bool, reserve uint64, free func() uint64, rehearse func() error) error {
	t.mu.Lock()
	i := slices.IndexFunc(t.bases, func(b *trialBase) bool { return b.host == host })
	epoch := t.epoch
	if !trusted || i < 0 || !t.bases[i].online || t.bases[i].voter || t.bases[i].learner || reserve == 0 {
		t.mu.Unlock()
		return errors.New("need a trusted live non-voting base and control reserve")
	}
	b := t.bases[i]
	t.mu.Unlock()
	if free() < reserve {
		return ErrNoRoom
	}
	if err := rehearse(); err != nil {
		return err
	}
	t.mu.Lock()
	objects, rev := maps.Clone(t.objects), t.revision
	t.mu.Unlock()
	for key, obj := range objects {
		for _, base := range obj.copies {
			t.mu.Lock()
			on := base.online && epoch.Err() == nil
			t.mu.Unlock()
			if !on {
				return unavailable()
			}
			f, err := base.read(trialName(key), obj.ref)
			if err != nil {
				return err
			}
			f.Close()
		}
	}
	if free() < reserve {
		return ErrNoRoom
	}
	if err := b.check(0); err != nil {
		return err
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if epoch.Err() != nil || rev != t.revision || t.required < 2 {
		return unavailable()
	}
	for _, obj := range t.objects {
		if len(available(obj.copies)) < t.required {
			return unavailable()
		}
	}
	b.learner = true
	t.invalidate()
	return nil
}

// OpenStore routes a dev store through the disposable catalog.
func (t *StorageTrial) OpenStore(root string, floor uint64, opts ...StoreOption) (*Store, error) {
	s, err := OpenStore(root, floor, opts...)
	if err == nil {
		s.local = trialStorage{s, t}
	}
	return s, err
}

type trialStorage struct {
	*Store
	trial *StorageTrial
}

func (s trialStorage) openStored(sha string, size int64) (*os.File, os.FileInfo, bool, error) {
	blob, err := s.trial.open(sha)
	if err != nil || blob == nil {
		gone, statErr := exists(s.gonePath(sha))
		return nil, nil, gone, errors.Join(err, statErr)
	}
	return checkedBlob(blob.file, size)
}

func (s trialStorage) install(ref contract.FileRef, path string, _ bool) error {
	if err := s.trial.publish(ref.SHA256, path, ref, 0); err != nil {
		return err
	}
	return errors.Join(unlink(s.gonePath(ref.SHA256)), unlink(path))
}

func (s trialStorage) removeStored(sha string) error {
	s.trial.forget(sha)
	return s.Store.removeStored(sha)
}

func (s trialStorage) savePrefix(next uploadState, previous int64, h hash.Hash) error {
	if next.Offset > previous {
		if err := s.trial.publish("prefix/"+next.SHA256, s.uploadPath(next.SHA256), prefixRef(h.Sum(nil), next.Offset), previous); err != nil {
			return err
		}
	}
	return s.writeUpload(next)
}

func (s trialStorage) clearUpload(sha string) {
	if err := removeUpload(os.Remove, s.uploadPath(sha)); err == nil {
		s.trial.forget("prefix/" + sha)
	}
}

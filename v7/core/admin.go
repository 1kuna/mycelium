package core

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"path"
	"slices"
	"strconv"
	"strings"
	"time"

	"gopkg.in/yaml.v3"

	"mycelium/v7/contract"
	"mycelium/v7/store"
)

// policyDoc is the r6.77 owner policy document (MY-01, MY-29, MY-68).
type policyDoc struct {
	Version int `yaml:"version"`
	Tiers   []struct {
		Name      string   `yaml:"name"`
		Selectors []string `yaml:"selectors"`
	} `yaml:"tiers"`
	Projects map[string]struct {
		DefaultCallPriority      string   `yaml:"default_call_priority,omitempty"`
		AllowedMachines          []string `yaml:"allowed_machines,omitempty"`
		MaxConcurrent            int      `yaml:"max_concurrent,omitempty"`
		Weight                   float64  `yaml:"weight"`
		MaxConcurrentExperiments int      `yaml:"max_concurrent_experiments"`
		MaxMemoryShare           float64  `yaml:"max_memory_share"`
	} `yaml:"projects"`
	Models yaml.Node `yaml:"models,omitempty"`
	Hosts  yaml.Node `yaml:"hosts,omitempty"`
}

// DefaultPolicy is the policy before an owner sets one.
const DefaultPolicy = `version: 1
tiers:
  - name: production
    selectors: ["*/production"]
  - name: interactive
    selectors: ["*/interactive"]
  - name: deadline
    selectors: ["*/deadline"]
  - name: experiment
    selectors: ["*/*"]
projects: {}
`

// parsePolicy reads one strict YAML policy document.
func parsePolicy(doc []byte) (contract.Policy, error) {
	if len(bytes.TrimSpace(doc)) == 0 {
		doc = []byte(DefaultPolicy)
	}
	var d policyDoc
	dec := yaml.NewDecoder(bytes.NewReader(doc))
	dec.KnownFields(true)
	if err := dec.Decode(&d); err != nil {
		return contract.Policy{}, fieldErr(contract.CodeRequestInvalid, "policy", "policy: "+err.Error())
	}
	var extra any
	if dec.Decode(&extra) != io.EOF {
		return contract.Policy{}, fieldErr(contract.CodeRequestInvalid, "policy", "policy is one YAML document")
	}
	if d.Version != 1 || len(d.Tiers) == 0 {
		return contract.Policy{}, fieldErr(contract.CodeRequestInvalid, "policy", "policy requires version 1 and ordered tiers")
	}
	p := contract.Policy{Weights: map[string]float64{}, Allow: map[string][]string{}, Limits: map[string]int{}}
	for _, t := range d.Tiers {
		if strings.TrimSpace(t.Name) == "" || slices.ContainsFunc(p.Tiers, func(x contract.Tier) bool { return x.Name == t.Name }) || len(t.Selectors) == 0 {
			return contract.Policy{}, fieldErr(contract.CodeRequestInvalid, "policy", "tiers require unique names and selectors")
		}
		for _, s := range t.Selectors {
			project, class, ok := strings.Cut(s, "/")
			_, e1 := path.Match(project, "")
			_, e2 := path.Match(class, "")
			if !ok || project == "" || class == "" || strings.Contains(class, "/") || e1 != nil || e2 != nil {
				return contract.Policy{}, fieldErr(contract.CodeRequestInvalid, "policy", fmt.Sprintf("selector %q requires project/class", s))
			}
		}
		p.Tiers = append(p.Tiers, contract.Tier{Name: t.Name, Selectors: t.Selectors})
	}
	if !slices.Contains(p.Tiers[len(p.Tiers)-1].Selectors, "*/*") {
		return contract.Policy{}, fieldErr(contract.CodeRequestInvalid, "policy", "the final tier requires the catch-all */*")
	}
	for name, pp := range d.Projects {
		if pp.Weight > 0 {
			p.Weights[name] = pp.Weight
		}
		if len(pp.AllowedMachines) > 0 {
			p.Allow[name] = pp.AllowedMachines
		}
		if pp.MaxConcurrent > 0 {
			p.Limits[name] = pp.MaxConcurrent
		}
	}
	return p, nil
}

// Policy returns the owner policy and its YAML document.
func (q *Queue) Policy(ctx context.Context) (contract.Policy, []byte, error) {
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.policy, q.policyYAML(), nil
}

func (q *Queue) policyYAML() []byte {
	doc := q.policyDoc.YAML
	if doc == "" {
		doc = DefaultPolicy
	}
	return []byte(doc)
}

// SetPolicy replaces the policy when ifRevision is the current revision.
func (q *Queue) SetPolicy(ctx context.Context, doc []byte, ifRevision uint64) (contract.Policy, error) {
	p, err := parsePolicy(doc)
	if err != nil {
		return contract.Policy{}, err
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.local().setPolicy(p, doc, ifRevision)
}

func (q decision) setPolicy(p contract.Policy, doc []byte, ifRevision uint64) (contract.Policy, error) {
	if ifRevision != q.policyDoc.Revision {
		return contract.Policy{}, apiErr(409, contract.CodePolicyRevision, fmt.Sprintf("policy revision changed; current revision %d", q.policyDoc.Revision))
	}
	next := store.PolicyDoc{Revision: q.policyDoc.Revision + 1, YAML: string(doc)}
	p.Revision = next.Revision
	err := q.change(func(w *txn) error {
		w.kick = true
		w.extra = append(w.extra, func(tx *store.Tx) error { return tx.Put(store.Policies, "policy", next) })
		w.afterInstall = func() { q.policy, q.policyDoc = p, next }
		return nil
	})
	if err != nil {
		return contract.Policy{}, err
	}
	return p, nil
}

// Parity lists production parity approvals (MY-19, MY-51).
func (q *Queue) Parity(ctx context.Context) ([]contract.ParityApproval, error) {
	return q.local().parity()
}

func (q queueView) parity() ([]contract.ParityApproval, error) {
	out := []contract.ParityApproval{}
	err := q.read(func(tx *store.Tx) error {
		return tx.Scan(store.Parity, "", nil, func(_ string, data []byte) error {
			var p contract.ParityApproval
			err := json.Unmarshal(data, &p)
			out = append(out, p)
			return err
		})
	})
	return out, err
}

// SetParity adds or removes one approval. Approvals name a machine kind.
func (q *Queue) SetParity(ctx context.Context, p contract.ParityApproval, remove bool) error {
	change, err := parityChange(p, remove)
	if err != nil {
		return err
	}
	return q.write(change)
}

func parityChange(p contract.ParityApproval, remove bool) (func(*store.Tx) error, error) {
	if p.Project == "" || p.Work == "" || p.Kind == "" || !remove && strings.TrimSpace(p.Evidence) == "" {
		return nil, fieldErr(contract.CodeRequestInvalid, "parity", "parity names project, work, kind and evidence")
	}
	id := p.Project + "\x00" + p.Work + "\x00" + p.Kind
	return func(tx *store.Tx) error {
		if remove {
			return tx.Delete(store.Parity, id)
		}
		return tx.Put(store.Parity, id, p)
	}, nil
}

// write commits a change that touches no job, attempt or machine.
func (q *Queue) write(fn func(*store.Tx) error) error {
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.local().writeRow(fn)
}

func (q decision) writeRow(fn func(*store.Tx) error) error {
	return q.change(func(w *txn) error { w.extra = append(w.extra, fn); return nil })
}

// Setting returns an opaque setting, or nil when unset.
func (q *Queue) Setting(ctx context.Context, key string) ([]byte, error) {
	var v []byte
	err := q.db.Read(func(tx *store.Tx) error {
		var err error
		v, err = readSetting(tx, key)
		return err
	})
	return v, err
}

func readSetting(tx *store.Tx, key string) ([]byte, error) {
	var v json.RawMessage
	_, err := tx.Get(store.Settings, key, &v)
	return v, err
}

// SetSetting stores an opaque JSON setting; an empty value deletes it.
func (q *Queue) SetSetting(ctx context.Context, key string, value []byte) error {
	change, err := settingChange(key, value)
	if err != nil {
		return err
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.tx(change)
}

func settingChange(key string, value []byte) (func(*txn) error, error) {
	if key == "" || len(value) > 0 && !json.Valid(value) {
		return nil, fieldErr(contract.CodeRequestInvalid, "setting", "a setting has a key and a JSON value")
	}
	var release contract.FleetRelease
	if key == contract.SettingRelease && len(value) > 0 {
		if err := json.Unmarshal(value, &release); err != nil {
			return nil, fieldErr(contract.CodeRequestInvalid, "setting", "the fleet release setting is not a release")
		}
	}
	return func(w *txn) error {
		if key == contract.SettingRelease {
			w.fleet = &release
		}
		w.extra = append(w.extra, func(tx *store.Tx) error {
			if len(value) == 0 {
				return tx.Delete(store.Settings, key)
			}
			return tx.Put(store.Settings, key, json.RawMessage(value))
		})
		return nil
	}, nil
}

// SetReceiver registers a project's webhook receiver. The write publishes
// a receiver event so the new registration can bypass the old backoff.
func (q *Queue) SetReceiver(ctx context.Context, project, name string, r contract.Receiver) error {
	change, err := receiverChange(project, name, r)
	if err != nil {
		return err
	}
	return q.write(change)
}

func receiverChange(project, name string, r contract.Receiver) (func(*store.Tx) error, error) {
	if project == "" || name == "" || strings.Contains(project, "/") || strings.Contains(name, "/") || r.URL == "" {
		return nil, fieldErr(contract.CodeRequestInvalid, "receiver", "a receiver has a project, a name and a URL")
	}
	if !r.ValidSubscription() {
		return nil, fieldErr(contract.CodeRequestInvalid, "receiver", "a receiver has a supported event and class filter")
	}
	r.Registration = newID()
	return func(tx *store.Tx) error { return tx.Put(store.Receivers, project+"/"+name, r) }, nil
}

// Receiver returns a project's registered webhook receiver.
func (q *Queue) Receiver(ctx context.Context, project, name string) (contract.Receiver, error) {
	return q.local().receiver(project, name)
}

func (q queueView) receiver(project, name string) (contract.Receiver, error) {
	var r contract.Receiver
	found := false
	err := q.read(func(tx *store.Tx) (err error) {
		found, err = tx.Get(store.Receivers, project+"/"+name, &r)
		return err
	})
	if err == nil && !found {
		err = apiErr(404, "receiver_unknown", "no webhook receiver "+name+" is registered for project "+project)
	}
	return r, err
}

// AddExtension registers an extension. A name and version are frozen to
// one digest.
func (q *Queue) AddExtension(ctx context.Context, e contract.Extension) (contract.ExtensionRegistration, error) {
	e, err := q.cfg.Register(e)
	if err != nil {
		return contract.ExtensionRegistration{}, err
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.local().addExtension(e, q.db.Seq)
}

func (q decision) addExtension(e contract.Extension, sequence func() uint64) (contract.ExtensionRegistration, error) {
	for _, old := range q.exts {
		if old.Name == e.Name && old.Version == e.Version && old.Digest != e.Digest {
			return contract.ExtensionRegistration{}, apiErr(409, "extension_version_conflict",
				fmt.Sprintf("%s@%s is frozen with digest %s; incoming digest %s conflicts; bump the version", e.Name, e.Version, old.Digest, e.Digest))
		}
	}
	if _, ok := q.exts[e.Digest]; ok {
		return contract.ExtensionRegistration{OK: true}, nil
	}
	row := store.RegisteredExtension{Extension: e, RegistrationOrder: sequence() + 1}
	err := q.change(func(w *txn) error {
		w.see = append(w.see, extensionFiles(e)...)
		w.extra = append(w.extra, func(tx *store.Tx) error { return tx.Put(store.Extensions, e.Digest, row) })
		w.afterInstall = func() {
			q.exts[e.Digest] = e
			q.latestExt[e.Name] = e.Digest
		}
		return nil
	})
	if err != nil {
		return contract.ExtensionRegistration{}, err
	}
	return contract.ExtensionRegistration{OK: true}, nil
}

func extensionFiles(e contract.Extension) []contract.FileRef {
	out := refs(e.Assets)
	if e.FilesRef != nil {
		out = append(out, *e.FilesRef)
	}
	for _, v := range e.Variants {
		for _, r := range v.Environments {
			out = append(out, refs(r.Assets)...)
			if r.FilesRef != nil {
				out = append(out, *r.FilesRef)
			}
		}
	}
	return out
}

// Extension returns a registered extension by digest or name@version.
func (q *Queue) Extension(ctx context.Context, digest string) (contract.Extension, error) {
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.extension(digest)
}

func (q *Queue) extension(digest string) (contract.Extension, error) {
	if e, ok := q.exts[digest]; ok {
		return e, nil
	}
	name, version, _ := strings.Cut(digest, "@")
	for _, e := range q.exts {
		if e.Name == name && e.Version == version {
			return e, nil
		}
	}
	return contract.Extension{}, apiErr(404, "extension_unknown", "extension is unknown")
}

// Extensions lists every registered extension by name and version, without
// its files.
func (q *Queue) Extensions(ctx context.Context) ([]contract.Extension, error) {
	q.mu.Lock()
	return q.extensions()
}

// extensions releases q.mu before sorting.
func (q *Queue) extensions() ([]contract.Extension, error) {
	out := make([]contract.Extension, 0, len(q.exts))
	for _, e := range q.exts {
		e.Files = nil
		out = append(out, e)
	}
	q.mu.Unlock()
	slices.SortFunc(out, func(a, b contract.Extension) int {
		return strings.Compare(a.Name+"@"+a.Version, b.Name+"@"+b.Version)
	})
	return out, nil
}

// IndexedFile identifies a blob from the same durable index retention uses.
func (q *Queue) IndexedFile(sha string) (contract.FileRef, bool, error) {
	return q.local().indexedFile(sha)
}

func (q queueView) indexedFile(sha string) (contract.FileRef, bool, error) {
	var row store.File
	var found bool
	err := q.read(func(tx *store.Tx) error {
		var err error
		found, err = tx.Get(store.Files, sha, &row)
		return err
	})
	return row.FileRef, found, err
}

// OldestFiles snapshots age order without q.mu or any filesystem I/O in
// the database transaction. The caller decides which copies reside locally.
func (q *Queue) OldestFiles() ([]contract.FileRef, error) {
	return q.local().oldestFiles()
}

func (q queueView) oldestFiles() ([]contract.FileRef, error) {
	var refs []contract.FileRef
	err := q.scanOldestFiles(func(ref contract.FileRef) { refs = append(refs, ref) })
	return refs, err
}

func (q queueView) scanOldestFiles(visit func(contract.FileRef)) error {
	return q.read(func(tx *store.Tx) error {
		return tx.Scan(store.Files, "1 ORDER BY seen, id", nil, func(_ string, data []byte) error {
			var row store.File
			if err := json.Unmarshal(data, &row); err != nil {
				return err
			}
			visit(row.FileRef)
			return nil
		})
	})
}

// CondemnFiles fences old files held by no live job, checkpoint, or
// extension. The index rows stay until FinishFileSweep confirms unlink.
// A submit, result or checkpoint that saw a condemned file retries.
//
// The index scan runs outside q.mu. Candidates are rechecked under the lock
// against live holders and files named while the scan ran.
func (q *Queue) CondemnFiles(ctx context.Context, before time.Time) ([]contract.FileRef, error) {
	q.sweep.Lock() // one pass owns the epoch and the named set
	defer q.sweep.Unlock()
	q.mu.Lock()
	q.epoch++
	for sha := range q.condemned {
		q.fence[sha] = q.epoch
	}
	q.condemned = map[string]bool{}
	// A finished job holds its files for the retention after it finished;
	// finishing names them again, so their seen time is that recent.
	if q.cfg.FileRetention == 0 {
		before = time.Time{} // keep everything
	} else if kept := q.clock.Now().Add(-q.cfg.FileRetention); kept.Before(before) {
		before = kept
	}
	q.sweepBefore = before
	if before.IsZero() {
		q.mu.Unlock()
		return nil, nil
	}
	q.named = map[string]bool{}
	q.mu.Unlock()

	var found []contract.FileRef
	err := q.db.Read(func(tx *store.Tx) error {
		return tx.Scan(store.Files, "seen < ?", []any{before.UnixNano()}, func(id string, data []byte) error {
			var f store.File
			if err := json.Unmarshal(data, &f); err != nil {
				return err
			}
			found = append(found, f.FileRef)
			return nil
		})
	})

	q.mu.Lock()
	named := q.named
	q.named = nil
	if err != nil {
		q.mu.Unlock()
		return nil, err
	}
	held := q.held()
	var out []contract.FileRef
	for _, f := range found {
		if !held[f.SHA256] && !named[f.SHA256] {
			out = append(out, f)
			q.condemned[f.SHA256], q.fence[f.SHA256] = true, q.epoch
		}
	}
	q.mu.Unlock()

	return out, nil
}

// FinishFileSweep removes index rows only for files whose bytes were removed.
// An upload that landed during the sweep can name its digest again, so a
// newer row survives. Failed unlinks and interrupted passes remain indexed.
func (q *Queue) FinishFileSweep(_ context.Context, removed []contract.FileRef) error {
	q.sweep.Lock()
	defer q.sweep.Unlock()
	q.mu.Lock()
	fenced := q.condemned
	q.mu.Unlock()
	defer func() {
		q.mu.Lock()
		q.epoch++
		for sha := range fenced {
			q.fence[sha] = q.epoch
		}
		q.condemned = map[string]bool{}
		q.mu.Unlock()
	}()
	for rows := range slices.Chunk(removed, condemnBatch) {
		_, err := q.db.Write(func(tx *store.Tx) error {
			for _, f := range rows {
				if !fenced[f.SHA256] {
					continue
				}
				var row store.File
				ok, err := tx.Get(store.Files, f.SHA256, &row)
				if err != nil {
					return err
				}
				if ok && row.Seen.Before(q.sweepBefore) {
					if err := tx.Delete(store.Files, f.SHA256); err != nil {
						return err
					}
				}
			}
			return nil
		})
		if err != nil {
			return err
		}
	}
	return nil
}

// condemnBatch is the index rows one write transaction deletes: a check-in's
// commit waits behind at most one batch, not the whole expired backlog.
const condemnBatch = 1000

// held is every file a live job, attempt or extension holds, and the outputs
// of every live fan-out parent's finished pieces. Caller holds q.mu.
func (q *Queue) held() map[string]bool {
	held := map[string]bool{}
	hold := func(rs []contract.FileRef) {
		for _, r := range rs {
			held[r.SHA256] = true
		}
	}
	for _, j := range q.jobs {
		hold(refs(stored(j.Spec)))
		hold(refs(j.Outputs))
		if j.Dependency != nil {
			hold(refs(j.Dependency.Files))
		}
		if c := j.Checkpoint; c != nil {
			hold(append(refs(c.Files), c.Marker))
		}
	}
	for _, out := range q.pieces {
		hold(refs(out.files))
	}
	for _, a := range q.attempts {
		hold(refs(a.Kept))
	}
	for _, e := range q.exts {
		hold(extensionFiles(e))
	}
	return held
}

func itoa(n int) string { return strconv.Itoa(n) }

func atoi64(s string) int64 {
	n, _ := strconv.ParseInt(s, 10, 64)
	return n
}

func unmarshal(data []byte, v any) error { return json.Unmarshal(data, v) }

// FileReused is a sender's reuse of stored bytes in place of an upload. It
// names them like a commit does, so their retention age starts again and a
// sweep scanning the index keeps them. The bytes are checked outside the
// lock and the fence inside it: bytes retention condemned, or whose
// condemnation changed during the check, are refused as retryable, and the
// sender's retry after the removal finds them gone and uploads them. It
// reports false when the bytes are not stored.
func (q *Queue) FileReused(ctx context.Context, ref contract.FileRef) (bool, error) {
	if q.cfg.Blobs == nil {
		return false, nil
	}
	q.mu.Lock()
	epoch := q.epoch
	q.mu.Unlock()
	ok, err := q.cfg.Blobs.Stat(ctx, ref)
	if err != nil || !ok {
		return false, err
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	if err := q.fenced("file", epoch, contract.FileManifest{"file": ref}); err != nil {
		return false, err
	}
	return true, q.tx(func(w *txn) error {
		w.see = append(w.see, ref)
		return nil
	})
}

// FileStored indexes bytes the store just placed, so an upload no job ever
// names is condemned after retention too. It leaves a condemnation in place:
// the sweep that condemned the digest may not have removed it yet, and its
// removal would take these fresh bytes with it. A submit naming them stays
// refused as retryable until that sweep ends the condemnation, after which
// the client's retry finds them or uploads again.
func (q *Queue) FileStored(ctx context.Context, ref contract.FileRef) error {
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.tx(func(w *txn) error {
		w.see = append(w.see, ref)
		return nil
	})
}

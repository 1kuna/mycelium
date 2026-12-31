package core

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"

	"slices"
	"strconv"
	"strings"
	"time"

	"gopkg.in/yaml.v3"

	"mycelium/v7/contract"
	"mycelium/v7/store"
)

// policyDoc is the r6.77 owner policy document.
type policyDoc struct {
	ExtensionDeviceHolds []contract.ExtensionDeviceHold `yaml:"extension_device_holds,omitempty"`
	Version              int                            `yaml:"version"`
	// Legacy documents include class selectors and project weights.
	Tiers    yaml.Node `yaml:"tiers"`
	Projects map[string]struct {
		DefaultCallPriority string `yaml:"default_call_priority,omitempty"`
		Classes             map[string]struct {
			AllowedMachines []string `yaml:"allowed_machines"`
		} `yaml:"classes,omitempty"`
		AllowedMachines []string `yaml:"allowed_machines,omitempty"`
		StoredOn        []string `yaml:"stored_on,omitempty"`
		Weight          float64  `yaml:"weight"`
		// Read old policy files, including those retained for rollback.
		LegacyConcurrent            int     `yaml:"max_concurrent,omitempty"`
		LegacyConcurrentExperiments int     `yaml:"max_concurrent_experiments,omitempty"`
		LegacyMemoryShare           float64 `yaml:"max_memory_share,omitempty"`
	} `yaml:"projects"`
	Queue struct {
		Never []string `yaml:"never,omitempty"` // machines that hold no copy of the queue
	} `yaml:"queue,omitempty"`
	Machines map[string]struct {
		Classes []string `yaml:"classes"`
	} `yaml:"machines,omitempty"`
	Models yaml.Node `yaml:"models,omitempty"`
	Hosts  yaml.Node `yaml:"hosts,omitempty"`
}

// DefaultPolicy is the policy before an owner sets one.
const DefaultPolicy = contract.DefaultPolicy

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
	if d.Version != 1 {
		return contract.Policy{}, fieldErr(contract.CodeRequestInvalid, "policy", "policy requires version 1")
	}
	p := contract.Policy{Allow: map[string][]string{}}
	for _, h := range d.ExtensionDeviceHolds {
		if !contract.ValidSHA(h.Digest) || h.Machine == "" || h.Identity == "" || strings.TrimSpace(h.Machine) != h.Machine || strings.TrimSpace(h.Identity) != h.Identity {
			return contract.Policy{}, fieldErr(contract.CodeRequestInvalid, "policy", "extension_device_holds requires an exact machine, physical identity and lowercase SHA-256 digest")
		}
	}
	p.ExtensionDeviceHolds, p.QueueNever = d.ExtensionDeviceHolds, d.Queue.Never
	for _, name := range slices.Sorted(maps.Keys(d.Projects)) {
		pp := d.Projects[name]
		if len(pp.AllowedMachines) > 0 {
			p.Allow[name] = pp.AllowedMachines
		}
		if pp.StoredOn != nil { // an empty list leaves only the queue's own store
			if p.StoredOn == nil {
				p.StoredOn = map[string][]string{}
			}
			p.StoredOn[name] = pp.StoredOn
		}
		for _, class := range slices.Sorted(maps.Keys(pp.Classes)) {
			field := "projects." + name + ".classes." + class
			if !slices.Contains(contract.JobClasses(), class) {
				return contract.Policy{}, fieldErr(contract.CodeRequestInvalid, field, "unknown job class "+class)
			}
			machines := pp.Classes[class].AllowedMachines
			if len(machines) == 0 || slices.ContainsFunc(machines, func(machine string) bool { return strings.TrimSpace(machine) == "" }) {
				return contract.Policy{}, fieldErr(contract.CodeRequestInvalid, field+".allowed_machines", "a class rule requires a nonempty list of machine IDs")
			}
			if p.ClassAllow == nil {
				p.ClassAllow = map[string]map[string][]string{}
			}
			if p.ClassAllow[name] == nil {
				p.ClassAllow[name] = map[string][]string{}
			}
			p.ClassAllow[name][class] = machines
		}
	}
	for machine, rule := range d.Machines {
		if strings.TrimSpace(machine) == "" || len(rule.Classes) == 0 {
			return contract.Policy{}, fieldErr(contract.CodeRequestInvalid, "machines", "a machine rule requires a machine ID and a nonempty list of job classes")
		}
		for _, class := range rule.Classes {
			if !slices.Contains(contract.JobClasses(), class) {
				return contract.Policy{}, fieldErr(contract.CodeRequestInvalid, "machines."+machine+".classes", "unknown job class "+class)
			}
		}
		if p.MachineClasses == nil {
			p.MachineClasses = map[string][]string{}
		}
		p.MachineClasses[machine] = rule.Classes
	}
	return p, nil
}

// SetupJobProject selects a declared project that lets the worker run a
// setup experiment. It tries the default project first.
func SetupJobProject(doc []byte, host string) (string, error) {
	p, err := parsePolicy(doc)
	if err != nil {
		return "", err
	}
	const class = "experiment"
	why := p.MachineRestriction("default", class, host)
	if why == "" {
		return "default", nil
	}
	var d policyDoc
	if err := yaml.Unmarshal(doc, &d); err != nil {
		return "", err
	}
	for _, project := range slices.Sorted(maps.Keys(d.Projects)) {
		if project != "" && p.MachineRestriction(project, class, host) == "" {
			return project, nil
		}
	}
	return "", fmt.Errorf("the job policy prevents a setup job on %s: %s. Allow an experiment job for this computer in one project, then repeat setup", host, why)
}

func (q *Queue) usePolicy(p contract.Policy) {
	q.policy = p
	if b, ok := q.cfg.Blobs.(copyKeeper); ok {
		b.UsePolicy(p)
	}
}

// withoutNewerRules is a valid doc less the rules that came after the first v7
// releases, or "" when it has none. A rule added to policyDoc belongs here too.
func withoutNewerRules(doc []byte) (string, error) {
	var d policyDoc
	if err := yaml.Unmarshal(doc, &d); err != nil {
		return "", err
	}
	newer := d.Machines != nil || len(d.Queue.Never) != 0
	d.Machines, d.Queue.Never = nil, nil
	d.Tiers, d.Models, d.Hosts = yaml.Node{}, yaml.Node{}, yaml.Node{} // nothing reads them, and one can refer to what goes
	for name, p := range d.Projects {
		newer = newer || p.StoredOn != nil
		p.StoredOn = nil
		d.Projects[name] = p
	}
	if !newer {
		return "", nil
	}
	out, err := yaml.Marshal(d)
	return string(out), err
}

func (q *Queue) policyAllows(s contract.Spec, machine string) bool {
	return q.policy.MachineRestriction(s.Project, s.EffectiveClass(), machine) == "" && q.policy.ValidateTranslation(s) == nil
}

// Policy returns the owner policy and its YAML document.
func (q *Queue) Policy(ctx context.Context) (contract.Policy, []byte, error) {
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.policy, q.policyYAML(), nil
}

func (q *Queue) policyYAML() []byte {
	doc := q.policyDoc.Text()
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
	if ifRevision != q.policyDoc.Revision {
		return contract.Policy{}, apiErr(409, contract.CodePolicyRevision, fmt.Sprintf("policy revision changed; current revision %d", q.policyDoc.Revision))
	}
	next := store.PolicyDoc{Revision: q.policyDoc.Revision + 1, YAML: string(doc)}
	older, err := withoutNewerRules(doc)
	if err != nil {
		return contract.Policy{}, err
	}
	if older != "" {
		next.YAML, next.Full = older, next.YAML
	}
	err = q.tx(func(w *txn) error {
		w.kick = true
		w.extra = append(w.extra, func(tx *store.Tx) error { return tx.Put(store.Policies, "policy", next) })
		return nil
	})
	if err != nil {
		return contract.Policy{}, err
	}
	p.Revision = next.Revision
	q.policyDoc = next
	q.usePolicy(p)
	q.portAdvice = nil
	p.Warning = q.strangers(p)
	return p, nil
}

// strangers names the machines with a rule in p that never joined this queue:
// misspelled, or yet to join. Caller holds q.mu.
func (q *Queue) strangers(p contract.Policy) string {
	var unknown []string
	for _, machine := range slices.Sorted(maps.Keys(p.MachineClasses)) {
		if q.machines[machine] == nil {
			unknown = append(unknown, machine)
		}
	}
	if unknown == nil {
		return ""
	}
	return "machines: no machine named " + strings.Join(unknown, " or ") + " has joined, so that rule holds for none yet. Joined: " +
		strings.Join(slices.Sorted(maps.Keys(q.machines)), ", ")
}

// Parity lists production parity approvals.
func (q *Queue) Parity(ctx context.Context) ([]contract.ParityApproval, error) {
	var out []contract.ParityApproval
	err := q.read(func(tx *store.Tx) error {
		var err error
		out, err = loadApprovals(tx)
		return err
	})
	return out, err
}

func loadApprovals(tx *store.Tx) ([]contract.ParityApproval, error) {
	out := []contract.ParityApproval{}
	err := tx.Scan(store.Parity, "", nil, func(_ string, data []byte) error {
		var p contract.ParityApproval
		if err := json.Unmarshal(data, &p); err != nil {
			return err
		}
		out = append(out, p)
		return nil
	})
	return out, err
}

// SetParity adds or removes one approval. Approvals name a machine kind.
func (q *Queue) SetParity(ctx context.Context, p contract.ParityApproval, remove bool) error {
	if p.Project == "" || p.Work == "" || p.Kind == "" || !remove && strings.TrimSpace(p.Evidence) == "" {
		return fieldErr(contract.CodeRequestInvalid, "parity", "parity names project, work, kind and evidence")
	}
	id := p.Project + "\x00" + p.Work + "\x00" + p.Kind
	q.mu.Lock()
	defer q.mu.Unlock()
	err := q.tx(func(w *txn) error {
		w.kick = true
		w.extra = append(w.extra, func(tx *store.Tx) error {
			if remove {
				return tx.Delete(store.Parity, id)
			}
			return tx.Put(store.Parity, id, p)
		})
		return nil
	})
	if err != nil {
		return err
	}
	// Readers keep the previous slice with their inventory snapshot.
	q.approvals = slices.DeleteFunc(slices.Clone(q.approvals), func(old contract.ParityApproval) bool {
		return old.Project == p.Project && old.Work == p.Work && old.Kind == p.Kind
	})
	if remove {
		// A worker can check in before the next plan is published.
		// Retain each recipe and its claimants for failure settlement.
		builds := make(map[string][]*contract.Build, len(q.plan.Builds))
		for id, bs := range q.plan.Builds {
			for _, b := range bs {
				builds[id] = append(builds[id], &contract.Build{Recipe: b.Recipe, Jobs: b.Jobs})
			}
		}
		q.plan.Builds = builds
		q.plan.Prefetch = nil
	} else {
		q.approvals = append(q.approvals, p)
	}
	return nil
}

// write commits a change that touches no job, attempt or machine.
func (q *Queue) write(fn func(*store.Tx) error) error {
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.tx(func(w *txn) error { w.extra = append(w.extra, fn); return nil })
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
	if project == "" || name == "" || strings.Contains(project, "/") || strings.Contains(name, "/") || r.URL == "" {
		return fieldErr(contract.CodeRequestInvalid, "receiver", "a receiver has a project, a name and a URL")
	}
	if !r.ValidSubscription() {
		return fieldErr(contract.CodeRequestInvalid, "receiver", "a receiver has a supported event and class filter")
	}
	r.Registration = newID()
	return q.write(func(tx *store.Tx) error { return tx.Put(store.Receivers, project+"/"+name, r) })
}

// Receiver returns a project's registered webhook receiver.
func (q *Queue) Receiver(ctx context.Context, project, name string) (contract.Receiver, error) {
	return q.receiver(project, name)
}

func (q *Queue) receiver(project, name string) (contract.Receiver, error) {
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
	owners, files := map[string]int{contract.OwnerFleet: 1}, extensionFiles(e)
	q.mu.RLock()
	epoch := q.beginFileCheck()
	_, known := q.exts[e.Digest]
	q.mu.RUnlock()
	defer q.endFileCheck(epoch)
	if !known {
		// A sweep that finished before this epoch is only visible in the store.
		if q.cfg.Blobs != nil {
			for _, ref := range files {
				if err := q.checkAsset(ctx, assetName(e, ref), ref); err != nil {
					return contract.ExtensionRegistration{}, err
				}
			}
		}
		if err := q.protectFor(ctx, owners, files); err != nil {
			return contract.ExtensionRegistration{}, err
		}
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	for _, old := range q.exts {
		if old.Name == e.Name && old.Version == e.Version && old.Digest != e.Digest {
			return contract.ExtensionRegistration{}, apiErr(409, "extension_version_conflict",
				fmt.Sprintf("%s@%s is frozen with digest %s; incoming digest %s conflicts; bump the version", e.Name, e.Version, old.Digest, e.Digest))
		}
	}
	if _, ok := q.exts[e.Digest]; ok {
		return contract.ExtensionRegistration{OK: true}, nil
	}
	for _, ref := range files {
		if q.fileFenced(ref, epoch) {
			return contract.ExtensionRegistration{}, reupload("extension.files", assetName(e, ref), ref)
		}
	}
	row := store.RegisteredExtension{Extension: e, RegistrationOrder: q.writerSeq() + 1}
	err = q.tx(func(w *txn) error {
		w.nameFor(owners, files...)
		w.extra = append(w.extra, func(tx *store.Tx) error { return tx.Put(store.Extensions, e.Digest, row) })
		return nil
	})
	if err != nil {
		return contract.ExtensionRegistration{}, err
	}
	q.exts[e.Digest] = e
	q.latestExt[e.Name] = e.Digest
	q.demand.stale = true
	return contract.ExtensionRegistration{OK: true}, nil
}

// checkAsset refuses an extension's file that retention removed or that nothing
// can read now. One that was never stored may still come.
func (q *Queue) checkAsset(ctx context.Context, name string, ref contract.FileRef) error {
	ok, err := q.cfg.Blobs.Stat(ctx, ref)
	var api *contract.APIError
	if fileStoreUnavailable(err) && errors.As(err, &api) {
		named := *api
		named.Field = "extension.files"
		named.Message = fmt.Sprintf("file %q (%s) can't be read now: %s. If this goes on, upload it with myce file put and register again", name, ref.SHA256, api.Message)
		return &named
	}
	if ok || err != nil {
		return err
	}
	// Stat first: it also asks the machines that keep copies, which Expired doesn't.
	expired, err := q.cfg.Blobs.Expired(ctx, ref)
	if expired {
		return reupload("extension.files", name, ref)
	}
	return err
}

// assetName is what e calls ref.
func assetName(e contract.Extension, ref contract.FileRef) string {
	named := []contract.FileManifest{e.Assets}
	for _, v := range e.Variants {
		for _, r := range v.Environments {
			named = append(named, r.Assets)
		}
	}
	for _, assets := range named {
		for name, asset := range assets {
			if asset == ref {
				return name
			}
		}
	}
	return e.Name // one of its bundles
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
	row, found, err := q.file(sha)
	return row.FileRef, found, err
}

func (q *Queue) file(sha string) (row store.File, found bool, err error) {
	err = q.read(func(tx *store.Tx) error {
		var err error
		found, err = tx.Get(store.Files, sha, &row)
		return err
	})
	return row, found, err
}

// FileOwners names everyone a file was stored for. There are none while nothing
// has named an upload.
func (q *Queue) FileOwners(sha string) (map[string]int, error) {
	row, _, err := q.file(sha)
	return row.For, err
}

// ProjectOwners names the owners of all files of the projects that is picks, as
// far as the jobs here show.
func (q *Queue) ProjectOwners(is func(project string) bool) map[string]int {
	q.mu.RLock()
	defer q.mu.RUnlock()
	owners, picked := map[string]int{}, map[string]bool{}
	for _, j := range q.jobs {
		p := j.Spec.Project
		if _, asked := picked[p]; !asked {
			picked[p] = is(p)
		}
		if picked[p] {
			maps.Copy(owners, j.Spec.FileOwners())
		}
	}
	return owners
}

// OldestFiles snapshots age order without q.mu or any filesystem I/O in
// the database transaction. The caller decides which copies reside locally.
func (q *Queue) OldestFiles() ([]contract.FileRef, error) {
	files, err := q.OwnedFiles()
	refs := make([]contract.FileRef, len(files))
	for i, f := range files {
		refs[i] = f.FileRef
	}
	return refs, err
}

// FileLastUse reports when the index last saw a holder or upload.
func (q *Queue) FileLastUse(sha string) (time.Time, bool, error) {
	row, found, err := q.file(sha)
	return row.Seen, found, err
}

// FileIdle rechecks the working set and index just before routine demotion.
func (q *Queue) FileIdle(sha string, before time.Time) (bool, error) {
	at := q.eventCursor()
	seen, found, err := q.FileLastUse(sha)
	if err != nil || !found || seen.After(before) {
		return false, err
	}
	q.mu.RLock()
	defer q.mu.RUnlock()
	// A writer can name the file while the index lookup runs. Defer to the
	// next pass if any commit crossed that lookup or is still in flight.
	return q.pending == nil && q.eventCursor() == at && !q.held()[sha], nil
}

// OwnedFiles is OldestFiles with whose they are.
func (q *Queue) OwnedFiles() ([]contract.OwnedFile, error) {
	if err := q.nameOlderFiles(); err != nil {
		return nil, err
	}
	var refs []contract.OwnedFile
	err := q.read(func(tx *store.Tx) error {
		return tx.Scan(store.Files, "1 ORDER BY seen, id", nil, func(_ string, data []byte) error {
			var row store.File
			if err := json.Unmarshal(data, &row); err != nil {
				return err
			}
			refs = append(refs, row.OwnedFile)
			return nil
		})
	})
	return refs, err
}

// LiveCheckpoints are the files unfinished jobs would resume from.
func (q *Queue) LiveCheckpoints() ([]contract.FileRef, error) {
	q.mu.Lock()
	defer q.mu.Unlock()
	var out []contract.FileRef
	for _, j := range q.jobs {
		if !j.State.Terminal() {
			out = append(out, j.SavedFiles()...)
		}
	}
	return out, nil
}

// CondemnFiles fences files past retention or requested for early removal.
// A live or retained holder prevents removal in either case. The index rows
// stay until FinishFileSweep confirms unlink.
//
// The scan runs outside q.mu. New references during the scan are rechecked
// under the lock; after condemnation, they are refused as retryable.
func (q *Queue) CondemnFiles(ctx context.Context, before time.Time) ([]contract.FileRef, error) {
	q.sweep.Lock() // one pass owns the epoch and the named set
	defer q.sweep.Unlock()
	q.releaseCondemned()
	q.mu.Lock()
	// Ordinary age already accounts for finished holders: finishing names
	// their files again. Early removal needs to check those holders directly.
	retainAfter := store.Dropped.Add(1)
	if q.cfg.FileRetention == 0 {
		before = retainAfter
	} else {
		retainAfter = q.agedNow().Add(-q.cfg.FileRetention)
		if retainAfter.Before(before) {
			before = retainAfter
		}
		if legacy := store.Dropped.Add(1); before.Before(legacy) {
			before = legacy
		}
	}
	early := maps.Clone(q.saveOnly)
	q.sweepBefore = before
	q.named = map[string]bool{}
	q.mu.Unlock()

	var found []contract.FileRef
	drops := map[string]store.File{}
	var live map[string]bool
	var retained map[string]time.Time
	err := q.db.Read(func(tx *store.Tx) error {
		for sha, at := range early {
			if at.Before(before) {
				continue // already in the ordinary scan
			}
			var row store.File
			ok, err := tx.Get(store.Files, sha, &row)
			if err != nil {
				return err
			}
			if ok && !row.Drop && row.Seen.Equal(at) {
				found = append(found, row.FileRef)
			}
		}
		if err := tx.FileCandidates(before, func(f store.File) error {
			found = append(found, f.FileRef)
			if f.Seen.Equal(store.Dropped) || f.Drop && !f.Seen.Before(before) {
				drops[f.SHA256] = f
			}
			return nil
		}); err != nil {
			return err
		}
		if len(drops) == 0 {
			return nil
		}
		q.mu.RLock()
		live = q.held()
		q.mu.RUnlock()
		for sha := range drops {
			if live[sha] {
				delete(drops, sha)
			}
		}
		if len(drops) == 0 {
			return nil
		}
		var err error
		retained, err = retainedFiles(tx, retainAfter, drops)
		return err
	})
	if err == nil {
		err = q.clearRetainedDrops(drops, retained)
	}
	if err != nil {
		q.mu.Lock()
		q.named = nil
		q.mu.Unlock()
		return nil, err
	}
	// Holders and names are read under the lock; the backlog is filtered
	// outside it. Files named meanwhile are dropped when publishing.
	q.mu.Lock()
	named, held := maps.Clone(q.named), q.held()
	q.mu.Unlock()
	condemned := make(map[string]bool, len(found))
	for _, f := range found {
		sha := f.SHA256
		if !held[sha] && !live[sha] && retained[sha].IsZero() && !named[sha] {
			condemned[sha] = true
		}
	}
	q.mu.Lock()
	for sha := range q.named {
		delete(condemned, sha)
	}
	q.named, q.condemned = nil, condemned
	q.mu.Unlock()
	var out []contract.FileRef
	for _, f := range found {
		if condemned[f.SHA256] {
			out = append(out, f)
		}
	}
	return out, nil
}

type fileFenceBatch struct {
	epoch uint64
	files map[string]bool
}

// beginFileCheck protects the epoch until the caller rechecks its files or
// abandons the operation. The caller holds at least a read lock on q.mu.
func (q *Queue) beginFileCheck() uint64 {
	q.fileCheckMu.Lock()
	defer q.fileCheckMu.Unlock()
	q.fileChecks[q.epoch]++
	return q.epoch
}

func (q *Queue) endFileCheck(epoch uint64) {
	q.fileCheckMu.Lock()
	defer q.fileCheckMu.Unlock()
	q.fileChecks[epoch]--
	if q.fileChecks[epoch] == 0 {
		delete(q.fileChecks, epoch)
	}
}

// releaseCondemned ends the current condemnation. Each released file is
// fenced at the next epoch, so a caller that read its bytes before the
// release retries. Fences are written in short holds while the files are
// still condemned, then the epoch and the empty set publish together.
// Caller holds q.sweep.
func (q *Queue) releaseCondemned() {
	q.mu.Lock()
	old, next := q.condemned, q.epoch+1
	q.fileCheckMu.Lock()
	first := next
	for epoch := range q.fileChecks {
		first = min(first, epoch)
	}
	q.fileCheckMu.Unlock()
	if first == next {
		q.fence, q.condemned = map[string]uint64{}, map[string]bool{}
		q.epoch = next
		q.fileFenceHistory = nil
		q.mu.Unlock()
		return
	}
	q.mu.Unlock()
	q.pruneFileFences(first)
	for chunk := range slices.Chunk(slices.Collect(maps.Keys(old)), pruneBatch) {
		q.mu.Lock()
		for _, sha := range chunk {
			q.fence[sha] = next
		}
		q.mu.Unlock()
	}
	q.mu.Lock()
	q.epoch, q.condemned = next, map[string]bool{}
	q.mu.Unlock()
	if len(old) > 0 {
		q.fileFenceHistory = append(q.fileFenceHistory, fileFenceBatch{next, old})
	}
}

// New checks cannot start before first, so no check can use these fence
// entries. As in releaseCondemned, keep large batches out of a single lock hold.
func (q *Queue) pruneFileFences(first uint64) {
	keep := 0
	for _, batch := range q.fileFenceHistory {
		if batch.epoch > first {
			break
		}
		for chunk := range slices.Chunk(slices.Collect(maps.Keys(batch.files)), pruneBatch) {
			q.mu.Lock()
			for _, sha := range chunk {
				if q.fence[sha] == batch.epoch {
					delete(q.fence, sha)
				}
			}
			q.mu.Unlock()
		}
		keep++
	}
	q.fileFenceHistory = slices.Delete(q.fileFenceHistory, 0, keep)
}

// FilesDropped signals that a sweep can consider files for early removal.
func (q *Queue) FilesDropped() <-chan struct{} { return q.dropped }

// FinishFileSweep removes index rows only for files whose bytes were removed.
// An upload that landed during the sweep can name its digest again, so a
// newer row survives. Failed unlinks and interrupted passes remain indexed.
func (q *Queue) FinishFileSweep(_ context.Context, removed []contract.FileRef) error {
	q.sweep.Lock()
	defer q.sweep.Unlock()
	q.mu.Lock()
	fenced := q.condemned
	q.mu.Unlock()
	defer q.releaseCondemned()
	for rows := range slices.Chunk(removed, pruneBatch) {
		_, err := q.maintenance().Write(func(tx *store.Tx) error {
			for _, f := range rows {
				if !fenced[f.SHA256] {
					continue
				}
				var row store.File
				ok, err := tx.Get(store.Files, f.SHA256, &row)
				if err != nil {
					return err
				}
				if ok && (row.Drop || row.Seen.Before(q.sweepBefore) || row.Seen.Equal(q.saveOnly[f.SHA256])) {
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
		q.mu.Lock()
		for _, f := range rows {
			delete(q.saveOnly, f.SHA256)
			delete(q.fresh, f.SHA256)
		}
		q.mu.Unlock()
	}
	return nil
}

// retainedFiles finds when durable holders last kept a candidate. Finished
// jobs hold their files from completion. A live job's released attempt keeps
// its diagnostics from the attempt's end, even if the job has been reopened.
func retainedFiles(tx *store.Tx, after time.Time, candidates map[string]store.File) (map[string]time.Time, error) {
	held := map[string]time.Time{}
	hold := func(files []contract.FileRef, at time.Time) {
		for _, f := range files {
			if _, checking := candidates[f.SHA256]; checking && at.After(held[f.SHA256]) {
				held[f.SHA256] = at
			}
		}
	}
	finished := map[string]time.Time{}
	args := []any{after.UnixNano()}
	if err := tx.Jobs("finished >= ?", args, func(j *store.Job) error {
		finished[j.ID] = *j.FinishedAt
		hold(retainedJobFiles(j, stored(j.Spec)), *j.FinishedAt)
		return nil
	}); err != nil {
		return nil, err
	}
	err := tx.Attempts("job IN (SELECT id FROM jobs WHERE finished >= ? OR live = 1) AND json_type(CAST(data AS TEXT), '$.kept') IS NOT NULL", args, func(a *store.Attempt) error {
		at := finished[a.Ref.Job]
		if a.EndedAt != nil && a.EndedAt.After(at) {
			at = *a.EndedAt
		}
		if !at.Before(after) {
			hold(refs(a.Kept), at)
		}
		return nil
	})
	return held, err
}

// clearRetainedDrops puts confirmed holders back on ordinary retention. This
// also repairs legacy drop timestamps. Newer names and owners survive the
// scan, and another sweep need not read the job history for these requests.
func (q *Queue) clearRetainedDrops(candidates map[string]store.File, retained map[string]time.Time) error {
	for batch := range slices.Chunk(slices.Sorted(maps.Keys(retained)), pruneBatch) {
		_, err := q.maintenance().Write(func(tx *store.Tx) error {
			for _, sha := range batch {
				var row store.File
				ok, err := tx.Get(store.Files, sha, &row)
				if err != nil {
					return err
				}
				was := candidates[sha]
				if !ok || row.Drop != was.Drop || !row.Seen.Equal(was.Seen) {
					continue
				}
				row.Drop = false
				if row.Seen.Equal(store.Dropped) {
					row.Seen = retained[sha]
				}
				if err := tx.Put(store.Files, sha, row, row.Seen.UnixNano()); err != nil {
					return err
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

// HeldFiles snapshots the live working set for ordering local reclamation.
func (q *Queue) HeldFiles() map[string]bool {
	q.mu.RLock()
	defer q.mu.RUnlock()
	return q.held()
}

// NeedsLocalFile reports checkpoints an unfinished job can resume from.
func (q *Queue) NeedsLocalFile(sha string) bool {
	q.mu.RLock()
	defer q.mu.RUnlock()
	for _, j := range q.jobs {
		if !j.State.Terminal() && slices.ContainsFunc(j.SavedFiles(), func(ref contract.FileRef) bool { return ref.SHA256 == sha }) {
			return true
		}
	}
	return false
}

// CheckpointNeedsUpload reports a part that a worker was asked to resend.
func (q *Queue) CheckpointNeedsUpload(sha string) bool {
	q.mu.RLock()
	defer q.mu.RUnlock()
	for _, a := range q.attempts {
		if a.EndedAt == nil && slices.ContainsFunc(a.Sending, func(ref contract.FileRef) bool { return ref.SHA256 == sha }) {
			return true
		}
	}
	return false
}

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
		if inputsHeld(j, q.jobs[j.Parent]) {
			hold(refs(j.OwnInputs))
		} else {
			hold(refs(stored(j.Spec)))
		}
		hold(refs(j.Outputs))
		if j.Pipeline != nil && j.Pipeline.Prepared != nil {
			hold(refs(j.Pipeline.Prepared.Outputs))
		}
		if j.Dependency != nil {
			hold(refs(j.Dependency.Files))
		}
		hold(j.SavedFiles())
	}
	for _, out := range q.pieces {
		hold(refs(out.files))
	}
	for _, a := range q.attempts {
		hold(refs(a.Kept))
		if a.EndedAt == nil {
			hold(a.Sending)
		}
	}
	for _, e := range q.exts {
		hold(extensionFiles(e))
	}
	return held
}

// nameOlderFiles finds whose the files are that an earlier release recorded,
// which didn't note it: every job is still on record. One that none of them
// holds counts as unnamed. It can take a minute, so it holds no lock.
func (q *Queue) nameOlderFiles() error {
	if q.olderNamed.Load() {
		return nil
	}
	older := map[string]map[string]int{}
	name := func(owners map[string]int, files []contract.FileRef) {
		for _, f := range files {
			if found, ok := older[f.SHA256]; ok {
				maps.Copy(found, owners)
			}
		}
	}
	err := q.read(func(tx *store.Tx) error {
		err := tx.Scan(store.Files, "json_type(CAST(data AS TEXT), '$.for') IS NULL OR json_type(CAST(data AS TEXT), '$.for."+contract.OwnersEarlier+"') IS NOT NULL", nil, func(sha string, _ []byte) error {
			older[sha] = map[string]int{}
			return nil
		})
		if err != nil || len(older) == 0 {
			return err
		}
		specs := map[string]contract.Spec{}
		err = tx.Jobs("1", nil, func(j *store.Job) error {
			specs[j.ID] = j.Spec
			files := append(refs(stored(j.Spec)), refs(j.OwnInputs)...)
			files = append(append(files, refs(j.Outputs)...), j.SavedFiles()...)
			if j.Dependency != nil {
				files = append(files, refs(j.Dependency.Files)...)
			}
			name(j.Spec.FileOwners(), files)
			return nil
		})
		if err != nil {
			return err
		}
		return tx.Attempts("1", nil, func(a *store.Attempt) error {
			if s, ok := specs[a.Ref.Job]; ok {
				name(s.FileOwners(), append(refs(a.Kept), a.Sending...))
			}
			return nil
		})
	})
	if err != nil {
		return err
	}
	q.mu.RLock()
	for _, e := range q.exts {
		name(map[string]int{contract.OwnerFleet: 1}, extensionFiles(e))
	}
	q.mu.RUnlock()
	for part := range slices.Chunk(slices.Sorted(maps.Keys(older)), pruneBatch) {
		if _, err := q.maintenance().Write(func(tx *store.Tx) error {
			for _, sha := range part {
				var row store.File
				if ok, err := tx.Get(store.Files, sha, &row); !ok || err != nil {
					if err != nil {
						return err
					}
					continue
				}
				owners := older[sha]
				maps.Copy(owners, row.For) // named meanwhile
				delete(owners, contract.OwnersEarlier)
				row.For = owners
				if err := tx.Put(store.Files, sha, row, row.Seen.UnixNano()); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			return err
		}
	}
	q.olderNamed.Store(true)
	return nil
}

func atoi64(s string) int64 {
	n, _ := strconv.ParseInt(s, 10, 64)
	return n
}

func unmarshal(data []byte, v any) error { return json.Unmarshal(data, v) }

func (q *Queue) seeFile(ref contract.FileRef, upload bool) error {
	return q.tx(func(w *txn) error {
		w.upload = upload
		w.nameFor(nil, ref)
		return nil
	})
}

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
	q.mu.RLock()
	epoch := q.beginFileCheck()
	q.mu.RUnlock()
	defer q.endFileCheck(epoch)
	ok, err := q.cfg.Blobs.Stat(ctx, ref)
	if err != nil || !ok {
		return false, err
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	// A sender asks again when the answer is slow. Committing for each request
	// it gave up on would make the queue slower still.
	if err := ctx.Err(); err != nil {
		return false, err
	}
	if err := q.fenced("file", epoch, contract.FileManifest{"file": ref}); err != nil {
		return false, err
	}
	return true, q.seeFile(ref, false)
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
	return q.seeFile(ref, true)
}

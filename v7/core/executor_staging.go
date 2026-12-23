package core

import (
	"bytes"
	"encoding/json"
	"maps"
	"slices"

	"mycelium/v7/contract"
	environment "mycelium/v7/env"
	"mycelium/v7/internal/command"
	"mycelium/v7/internal/paged"
	"mycelium/v7/store"
)

type inventoryUpload struct {
	contract.WorkerEvidence
	Page *contract.StagingPage `json:"staging_page,omitempty"`
}

// Pages and ordinary reports have separate key spaces. Validate every
// edge against the already committed child before importing the parent.
func readStagingPage(v *paged.View, version contract.WorkerVersion) (contract.StagingPage, error) {
	var upload inventoryUpload
	if version.Bytes <= 0 || version.Bytes > contract.StagingPageBytes {
		return contract.StagingPage{}, command.ErrFormat
	}
	var raw bytes.Buffer
	if err := v.Copy(workerKey(workerStaging, version.Digest), &raw); err != nil {
		return contract.StagingPage{}, err
	}
	if contract.VersionOf(raw.Bytes()) != version || json.Unmarshal(raw.Bytes(), &upload) != nil || upload.Page == nil || !upload.Page.Valid() {
		return contract.StagingPage{}, paged.ErrCorrupt
	}
	return *upload.Page, nil
}

func (a *adminCommand) checkStaging(v *paged.View) error {
	read := func(version contract.WorkerVersion) (contract.StagingPage, error) { return readStagingPage(v, version) }
	if a.stagingRoot != nil {
		_, err := read(*a.stagingRoot)
		return err
	}
	p := a.stagingPage
	if p == nil {
		return nil
	}
	var previous string
	for i, child := range p.Children {
		page, err := read(child.Version)
		if err != nil {
			return err
		}
		if page.Level >= p.Level || page.Last != child.Last || page.First <= previous || i == 0 && page.First != p.First {
			return command.ErrIntegrity
		}
		previous = page.Last
	}
	return nil
}

// Pages are immutable and keyed by both the committed digest and size.
type stagingPages map[paged.Key]verifiedStaging

type verifiedStaging struct {
	version contract.WorkerVersion
	page    contract.StagingPage
}

type stagingRead struct {
	prior, used stagingPages
	retain      bool
}

func (r *stagingRead) page(v *paged.View, version contract.WorkerVersion) (contract.StagingPage, error) {
	key := workerKey(workerStaging, version.Digest)
	if entry, ok := r.used[key]; ok && entry.version == version {
		return entry.page, nil
	}
	entry, ok := r.prior[key]
	hit := ok && entry.version == version
	if hit && !r.retain {
		return entry.page, nil
	}
	if !hit {
		err := v.ReadStep(func(view *paged.View) error {
			page, err := readStagingPage(view, version)
			entry = verifiedStaging{version, page}
			return err
		})
		if err != nil {
			return entry.page, err
		}
	}
	if r.used == nil {
		r.used = make(stagingPages)
	}
	r.used[key] = entry
	return entry.page, nil
}

func stagingSize(v *paged.View, version contract.WorkerVersion, key string) (uint64, error) {
	return lookupStaging(version, key, func(version contract.WorkerVersion) (contract.StagingPage, error) {
		return readStagingPage(v, version)
	})
}

func lookupStaging(version contract.WorkerVersion, key string, read func(contract.WorkerVersion) (contract.StagingPage, error)) (uint64, error) {
	hash := contract.StagingKey(key)
	for depth := 0; depth <= contract.MaxStagingLevel; depth++ {
		page, err := read(version)
		if err != nil {
			return 0, err
		}
		if hash < page.First || hash > page.Last {
			return 0, nil
		}
		if page.Level == 0 {
			return page.Sizes[hash], nil
		}
		for _, child := range page.Children {
			if hash <= child.Last {
				version = child.Version
				break
			}
		}
	}
	return 0, paged.ErrCorrupt
}

// Use compiled variants directly, including immediate replica requests
// and sidecars. Demand downloads and registration priority play no role.
func stagingKeys(variants map[string][]contract.Variant) []string {
	keys := map[string]bool{}
	for _, group := range variants {
		variantDemand(group, "", func(key, _ string) { keys[key] = true })
	}
	delete(keys, "")
	return slices.Sorted(maps.Keys(keys))
}

// Both preflight and pipeline commit compile the submitted spec on a
// private queue image. Resolve the same immutable worker measurements
// before checking feasibility, outside q.mu and only for those recipes.
func (q *Queue) submissionCompiler(load func([]string) error) contract.VariantCompiler {
	for _, host := range q.machines {
		if host.stagingRoot != nil {
			return func(s contract.Spec, ext *contract.Extension) ([]contract.Variant, error) {
				variants, err := environment.Variants(s, ext)
				if err != nil {
					return nil, err
				}
				keys := stagingKeys(map[string][]contract.Variant{"": variants})
				if len(keys) != 0 {
					err = load(keys)
				}
				return variants, err
			}
		}
	}
	return environment.Variants
}

func materializeStagingKeys(v *paged.View, q *Queue, keys []string, prior stagingPages) error {
	read := stagingRead{prior: prior}
	for _, id := range slices.Sorted(maps.Keys(q.machines)) {
		m := q.machines[id]
		if m.stagingRoot == nil {
			continue
		}
		for _, key := range keys {
			size, err := lookupStaging(*m.stagingRoot, key, func(version contract.WorkerVersion) (contract.StagingPage, error) {
				return read.page(v, version)
			})
			if err != nil {
				return err
			}
			if size != 0 {
				if m.buildStaging == nil {
					m.buildStaging = map[string]uint64{}
				}
				m.buildStaging[key] = size
			}
		}
	}
	return nil
}

func stagingVersion(m *machine) (v contract.WorkerVersion) {
	if m != nil && m.stagingRoot != nil {
		v = *m.stagingRoot
	}
	return v
}

// Keep only pages reachable through recipe keys on the current workers.
// A sealed page edit invalidates prior content before it can be reused.
func (p *plannerState) loadStaging(v *paged.View, prior stagingPages) error {
	read := stagingRead{prior: prior, retain: true}
	seen := map[contract.WorkerVersion]bool{}
	for _, row := range slices.Sorted(maps.Keys(p.hosts)) {
		root := stagingVersion(p.hosts[row])
		if root.Digest == "" || seen[root] || len(p.keys) == 0 {
			continue
		}
		seen[root] = true
		for _, key := range p.keys {
			if _, err := lookupStaging(root, key, func(version contract.WorkerVersion) (contract.StagingPage, error) {
				return read.page(v, version)
			}); err != nil {
				return err
			}
		}
	}
	p.staging = read.used
	return nil
}

type stagingMeasurement struct {
	Key  string
	Size uint64
}

// Each private step descends one bounded search path. Persist only the
// keys needed by custody, then pack measured values with the job image.
func (s *custodyStep) readStaging() error {
	const perPage = 128
	if s.c.Phase == custodyStagingKeys {
		q := queueImage(Config{Clock: contract.NewFakeClock(s.now), Variants: environment.Variants, FileRetention: DefaultFileRetention})
		if err := s.image(q, map[string]pagedJob{}, map[string]store.PagedAttempt{}); err != nil {
			return err
		}
		// A persisted prewarm can be the only demand on this worker.
		// Its lead need not appear among the active grants or openings.
		if s.req.returned {
			for _, b := range s.req.custodyBase.plan.Builds[s.machine] {
				if b.Stage != nil {
					q.variants[b.Stage.ID] = slices.Concat(q.variants[b.Stage.ID], b.Stage.Variants)
				}
			}
		}
		keys := stagingKeys(q.variants)
		s.c.Ordinal = 0
		// Quorum commands retain the historical staging continuation.
		// A returned writer has no voters or command-log replay.
		if s.req.returned {
			s.StagingCount = uint64(len(keys))
		} else {
			s.c.Change = uint64(len(keys))
		}
		var i uint64
		for chunk := range slices.Chunk(keys, perPage) {
			if err := putJSON(s.tx.Batch(), custodyPage(custodyStaging, i), chunk); err != nil {
				return err
			}
			i++
		}
		s.c.Phase = custodyStagingValues
		return nil
	}
	count := s.c.Change
	if s.req.returned {
		count = s.StagingCount
	}
	if s.c.Ordinal >= count {
		s.c.Ordinal, s.c.Change, s.StagingCount = 0, 0, 0
		s.c.Phase = custodyDecide
		return nil
	}
	var keys []string
	if err := readJSON(s.v, custodyPage(custodyStaging, s.c.Ordinal/perPage), &keys); err != nil {
		return err
	}
	key := keys[s.c.Ordinal%perPage]
	size, err := stagingSize(s.v, *s.req.custodyBase.stagingRoot, key)
	if err != nil {
		return err
	}
	s.c.Ordinal++
	if size == 0 {
		return nil
	}
	return s.addInput(custodyInputRow{Measurement: &stagingMeasurement{Key: key, Size: size}})
}

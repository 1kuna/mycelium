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

func materializeStaging(v *paged.View, q *Queue, variants map[string][]contract.Variant) error {
	return materializeStagingKeys(v, q, stagingKeys(variants))
}

func materializeStagingKeys(v *paged.View, q *Queue, keys []string) error {
	return applyStaging(q, keys, func(root contract.WorkerVersion, key string) (uint64, error) {
		var size uint64
		err := v.ReadStep(func(step *paged.View) error {
			var err error
			size, err = stagingSize(step, root, key)
			return err
		})
		return size, err
	})
}

func applyStaging(q *Queue, keys []string, lookup func(contract.WorkerVersion, string) (uint64, error)) error {
	for _, id := range slices.Sorted(maps.Keys(q.machines)) {
		m := q.machines[id]
		if m.stagingRoot == nil {
			continue
		}
		if m.buildStaging == nil {
			m.buildStaging = map[string]uint64{}
		}
		for _, key := range keys {
			size, err := lookup(*m.stagingRoot, key)
			if err != nil {
				return err
			}
			if size != 0 {
				m.buildStaging[key] = size
			}
		}
	}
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
		keys := stagingKeys(q.variants)
		s.c.Ordinal, s.c.Change = 0, uint64(len(keys))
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
	if s.c.Ordinal >= s.c.Change {
		s.c.Ordinal, s.c.Change = 0, 0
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

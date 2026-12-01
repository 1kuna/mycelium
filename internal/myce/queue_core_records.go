//go:build queuecore

package myce

import (
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"iter"
	"maps"
	"reflect"
	"slices"
	"strings"

	core "mycelium/internal/queue"
)

type coreRecord struct {
	root       *coreRoot
	job        *Job
	machine    *Machine
	contact    contactEvidence
	reportHash [32]byte
	submission *submissionRecord
	catalog    any
}

type coreRoot struct {
	state
	liveJobs map[string]struct{}
}

type coreRootJSON struct {
	*state
	LiveJobs *[]string `json:"live_jobs,omitempty"`
}

var coreRootKey = core.Key{Kind: core.Root}

func coreJobKey(id string) core.Key { return core.Key{Kind: core.Job, ID: id} }

func coreMachineKey(id string) core.Key { return core.Key{Kind: core.Machine, ID: id} }

func coreSubmissionKey(id string) core.Key {
	return core.Key{Kind: core.Catalog, ID: "submissions/" + id}
}

func cloneCoreRecord(record *coreRecord) *coreRecord {
	out := *record
	switch {
	case record.root != nil:
		out.root = &coreRoot{
			state:    copyObservationValue(reflect.ValueOf(record.root.state)).Interface().(state),
			liveJobs: maps.Clone(record.root.liveJobs),
		}
	case record.job != nil:
		j := cloneJob(record.job)
		j.LedgerEntries = copyObservationValue(reflect.ValueOf(record.job.LedgerEntries)).Interface().([]JobLedgerEntry)
		j.planningMemoryIdentity = record.job.planningMemoryIdentity
		j.planningMemoryConfiguration = record.job.planningMemoryConfiguration
		out.job = &j
	case record.machine != nil:
		m := cloneCoreMachine(record.machine)
		out.machine = &m
	case record.submission != nil:
		out.submission = copyObservationValue(reflect.ValueOf(record.submission)).Interface().(*submissionRecord)
	case record.catalog != nil:
		out.catalog = copyObservationValue(reflect.ValueOf(record.catalog)).Interface()
	}
	return &out
}

func cloneCoreMachine(machine *Machine) Machine {
	m := undoMachine(machine)
	m.sharedInputClaims = maps.Clone(machine.sharedInputClaims)
	m.cpuLedger, m.cpuCapacityBeforeControl = machine.cpuLedger, machine.cpuCapacityBeforeControl
	m.modelReservationDebtGB, m.hostReservationDebtGB = machine.modelReservationDebtGB, machine.hostReservationDebtGB
	m.hostMemoryIdleBurstGB, m.hostMemoryAllowanceActive = machine.hostMemoryIdleBurstGB, machine.hostMemoryAllowanceActive
	m.hostRAMGateSeen = machine.hostRAMGateSeen
	if shadow := machine.MemoryShadow; shadow != nil {
		m.MemoryShadow = copyObservationValue(reflect.ValueOf(shadow)).Interface().(*MemoryShadowReport)
		m.MemoryShadow.stopForecast, m.MemoryShadow.sampleAge = shadow.stopForecast, shadow.sampleAge
		m.MemoryShadow.sampledAt, m.MemoryShadow.freshFor = shadow.sampledAt, shadow.freshFor
	}
	return m
}

func retainCoreRecord(key core.Key, record *coreRecord) bool {
	switch key.Kind {
	case core.Job:
		return mutableJob(record.job) || webhookPending(record.job)
	case core.Catalog:
		return !strings.HasPrefix(key.ID, "submissions/") && !strings.HasPrefix(key.ID, inputClaimRowPrefix)
	default:
		return true
	}
}

func indexCoreJob(record *coreRecord) core.JobIndex {
	j := record.job
	index := core.JobIndex{Waiting: j.State == "queued" || j.State == "paused"}
	if j.Spec.After != nil {
		index.Parent = j.Spec.After.Job
	}
	if j.Spec.SubmissionKey != "" {
		index.SubmissionKey = submissionDigest(j.Spec.Project, j.Spec.SubmissionKey)
	}
	if j.Machine != "" {
		index.Machines = append(index.Machines, j.Machine)
	}
	for _, copy := range j.Copies {
		if copy.Machine != "" && !copy.ReleaseConfirmed && !slices.Contains(index.Machines, copy.Machine) {
			index.Machines = append(index.Machines, copy.Machine)
		}
	}
	for _, wait := range j.LaunchCapacityWait {
		if wait.Evidence == "" && !slices.Contains(index.Machines, wait.Machine) {
			index.Machines = append(index.Machines, wait.Machine)
		}
	}
	return index
}

func finishCoreGroup(tx *core.Tx[coreRecord], changed iter.Seq[core.Key]) error {
	for key := range changed {
		before, _ := tx.Before(key)
		after, _ := tx.Get(key)
		switch key.Kind {
		case core.Job:
			scheduleCoreJobDeadlines(tx, key, after)
			if after != nil && terminal(after.job.State) && after.job.FanOut != nil {
				for _, id := range after.job.FanOut.Children {
					outcome := corePieceOutcomeKey(id)
					if row, _ := tx.Get(outcome); row != nil {
						tx.Delete(outcome)
					}
				}
			}
			live := after != nil && retainCoreRecord(key, after)
			if (before != nil) == live {
				continue
			}
			root := tx.Edit(coreRootKey).root
			if live {
				root.liveJobs[key.ID] = struct{}{}
			} else {
				delete(root.liveJobs, key.ID)
			}
		case core.Machine:
			if after == nil || before == nil || after.contact != before.contact || after.machine.Gone != before.machine.Gone {
				scheduleCoreContactDeadline(tx, key, after)
			}
			if after != nil && (before == nil || after.contact != before.contact) && !after.contact.Seen.IsZero() {
				root := tx.Edit(coreRootKey).root
				if root.ContactEvidence == nil {
					root.ContactEvidence = make(map[string]contactEvidence)
				}
				root.ContactEvidence[key.ID] = after.contact
				if after.contact.Seen.After(root.LastWorkerContact) {
					root.LastWorkerContact = after.contact.Seen
				}
			}
		}
	}
	return nil
}

func coreCodec(pageBytes int, checkReads bool) core.Codec[coreRecord] {
	codec := core.Codec[coreRecord]{
		Clone: cloneCoreRecord, Retain: retainCoreRecord, Finish: finishCoreGroup, Index: indexCoreJob,
		Restore: func(tx *coreTx, key core.Key, record *coreRecord) {
			switch key.Kind {
			case core.Job:
				scheduleCoreJobDeadlines(tx, key, record)
			case core.Machine:
				scheduleCoreContactDeadline(tx, key, record)
			}
		},
		Encode: func(key core.Key, before, after *coreRecord) ([]core.Statement, error) {
			if key.Kind == core.Report || key.Kind == core.PieceOutcome {
				return nil, nil
			}
			path, data, err := encodeCoreRecord(key, after)
			if err != nil {
				return nil, err
			}
			if key.Kind == core.Machine && before != nil && after != nil {
				_, previous, err := encodeCoreRecord(key, before)
				if err != nil {
					return nil, err
				}
				if bytes.Equal(previous, data) {
					return nil, nil
				}
			}
			return core.WriteRecord(path, data, pageBytes)
		},
	}
	if checkReads {
		codec.Fingerprint = func(record *coreRecord) [32]byte {
			// Include in-memory fields intentionally omitted from durable rows.
			data, err := json.Marshal([]any{record.root, record.job, record.machine, record.contact, record.submission, record.catalog})
			if err != nil {
				panic(err)
			}
			if record.root != nil {
				for _, id := range slices.Sorted(maps.Keys(record.root.liveJobs)) {
					data = append(data, 0)
					data = append(data, id...)
				}
			}
			return sha256.Sum256(data)
		}
	}
	return codec
}

func encodeCoreRecord(key core.Key, record *coreRecord) (string, []byte, error) {
	path := key.ID
	switch key.Kind {
	case core.Root:
		path = "state"
	case core.Job:
		path = "jobs/" + path
	case core.Machine:
		path = "machines/" + path
	}
	if record == nil {
		return path, nil, nil
	}
	var value any
	switch key.Kind {
	case core.Root:
		s := queueBase(record.root.state, false)
		liveJobs := slices.Sorted(maps.Keys(record.root.liveJobs))
		if liveJobs == nil {
			liveJobs = []string{} // An empty index differs from the legacy missing index.
		}
		value = coreRootJSON{state: &s, LiveJobs: &liveJobs}
	case core.Job:
		value = record.job
	case core.Machine:
		value = durableMachine(record.machine)
	case core.Catalog:
		value = record.catalog
		if record.submission != nil {
			value = record.submission
		}
	default:
		return "", nil, errors.New("invalid durable queue record type")
	}
	data, err := json.Marshal(value)
	return path, data, err
}

var coreJobHeaderFields = []string{"state", "attempt", "release_confirmed", "copies", "delivery", "checkpoint_mirrors", "completion"}

func coreJobMayBeLive(data []byte) bool {
	// Keep the potentially compressed fields raw. A reference in one of
	// these fields means we need the full job, including its $refs table.
	var header struct {
		State             string          `json:"state"`
		Attempt           int             `json:"attempt"`
		ReleaseConfirmed  bool            `json:"release_confirmed"`
		Copies            json.RawMessage `json:"copies"`
		Delivery          json.RawMessage `json:"delivery"`
		CheckpointMirrors json.RawMessage `json:"checkpoint_mirrors"`
		Completion        json.RawMessage `json:"completion"`
	}
	if err := json.Unmarshal(data, &header); err != nil {
		return true
	}
	if !terminal(header.State) {
		return true
	}
	parts := Job{State: header.State, Attempt: header.Attempt, ReleaseConfirmed: header.ReleaseConfirmed}
	for _, part := range []struct {
		raw json.RawMessage
		dst any
	}{
		{header.Copies, &parts.Copies},
		{header.Delivery, &parts.Delivery},
		{header.CheckpointMirrors, &parts.CheckpointMirrors},
		{header.Completion, &parts.Completion},
	} {
		if part.raw != nil && (bytes.Contains(part.raw, jobRecordRefMarker) || json.Unmarshal(part.raw, part.dst) != nil) {
			return true
		}
	}
	return retainCoreRecord(coreJobKey(""), &coreRecord{job: &parts})
}

func decodeCoreJob(data []byte) (*Job, error) {
	data, err := expandJobRecord(data)
	if err != nil {
		return nil, err
	}
	var job *Job
	if err := json.Unmarshal(data, &job); err != nil {
		return nil, err
	}
	if job == nil {
		return nil, errors.New("null queue job")
	}
	return job, nil
}

func loadCoreRecords(ctx context.Context, db *sql.DB, store *core.Store, rootDir string, pageBytes int) (map[core.Key]*coreRecord, error) {
	initial := make(map[core.Key]*coreRecord)
	root := &coreRoot{state: state{Schema: persistedSchema, FairUsageVersion: 1}, liveJobs: make(map[string]struct{})}
	initial[coreRootKey] = &coreRecord{root: root}
	var marker []byte
	err := db.QueryRowContext(ctx, "SELECT data FROM queue WHERE id=1").Scan(&marker)
	if errors.Is(err, sql.ErrNoRows) {
		return initial, writeCoreIndex(ctx, store, pageBytes, initial[coreRootKey], true)
	}
	if err != nil {
		return nil, err
	}
	if !bytes.Equal(marker, normalizedQueueMarker) {
		return nil, errors.New("unsupported queue persistence format; expected normalized-state-v3")
	}
	data, err := store.ReadRecord(ctx, "state")
	if err != nil {
		return nil, err
	}
	var stored state
	wire := coreRootJSON{state: &stored}
	if err := json.Unmarshal(data, &wire); err != nil {
		return nil, fmt.Errorf("decode queue root: %w", err)
	}
	if stored.FairUsageVersion != 1 {
		return nil, errors.New("unsupported fair-usage format; expected version 1")
	}
	if len(stored.FileInputClaims) != 0 {
		return nil, errors.New("unsupported aggregate input claims; current and previous releases use claim rows")
	}
	root.state = stored
	err = store.VisitRecords(ctx, "machines/", func(id string, data []byte) error {
		var m *Machine
		if err := json.Unmarshal(data, &m); err != nil {
			return err
		}
		if m == nil || id == "" || m.ID != id {
			return errors.New("invalid queue machine identity")
		}
		m.ToolInventory = nil
		evidence := root.ContactEvidence[id]
		if evidence.Session == m.Session && !evidence.Seen.IsZero() {
			m.LastSeen = evidence.Seen
		}
		initial[coreMachineKey(id)] = &coreRecord{machine: m, contact: evidence}
		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("decode queue machines: %w", err)
	}
	if err := loadCoreCatalogs(ctx, store, initial); err != nil {
		return nil, err
	}

	var live []string
	rebuild := wire.LiveJobs == nil
	if rebuild {
		if err := store.VisitJobHeaders(ctx, coreJobHeaderFields, func(id string, data []byte) error {
			if coreJobMayBeLive(data) {
				live = append(live, id)
			}
			return nil
		}); err != nil {
			return nil, fmt.Errorf("scan queue job headers: %w", err)
		}
	} else {
		live = *wire.LiveJobs
	}
	for _, id := range live {
		key := coreJobKey(id)
		if _, loaded := initial[key]; loaded {
			rebuild = true
			continue
		}
		data, err := store.ReadRecord(ctx, "jobs/"+id)
		if errors.Is(err, sql.ErrNoRows) {
			rebuild = true
			continue
		}
		if err != nil {
			return nil, err
		}
		job, err := decodeCoreJob(data)
		if err != nil {
			return nil, fmt.Errorf("decode live queue job: %w", err)
		}
		if id == "" || job.ID != id {
			return nil, errors.New("invalid queue job identity")
		}
		record := &coreRecord{job: job}
		if !retainCoreRecord(key, record) {
			rebuild = true
			continue
		}
		rebaseCheckpoint(rootDir, job)
		job.preparePlanningIdentities()
		initial[key], root.liveJobs[id] = record, struct{}{}
	}
	for _, id := range live {
		record := initial[coreJobKey(id)]
		if record == nil || record.job.FanOut == nil || terminal(record.job.State) {
			continue
		}
		for _, childID := range record.job.FanOut.Children {
			if initial[coreJobKey(childID)] != nil {
				continue
			}
			child, err := readCoreJob(ctx, store, childID)
			if err != nil {
				return nil, err
			}
			if child != nil && terminal(child.State) {
				initial[corePieceOutcomeKey(childID)] = corePieceOutcome(child)
			}
		}
	}
	if rebuild {
		if err := writeCoreIndex(ctx, store, pageBytes, initial[coreRootKey], false); err != nil {
			return nil, err
		}
	}
	return initial, nil
}

func writeCoreIndex(ctx context.Context, store *core.Store, pageBytes int, record *coreRecord, fresh bool) error {
	path, data, err := encodeCoreRecord(coreRootKey, record)
	if err != nil {
		return err
	}
	rows, err := core.WriteRecord(path, data, pageBytes)
	if err != nil {
		return err
	}
	if fresh {
		rows = append(rows, core.Statement{SQL: "INSERT INTO queue(id,data) VALUES(1,?)", Args: []any{normalizedQueueMarker}})
	}
	return store.Commit(ctx, rows)
}

func loadCoreCatalogs(ctx context.Context, store *core.Store, initial map[core.Key]*coreRecord) error {
	for _, catalog := range []struct {
		prefix string
		value  func() any
	}{
		{"extensions/", func() any { return new(Extension) }},
		{"work_observations/", func() any { return new(WorkObservation) }},
		{"storage_observations/", func() any { return new(StorageObservation) }},
		{"external_memory/", func() any { return new(externalMemoryRing) }},
		{"health_events/", func() any { return new(HealthAlert) }},
	} {
		err := store.VisitRecords(ctx, catalog.prefix, func(id string, data []byte) error {
			value := catalog.value()
			if err := json.Unmarshal(data, value); err != nil {
				return err
			}
			initial[core.Key{Kind: core.Catalog, ID: catalog.prefix + id}] = &coreRecord{catalog: value}
			return nil
		})
		if err != nil {
			return fmt.Errorf("decode queue catalog %s: %w", catalog.prefix, err)
		}
	}
	return nil
}

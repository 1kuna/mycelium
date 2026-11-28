package myce

import (
	"cmp"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
)

// Legacy retained observations contain maxima, not the individual samples
// that produced them. Project each row once. Component availability, driver
// identity and resource policy are irrelevant to the new evidence key.
func projectMemoryEvidence(points map[string]WorkObservation) []memoryEvidencePoint {
	var out []memoryEvidencePoint
	for _, p := range points {
		key, ok := legacyMemoryEvidenceKey(p)
		if !ok || p.MemoryPeak == nil {
			continue
		}
		limited := legacyWorkloadLimited(p.MemoryPeak)
		if limited || !p.MemoryRecordedAt.IsZero() && !p.MemoryPeak.constrained() {
			out = appendProjectedMemoryPeaks(out, key, memoryEvidencePoint{At: p.MemoryRecordedAt, Limited: limited}, p.MemoryPeak)
		}
	}
	slices.SortFunc(out, func(a, b memoryEvidencePoint) int {
		return cmp.Or(a.At.Compare(b.At), cmp.Compare(a.Key.Platform, b.Key.Platform), cmp.Compare(a.Key.Pool, b.Key.Pool), cmp.Compare(a.Key.Family, b.Key.Family), cmp.Compare(a.Key.Exact, b.Key.Exact), cmp.Compare(a.Peak, b.Peak))
	})
	return out
}

func legacyMemoryEvidenceKey(p WorkObservation) (memoryEvidenceKey, bool) {
	if p.MemoryFamily == "" || p.MemoryConfiguration == "" || p.Key.Target.OS == "" || p.Key.Target.Platform == "" {
		return memoryEvidenceKey{}, false
	}
	return memoryEvidenceKey{
		Platform: memoryPlatform(p.Key.Target, p.MemoryLayout == "unified"),
		Family:   p.MemoryFamily,
		Exact:    memoryEvidenceExact(p.Key, p.MemoryConfiguration),
	}, true
}

func legacyWorkloadLimited(p *AttemptMemoryPeak) bool {
	return pooledSampleLimited(p) || p.Events != nil && p.Events.High > 0
}

func memoryEvidenceExact(k ObservationKey, configuration string) string {
	return identityHash(struct {
		Work, Extension, Configuration string
		Reference                      WorkReference
		Concurrency, BatchSize         int
		Check                          bool
	}{k.Work, k.ExtensionDigest, configuration, k.Reference, k.Concurrency, k.BatchSize, k.Check})
}

func memoryPlatform(target ExecutionTarget, unified bool) string {
	layout := "discrete"
	if unified {
		layout = "unified"
	}
	if target.Platform == "cpu" {
		layout = "host"
	}
	return target.OS + "/" + target.Platform + "/" + layout
}

func appendProjectedMemoryPeaks(out []memoryEvidencePoint, key memoryEvidenceKey, p memoryEvidencePoint, peak *AttemptMemoryPeak) []memoryEvidencePoint {
	key.Pool = "ram"
	p.Peak = memoryValue(peak.HostGB)
	if strings.HasSuffix(key.Platform, "/unified") && peak.DeviceSource != ownedFootprintSource {
		p.Peak += memoryValue(peak.DeviceGB)
	}
	p.Peak = max(p.Peak, memoryValue(peak.CombinedHostGB))
	if validRate(p.Peak) {
		p.Key = key
		out = append(out, p)
	}
	incompleteXPU := key.Platform == "linux/xpu/discrete" && peak.DeviceSampling != nil && !peak.DeviceSampling.Complete
	// Known incomplete coverage can establish a lower bound after a stop,
	// but cannot teach a clean peak, even through the legacy estimator.
	if strings.HasSuffix(key.Platform, "/discrete") && (p.Limited || !incompleteXPU) {
		key.Pool, p.Peak = "card", memoryValue(peak.DeviceGB)
		if validRate(p.Peak) {
			p.Key = key
			out = append(out, p)
		}
	}
	return out
}

func memoryValue(v *float64) float64 {
	if v == nil || !validMemoryValue(*v) {
		return 0
	}
	return *v
}

// Keep evidence outside queue_state's closed record namespace. The previous
// release can open and update the same queue without dropping these rows.
const memoryEvidenceSchema = `CREATE TABLE IF NOT EXISTS memory_evidence (
	kind TEXT NOT NULL, key TEXT NOT NULL, data BLOB NOT NULL, PRIMARY KEY(kind,key))`

// The predecessor rejects unknown memory_evidence kinds. Keep throughput rows
// in their own table so that version can still open and update this queue.
const gpuSharingSchema = `CREATE TABLE IF NOT EXISTS gpu_sharing_evidence (
	key TEXT PRIMARY KEY, data BLOB NOT NULL)`

type memoryEvidenceRowKey struct {
	kind  string
	key   memoryEvidenceKey
	ratio memoryRatioKey
}

func (e *memoryEvidence) write(key memoryEvidenceRowKey, value any) {
	if e.writes != nil {
		e.writes[key] = value
	}
}

func (e *memoryEvidence) prepareWrite(batch *queueWriteBatch) error {
	if e == nil {
		return nil
	}
	for row, value := range e.writes {
		if row.kind == "projection" {
			// The adjacent reader skips projection rows. Keep R5's pool holds
			// through rollback without extending its closed evidence kinds.
			data, err := json.Marshal(value)
			if err != nil {
				return err
			}
			batch.add(`INSERT INTO memory_evidence(kind,key,data) VALUES('projection',?,?)
				ON CONFLICT(kind,key) DO UPDATE SET data=excluded.data`, ownersRowPrefix+row.key.Family+"/"+row.key.Pool, data)
			continue
		}
		var key any = row.key
		if row.kind == "ratio" {
			key = row.ratio
		}
		encodedKey, err := json.Marshal(key)
		if err != nil {
			return err
		}
		encodedValue, err := json.Marshal(value)
		if err != nil {
			return err
		}
		batch.add(`INSERT INTO memory_evidence(kind,key,data) VALUES(?,?,?)
			ON CONFLICT(kind,key) DO UPDATE SET data=excluded.data`, row.kind, string(encodedKey), encodedValue)
	}
	for key, history := range e.gpuSharingWrites {
		encodedKey, err := json.Marshal(key)
		if err != nil {
			return err
		}
		data, err := json.Marshal(history)
		if err != nil {
			return err
		}
		batch.add(`INSERT INTO gpu_sharing_evidence(key,data) VALUES(?,?)
			ON CONFLICT(key) DO UPDATE SET data=excluded.data`, string(encodedKey), data)
	}
	return nil
}

// Load or project before the queue begins serving requests. The projection
// marker commits with its rows, so an interrupted upgrade can safely retry.
func loadMemoryEvidence(db *sql.DB, s state) (*memoryEvidence, error) {
	return (queueSQLiteWriter{db: db}).loadMemoryEvidence(s)
}

func (w queueSQLiteWriter) loadMemoryEvidence(s state) (*memoryEvidence, error) {
	db := w.db
	if _, err := db.Exec(memoryEvidenceSchema); err != nil {
		return nil, err
	}
	if _, err := db.Exec(gpuSharingSchema); err != nil {
		return nil, err
	}
	evidence, err := readMemoryEvidence(db)
	if err == nil {
		if err := evidence.readGPUSharing(db); err != nil {
			return nil, err
		}
		return w.seedXPUHighWater(s, evidence)
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return nil, err
	}
	evidence = newMemoryEvidence().stage()
	for _, point := range projectMemoryEvidence(s.WorkObservations) {
		evidence.observe(point)
	}
	var batch queueWriteBatch
	if err := evidence.prepareWrite(&batch); err != nil {
		return nil, err
	}
	batch.add(`INSERT INTO memory_evidence(kind,key,data) VALUES ('projection','v1','true'), ('projection','v2','true'), ('projection','v3','true')`)
	if err := w.apply(context.Background(), &batch, nil, nil); err != nil {
		return nil, err
	}
	evidence.writes = nil
	return w.seedXPUHighWater(s, evidence)
}

// Older workers report the RAM peak in the retained attempt even when the
// coordinator could not use it as a complete R5 footprint. Import the latest
// settled attempt only when its original allocation can still be identified.
func (w queueSQLiteWriter) seedXPUHighWater(s state, evidence *memoryEvidence) (*memoryEvidence, error) {
	var projected bool
	err := w.db.QueryRow(`SELECT EXISTS(SELECT 1 FROM memory_evidence WHERE kind='projection' AND key='xpu-ram-v2')`).Scan(&projected)
	if err != nil || projected {
		return evidence, err
	}
	e := evidence.stage()
	for _, j := range s.Jobs {
		if j.Spec.Needs.Memory != "auto" || len(j.AllocatedDevices) != 1 ||
			j.StartedAt == nil || (j.State != "succeeded" && j.State != "failed") {
			continue
		}
		m := retainedXPUAllocation(j, s.Machines[j.Machine])
		if m == nil {
			continue
		}
		var extension *Extension
		if j.Spec.extensionJob() {
			// The selected digest and the frozen variant describe the
			// attempt even when today's qualification has been withdrawn.
			if j.Extension == nil || j.Extension.Digest == "" {
				continue
			}
			i := slices.IndexFunc(j.Extensions, func(e Extension) bool { return e.Digest == j.Extension.Digest })
			if i < 0 || !j.Extensions[i].matchesTarget(m) {
				continue
			}
			extension = &j.Extensions[i]
		}
		key, _ := pooledEvidenceKeyForExtension(j, m, extension)
		if !xpuAutoRAM(j, key, len(j.AllocatedDevices)) {
			continue
		}
		for _, fact := range j.MemoryAttempts {
			if fact.Attempt == j.Attempt && fact.Machine == j.Machine && fact.Session == j.Session &&
				(fact.LearningReason == "eligible" || fact.LearningReason == "attempt_failed") {
				if peak := xpuRAMHighWater(fact.MemoryPeak); validRate(peak) {
					e.observeHighWater(key, peak)
				}
				break
			}
		}
	}
	var batch queueWriteBatch
	if err := e.prepareWrite(&batch); err != nil {
		return nil, err
	}
	batch.add(`INSERT INTO memory_evidence(kind,key,data) VALUES ('projection','xpu-ram-v2','true')`)
	if err := w.apply(context.Background(), &batch, nil, nil); err != nil {
		return nil, err
	}
	e.writes = nil
	return e, nil
}

func retainedXPUAllocation(j *Job, worker *Machine) *Machine {
	if worker == nil {
		return nil
	}
	m := allocationMachine(worker, j.AllocatedDevices)
	if m.Device != j.AllocatedDevices[0] || m.GPU != "xpu" || m.UnifiedMemory {
		return nil
	}
	if worker.Session == j.Session {
		return m
	}
	// A worker restart can change the session without changing the card.
	// Require the recorded attempt, selection and physical card to agree.
	t := j.Timing
	if j.Extension == nil || t == nil || t.Key == nil || t.Machine != j.Machine || t.Session != j.Session ||
		t.Execution.ID != j.ID || t.Execution.Attempt != j.Attempt || t.Key.Target != machineTarget(m) ||
		t.Key.ExtensionDigest != j.Extension.Digest || t.Key.Component != m.Device || t.Key.Hardware == "" {
		return nil
	}
	if slices.ContainsFunc(worker.Devices, func(d MachineDevice) bool {
		return d.ID == m.Device && d.Identity == t.Key.Hardware
	}) {
		return m
	}
	return nil
}

func (e *memoryEvidence) readGPUSharing(db *sql.DB) error {
	rows, err := db.Query(`SELECT key,data FROM gpu_sharing_evidence`)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var key, data []byte
		if err := rows.Scan(&key, &data); err != nil {
			return err
		}
		var id gpuSharingKey
		if err := json.Unmarshal(key, &id); err != nil {
			return err
		}
		if err := decodeQueueRecord(e.gpuSharing, id, data); err != nil {
			return err
		}
	}
	return rows.Err()
}

func readMemoryEvidence(db *sql.DB) (*memoryEvidence, error) {
	var projected bool
	if err := db.QueryRow(`SELECT 1 FROM memory_evidence WHERE kind='projection' AND key='v1'`).Scan(&projected); err != nil {
		return nil, err
	}
	e := newMemoryEvidence()
	rows, err := db.Query(`SELECT kind,key,data FROM memory_evidence WHERE kind!='projection' OR key LIKE 'owners-v2/%'`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	for rows.Next() {
		var kind, key string
		var data []byte
		if err := rows.Scan(&kind, &key, &data); err != nil {
			return nil, err
		}
		if err := e.readMemoryEvidenceRow(kind, key, data); err != nil {
			return nil, fmt.Errorf("decode memory evidence %s: %w", kind, err)
		}
	}
	return e, rows.Err()
}

func (e *memoryEvidence) readMemoryEvidenceRow(kind, key string, data []byte) error {
	if kind == "projection" {
		host, pool, ok := strings.Cut(strings.TrimPrefix(key, ownersRowPrefix), "/")
		if !ok {
			return errors.New("invalid owners hold key")
		}
		return decodeQueueRecord(e.owners, memoryEvidenceKey{Family: host, Pool: pool}, data)
	}
	if kind == "feedback" {
		return json.Unmarshal(data, &e.feedback)
	}
	if kind == "ratio" {
		var id memoryRatioKey
		if err := json.Unmarshal([]byte(key), &id); err != nil {
			return err
		}
		return decodeQueueRecord(e.ratios, id, data)
	}
	var id memoryEvidenceKey
	if err := json.Unmarshal([]byte(key), &id); err != nil {
		return err
	}
	switch kind {
	case "exact":
		return decodeQueueRecord(e.exact, id, data)
	case "family":
		if err := decodeQueueRecord(e.family, id, data); err != nil {
			return err
		}
		work := id.workKey()
		if e.foreign[work] == nil {
			e.foreign[work] = map[string]bool{}
		}
		e.foreign[work][id.Platform] = true
		return nil
	case "first":
		return decodeQueueRecord(e.first, id, data)
	default:
		return errors.New("unknown memory evidence row")
	}
}

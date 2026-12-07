package myce

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
)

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
	kind string
	key  memoryEvidenceKey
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
		encodedKey, err := json.Marshal(row.key)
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

// Load before the queue begins serving requests. A new queue writes the
// projection markers the previous release checks, so a rollback adds nothing.
func loadMemoryEvidence(db *sql.DB, s state) (*memoryEvidence, error) {
	return (queueSQLiteWriter{db: db}).loadMemoryEvidence(s)
}

func (w queueSQLiteWriter) loadMemoryEvidence(state) (*memoryEvidence, error) {
	db := w.db
	if _, err := db.Exec(memoryEvidenceSchema); err != nil {
		return nil, err
	}
	if _, err := db.Exec(gpuSharingSchema); err != nil {
		return nil, err
	}
	evidence, err := readMemoryEvidence(db)
	if err == nil {
		return evidence, evidence.readGPUSharing(db)
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return nil, err
	}
	var batch queueWriteBatch
	batch.add(`INSERT INTO memory_evidence(kind,key,data) VALUES ('projection','v1','true'), ('projection','v2','true'), ('projection','v3','true'), ('projection','xpu-ram-v2','true')`)
	if err := w.apply(context.Background(), &batch); err != nil {
		return nil, err
	}
	return newMemoryEvidence(), nil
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
	if kind == "feedback" || kind == "ratio" {
		return nil
	}
	var id memoryEvidenceKey
	if err := json.Unmarshal([]byte(key), &id); err != nil {
		return err
	}
	switch kind {
	case "exact":
		return decodeQueueRecord(e.exact, id, data)
	case "family":
		return decodeQueueRecord(e.family, id, data)
	case "first":
		return decodeQueueRecord(e.first, id, data)
	default:
		return errors.New("unknown memory evidence row")
	}
}

package myce

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// A JSON string deliberately fails closed in older binaries expecting a state
// object. All fragments and this marker commit in the same SQLite transaction.
// r6.10 and later write this per-machine layout; MY-42 retired every older one.
var normalizedQueueMarker = []byte(`"myce-normalized-state-v3"`)

// Ship the reader before enabling this writer. The preceding queue binary
// must open the same committed database on rollback (MY-42).
const inputClaimRowsDefault = true
const inputClaimRowPrefix = "file_input_claims/"

type queueRecordReader interface {
	Query(string, ...any) (*sql.Rows, error)
}

// jobFieldsGlob matches the split rows of every job record: base64url of
// "job", the first three bytes of each "jobs/<id>" key, is "am9i".
const jobFieldsGlob = "fields/am9i*"

// startupRanges cover every record except job rows, in key order. Each split
// record's rows share one prefix inside a single range. The largest groups get
// their own range so the reads overlap.
var startupRanges = [][2]string{
	{"", "fields/am9i"}, {"fields/am9j", "fields/c3Vi"}, {"fields/c3Vi", "fields/c3Vj"}, {"fields/c3Vj", "jobs/"},
	{"jobs0", "storage_observations/"}, {"storage_observations/", "submissions/"},
	{"submissions/", "work_observations/"}, {"work_observations/", "\xff"},
}

// startupReader reads committed rows concurrently on a read-only pool. Rows of
// a fragmented database are random page reads, which parallel requests overlap.
func (q *Queue) startupReader() (*sql.DB, func(), error) {
	if q.path == "" {
		return q.db, func() {}, nil
	}
	db, err := openUsageReader(q.path)
	if err != nil {
		return nil, nil, err
	}
	db.SetMaxOpenConns(startupReadConnections)
	return db, func() { db.Close() }, nil
}

const startupReadConnections = 4

// parallel runs work(i) for i < n on startupReadConnections goroutines and
// returns the first error.
func parallel(n int, work func(int) error) error {
	var next atomic.Int64
	errs := make([]error, startupReadConnections)
	var wait sync.WaitGroup
	for w := range startupReadConnections {
		wait.Add(1)
		go func() {
			defer wait.Done()
			for i := int(next.Add(1) - 1); i < n && errs[w] == nil; i = int(next.Add(1) - 1) {
				errs[w] = work(i)
			}
		}()
	}
	wait.Wait()
	return errors.Join(errs...)
}

// Startup reads every record except job rows, then the jobs the root lists
// as live (readStartupJobs). Settled job rows stay in SQLite. The original
// bytes stay the writer's comparison base, so the disk format is unchanged.
func (q *Queue) readStartupState(marker []byte) error {
	if !bytes.Equal(marker, normalizedQueueMarker) {
		return fmt.Errorf("unsupported queue persistence format; current and previous releases require normalized-state-v3")
	}
	reader, done, err := q.startupReader()
	if err != nil {
		return err
	}
	defer done()
	parts := make([]map[string][]byte, len(startupRanges))
	err = parallel(len(startupRanges), func(i int) error {
		rows, err := reader.Query("SELECT key,data FROM queue_state WHERE key>=? AND key<?", startupRanges[i][0], startupRanges[i][1])
		if err == nil {
			parts[i], err = readQueueRecordRows(rows, nil)
		}
		return err
	})
	q.traceStartup("load_record_rows")
	if err != nil {
		return err
	}
	records := map[string][]byte{}
	for _, part := range parts {
		for key, data := range part {
			if records[key] != nil {
				return fmt.Errorf("mixed queue record formats")
			}
			records[key] = data
		}
	}
	base := records["state"]
	if len(base) == 0 || bytes.Equal(bytes.TrimSpace(base), []byte("null")) {
		return fmt.Errorf("queue state fragment missing")
	}
	if err := json.Unmarshal(base, &q.s); err != nil {
		return err
	}
	legacyClaims := len(q.s.FileInputClaims) > 0
	if legacyClaims && q.inputClaimRows {
		return fmt.Errorf("unsupported aggregate input claims; current and previous releases use claim rows")
	}
	q.s.Jobs, q.s.Machines = map[string]*Job{}, map[string]*Machine{}
	groups := map[string]map[string][]byte{}
	for key, data := range records {
		if key == "state" {
			continue
		}
		group, id, ok := strings.Cut(key, "/")
		if !ok {
			return fmt.Errorf("unknown queue state fragment")
		}
		if groups[group] == nil {
			groups[group] = map[string][]byte{}
		}
		groups[group][id] = data
	}
	if legacyClaims && len(groups["file_input_claims"]) > 0 {
		return fmt.Errorf("mixed queue input claim formats")
	}
	q.inputClaimRows = q.inputClaimRows || len(groups["file_input_claims"]) > 0
	events := map[int]HealthAlert{}
	present := func(group string) bool { return len(groups[group]) > 0 }
	if present("submissions") && q.s.Submissions == nil {
		q.s.Submissions = map[string]*submissionRecord{}
	}
	if present("extensions") && q.s.Extensions == nil {
		q.s.Extensions = map[string]Extension{}
	}
	if present("work_observations") && q.s.WorkObservations == nil {
		q.s.WorkObservations = map[string]WorkObservation{}
	}
	if present("storage_observations") && q.s.StorageObservations == nil {
		q.s.StorageObservations = map[string]StorageObservation{}
	}
	if present("external_memory") && q.s.ExternalMemory == nil {
		q.s.ExternalMemory = map[string]*externalMemoryRing{}
	}
	if present("file_input_claims") && q.s.FileInputClaims == nil {
		q.s.FileInputClaims = map[string]FileInputClaim{}
	}
	decoders := map[string]func(id string, data []byte) error{
		"machines":             func(id string, data []byte) error { return decodeQueueRecord(q.s.Machines, id, data) },
		"submissions":          func(id string, data []byte) error { return decodeQueueRecord(q.s.Submissions, id, data) },
		"extensions":           func(id string, data []byte) error { return decodeQueueRecord(q.s.Extensions, id, data) },
		"work_observations":    func(id string, data []byte) error { return decodeQueueRecord(q.s.WorkObservations, id, data) },
		"storage_observations": func(id string, data []byte) error { return decodeQueueRecord(q.s.StorageObservations, id, data) },
		"external_memory":      func(id string, data []byte) error { return decodeQueueRecord(q.s.ExternalMemory, id, data) },
		"file_input_claims": func(id string, data []byte) error {
			if err := decodeQueueRecord(q.s.FileInputClaims, id, data); err != nil {
				return err
			}
			if id == "" || q.s.FileInputClaims[id].ID != id {
				return fmt.Errorf("invalid input claim identity")
			}
			return nil
		},
		"health_events": func(id string, data []byte) error {
			index, err := strconv.Atoi(id)
			if err != nil || index < 0 {
				return fmt.Errorf("invalid health evidence index")
			}
			return decodeQueueRecord(events, index, data)
		},
	}
	names := make([]string, 0, len(groups))
	for group := range groups {
		if decoders[group] == nil {
			return fmt.Errorf("unknown queue state fragment")
		}
		names = append(names, group)
	}
	// Each group decodes into its own map, so groups run concurrently.
	if err := parallel(len(names), func(i int) error {
		for id, data := range groups[names[i]] {
			if err := decoders[names[i]](id, data); err != nil {
				return fmt.Errorf("decode queue fragment %s: %w", names[i], err)
			}
		}
		return nil
	}); err != nil {
		return err
	}
	if len(events) > 0 {
		q.s.Health.Events = make([]HealthAlert, len(events))
		for index, event := range events {
			if index >= len(events) {
				return fmt.Errorf("invalid health evidence index")
			}
			q.s.Health.Events[index] = event
		}
	}
	q.traceStartup("load_record_decode")
	if err := q.readStartupJobs(reader, records); err != nil {
		return err
	}
	q.traceStartup("load_job_decode")
	for _, record := range q.s.Submissions {
		if record != nil && record.Job == nil {
			record.Job = q.s.Jobs[record.JobID]
		}
	}
	q.persisted = records
	q.traceStartup("load_decode")
	return nil
}

// readStartupJobs loads the jobs the root lists, each by primary key. A root
// without the list was last written by the previous release, which drops it:
// scan the job rows once. Either way only resident jobs stay.
func (q *Queue) readStartupJobs(reader *sql.DB, records map[string][]byte) error {
	held := q.heldJobs()
	var mu sync.Mutex
	keep := func(id string, data []byte) error {
		full, err := expandJobRecord(data)
		if err != nil {
			return fmt.Errorf("decode queue fragment jobs: %w", err)
		}
		j := &Job{}
		if err := json.Unmarshal(full, j); err != nil {
			return fmt.Errorf("decode queue fragment jobs: %w", err)
		}
		if residentJob(j, held) {
			rebaseCheckpoint(q.root, j)
			mu.Lock()
			q.s.Jobs[id], records["jobs/"+id] = j, data
			mu.Unlock()
		}
		return nil
	}
	if q.s.LiveJobs == nil {
		// Keep every decoded row for the reference rebuild that a root
		// without the list also needs (openFileReferences), then drop it.
		q.startupRows = map[string]*Job{}
		return scanJobRowsByRowid(reader, func(id string, data []byte, j *Job) error {
			if !residentJob(j, held) {
				q.startupRows[id] = j
				return nil
			}
			return keep(id, data)
		})
	}
	return parallel(len(q.s.LiveJobs), func(i int) error {
		id := q.s.LiveJobs[i]
		rows, err := readQueueRecordsVisit(reader, nil, "jobs/"+id)
		if data := rows["jobs/"+id]; err == nil && data != nil {
			err = keep(id, data)
		}
		return err
	})
}

// scanJobRowsByRowid is scanJobRows for the one startup that has no live list.
// Ranges of the table in rowid order read close to file order, much faster on
// a fragmented database than key order; split records wait in memory until
// all their rows are read. Only that startup can afford the memory.
func scanJobRowsByRowid(db *sql.DB, visit func(id string, data []byte, j *Job) error) error {
	var first, last sql.NullInt64
	if err := db.QueryRow("SELECT min(rowid), max(rowid) FROM queue_state").Scan(&first, &last); err != nil || !first.Valid {
		return err
	}
	var mu sync.Mutex
	emit := func(key string, data []byte) error {
		j, err := decodeReadJob(data)
		if err != nil {
			return fmt.Errorf("decode queue fragment jobs: %w", err)
		}
		mu.Lock()
		defer mu.Unlock()
		return visit(strings.TrimPrefix(key, "jobs/"), data, j)
	}
	type splitRecord struct {
		root   []byte
		fields map[string]json.RawMessage
	}
	var splitMu sync.Mutex
	split := map[string]*splitRecord{}
	width := (last.Int64-first.Int64)/startupReadConnections + 1
	err := parallel(startupReadConnections, func(i int) error {
		lo := first.Int64 + int64(i)*width
		rows, err := db.Query("SELECT key,data FROM queue_state WHERE rowid>=? AND rowid<? AND (key>='jobs/' AND key<'jobs0' OR key>='fields/am9i' AND key<'fields/am9j')", lo, lo+width)
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			var key string
			var data []byte
			if err := rows.Scan(&key, &data); err != nil {
				return err
			}
			if !strings.HasPrefix(key, "fields/") {
				if err := emit(key, data); err != nil {
					return err
				}
				continue
			}
			name, field, err := splitFieldKey(key)
			if err != nil {
				return err
			}
			splitMu.Lock()
			r := split[name]
			if r == nil {
				r = &splitRecord{fields: map[string]json.RawMessage{}}
				split[name] = r
			}
			if field == "" {
				r.root = data
			} else {
				r.fields[field] = data
			}
			splitMu.Unlock()
		}
		return rows.Err()
	})
	if err != nil {
		return err
	}
	names := slices.Collect(maps.Keys(split))
	return parallel(len(names), func(i int) error {
		r := split[names[i]]
		data, err := assembleQueueRecord(r.root, r.fields)
		if err == nil {
			err = emit(names[i], data)
		}
		return err
	})
}

// jobRanges split the job rows into key ranges read concurrently: compact rows
// by the ID's first character, split rows by their base64 prefix. A boundary
// is shorter than any split record's prefix, so no record straddles one.
var jobRanges = [][2]string{
	{"jobs/", "jobs/4"}, {"jobs/4", "jobs/8"}, {"jobs/8", "jobs/c"}, {"jobs/c", "jobs0"},
	{"fields/am9i", "fields/am9icy8"}, {"fields/am9icy8", "fields/am9icy9"}, {"fields/am9icy9", "fields/am9j"},
}

// scanJobRows visits every committed job row once, reassembling split rows.
// Ranges are read and decoded concurrently (decodeReadJob, no ledger); visit
// calls are serialized. It never takes q.mu.
func scanJobRows(ctx context.Context, db *sql.DB, visit func(id string, data []byte, j *Job) error) error {
	var mu sync.Mutex
	emit := func(key string, data []byte) error {
		j, err := decodeReadJob(data)
		if err != nil {
			return fmt.Errorf("decode queue fragment jobs: %w", err)
		}
		mu.Lock()
		defer mu.Unlock()
		return visit(strings.TrimPrefix(key, "jobs/"), data, j)
	}
	return parallel(len(jobRanges), func(i int) error {
		lo, hi := jobRanges[i][0], jobRanges[i][1]
		rows, err := db.QueryContext(ctx, "SELECT key,data FROM queue_state WHERE key>=? AND key<? ORDER BY key", lo, hi)
		if err != nil {
			return err
		}
		defer rows.Close()
		var record string
		var root []byte
		fields := map[string]json.RawMessage{}
		flush := func() error {
			if record == "" {
				return nil
			}
			data, err := assembleQueueRecord(root, fields)
			if err == nil {
				err = emit(record, data)
			}
			record, root, fields = "", nil, map[string]json.RawMessage{}
			return err
		}
		for rows.Next() {
			var key string
			var data []byte
			if err := rows.Scan(&key, &data); err != nil {
				return err
			}
			if !strings.HasPrefix(key, "fields/") {
				if err := emit(key, data); err != nil {
					return err
				}
				continue
			}
			name, field, err := splitFieldKey(key)
			if err != nil {
				return err
			}
			if name != record {
				if err := flush(); err != nil {
					return err
				}
				record = name
			}
			if field == "" {
				root = data
			} else {
				fields[field] = data
			}
		}
		if err := rows.Err(); err != nil {
			return err
		}
		if err := flush(); err != nil {
			return err
		}
		return ctx.Err()
	})
}

func decodeQueueRecord[K comparable, V any](records map[K]V, key K, data []byte) error {
	var value V
	if err := json.Unmarshal(data, &value); err != nil {
		return err
	}
	records[key] = value
	return nil
}

// Logical records and prepared root fragments advance together only after a
// successful SQLite commit. A failed write never replaces the comparison base.
type queuePersistenceUpdate struct {
	records     map[string][]byte
	stateFields map[string]json.RawMessage
	stateSize   int
	files       *fileReferenceUpdate
}

func (q *Queue) commitPersistenceRoot(next *queuePersistenceUpdate) {
	q.persistedStateSize, q.persistedStateFields = next.stateSize, next.stateFields
	q.commitFileReferences(next.files)
}

// Immutable history stays in SQLite but is not rewritten by each heartbeat.
// Encode only journaled decisions; SQLite sees only changed logical records.
func (q *Queue) prepareStateWrite(batch *queueWriteBatch) (*queuePersistenceUpdate, error) {
	if q.persistencePageBytes <= 0 {
		return nil, fmt.Errorf("queue persistence page size is not initialized")
	}
	update := &queuePersistenceUpdate{records: map[string][]byte{}}
	next := update.records
	putCompact := func(key string, data []byte) {
		batch.add(upsertQueueState, key, data)
	}
	putData := func(key string, data []byte) error {
		old := q.persisted[key]
		next[key] = data
		if bytes.Equal(data, old) {
			next[key] = q.persisted[key]
			return nil
		}
		// Ordinary records fit one page and retain the original compact row.
		// No fragment preparation or extra B-tree keys are needed for them.
		compact := len(data) <= q.persistencePageBytes && len(old) <= q.persistencePageBytes
		if splitPersistenceKey(key) && !compact {
			return q.writeFields(key, old, data, batch, nil)
		}
		putCompact(key, data)
		return nil
	}
	put := func(key string, value any) error {
		data, err := q.marshalPersistenceValue(key, value)
		if err != nil {
			return err
		}
		return putData(key, data)
	}

	if q.persisted == nil {
		batch.add("CREATE TABLE IF NOT EXISTS queue_state (key TEXT PRIMARY KEY, data BLOB NOT NULL)")
		batch.add("DELETE FROM queue_state")
	}
	stateRoot := queueBase(q.s, false)
	if q.inputClaimRows {
		stateRoot.FileInputClaims = nil
	}
	base, err := q.encodeStateRoot(stateRoot)
	if err != nil {
		return nil, err
	}
	update.stateSize = base.size()
	if update.stateSize > q.persistencePageBytes {
		update.stateFields, err = base.split(q.persistencePageBytes)
		if err != nil {
			return nil, err
		}
	}
	stateData := update.stateFields[""]
	if len(update.stateFields) <= 1 {
		stateData = base.assemble()
	}
	// Only the small SQLite root belongs in the record journal. Keep its
	// detached fields and logical size in the same pending commit instead.
	next["state"] = stateData
	if len(update.stateFields) > 1 || len(q.persistedStateFields) > 1 {
		err = q.writeFields("state", q.persisted["state"], stateData, batch, update.stateFields)
	} else if bytes.Equal(stateData, q.persisted["state"]) {
		next["state"] = q.persisted["state"]
	} else {
		putCompact("state", stateData)
	}
	if err != nil {
		return nil, err
	}
	for id := range q.records.inputClaims {
		key := inputClaimRowPrefix + id
		if claim, ok := q.s.FileInputClaims[id]; ok {
			if id == "" || claim.ID != id {
				return nil, fmt.Errorf("invalid input claim identity")
			}
			if err := put(key, claim); err != nil {
				return nil, err
			}
		} else if q.persisted[key] != nil {
			next[key] = nil
			batch.add("DELETE FROM queue_state WHERE key=?", key)
		}
	}
	machines := q.s.Machines
	if q.persisted != nil {
		machines = map[string]*Machine{}
		for id := range q.records.machines {
			machines[id] = q.s.Machines[id]
		}
	}
	for id, m := range machines {
		key := "machines/" + id
		if m == nil {
			next[key] = nil
			batch.add("DELETE FROM queue_state WHERE key=?", key)
		} else if err := put(key, durableMachine(m)); err != nil {
			return nil, err
		}
	}

	jobs := q.s.Jobs
	if q.persisted != nil {
		jobs = map[string]*Job{}
		for key := range q.records.jobs {
			jobs[key] = q.s.Jobs[key]
		}
	}
	for key, value := range jobs {
		if value == nil {
			if !q.deletedJob(key) {
				continue // A settled job touched but never loaded keeps its row.
			}
			next["jobs/"+key] = nil
			batch.deleteFields("jobs/" + key)
			batch.add("DELETE FROM queue_state WHERE key=?", "jobs/"+key)
			continue
		}
		if err := put("jobs/"+key, value); err != nil {
			return nil, err
		}
	}
	submissions := q.s.Submissions
	if q.persisted != nil {
		submissions = map[string]*submissionRecord{}
		for key := range q.records.submissions {
			submissions[key] = q.s.Submissions[key]
		}
	}
	for key, value := range submissions {
		if value != nil && value.Job != nil && q.s.Jobs[value.JobID] == value.Job {
			copy := *value
			copy.Job = nil
			value = &copy
		}
		if err := put("submissions/"+key, value); err != nil {
			return nil, err
		}
	}
	catalogs := map[string]bool{}
	for key := range q.records.catalogUndo {
		catalogs[key] = true
	}
	if q.persisted == nil {
		for id := range q.s.Extensions {
			catalogs["extensions/"+id] = true
		}
		for id := range q.s.WorkObservations {
			catalogs["work_observations/"+id] = true
		}
		for id := range q.s.StorageObservations {
			catalogs["storage_observations/"+id] = true
		}
		for id := range q.s.ExternalMemory {
			catalogs["external_memory/"+id] = true
		}
	}
	for key := range catalogs {
		value, exists := q.catalogValue(key)
		if !exists {
			next[key] = nil
			batch.add("DELETE FROM queue_state WHERE key=?", key)
			continue
		}
		if point, ok := value.(WorkObservation); ok {
			value = durableWorkObservation(point)
		}
		if err := put(key, value); err != nil {
			return nil, err
		}
	}

	for index := q.records.healthCount; index < len(q.s.Health.Events); index++ {
		if err := put("health_events/"+strconv.Itoa(index), q.s.Health.Events[index]); err != nil {
			return nil, err
		}
	}
	for index := range q.records.healthChanged {
		if index >= len(q.s.Health.Events) {
			continue
		}
		if err := put("health_events/"+strconv.Itoa(index), q.s.Health.Events[index]); err != nil {
			return nil, err
		}
	}
	// One record per open problem: migration and retention shrink the dense rows.
	for index := len(q.s.Health.Events); ; index++ {
		key := "health_events/" + strconv.Itoa(index)
		if _, saved := q.persisted[key]; !saved && index >= q.records.healthCount {
			break
		}
		next[key] = nil
		batch.add("DELETE FROM queue_state WHERE key=?", key)
	}
	update.files = q.prepareFileReferences(batch)
	if err := q.records.loadErr; err != nil {
		q.records.loadErr = nil
		return nil, err
	}
	// A fresh database publishes its first full state and marker atomically.
	if q.persisted == nil {
		batch.add("INSERT INTO queue(id,data) VALUES(1,?) ON CONFLICT(id) DO UPDATE SET data=excluded.data", normalizedQueueMarker)
	}
	return update, nil
}

func (q *Queue) loadPersistedState() error {
	if q.persisted == nil {
		return nil
	}
	var err error
	q.persistedStateFields, err = persistenceFields(q.persisted["state"], q.persistencePageBytes)
	if err != nil {
		return err
	}
	// The large claim field was already detached during startup decoding.
	if !q.inputClaimRows {
		claimField := base64.RawURLEncoding.EncodeToString([]byte("file_input_claims"))
		q.fileInputClaimsJSON = q.persistedStateFields[claimField]
	}
	q.persistedStateSize = len(q.persisted["state"])
	if len(q.persistedStateFields) > 1 {
		q.persisted["state"] = q.persistedStateFields[""]
	}
	q.restoreLastSeen()
	if err := q.settleLegacyReplays(); err != nil {
		return err
	}
	for _, j := range q.s.Jobs {
		if mutableJob(j) {
			j.preparePlanningIdentities()
		}
	}
	q.rebuildRecords()
	return nil
}

// A machine record holds what must survive a restart: identity, enrolment,
// settings, the session fence and queue decisions carried between check-ins.
// Each check-in replaces the fields cleared here, so they stay in memory.
// Restart marks every machine unreported, which keeps placement off it until
// its next check-in rebuilds them. A steady heartbeat then rewrites nothing.
func durableMachine(m *Machine) *Machine {
	d := *m
	d.LastSeen = time.Time{} // Contact evidence keeps it (restoreLastSeen).
	d.AwakeAssertion = nil
	d.DiskReceivedAt, d.DiskVolumes = time.Time{}, nil
	if d.InventoryProbe != nil {
		d.InventoryProbe = &InventoryObservation{State: "stale"}
	}
	if d.HostHealth != nil && d.HostHealth.Probe != nil {
		// Keep only that this worker sends timed evidence. The empty probe
		// is invalid, so a restored record reads as expired evidence (unknown
		// until its report, alerting past restart grace), not as a legacy
		// worker without probes. It is constant, so heartbeats leave it alone.
		d.HostHealth = &HostHealth{Probe: &ProbeObservation{}}
	} else {
		d.HostHealth = nil
	}
	d.IOPressure, d.SharedHostPressure, d.MemoryObservation, d.Fleet = nil, nil, nil, nil
	d.HostAvailableMemoryGB, d.FreeMemoryGB, d.MemoryUsedGB = 0, 0, 0
	d.SharedInputEvidence, d.SharedInputCache = nil, nil
	d.retiredModelReports = retiredModelReports{}
	if d.EnvironmentReports != nil {
		// Workers list these from a map; store one order so it is not a change.
		d.EnvironmentReports = slices.Clone(d.EnvironmentReports)
		slices.SortStableFunc(d.EnvironmentReports, func(a, b EnvironmentReport) int { return strings.Compare(a.Key, b.Key) })
	}
	// Recomputed for every machine by refreshHostMemory and status.
	d.HostMemoryPolicyMismatch, d.HostMemoryAllowanceBytes, d.HostMemoryQualification = false, 0, ""
	d.EffectiveHostMemoryBudgetGB, d.HostMemoryInUseGB, d.FreeHostMemoryGB, d.HostMemory = 0, 0, 0, nil
	d.EffectiveCPUCores, d.CPUInUseCores, d.FreeCPUCores, d.CPUCapacityReason = 0, 0, 0, ""
	d.ControlPlaneCPUCores = 0
	d.SharedHostReason, d.ToolInventory, d.ExternalMemory = "", nil, nil
	d.DarwinDeveloperTools = ""
	d.CapabilityProfile = withoutAvailability(d.CapabilityProfile)
	if d.Devices != nil {
		d.Devices = slices.Clone(d.Devices)
		for i := range d.Devices {
			device := &d.Devices[i]
			device.Telemetry, device.FreeMemoryGB = nil, 0
			device.CapabilityProfile = withoutAvailability(device.CapabilityProfile)
		}
	}
	return &d
}

// Owner signals carry their own receipt time; a stored copy would read as
// stale after restart and withdraw running work before the worker reports.
func withoutAvailability(p *CapabilityProfile) *CapabilityProfile {
	if p == nil || p.Availability == nil {
		return p
	}
	copy := *p
	copy.Availability = nil
	return &copy
}

// LastSeen rides in each session's contact evidence, which every check-in
// already rewrites with the small control record. Keep the later of the two.
func (q *Queue) restoreLastSeen() {
	for id, m := range q.s.Machines {
		e, ok := q.s.ContactEvidence[id]
		if ok && e.Session == m.Session && e.Seen.After(m.LastSeen) {
			m.LastSeen = e.Seen
		}
		if !m.LastSeen.IsZero() && (!ok || e.Session == m.Session && e.Seen.IsZero()) {
			// Records written before contact evidence held LastSeen carry it.
			if q.s.ContactEvidence == nil {
				q.s.ContactEvidence = map[string]contactEvidence{}
			}
			e.Session, e.Seen = m.Session, m.LastSeen
			q.s.ContactEvidence[id] = e
		}
	}
}

// Fields share the existing SQLite transaction, FULL sync, and attempt fences.
// JSON paths are encoded rather than delimited: map keys may contain slashes.
func splitPersistenceKey(key string) bool {
	return key == "state" || strings.HasPrefix(key, "jobs/") || strings.HasPrefix(key, "submissions/")
}
func fieldPrefix(key string) string {
	return "fields/" + base64.RawURLEncoding.EncodeToString([]byte(key)) + "/"
}
func persistenceFields(data []byte, pageBytes int) (map[string]json.RawMessage, error) {
	// The queue's record codec puts the reference table first. It can be
	// many pages of immutable history. Borrow that value from the already
	// encoded record instead of decoding and copying it into a RawMessage.
	if bytes.HasPrefix(data, jobRecordRefsPrefix) {
		start := len(jobRecordRefsPrefix) - 1
		end, ok := skipJSONValue(data, start)
		if ok && data[end] == ',' && end-start > pageBytes {
			body := make([]byte, 1, len(data)-end)
			body[0] = '{'
			body = append(body, data[end+1:]...)
			fields, err := persistenceFields(body, pageBytes)
			if err != nil {
				return nil, err
			}
			fields[base64.RawURLEncoding.EncodeToString([]byte("$refs"))] = data[start:end]
			return fields, nil
		}
	}
	var object map[string]json.RawMessage
	if err := json.Unmarshal(data, &object); err != nil {
		return nil, err
	}
	return splitPersistenceFields(object, pageBytes)
}
func splitPersistenceFields(object map[string]json.RawMessage, pageBytes int) (map[string]json.RawMessage, error) {
	out := map[string]json.RawMessage{}
	if object == nil {
		out[""] = json.RawMessage(`null`)
		return out, nil
	}
	// A separate row for every tiny field increases B-tree page dirties. Split
	// only payloads larger than this database's physical page; keep small control
	// fields together. This is storage granularity, never an admission limit.
	for field, value := range object {
		if len(value) <= pageBytes {
			continue
		}
		out[base64.RawURLEncoding.EncodeToString([]byte(field))] = value
		delete(object, field)
	}
	root, err := json.Marshal(object)
	if err != nil {
		return nil, err
	}
	out[""] = root
	return out, nil
}

const upsertQueueState = "INSERT INTO queue_state(key,data) VALUES(?,?) ON CONFLICT(key) DO UPDATE SET data=excluded.data"

func (b *queueWriteBatch) deleteFields(key string) {
	// Base64url contains no GLOB metacharacters.
	b.add("DELETE FROM queue_state WHERE key GLOB ?", fieldPrefix(key)+"*")
}
func (q *Queue) writeFields(key string, old, data []byte, batch *queueWriteBatch, next map[string]json.RawMessage) error {
	var err error
	if next == nil {
		next, err = persistenceFields(data, q.persistencePageBytes)
	}
	if err != nil {
		return err
	}
	var before map[string]json.RawMessage
	if old != nil {
		if key == "state" && q.persistedStateFields != nil {
			before = q.persistedStateFields
		} else {
			before, err = persistenceFields(old, q.persistencePageBytes)
		}
	}

	if err != nil {
		return err
	}
	if len(next) == 1 {
		// There is no multi-page field to isolate. Keep the ordinary logical row,
		// including when a formerly large field shrinks or is removed.
		batch.deleteFields(key)
		batch.add(upsertQueueState, key, data)
		return nil
	}
	// A one-piece old encoding lived in the ordinary logical row, so none of
	// these field rows exists yet. Publish the root along with its large fields.
	if len(before) <= 1 {
		batch.add("DELETE FROM queue_state WHERE key=?", key)
	}
	if len(before) == 1 {
		before = nil
	}
	prefix := fieldPrefix(key)
	for field, value := range next {
		if bytes.Equal(before[field], value) {
			continue
		}
		batch.add(upsertQueueState, prefix+field, value)
	}
	for field := range before {
		if _, ok := next[field]; !ok {
			batch.add("DELETE FROM queue_state WHERE key=?", prefix+field)
		}
	}
	return nil
}

// visit receives each immutable, complete logical record exactly once. It may
// hand bytes to a decoder, but must not query this single-connection database.
func readQueueRecordsVisit(db queueRecordReader, visit func(string, []byte), only ...string) (map[string][]byte, error) {
	query := "SELECT key,data FROM queue_state"
	var args []any
	if len(only) > 0 {
		query += " WHERE key=? OR key GLOB ?"
		args = []any{only[0], fieldPrefix(only[0]) + "*"}
	}
	rows, err := db.Query(query, args...)
	if err != nil {
		return nil, err
	}
	return readQueueRecordRows(rows, visit)
}

type queueRecordRows interface {
	Next() bool
	Scan(...any) error
	Err() error
	Close() error
}

func readQueueRecordRows(rows queueRecordRows, visit func(string, []byte)) (map[string][]byte, error) {
	defer rows.Close()
	records := map[string][]byte{}
	fields := map[string]map[string]json.RawMessage{}
	roots := map[string][]byte{}
	for rows.Next() {
		var key string
		var data []byte
		if err := rows.Scan(&key, &data); err != nil {
			return nil, err
		}
		if !strings.HasPrefix(key, "fields/") {
			records[key] = data
			if visit != nil {
				visit(key, data)
			}
			continue
		}
		key, field, err := splitFieldKey(key)
		if err != nil {
			return nil, err
		}
		if fields[key] == nil {
			fields[key] = map[string]json.RawMessage{}
		}
		if field == "" {
			roots[key] = data
			continue
		}
		fields[key][field] = data
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	for key, members := range fields {
		root, ok := roots[key]
		// A reconstructed row owns a new encoding. Release the consumed
		// physical rows as we go so they do not all survive the load beside it.
		delete(fields, key)
		delete(roots, key)
		if !ok {
			return nil, fmt.Errorf("queue field root missing")
		}
		if records[key] != nil {
			return nil, fmt.Errorf("mixed queue record formats")
		}
		data, err := assembleQueueRecord(root, members)
		if err != nil {
			return nil, err
		}
		records[key] = data
		if visit != nil {
			visit(key, data)
		}
	}
	return records, nil
}

// splitFieldKey names the record and field of one split row.
func splitFieldKey(key string) (string, string, error) {
	record, field, ok := strings.Cut(strings.TrimPrefix(key, "fields/"), "/")
	if !ok {
		return "", "", fmt.Errorf("invalid queue field key")
	}
	decoded, err := base64.RawURLEncoding.DecodeString(record)
	if err != nil {
		return "", "", fmt.Errorf("invalid queue record key")
	}
	if !splitPersistenceKey(string(decoded)) {
		return "", "", fmt.Errorf("unknown queue field record")
	}
	name, err := base64.RawURLEncoding.DecodeString(field)
	if err != nil {
		return "", "", fmt.Errorf("invalid queue field name")
	}
	return string(decoded), string(name), nil
}

// assembleQueueRecord rebuilds one split record from its root and fields.
func assembleQueueRecord(root []byte, members map[string]json.RawMessage) ([]byte, error) {
	if root == nil {
		return nil, fmt.Errorf("queue field root missing")
	}
	var object map[string]json.RawMessage
	if err := json.Unmarshal(root, &object); err != nil {
		return nil, err
	}
	if object == nil {
		if len(members) > 0 {
			return nil, fmt.Errorf("null queue record has fields")
		}
		return root, nil
	}
	for field, value := range members {
		if _, exists := object[field]; exists {
			return nil, fmt.Errorf("duplicate queue field")
		}
		object[field] = value
	}
	return json.Marshal(object)
}

// Dirty records are encoded exactly once. No whole-state comparison caches.
func (q *Queue) marshalPersistenceValue(key string, value any) ([]byte, error) {
	data, err := json.Marshal(value)
	if j, ok := value.(*Job); ok && err == nil && q.slimJobRecords && strings.HasPrefix(key, "jobs/") && !mutableJob(j) {
		data = slimJobRecord(data)
	}
	return data, err
}

// Large attachments already have their own SQLite rows in normalized-state-v3.
type queueStateEncoding struct {
	base            []byte
	fileInputClaims json.RawMessage
}

func (s queueStateEncoding) equal(other queueStateEncoding) bool {
	return bytes.Equal(s.base, other.base) &&
		bytes.Equal(s.fileInputClaims, other.fileInputClaims)
}

func (q *Queue) encodeStateRoot(s state) (queueStateEncoding, error) {
	var encoded queueStateEncoding
	if len(s.FileInputClaims) > 0 {
		if q.fileInputClaimsJSON == nil {
			var err error
			q.fileInputClaimsJSON, err = json.Marshal(s.FileInputClaims)
			if err != nil {
				return queueStateEncoding{}, err
			}
		}
		encoded.fileInputClaims = q.fileInputClaimsJSON
	}
	s.FileInputClaims = nil
	var err error
	encoded.base, err = json.Marshal(s)
	return encoded, err
}

const fileInputClaimsPrefix = `,"file_input_claims":`

func (s queueStateEncoding) size() int {
	size := len(s.base)
	if len(s.fileInputClaims) > 0 {
		size += len(fileInputClaimsPrefix) + len(s.fileInputClaims)
	}
	return size
}

func (s queueStateEncoding) assemble() []byte {
	if len(s.fileInputClaims) == 0 {
		return s.base
	}
	data := append(make([]byte, 0, s.size()), s.base[:len(s.base)-1]...)
	if len(s.fileInputClaims) > 0 {
		data = append(data, fileInputClaimsPrefix...)
		data = append(data, s.fileInputClaims...)
	}
	return append(data, '}')
}

func (s queueStateEncoding) split(pageBytes int) (map[string]json.RawMessage, error) {
	var object map[string]json.RawMessage
	if err := json.Unmarshal(s.base, &object); err != nil {
		return nil, err
	}
	if len(s.fileInputClaims) > 0 {
		object["file_input_claims"] = s.fileInputClaims
	}
	return splitPersistenceFields(object, pageBytes)
}

package myce

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"hash/maphash"
	"slices"
)

// The file reference table has one row per digest a retained job record
// names, with that job as its holder. The commit that changes a record
// rewrites its holder's rows, so retention, reclaim and bundle checks read
// the table instead of walking retained history. The extension and
// environment catalogs are configuration, not history, and stay in memory.
//
// The table is this database's own: shared-queue changes never carry it.
// file_reference_index holds the token of the rebuild that filled it, and
// the root state names the same token. The previous release drops the
// root's copy on its first commit, and another shared-queue member writes
// its own, so a token that differs means another writer committed without
// maintaining the table, and the next open rebuilds it.
const fileReferenceSchema = `CREATE TABLE IF NOT EXISTS file_references (
	holder TEXT NOT NULL, sha256 TEXT NOT NULL, size_bytes INTEGER NOT NULL, kept INTEGER NOT NULL,
	kind TEXT NOT NULL, name TEXT NOT NULL, project TEXT NOT NULL,
	PRIMARY KEY(holder, sha256, size_bytes, kept, kind, name)) WITHOUT ROWID;
CREATE INDEX IF NOT EXISTS file_references_digest ON file_references(sha256, kept);
CREATE INDEX IF NOT EXISTS file_references_bundles ON file_references(sha256, size_bytes) WHERE kind='extension_environment_bundle';
CREATE TABLE IF NOT EXISTS file_reference_index (id INTEGER PRIMARY KEY CHECK(id=1), token TEXT NOT NULL)`

const (
	fileReferenceTable     = "file_references"
	bundleKind             = "extension_environment_bundle"
	insertFileReference    = "INSERT OR IGNORE INTO file_references(holder,sha256,size_bytes,kept,kind,name,project) VALUES(?,?,?,?,?,?,?)"
	deleteHolderReferences = "DELETE FROM file_references WHERE holder=?"
)

// One digest a record names. Kept while the record still needs it; expired
// rows name files whose retention ended, so a reader is told result_expired.
type fileReference struct {
	ref        FileRef
	kept       bool
	kind, name string
}

// expiredJobFiles reports a finished job whose file retention has ended and
// whose saves no longer wait for a copy.
func expiredJobFiles(j *Job) bool {
	return terminal(j.State) && j.FilesExpired && !checkpointMirrorsPending(j)
}

// jobFileReferences lists the digests a job record names. An expired job
// whose release is still pending keeps its files like a live one.
func jobFileReferences(j *Job, releasePending bool) []fileReference {
	var out []fileReference
	keep := func(kind string, files FileManifest) {
		for name, ref := range files {
			out = append(out, fileReference{ref: ref, kept: true, kind: kind, name: name})
		}
	}
	expire := func(files FileManifest) {
		for _, ref := range files {
			out = append(out, fileReference{ref: ref})
		}
	}
	if checkpointMirrorsPending(j) || j.Spec.localFirst() && attemptReleasePending(j) {
		keep("pending_delivery", j.OutputRefs)
	}
	expired := expiredJobFiles(j) && !releasePending
	if expired {
		visitJobFileManifests(j, func(_ string, files FileManifest) { expire(files) })
	} else {
		visitJobFileManifests(j, keep)
	}
	for _, mirror := range j.CheckpointMirrors {
		if mirror.Delivery.State == "verified" && j.Spec.localFiles() {
			expire(mirror.Checkpoint.Files)
		}
	}
	bestAttempt, _ := bestFileCheckpointAttempt(j)
	for attempt, save := range j.FileCheckpoints {
		if expired {
			expire(save.Files)
		} else if attempt == bestAttempt || !j.Spec.localFiles() || verifiedFileGenerationMirror(j, save) == nil {
			keep("checkpoint", save.Files)
		}
	}
	if j.ResumeFiles != nil && !expired {
		keep("resume_checkpoint", j.ResumeFiles.Files)
	}
	for _, e := range j.Extensions {
		extensionFiles(e, keep)
	}
	for _, r := range j.EnvironmentRecipes {
		recipeFiles(r, keep)
	}
	for _, recipes := range j.SidecarEnvironmentRecipes {
		for _, r := range recipes {
			recipeFiles(r, keep)
		}
	}
	return out
}

func extensionFiles(e Extension, keep func(string, FileManifest)) {
	keep("extension_asset", e.Assets)
	if e.FilesRef != nil {
		keep(bundleKind, FileManifest{"bundle": *e.FilesRef})
	}
	for _, v := range e.Variants {
		for _, r := range v.Environments {
			recipeFiles(r, keep)
		}
	}
}

func recipeFiles(r EnvironmentRecipe, keep func(string, FileManifest)) {
	keep("environment_asset", r.Assets)
	if r.FilesRef != nil {
		keep(bundleKind, FileManifest{"bundle": *r.FilesRef})
	}
}

// Startup never imports embedded bundles from retired persistence formats.
// A rebuild checks every record; the formats predate the table.
func frozenJob(j *Job) error {
	var err error
	for _, e := range j.Extensions {
		err = errors.Join(err, frozenExtension(e))
	}
	for _, r := range j.EnvironmentRecipes {
		err = errors.Join(err, frozenRecipe(r))
	}
	for _, recipes := range j.SidecarEnvironmentRecipes {
		for _, r := range recipes {
			err = errors.Join(err, frozenRecipe(r))
		}
	}
	if err != nil {
		return fmt.Errorf("verify job bundle: %w", err)
	}
	return nil
}

func frozenExtension(e Extension) error {
	if len(e.Files) > 0 {
		return errors.New("unsupported embedded extension bundle; frozen reference required")
	}
	if e.FilesRef != nil && e.FilesRef.SHA256 != e.Digest {
		return errors.New("extension bundle digest mismatch")
	}
	for _, v := range e.Variants {
		for _, r := range v.Environments {
			if err := frozenRecipe(r); err != nil {
				return err
			}
		}
	}
	return nil
}

func frozenRecipe(r EnvironmentRecipe) error {
	if len(r.Files) > 0 {
		return errors.New("unsupported embedded environment bundle; frozen reference required")
	}
	return nil
}

// catalogFiles visits the files the extension and environment catalogs keep.
// Caller holds q.mu.
func (q *Queue) catalogFiles(keep func(string, FileManifest)) {
	for _, e := range q.s.Extensions {
		extensionFiles(e, keep)
	}
	for _, recipes := range q.environments.Environments {
		for _, r := range recipes {
			recipeFiles(r, keep)
		}
	}
}

func (q *Queue) catalogKeeps(hash string) bool {
	kept := false
	q.catalogFiles(func(_ string, files FileManifest) {
		for _, ref := range files {
			kept = kept || ref.SHA256 == hash
		}
	})
	return kept
}

// retainedRecord is a retained job by ID: the job, or once it is gone, its
// keyed answer.
func (q *Queue) retainedRecord(id string) *Job {
	if j := q.s.Jobs[id]; j != nil {
		return j
	}
	if r := q.s.Submissions[q.records.bindings[id]]; r != nil && r.Job != nil {
		return r.Job
	}
	return q.committedRecord(id)
}

// fileReferenceHolder is the record that names a holder's files. A pruned
// answer keeps its spec for replay, never its files.
func (q *Queue) fileReferenceHolder(id string) *Job {
	if j := q.s.Jobs[id]; j != nil {
		return j
	}
	if r := q.s.Submissions[q.records.bindings[id]]; r != nil && r.Job != nil && r.Job.ID == id {
		if r.FileCustodyPruned {
			return nil
		}
		return r.Job
	}
	return q.committedRecord(id)
}

// committedRecord reads a settled job's committed row without loading it. A
// job this transaction deleted has none. Read errors fail the commit.
func (q *Queue) committedRecord(id string) *Job {
	if id == "" || q.deletedJob(id) || q.db == nil || q.records.loadErr != nil {
		return nil
	}
	_, j, err := readCommittedJob(q.db, id)
	if err != nil {
		q.records.loadErr = err
	}
	return j
}

// visitFileReferenceHolders visits every record that can name files: resident
// jobs, settled job rows in SQLite, and removed jobs' keyed answers.
func (q *Queue) visitFileReferenceHolders(visit func(string, *Job) error) error {
	seen := map[string]bool{}
	for id, j := range q.s.Jobs {
		seen[id] = true
		if err := visit(id, j); err != nil {
			return err
		}
	}
	settled := func(id string, j *Job) error {
		if seen[id] {
			return nil
		}
		seen[id] = true
		return visit(id, j)
	}
	if q.startupRows != nil {
		// The startup scan already decoded every row.
		for id, j := range q.startupRows {
			if err := settled(id, j); err != nil {
				return err
			}
		}
	} else if err := scanJobRows(context.Background(), q.db, func(id string, _ []byte, j *Job) error {
		return settled(id, j)
	}); err != nil {
		return err
	}
	for id := range q.records.bindings {
		if seen[id] {
			continue
		}
		if j := q.fileReferenceHolder(id); j != nil {
			if err := visit(id, j); err != nil {
				return err
			}
		}
	}
	return q.records.loadErr
}

// releasePendingJobs is every retained job jobReleasePending reports: each
// job whose own release is pending, and each job it is a member of through
// fan-out or after:, found upward from the few unreleased ones.
func (q *Queue) releasePendingJobs() map[string]bool {
	pending := map[string]bool{}
	var climb func(string)
	climb = func(id string) {
		j := q.retainedRecord(id)
		if j == nil || pending[id] {
			return
		}
		pending[id] = true
		if j.Spec.After != nil {
			climb(j.Spec.After.Job)
		}
		if parent := q.retainedRecord(q.records.fanOutParent[id]); parent != nil && parent.FanOut != nil && slices.Contains(parent.FanOut.Children, id) {
			climb(parent.ID)
		}
	}
	for id, j := range q.records.live {
		if q.jobOwnReleasePending(j) {
			climb(id)
		}
	}
	for id, j := range q.records.removed {
		if q.jobOwnReleasePending(j) {
			climb(id)
		}
	}
	for _, r := range q.s.HostReleases {
		climb(r.Job)
	}
	return pending
}

// The rows a commit wrote, applied once it is durable.
type fileReferenceUpdate struct {
	sums    map[string]uint64
	gone    []string
	pending map[string]bool
}

var fileReferenceSeed = maphash.MakeSeed()

// An order-free digest of a holder's rows, so an unchanged holder writes nothing.
func fileReferenceSum(rows []fileReference) uint64 {
	sum := uint64(len(rows))
	for _, r := range rows {
		sum += maphash.Comparable(fileReferenceSeed, r)
	}
	return sum
}

// prepareFileReferences rewrites the rows of each holder the group changed,
// and of each expired holder whose release gate may have moved.
func (q *Queue) prepareFileReferences(batch *queueWriteBatch) *fileReferenceUpdate {
	pending := q.releasePendingJobs()
	holders := map[string]bool{}
	for id := range q.records.jobs {
		holders[id] = true
	}
	for key, old := range q.records.submissions {
		if old != nil && old.JobID != "" {
			holders[old.JobID] = true
		}
		if r := q.s.Submissions[key]; r != nil && r.JobID != "" {
			holders[r.JobID] = true
		}
	}
	for _, gate := range []map[string]bool{q.fileReferencePending, pending} {
		for id := range gate {
			if j := q.fileReferenceHolder(id); j != nil && expiredJobFiles(j) {
				holders[id] = true
			}
		}
	}
	update := &fileReferenceUpdate{sums: map[string]uint64{}, pending: pending}
	for id := range holders {
		j := q.fileReferenceHolder(id)
		var rows []fileReference
		if j != nil {
			rows = jobFileReferences(j, pending[id])
		}
		sum := fileReferenceSum(rows)
		if old, known := q.fileReferenceSums[id]; !known || old != sum {
			batch.add(deleteHolderReferences, id)
			for _, r := range rows {
				batch.add(insertFileReference, id, r.ref.SHA256, r.ref.SizeBytes, r.kept, r.kind, r.name, j.Spec.Project)
			}
		}
		if j == nil {
			update.gone = append(update.gone, id)
		} else {
			update.sums[id] = sum
		}
	}
	return update
}

func (q *Queue) commitFileReferences(u *fileReferenceUpdate) {
	for _, id := range u.gone {
		delete(q.fileReferenceSums, id)
	}
	for id, sum := range u.sums {
		q.fileReferenceSums[id] = sum
	}
	q.fileReferencePending = u.pending
}

// openFileReferences rebuilds the table from the loaded records unless this
// database's token shows it is current. It returns the token the root must
// record, or "" when the table was already current.
func (q *Queue) openFileReferences() (string, error) {
	if q.records == nil { // A new database loads no records.
		q.rebuildRecords()
	}
	q.fileReferencePending = q.releasePendingJobs()
	q.fileReferenceSums = map[string]uint64{}
	var token string
	err := q.db.QueryRow("SELECT token FROM file_reference_index WHERE id=1").Scan(&token)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return "", err
	}
	if err == nil && token == q.s.FileReferences {
		return "", nil
	}
	if q.records.loadErr != nil {
		return "", q.records.loadErr
	}
	// Collect every holder's rows first: the scan and the transaction share
	// the writer's one connection.
	type holder struct {
		id, project string
		rows        []fileReference
	}
	var holders []holder
	if err := q.visitFileReferenceHolders(func(id string, j *Job) error {
		if err := frozenJob(j); err != nil {
			return err
		}
		holders = append(holders, holder{id, j.Spec.Project, jobFileReferences(j, q.fileReferencePending[id])})
		return nil
	}); err != nil {
		return "", err
	}
	token = ID()
	tx, err := q.db.Begin()
	if err != nil {
		return "", err
	}
	defer tx.Rollback()
	if _, err := tx.Exec("DELETE FROM file_references"); err != nil {
		return "", err
	}
	insert, err := tx.Prepare(insertFileReference)
	if err != nil {
		return "", err
	}
	defer insert.Close()
	for _, h := range holders {
		for _, r := range h.rows {
			if _, err := insert.Exec(h.id, r.ref.SHA256, r.ref.SizeBytes, r.kept, r.kind, r.name, h.project); err != nil {
				return "", err
			}
		}
		q.fileReferenceSums[h.id] = fileReferenceSum(h.rows)
	}
	if _, err := tx.Exec("INSERT INTO file_reference_index(id,token) VALUES(1,?) ON CONFLICT(id) DO UPDATE SET token=excluded.token", token); err != nil {
		return "", err
	}
	return token, tx.Commit()
}

// fileKeptLocked reports whether a committed record or a catalog still needs
// the digest. Caller holds q.mu, so no commit lands between the answer and
// what the caller does with it.
func (q *Queue) fileKeptLocked(hash string) (bool, error) {
	if q.catalogKeeps(hash) {
		return true, nil
	}
	var kept bool
	err := q.usageReader.QueryRow("SELECT EXISTS(SELECT 1 FROM file_references WHERE sha256=? AND kept=1)", hash).Scan(&kept)
	return kept, err
}

func (q *Queue) fileKept(hash string) (bool, error) {
	q.mu.RLock()
	defer q.mu.RUnlock()
	return q.fileKeptLocked(hash)
}

// expiredBlob reports a digest that only expired records name: a reader
// gets result_expired rather than not found.
func (q *Queue) expiredBlob(hash string) bool {
	q.mu.RLock()
	defer q.mu.RUnlock()
	var kept sql.NullInt64
	if err := q.usageReader.QueryRow("SELECT MAX(kept) FROM file_references WHERE sha256=?", hash).Scan(&kept); err != nil {
		return false
	}
	return kept.Valid && kept.Int64 == 0 && !q.catalogKeeps(hash)
}

func (q *Queue) frozenCatalogBundles() (map[FileRef]bool, error) {
	refs := map[FileRef]bool{}
	var err error
	q.mu.RLock()
	for _, e := range q.s.Extensions {
		err = errors.Join(err, frozenExtension(e))
		extensionFiles(e, func(kind string, files FileManifest) {
			for _, ref := range files {
				if kind == bundleKind {
					refs[ref] = true
				}
			}
		})
	}
	q.mu.RUnlock()
	if err != nil {
		return nil, fmt.Errorf("verify frozen bundle: %w", err)
	}
	return refs, nil
}

// frozenBundleFiles lists every bundle a retained record or the extension
// catalog names.
func (q *Queue) frozenBundleFiles(ctx context.Context, db *sql.DB) (map[FileRef]bool, error) {
	refs, err := q.frozenCatalogBundles()
	if err != nil {
		return nil, err
	}
	rows, err := db.QueryContext(ctx, "SELECT DISTINCT sha256, size_bytes FROM file_references WHERE kind='"+bundleKind+"'")
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	for rows.Next() {
		var ref FileRef
		if err := rows.Scan(&ref.SHA256, &ref.SizeBytes); err != nil {
			return nil, err
		}
		refs[ref] = true
	}
	return refs, rows.Err()
}

// bundlesBound reports whether a retained record or a catalog names a bundle.
func (q *Queue) bundlesBound() (bool, error) {
	bound := false
	q.mu.RLock()
	q.catalogFiles(func(kind string, files FileManifest) { bound = bound || kind == bundleKind && len(files) > 0 })
	q.mu.RUnlock()
	if bound {
		return true, nil
	}
	err := q.usageReader.QueryRow("SELECT EXISTS(SELECT 1 FROM file_references WHERE kind='" + bundleKind + "')").Scan(&bound)
	return bound, err
}

// fileHolders lists what keeps each stored file, for a cutover audit.
func (q *Queue) fileHolders(ctx context.Context) (map[FileRef][]FileKeepingReference, error) {
	holders := map[FileRef][]FileKeepingReference{}
	q.mu.RLock()
	q.catalogFiles(func(kind string, files FileManifest) {
		for name, ref := range files {
			holders[ref] = append(holders[ref], FileKeepingReference{Kind: kind, Name: name})
		}
	})
	q.mu.RUnlock()
	rows, err := q.usageReader.QueryContext(ctx, "SELECT sha256, size_bytes, kind, holder, project, name FROM file_references WHERE kept=1")
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	for rows.Next() {
		var ref FileRef
		var holder FileKeepingReference
		if err := rows.Scan(&ref.SHA256, &ref.SizeBytes, &holder.Kind, &holder.JobID, &holder.Project, &holder.Name); err != nil {
			return nil, err
		}
		holders[ref] = append(holders[ref], holder)
	}
	return holders, rows.Err()
}

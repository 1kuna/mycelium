package myce

import (
	"database/sql"
	"maps"
	"net/url"
	"path/filepath"
	"slices"
)

// ReplayBlobDigests lists the frozen bundles needed to start a release replay.
// path must be a completed SQLite backup with no sidecars. Use the startup
// decoder so the list also works for backups taken before the reference index.
func ReplayBlobDigests(path string) ([]string, error) {
	abs, err := filepath.Abs(path)
	if err != nil {
		return nil, err
	}
	dsn := (&url.URL{Scheme: "file", Path: abs, RawQuery: "mode=ro&immutable=1"}).String()
	db, err := sql.Open("sqlite", dsn)
	if err != nil {
		return nil, err
	}
	defer db.Close()
	var marker []byte
	if err := db.QueryRow("SELECT data FROM queue WHERE id=1").Scan(&marker); err != nil {
		return nil, err
	}
	q := &Queue{db: db, root: filepath.Dir(abs), inputClaimRows: inputClaimRowsDefault}
	if err := q.readStartupState(marker); err != nil {
		return nil, err
	}
	q.records = &queueRecords{bindings: map[string]string{}}
	for id, r := range q.s.Submissions {
		q.indexSubmission(id, r)
	}
	refs, err := q.frozenCatalogBundles()
	if err != nil {
		return nil, err
	}
	if err := q.visitFileReferenceHolders(func(_ string, j *Job) error {
		if err := frozenJob(j); err != nil {
			return err
		}
		for _, r := range jobFileReferences(j, false) {
			if r.kind == bundleKind {
				refs[r.ref] = true
			}
		}
		return nil
	}); err != nil {
		return nil, err
	}
	digests := map[string]bool{}
	for ref := range refs {
		if err := ref.Validate(); err != nil {
			return nil, err
		}
		digests[ref.SHA256] = true
	}
	return slices.Sorted(maps.Keys(digests)), nil
}

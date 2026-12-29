package store

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"maps"
	"slices"

	"mycelium/v7/contract"
)

// SharedInputs is the input manifest that a fan-out and its pieces have in
// common: one row and one map, however many jobs name it. The ID is the
// digest of the stored bytes.
type SharedInputs struct {
	ID    string
	Files *contract.SharedFiles
	data  []byte
}

func ShareInputs(files contract.FileManifest) (SharedInputs, error) {
	data, err := json.Marshal(files)
	return SharedInputs{ID: contentID(data), Files: &contract.SharedFiles{Files: files}, data: data}, err
}

func contentID(data []byte) string {
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}

// manifests holds what several jobs have in common once: input manifests and
// the files of environments. It is not one of the keyed tables: its ID is the
// digest of its data. Its rows carry the same checksum.
const manifests = "manifests"

func (t *Tx) PutInputs(s SharedInputs) error {
	if !t.write {
		return errReadOnly
	}
	return t.putContent(s.ID, s.data)
}

func (t *Tx) putContent(id string, data []byte) error {
	_, err := t.tx.Exec(`INSERT INTO `+manifests+`(id, data) VALUES(?,?) ON CONFLICT(id) DO NOTHING`, id, data)
	return err
}

// inputs reads a manifest once per transaction, so jobs loaded together
// share its map.
func (t *Tx) inputs(id string) (*contract.SharedFiles, error) {
	if m, ok := t.manifests[id]; ok {
		return m, nil
	}
	data, err := t.row(manifests, "id=?", id)
	if err != nil {
		return nil, fmt.Errorf("store: input manifest %s: %w", id, err)
	}
	m := new(contract.SharedFiles)
	if err := json.Unmarshal(data, &m.Files); err != nil {
		return nil, err
	}
	if t.manifests == nil {
		t.manifests = map[string]*contract.SharedFiles{}
	}
	t.manifests[id] = m
	return m, nil
}

// UnnamedContent gives what no job row names any more, in parts for one write each.
func (t *Tx) UnnamedContent(rows int) (parts [][]string, err error) {
	var indexed bool
	if err := t.tx.QueryRow("SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE type='index' AND name='jobs_environment')").Scan(&indexed); err != nil || !indexed {
		return nil, err // only a read of every row could tell
	}
	found, err := t.tx.Query("SELECT id, octet_length(data) FROM " + manifests + " WHERE " + unnamed)
	if err != nil {
		return nil, err
	}
	defer found.Close()
	var part int64
	for found.Next() {
		var id string
		var size int64
		if err := found.Scan(&id, &size); err != nil {
			return nil, err
		}
		if n := len(parts); n == 0 || len(parts[n-1]) == rows || part+size > contentBytes {
			parts, part = append(parts, nil), 0
		}
		parts[len(parts)-1] = append(parts[len(parts)-1], id)
		part += size
	}
	return parts, found.Err()
}

// ExpireContent removes one part of UnnamedContent, except what a job has named
// since. A job names it from the transaction that stores it, so none can be on
// its way.
func (t *Tx) ExpireContent(ids []string) error {
	if !t.write {
		return errReadOnly
	}
	list, _ := json.Marshal(ids)
	_, err := t.tx.Exec("DELETE FROM "+manifests+" WHERE id IN (SELECT value FROM json_each(?)) AND "+unnamed, string(list))
	return err
}

// The plus signs take the column's type off, or SQLite can't look its value up
// in either index and reads the whole index for every row.
const unnamed = `NOT EXISTS (SELECT 1 FROM jobs INDEXED BY jobs_inputs WHERE ` + jobInputs + `=+manifests.id)
	AND NOT EXISTS (SELECT 1 FROM jobs INDEXED BY jobs_environment WHERE ` + jobEnvironment + `=+manifests.id)`

const jobInputs = "json_extract(data, '$.inputs')"

// storedJob is a job as stored, with only the inputs it does not share. The
// environment's files are the ID of their row in manifests, or the files
// themselves in a row from an earlier release. A release that knows only the
// latter can't read the former, and must not: it would run the job without them.
type storedJob struct {
	Job
	Spec storedSpec `json:"spec"`
}

type storedSpec struct {
	contract.Spec
	Environment storedEnvironment `json:"environment,omitempty"`
}

type storedEnvironment struct {
	environmentFields
	Files json.RawMessage `json:"files,omitempty"`
}

// Preserve the fields without inheriting the submission JSON decoder. The
// stored files field can hold a manifest ID instead of inline files.
type environmentFields contract.Environment

func storedRow(j *Job) storedJob {
	row := storedJob{Job: *j, Spec: storedSpec{Spec: j.Spec}}
	// A queue that drops needs.translate during rollback still sees a
	// route that compiles but that no worker offers.
	if j.Spec.Needs.Translate == "cuda" {
		rewriteTranslationPlatform(&row.Spec.Spec, "metal", contract.FormCUDAOnMetal)
	}
	if j.Inputs != "" {
		row.Spec.Files = j.OwnInputs
	}
	row.Spec.Environment.environmentFields = environmentFields(row.Spec.Spec.Environment)
	if j.EnvironmentID != "" {
		row.Spec.Environment.Files = json.RawMessage(`"` + j.EnvironmentID + `"`)
	}
	return row
}

// decodeRow reads a stored job without what it shares.
func decodeRow(data []byte) (*Job, json.RawMessage, error) {
	var row storedJob
	err := json.Unmarshal(data, &row)
	j := row.Job
	j.Spec = row.Spec.Spec
	j.Spec.Environment = contract.Environment(row.Spec.Environment.environmentFields)
	if required := j.Spec.Needs.Platform.Required; len(required) == 1 && required[0] == contract.FormCUDAOnMetal {
		rewriteTranslationPlatform(&j.Spec, contract.FormCUDAOnMetal, "metal")
		j.Spec.Needs.Translate = "cuda"
	}
	return &j, row.Spec.Environment.Files, err
}

// The old compiler intersects all three selectors. Keep the other entries
// and their order so reopening on a new queue restores the authored spec.
func rewriteTranslationPlatform(s *contract.Spec, from, to string) {
	s.Needs.Platform.Required = []string{to}
	s.Targets = slices.Clone(s.Targets)
	for i := range s.Targets {
		if s.Targets[i].Platform == from {
			s.Targets[i].Platform = to
		}
	}
	s.Environment.Platforms = slices.Clone(s.Environment.Platforms)
	for i, platform := range s.Environment.Platforms {
		if platform == from {
			s.Environment.Platforms[i] = to
		}
	}
}

// DecodeSummary reads a stored job without its input and environment files,
// which are most of it.
func DecodeSummary(data []byte) (*Job, error) {
	j, _, err := decodeRow(data)
	j.Spec.Files = nil
	return j, err
}

// DecodeJob reads a stored job, with the inputs and environment files it shares.
func (t *Tx) DecodeJob(data []byte) (*Job, error) {
	j, files, err := decodeRow(data)
	if err != nil {
		return j, err
	}
	if len(files) > 0 && files[0] != '"' {
		err = json.Unmarshal(files, &j.Spec.Environment.Files)
	} else if len(files) > 0 {
		if err = json.Unmarshal(files, &j.EnvironmentID); err == nil {
			j.Spec.Environment.Files, err = t.environment(j.EnvironmentID)
		}
	}
	if err != nil {
		return j, err
	}
	if !j.State.Terminal() && len(j.Refusals) == 0 {
		old, err := readOldRefusals(data)
		if err != nil {
			return j, err
		}
		j.Refusals = old.ofJob()
	}
	if j.Inputs == "" {
		return j, nil
	}
	common, err := t.inputs(j.Inputs)
	if err != nil {
		return nil, err
	}
	j.TakeInputs(SharedInputs{ID: j.Inputs, Files: common}, j.Spec.Files)
	return j, nil
}

// TakeInputs gives a job the shared files and those only it has, which win
// when both hold a name.
func (j *Job) TakeInputs(s SharedInputs, own contract.FileManifest) {
	j.Inputs, j.Common, j.OwnInputs, j.Spec.Files = s.ID, s.Files, own, s.Files.Files
	if len(own) > 0 {
		j.Spec.Files = maps.Clone(s.Files.Files)
		maps.Copy(j.Spec.Files, own)
	}
}

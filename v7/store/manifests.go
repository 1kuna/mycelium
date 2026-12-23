package store

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"maps"

	"mycelium/v7/contract"
)

// SharedInputs is the input manifest that a fan-out and its pieces have in
// common: one row and one map, however many jobs name it. The ID is the
// digest of the stored bytes, so a row always proves itself.
type SharedInputs struct {
	ID    string
	Files contract.FileManifest
	data  []byte
}

func ShareInputs(files contract.FileManifest) (SharedInputs, error) {
	data, err := json.Marshal(files)
	if err != nil {
		return SharedInputs{}, err
	}
	return SharedInputs{ID: manifestID(data), Files: files, data: data}, nil
}

func manifestID(data []byte) string {
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}

func (t *Tx) PutInputs(s SharedInputs) error {
	if !t.write {
		return errReadOnly
	}
	_, err := t.tx.Exec(`INSERT INTO manifests(id, data) VALUES(?,?) ON CONFLICT(id) DO NOTHING`, s.ID, s.data)
	return err
}

// inputs reads a manifest once per transaction, so jobs loaded together
// share its map.
func (t *Tx) inputs(id string) (contract.FileManifest, error) {
	if m, ok := t.manifests[id]; ok {
		return m, nil
	}
	var data []byte
	if err := t.tx.QueryRow(`SELECT data FROM manifests WHERE id=?`, id).Scan(&data); err != nil {
		return nil, fmt.Errorf("store: input manifest %s: %w", id, err)
	}
	if manifestID(data) != id {
		return nil, fmt.Errorf("store: input manifest %s does not match its digest", id)
	}
	var m contract.FileManifest
	if err := json.Unmarshal(data, &m); err != nil {
		return nil, err
	}
	if t.manifests == nil {
		t.manifests = map[string]contract.FileManifest{}
	}
	t.manifests[id] = m
	return m, nil
}

// ExpireInputs removes a manifest once no job row names it.
func (t *Tx) ExpireInputs(id string) error {
	if !t.write {
		return errReadOnly
	}
	_, err := t.tx.Exec(`DELETE FROM manifests WHERE id=? AND NOT EXISTS (SELECT 1 FROM jobs WHERE `+jobInputs+`=?)`, id, id)
	return err
}

const jobInputs = "json_extract(data, '$.inputs')"

// jobRow is a job as stored, with only the inputs it does not share.
type jobRow struct {
	*Job
	Spec contract.Spec `json:"spec"`
}

func storedRow(j *Job) jobRow {
	row := jobRow{Job: j, Spec: j.Spec}
	if j.Inputs != "" {
		row.Spec.Files = j.OwnInputs
	}
	return row
}

func (t *Tx) decodeJob(data []byte) (*Job, error) {
	j := new(Job)
	if err := json.Unmarshal(data, j); err != nil || j.Inputs == "" {
		return j, err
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
	j.Inputs, j.CommonInputs, j.OwnInputs, j.Spec.Files = s.ID, s.Files, own, s.Files
	if len(own) > 0 {
		j.Spec.Files = maps.Clone(s.Files)
		maps.Copy(j.Spec.Files, own)
	}
}

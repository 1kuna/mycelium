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
// digest of the stored bytes.
type SharedInputs struct {
	ID    string
	Files *contract.SharedFiles
	data  []byte
}

func ShareInputs(files contract.FileManifest) (SharedInputs, error) {
	data, err := json.Marshal(files)
	if err != nil {
		return SharedInputs{}, err
	}
	sum := sha256.Sum256(data)
	return SharedInputs{ID: hex.EncodeToString(sum[:]), Files: &contract.SharedFiles{Files: files}, data: data}, nil
}

// manifests is not one of the keyed tables: its ID is the digest of its data.
// Its rows carry the same checksum.
const manifests = "manifests"

func (t *Tx) PutInputs(s SharedInputs) error {
	if !t.write {
		return errReadOnly
	}
	_, err := t.tx.Exec(`INSERT INTO `+manifests+`(id, data) VALUES(?,?) ON CONFLICT(id) DO NOTHING`, s.ID, s.data)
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

// ExpireInputs removes a manifest once no job row names it.
func (t *Tx) ExpireInputs(id string) error {
	if !t.write {
		return errReadOnly
	}
	_, err := t.tx.Exec(`DELETE FROM `+manifests+` WHERE id=? AND NOT EXISTS (SELECT 1 FROM jobs WHERE `+jobInputs+`=?)`, id, id)
	return err
}

const jobInputs = "json_extract(data, '$.inputs')"

// storedRow is a job as stored, with only the inputs it does not share.
func storedRow(j *Job) *Job {
	if j.Inputs == "" {
		return j
	}
	row := *j
	row.Spec.Files = j.OwnInputs
	return &row
}

// DecodeJob reads a stored job, with the inputs it shares.
func (t *Tx) DecodeJob(data []byte) (*Job, error) {
	j := new(Job)
	if err := json.Unmarshal(data, j); err != nil {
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

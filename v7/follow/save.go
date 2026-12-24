//go:build !windows

package follow

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"time"

	"mycelium/v7/contract"
)

// A whole job is saved in the layout every resumable job uses (docs/files.md),
// so the worker sends, checks and restores it like any other save.

type marker struct {
	Protocol string `json:"protocol"`
	Myce     struct {
		Generation  int64                 `json:"generation"`
		SaveSeconds float64               `json:"save_seconds"`
		Files       contract.FileManifest `json:"files"`
	} `json:"myce_checkpoint"`
}

// savedProgram is the whole job saved in dir, as the files it is made of in
// their order. There are none without a save.
func savedProgram(dir string) (parts []string, generation int64, err error) {
	files, generation, err := savedFiles(dir)
	for i := range len(files) {
		parts = append(parts, filepath.Join(dir, contract.ProgramPart(generation, i)))
	}
	return parts, generation, err
}

func savedFiles(dir string) (contract.FileManifest, int64, error) {
	b, err := os.ReadFile(filepath.Join(dir, contract.CheckpointMarker))
	if errors.Is(err, os.ErrNotExist) {
		return nil, 0, nil
	}
	var m marker
	if err == nil {
		err = json.Unmarshal(b, &m)
	}
	if n := m.Myce.Generation; err != nil || !contract.ProgramCheckpoint(n, m.Myce.Files) {
		return nil, n, err
	}
	return m.Myce.Files, m.Myce.Generation, nil
}

// mostParts bounds a save, as each part is a file of its own to fetch.
const mostParts = 16

// keep makes disk the newest save. If only says what changed since the last
// one, that is all it writes, and the parts of the last one stay part of it
// for as long as they aren't larger than the whole would be.
func keep(dir string, disk *os.File, about saved, free, only []span, asked time.Time) error {
	old, n, err := savedFiles(dir)
	if err != nil {
		return err
	}
	files := contract.FileManifest{}
	at := filepath.Join(dir, filepath.Dir(contract.ProgramPart(n+1, 0)))
	if err := errors.Join(os.RemoveAll(at), os.MkdirAll(at, 0o700)); err != nil {
		return err
	}
	var more int64
	for i := 1; i < len(old); i++ {
		more += old[contract.ProgramPart(n, i)].SizeBytes
	}
	if only == nil || len(old) == 0 || len(old) == mostParts || more > old[contract.ProgramPart(n, 0)].SizeBytes {
		old, only = nil, nil
	}
	for i := range len(old) {
		was, is := contract.ProgramPart(n, i), contract.ProgramPart(n+1, i)
		if err := os.Link(filepath.Join(dir, was), filepath.Join(dir, is)); err != nil {
			return err
		}
		files[is] = old[was]
	}
	name := contract.ProgramPart(n+1, len(old))
	f, err := os.OpenFile(filepath.Join(dir, name), os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o600)
	if err != nil {
		return err
	}
	defer f.Close()
	h := sha256.New()
	if err := pack(disk, about, free, only, io.MultiWriter(f, h)); err != nil {
		return err
	}
	st, err := f.Stat()
	if err := errors.Join(err, f.Close()); err != nil {
		return err
	}
	files[name] = contract.FileRef{SHA256: hex.EncodeToString(h.Sum(nil)), SizeBytes: st.Size()}
	m := marker{Protocol: contract.CheckpointProtocolFiles}
	m.Myce.Generation, m.Myce.SaveSeconds, m.Myce.Files = n+1, time.Since(asked).Seconds(), files
	b, err := json.Marshal(m)
	if err != nil {
		return err
	}
	tmp := filepath.Join(dir, contract.CheckpointMarker+".tmp")
	return errors.Join(os.WriteFile(tmp, b, 0o600), os.Rename(tmp, filepath.Join(dir, contract.CheckpointMarker)))
}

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
	Myce     save   `json:"myce_checkpoint"`
}

type save struct {
	Generation  int64                 `json:"generation"`
	SaveSeconds float64               `json:"save_seconds"`
	Shown       int64                 `json:"shown,omitempty"`
	Needs       []string              `json:"needs,omitempty"`
	Files       contract.FileManifest `json:"files"`
}

// savedProgram is the whole job saved in dir, as the files it is made of in
// their order. There are none without a save.
func savedProgram(dir string) (parts []string, generation int64, err error) {
	m, err := savedFiles(dir)
	generation = m.Generation
	for i := range contract.ProgramParts(generation, m.Files) {
		parts = append(parts, filepath.Join(dir, contract.ProgramPart(generation, i)))
	}
	return parts, generation, err
}

func savedFiles(dir string) (save, error) {
	b, err := os.ReadFile(filepath.Join(dir, contract.CheckpointMarker))
	if errors.Is(err, os.ErrNotExist) {
		return save{}, nil
	}
	var m marker
	if err == nil {
		err = json.Unmarshal(b, &m)
	}
	if n := m.Myce.Generation; err != nil || !contract.ProgramCheckpoint(n, m.Myce.Files) {
		return save{Generation: n}, err
	}
	return m.Myce, nil
}

// mostParts bounds a save, as each part is a file of its own to fetch.
const mostParts = 16

// keep makes disk the newest save. If only says what changed since the last
// one, that is all it writes, and the parts of the last one stay part of it
// for as long as they aren't larger than the whole would be. printed goes with
// it, unless there is nothing.
func keep(dir string, disk *os.File, about saved, free, only []span, printed func(io.Writer) error, asked time.Time) (err error) {
	last, err := savedFiles(dir)
	if err != nil {
		return err
	}
	old, n, parts := last.Files, last.Generation, contract.ProgramParts(last.Generation, last.Files)
	files := contract.FileManifest{}
	at := filepath.Join(dir, filepath.Dir(contract.ProgramPart(n+1, 0)))
	if err := os.RemoveAll(at); err != nil {
		return err
	}
	if err := os.MkdirAll(at, 0o700); err != nil {
		return err
	}
	defer func() {
		if err != nil {
			err = errors.Join(err, os.RemoveAll(at))
		}
	}()
	var more int64
	for i := 1; i < parts; i++ {
		more += old[contract.ProgramPart(n, i)].SizeBytes
	}
	if only == nil || parts == 0 || parts == mostParts || more > old[contract.ProgramPart(n, 0)].SizeBytes {
		parts, only = 0, nil
	}
	for i := range parts {
		was, is := contract.ProgramPart(n, i), contract.ProgramPart(n+1, i)
		if err := os.Link(filepath.Join(dir, was), filepath.Join(dir, is)); err != nil {
			return err
		}
		files[is] = old[was]
	}
	write := func(name string, content func(io.Writer) error) error {
		f, err := os.OpenFile(filepath.Join(dir, name), os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o600)
		if err != nil {
			return err
		}
		defer f.Close()
		h := sha256.New()
		if err := content(io.MultiWriter(f, h)); err != nil {
			return err
		}
		st, err := f.Stat()
		if err := errors.Join(err, f.Close()); err != nil {
			return err
		}
		files[name] = contract.FileRef{SHA256: hex.EncodeToString(h.Sum(nil)), SizeBytes: st.Size()}
		return nil
	}
	if err := write(contract.ProgramPart(n+1, parts), func(w io.Writer) error { return pack(disk, about, free, only, w) }); err != nil {
		return err
	}
	if printed != nil {
		if err := write(contract.ProgramOutput(n+1), printed); err != nil {
			return err
		}
	}
	m := marker{Protocol: contract.CheckpointProtocolFiles}
	m.Myce.Generation, m.Myce.SaveSeconds, m.Myce.Files = n+1, time.Since(asked).Seconds(), files
	m.Myce.Needs = about.Needs
	b, err := json.Marshal(m)
	if err != nil {
		return err
	}
	tmp := filepath.Join(dir, contract.CheckpointMarker+".tmp")
	defer os.Remove(tmp)
	if err := os.WriteFile(tmp, b, 0o600); err != nil {
		return err
	}
	return os.Rename(tmp, filepath.Join(dir, contract.CheckpointMarker))
}

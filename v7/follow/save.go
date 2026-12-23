//go:build !windows

package follow

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"syscall"
	"time"

	"mycelium/v7/contract"
)

// A whole job is saved in the layout every resumable job uses (docs/files.md),
// so the worker sends, checks and restores it like any other save.

const freeze = syscall.Signal(30) // SIGPWR, by the guest's numbers

type marker struct {
	Protocol string `json:"protocol"`
	Myce     struct {
		Generation  int64                 `json:"generation"`
		SaveSeconds float64               `json:"save_seconds"`
		Files       contract.FileManifest `json:"files"`
	} `json:"myce_checkpoint"`
}

// savedProgram is the whole job saved in dir, "" without one.
func savedProgram(dir string) (at string, generation int64, err error) {
	b, err := os.ReadFile(filepath.Join(dir, contract.CheckpointMarker))
	if errors.Is(err, os.ErrNotExist) {
		return "", 0, nil
	}
	var m marker
	if err == nil {
		err = json.Unmarshal(b, &m)
	}
	if n := m.Myce.Generation; err != nil || !contract.ProgramCheckpoint(n, m.Myce.Files) {
		return "", n, err
	}
	return filepath.Join(dir, fmt.Sprintf("%s%d", contract.CheckpointGenerationDir, m.Myce.Generation), contract.CheckpointProgramFile), m.Myce.Generation, nil
}

func keep(dir string, disk *os.File, about saved, free []span, asked time.Time) error {
	_, n, err := savedProgram(dir)
	if err != nil {
		return err
	}
	rel := fmt.Sprintf("%s%d/%s", contract.CheckpointGenerationDir, n+1, contract.CheckpointProgramFile)
	at := filepath.Join(dir, rel)
	if err := os.MkdirAll(filepath.Dir(at), 0o700); err != nil {
		return err
	}
	f, err := os.OpenFile(at, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o600)
	if err != nil {
		return err
	}
	defer f.Close()
	h := sha256.New()
	if err := pack(disk, about, free, io.MultiWriter(f, h)); err != nil {
		return err
	}
	st, err := f.Stat()
	if err := errors.Join(err, f.Close()); err != nil {
		return err
	}
	m := marker{Protocol: contract.CheckpointProtocolFiles}
	m.Myce.Generation, m.Myce.SaveSeconds = n+1, time.Since(asked).Seconds()
	m.Myce.Files = contract.FileManifest{rel: {SHA256: hex.EncodeToString(h.Sum(nil)), SizeBytes: st.Size()}}
	b, err := json.Marshal(m)
	if err != nil {
		return err
	}
	tmp := filepath.Join(dir, contract.CheckpointMarker+".tmp")
	return errors.Join(os.WriteFile(tmp, b, 0o600), os.Rename(tmp, filepath.Join(dir, contract.CheckpointMarker)))
}

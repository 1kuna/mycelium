package worker

import (
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"

	"mycelium/v7/contract"
)

// The worker's half of the checkpoint folder (spec §3.5): read the newest
// local generation for the check-in report. Restoring and publishing belong
// to the Publisher.

// markerLimit is the helper's own bound on generation.json.
const markerLimit = 1 << 20

type marker struct {
	Protocol string `json:"protocol"`
	Myce     struct {
		Generation int64                 `json:"generation"`
		Files      contract.FileManifest `json:"files"`
	} `json:"myce_checkpoint"`
}

// restore asks the sweep for room for the newest accepted generation, then
// has the publisher place it in MYCE_CHECKPOINT_DIR before launch. It
// returns the bytes the generation holds.
func (w *worker) restore(a *attempt) (uint64, error) {
	cp := a.launch.Resume
	if cp == nil {
		return 0, a.pub.Restore(a.launchCtx, a.dirs.Checkpoint, a.launch)
	}
	var total uint64
	for _, ref := range cp.Files {
		total += uint64(max(ref.SizeBytes, 0))
	}
	if err := w.cfg.Sweeper.Need(a.launchCtx, a.dirs.Checkpoint, total); err != nil {
		return 0, err
	}
	return total, a.pub.Restore(a.launchCtx, a.dirs.Checkpoint, a.launch)
}

// localCheckpoint is the newest complete local generation the queue hasn't
// accepted yet, or nil. The queue uses it to keep the copy with the newest
// save after a network split.
func localCheckpoint(dir string) *contract.FileCheckpoint {
	var m marker
	if readSmallJSON(filepath.Join(dir, contract.CheckpointMarker), &m) != nil ||
		m.Protocol != contract.CheckpointProtocolFiles || m.Myce.Generation <= 0 {
		return nil
	}
	var ack struct {
		Generation int64 `json:"generation"`
	}
	if readSmallJSON(filepath.Join(dir, contract.CheckpointAccepted), &ack) == nil && ack.Generation >= m.Myce.Generation {
		return nil
	}
	return &contract.FileCheckpoint{Generation: m.Myce.Generation, Files: m.Myce.Files}
}

// readProgress reads the job's progress file: {"completed": C, "total": T}.
func readProgress(path string) (float64, bool) {
	var p struct {
		Completed *float64 `json:"completed"`
		Total     *float64 `json:"total"`
	}
	if readSmallJSON(path, &p) != nil || p.Completed == nil || p.Total == nil || *p.Total <= 0 || *p.Completed < 0 {
		return 0, false
	}
	return min(*p.Completed / *p.Total, 1), true
}

// readSmallJSON reads a regular file of at most markerLimit bytes, never
// following a symlink the job may have planted.
func readSmallJSON(path string, v any) error {
	info, err := os.Lstat(path)
	if err != nil {
		return err
	}
	if !info.Mode().IsRegular() || info.Size() > markerLimit {
		return errors.New("not a small regular file")
	}
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer f.Close()
	data, err := io.ReadAll(io.LimitReader(f, markerLimit+1))
	if err != nil {
		return err
	}
	return json.Unmarshal(data, v)
}

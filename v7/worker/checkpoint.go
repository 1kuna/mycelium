package worker

import (
	"encoding/json"
	"math"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"time"

	"mycelium/v7/confine"
	"mycelium/v7/contract"
	"mycelium/v7/localfs"
	"mycelium/v7/procenv"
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
		return 0, a.pub.Restore(a.launchCtx, a.launch)
	}
	block, err := localfs.AllocationUnit(a.dirs.Checkpoint)
	if err != nil {
		return 0, err
	}
	var total, budget uint64
	for name, ref := range cp.Files {
		bytes := uint64(max(ref.SizeBytes, 0))
		total += min(bytes, math.MaxUint64-total)
		budget += min(localfs.WriteBudget(bytes, block), math.MaxUint64-budget)
		budget += min(uint64(strings.Count(name, "/"))*block, math.MaxUint64-budget)
	}
	reservation, err := w.cfg.Sweeper.Reserve(a.launchCtx, a.dirs.Checkpoint, budget)
	if err != nil {
		return 0, err
	}
	defer reservation.Release()
	return total, a.pub.Restore(a.launchCtx, a.launch)
}

// localCheckpoint is the newest complete local generation the queue hasn't
// accepted yet, or nil. The queue uses it to keep the copy with the newest
// save after a network split.
func localCheckpoint(dir string) *contract.FileCheckpoint {
	var m marker
	if readSmallJSON(dir, contract.CheckpointMarker, &m) != nil ||
		m.Protocol != contract.CheckpointProtocolFiles || m.Myce.Generation <= 0 {
		return nil
	}
	var ack struct {
		Generation int64 `json:"generation"`
	}
	if readSmallJSON(dir, contract.CheckpointAccepted, &ack) == nil && ack.Generation >= m.Myce.Generation {
		return nil
	}
	return &contract.FileCheckpoint{Generation: m.Myce.Generation, Files: m.Myce.Files}
}

// progressUnit is r6.77's rule for a progress file's unit.
var progressUnit = regexp.MustCompile(`^[a-z0-9][a-z0-9._-]{0,63}$`)

// readProgress reads the job's progress file (MYCE_PROGRESS_FILE), r6.77's
// shape: {"completed": C, "total": T, "unit": U} with optional stage_index,
// stage_count and total_work_known. Its time is the file's modification
// time, never one the job wrote. A missing or invalid file reads as nil.
func readProgress(d contract.AttemptDirs, now time.Time) *contract.ProgressReport {
	var p struct {
		Completed      *float64 `json:"completed"`
		Total          *float64 `json:"total"`
		Unit           string   `json:"unit"`
		StageIndex     *int     `json:"stage_index"`
		StageCount     *int     `json:"stage_count"`
		TotalWorkKnown bool     `json:"total_work_known"`
	}
	if readSmallJSON(filepath.Dir(procenv.ProgressFile(d)), procenv.ProgressName, &p) != nil {
		return nil
	}
	info, err := os.Lstat(procenv.ProgressFile(d))
	if err != nil || !info.Mode().IsRegular() {
		return nil
	}
	count := func(v *float64) bool { return v != nil && *v >= 0 && !math.IsInf(*v, 0) && !math.IsNaN(*v) }
	if !count(p.Completed) || !count(p.Total) || *p.Completed > *p.Total || !progressUnit.MatchString(p.Unit) ||
		(p.StageIndex != nil && *p.StageIndex <= 0) ||
		(p.StageCount != nil && (*p.StageCount <= 0 || p.StageIndex == nil || *p.StageIndex > *p.StageCount)) {
		return nil
	}
	return &contract.ProgressReport{Completed: *p.Completed, Total: *p.Total, Unit: p.Unit, StageIndex: p.StageIndex,
		StageCount: p.StageCount, TotalWorkKnown: p.TotalWorkKnown, UpdatedAt: info.ModTime().UTC(),
		AgeSeconds: max(0, now.Sub(info.ModTime()).Seconds())}
}

// readSmallJSON reads the regular file rel beneath dir, at most
// markerLimit bytes, through confine: never a symlink the job planted.
func readSmallJSON(dir, rel string, v any) error {
	data, err := confine.ReadFile(dir, rel, markerLimit)
	if err != nil {
		return err
	}
	return json.Unmarshal(data, v)
}

package worker

import (
	"cmp"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"math"
	"os"
	"path/filepath"
	"regexp"
	"runtime"
	"strings"
	"sync"
	"time"

	"mycelium/v7/confine"
	"mycelium/v7/contract"
	"mycelium/v7/files"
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
	var total uint64
	for _, ref := range cp.Files {
		total += uint64(max(ref.SizeBytes, 0))
	}
	budget, err := files.RestoreDiskBytes(a.dirs.Checkpoint, a.launch)
	if err != nil {
		return 0, err
	}
	hold, err := w.cfg.Sweeper.Need(a.launchCtx, a.dirs.Checkpoint, budget)
	if err != nil {
		return 0, err
	}
	defer hold.Release()
	ctx := a.launchCtx
	if a.launch.Logs != "none" && a.spool != nil {
		ctx = files.WithFileStoreWait(ctx, sync.OnceFunc(func() {
			fmt.Fprintln(ours{a.spool}, "Waiting for the queue's file store to restore the checkpoint.")
		}))
	}
	return total, a.pub.Restore(ctx, a.launch)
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

// The published marker identifies the next generation. Take only regular
// file sizes from that generation and the helper's byte count during hashing.
func readSaveProgress(dir string, exited <-chan struct{}) (contract.SaveProgress, error) {
	var saved marker
	if err := readSmallJSON(dir, contract.CheckpointMarker, &saved); err != nil && !errors.Is(err, os.ErrNotExist) {
		return contract.SaveProgress{}, err
	}
	p := contract.SaveProgress{Generation: saved.Myce.Generation}
	root, err := os.OpenRoot(dir)
	if err != nil {
		return p, err
	}
	defer root.Close()
	var scan struct {
		Generation int64  `json:"generation"`
		Hashed     uint64 `json:"hashed"`
		Written    uint64 `json:"written"` // by a job in a guest, where the save still is
	}
	if readSmallJSON(dir, ".myce-checkpoint-progress.json", &scan) == nil && scan.Generation == p.Generation+1 {
		p.Written = scan.Written
	}
	generation := fmt.Sprintf("generation-%d", p.Generation+1)
	info, err := root.Lstat(generation)
	if errors.Is(err, os.ErrNotExist) || err == nil && !info.IsDir() {
		p.Hashed = min(scan.Hashed, p.Written)
		return p, nil
	}
	if err != nil {
		return p, err
	}
	err = fs.WalkDir(root.FS(), generation, func(name string, entry fs.DirEntry, err error) error {
		select {
		case <-exited:
			return fs.SkipAll
		default:
		}
		if err != nil {
			if name == generation && errors.Is(err, os.ErrNotExist) {
				return fs.SkipAll
			}
			return err
		}
		if !entry.Type().IsRegular() {
			return nil
		}
		info, err := entry.Info()
		if errors.Is(err, os.ErrNotExist) {
			// The payload can rename an intermediate file during the scan.
			return nil
		}
		if err != nil {
			return err
		}
		p.Written += uint64(info.Size())
		return nil
	})
	if scan.Generation == p.Generation+1 {
		p.Hashed = min(scan.Hashed, p.Written)
	}
	// A simultaneous marker publication is advancement. Keep a distinct
	// sample for the new generation's writes.
	var published marker
	if readSmallJSON(dir, contract.CheckpointMarker, &published) == nil && published.Myce.Generation > p.Generation {
		return contract.SaveProgress{Generation: published.Myce.Generation}, nil
	}
	return p, err
}

// saveRefused reads a program's word that it can't be saved here, and why.
func saveRefused(dir string) (string, bool) {
	b, err := confine.ReadFile(dir, contract.CheckpointRefused, 4<<10)
	if err != nil {
		return "", false
	}
	return cmp.Or(strings.TrimSpace(strings.ToValidUTF8(string(b), "")), "it can't be saved"), true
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
	path := procenv.ProgressFile(d)
	if readSmallJSON(filepath.Dir(path), procenv.ProgressName, &p) != nil {
		if runtime.GOOS != "darwin" {
			return nil
		}
		path = filepath.Join(d.Tmp, procenv.ProgressName)
		if readSmallJSON(d.Tmp, procenv.ProgressName, &p) != nil {
			return nil
		}
	}
	info, err := os.Lstat(path)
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

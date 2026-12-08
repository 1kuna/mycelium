package worker

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"strings"

	"mycelium/v7/contract"
)

// The worker's half of the checkpoint folder (spec §3.5): restore the newest
// accepted generation before launch, and read the newest local one for the
// check-in report. Publishing belongs to the Publisher.

// markerLimit is the helper's own bound on generation.json.
const markerLimit = 1 << 20

type marker struct {
	Protocol string     `json:"protocol"`
	Myce     markerBody `json:"myce_checkpoint"`
}

type markerBody struct {
	Generation  int64                 `json:"generation"`
	SaveSeconds float64               `json:"save_seconds"`
	Files       contract.FileManifest `json:"files"`
}

type acceptedMarker struct {
	Protocol   string           `json:"protocol"`
	Generation int64            `json:"generation"`
	Marker     contract.FileRef `json:"marker"`
}

// errFloorMissing: the accepted generation isn't in the store any more.
var errFloorMissing = errors.New("accepted checkpoint generation unavailable")

func restoreCause(err error) *contract.Cause {
	if errors.Is(err, errFloorMissing) {
		return &contract.Cause{Operation: "checkpoint", Class: "job", Code: "checkpoint_floor_missing"}
	}
	return &contract.Cause{Operation: "staging", Class: "host", Code: "staging_failed"}
}

// restore puts the newest accepted generation in MYCE_CHECKPOINT_DIR, then
// writes its marker and the acceptance record last, so the helper sees a
// complete, already-accepted generation and never waits on it.
func (w *worker) restore(a *attempt) (uint64, error) {
	cp := a.launch.Resume
	prefix := contract.CheckpointGenerationDir + strconv.FormatInt(cp.Generation, 10) + "/"
	var total uint64
	for name, ref := range cp.Files {
		if !strings.HasPrefix(name, prefix) || !filepath.IsLocal(name) || ref.SizeBytes < 0 {
			return 0, fmt.Errorf("%w: entry %q outside generation %d", errFloorMissing, name, cp.Generation)
		}
		total += uint64(ref.SizeBytes)
	}
	if v := w.volumeOf(a.dirs.Checkpoint); v != "" {
		if err := w.cfg.Sweeper.Need(a.launchCtx, v, total); err != nil {
			return 0, err
		}
	}
	for name, ref := range cp.Files {
		dest := filepath.Join(a.dirs.Checkpoint, filepath.FromSlash(name))
		if err := os.MkdirAll(filepath.Dir(dest), 0o700); err != nil {
			return 0, err
		}
		if err := w.cfg.Transfer.Get(a.launchCtx, ref, dest); err != nil {
			if gone(err) {
				return 0, fmt.Errorf("%w: %v", errFloorMissing, err)
			}
			return 0, err
		}
	}
	m := marker{Protocol: contract.CheckpointProtocolFiles,
		Myce: markerBody{Generation: cp.Generation, SaveSeconds: a.launch.SaveTime.Seconds(), Files: cp.Files}}
	data, err := json.Marshal(m)
	if err != nil {
		return 0, err
	}
	sum := sha256.Sum256(data)
	ack, err := json.Marshal(acceptedMarker{Protocol: m.Protocol, Generation: cp.Generation,
		Marker: contract.FileRef{SHA256: hex.EncodeToString(sum[:]), SizeBytes: int64(len(data))}})
	if err != nil {
		return 0, err
	}
	if err := writeAtomic(filepath.Join(a.dirs.Checkpoint, contract.CheckpointMarker), data); err != nil {
		return 0, err
	}
	return total, writeAtomic(filepath.Join(a.dirs.Checkpoint, contract.CheckpointAccepted), ack)
}

// gone reports a store answer that the bytes no longer exist.
func gone(err error) bool {
	var api *contract.APIError
	return errors.As(err, &api) && (api.Status == 404 || api.Status == 410)
}

// volumeOf names the sampled disk volume holding path, by its longest root.
func (w *worker) volumeOf(path string) string {
	w.mu.Lock()
	defer w.mu.Unlock()
	best, bestLen := "", -1
	for _, v := range w.sample.Disk {
		for _, root := range v.Roots {
			if rel, err := filepath.Rel(root, path); err == nil && filepath.IsLocal(rel) && len(root) > bestLen {
				best, bestLen = v.ID, len(root)
			}
		}
	}
	return best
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
	var ack acceptedMarker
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

package worker

import (
	"context"
	"errors"
	"io"
	"log"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"

	"mycelium/v7/contract"
	"mycelium/v7/localfs"
)

const keptReportSuffix = ".reports"

func keptReportDirs(stateRoot string) []string {
	parent := filepath.Join(stateRoot, "preserved")
	entries, _ := os.ReadDir(parent)
	var dirs []string
	for _, entry := range entries {
		if name, ok := strings.CutSuffix(entry.Name(), keptReportSuffix); ok && entry.IsDir() && launchCopyAttemptName(name) {
			dirs = append(dirs, filepath.Join(parent, entry.Name()))
		}
	}
	return dirs
}

func (w *worker) keptReportDir(ref contract.AttemptRef) string {
	name, _ := attemptName(ref)
	return filepath.Join(w.cfg.Node.StateRoot, "preserved", name+keptReportSuffix)
}

func (w *worker) keptReportsForbidden() bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.noRetainedData
}

// saveKeptReport copies only the confined report. Recovery is best effort:
// failure to write the copy must never block reporting the original exit.
func (w *worker) saveKeptReport(a *attempt, name string, source *os.File) string {
	if a.rec.PrivateData || a.launch.NoRetainedData || w.keptReportsForbidden() {
		return ""
	}
	dir := w.keptReportDir(a.ref)
	dest := filepath.Join(dir, filepath.FromSlash(name))
	err := w.copyKeptReport(a.ctx, dest, source)
	if w.keptReportsForbidden() {
		_ = os.RemoveAll(dir)
		return ""
	}
	if err != nil {
		log.Printf("worker: %v: local failure report %q: %v", a.ref, name, err)
		return "; the worker could not save a local copy"
	}
	return "; the worker kept a local copy for recovery"
}

func (w *worker) copyKeptReport(ctx context.Context, dest string, source *os.File) error {
	info, err := source.Stat()
	if err != nil {
		return err
	}
	size := info.Size()
	hold, err := w.cfg.Sweeper.Need(ctx, dest, uint64(size))
	if err != nil {
		return err
	}
	defer hold.Release()
	dir := filepath.Dir(dest)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return err
	}
	tmp, err := os.CreateTemp(dir, ".report-*")
	if err != nil {
		return err
	}
	defer os.Remove(tmp.Name())
	_, err = io.CopyN(tmp, io.NewSectionReader(source, 0, size), size)
	if err == nil {
		err = tmp.Sync()
	}
	if err = errors.Join(err, tmp.Close()); err != nil {
		return err
	}
	return localfs.RenameDurable(tmp.Name(), dest)
}

func (w *worker) clearKeptReport(ref contract.AttemptRef, name string) {
	dir := w.keptReportDir(ref)
	path := filepath.Join(dir, filepath.FromSlash(name))
	_ = os.Remove(path)
	for parent := filepath.Dir(path); ; parent = filepath.Dir(parent) {
		if err := os.Remove(parent); err != nil || parent == dir {
			return
		}
	}
}

func (w *worker) reclaimKeptReports(ctx context.Context) {
	jobs, _ := w.cfg.API.(interface {
		Job(context.Context, string, string) (contract.Job, error)
	})
	for _, dir := range keptReportDirs(w.cfg.Node.StateRoot) {
		name := strings.TrimSuffix(filepath.Base(dir), keptReportSuffix)
		i := strings.LastIndexByte(name, '-')
		n, _ := strconv.Atoi(name[i+1:]) // validated by keptReportDirs
		ref := contract.AttemptRef{Job: name[:i], Attempt: n}
		w.mu.Lock()
		active, private := w.attempts[ref] != nil, w.noRetainedData
		w.mu.Unlock()
		if !private {
			if active || jobs == nil {
				continue
			}
			job, err := jobs.Job(ctx, ref.Job, "status")
			var api *contract.APIError
			expired := errors.As(err, &api) && api.Status == http.StatusNotFound && api.Code == contract.CodeJobUnknown
			if !expired && (err != nil || job.ID != ref.Job || job.Spec.WorkerData != contract.WorkerDataEphemeral) && !w.keptReportsForbidden() {
				continue
			}
		}
		if err := os.RemoveAll(dir); err != nil {
			log.Printf("worker: %v: clear local failure reports: %v", ref, err)
		}
	}
}

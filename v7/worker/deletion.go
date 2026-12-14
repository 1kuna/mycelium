package worker

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"log"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/env"
)

func (w *worker) preserveAttempt(root, reason string) error {
	dir := filepath.Join(w.cfg.Node.StateRoot, "preserved")
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return err
	}
	path := filepath.Join(dir, filepath.Base(root)+".json")
	if _, err := os.Stat(path); err == nil {
		return nil
	}
	data, err := json.Marshal(struct {
		Path   string    `json:"path"`
		Reason string    `json:"reason"`
		At     time.Time `json:"at"`
	}{root, reason, w.clock.Now().UTC()})
	if err != nil {
		return err
	}
	log.Printf("worker: preserved %s: %s", root, reason)
	return writeAtomic(path, data)
}

// reclaimPreserved removes a kept attempt folder once its job is no longer
// live at the queue: the job ended, or its record expired. A folder is kept
// only while the queue might still settle that attempt's exit or result;
// nothing reads it after that.
func (w *worker) reclaimPreserved(ctx context.Context) {
	jobs, ok := w.cfg.API.(interface {
		Job(context.Context, string, string) (contract.Job, error)
	})
	if !ok {
		return
	}
	dir := filepath.Join(w.cfg.Node.StateRoot, "preserved")
	entries, _ := os.ReadDir(dir)
	for _, e := range entries {
		receipt := filepath.Join(dir, e.Name())
		var kept struct {
			Path string `json:"path"`
		}
		data, err := os.ReadFile(receipt)
		if err != nil || json.Unmarshal(data, &kept) != nil {
			continue
		}
		name := filepath.Base(kept.Path)
		i := strings.LastIndex(name, "-")
		if i <= 0 || name+".json" != e.Name() || kept.Path != filepath.Join(attemptsDir(w.cfg.Node.StateRoot), name) {
			continue
		}
		w.mu.Lock()
		held := false
		for _, a := range w.attempts {
			held = held || a.dirs.Root == kept.Path
		}
		w.mu.Unlock()
		if held {
			continue
		}
		job, err := jobs.Job(ctx, name[:i], "status")
		var api *contract.APIError
		expired := errors.As(err, &api) && api.Status == http.StatusNotFound
		if err != nil && !expired || err == nil && !job.State.Terminal() {
			continue
		}
		if n, perr := strconv.Atoi(name[i+1:]); err == nil && perr == nil && job.Spec.WorkerData == contract.WorkerDataEphemeral {
			// An ephemeral attempt's folder ends with a receipt like any
			// other: the queue shows it pending until one arrives.
			ref := contract.AttemptRef{Job: name[:i], Attempt: n}
			a := w.newAttempt(contract.Launch{Ref: ref}, record{Ref: ref, Session: w.session, Dirs: attemptDirs(w.cfg.Node.StateRoot, name), PrivateData: true})
			a.phase, a.cleaning, a.settled = contract.PhaseExited, true, true
			w.mu.Lock()
			w.attempts[ref] = a
			w.mu.Unlock()
			w.finishDeletion(a)
			w.mu.Lock()
			deleted := a.phase == contract.PhaseReleased
			w.mu.Unlock()
			if deleted {
				os.Remove(receipt)
			}
			continue
		}
		if err := w.removeReleasedTree(kept.Path); err != nil && !errors.Is(err, fs.ErrNotExist) {
			log.Printf("worker: reclaim preserved %s: %v", kept.Path, err)
			continue
		}
		if err := os.Remove(receipt); err == nil {
			log.Printf("worker: reclaimed preserved %s", kept.Path)
		}
	}
}

// finishDeletion keeps a crash-recoverable record with just the attempt
// identity, directories and deletion state. It replaces the data-bearing
// custody record before removing the tree. The queue's acknowledgement
// retires the remaining metadata.
func (w *worker) finishDeletion(a *attempt) {
	w.mu.Lock()
	rec := a.rec
	w.mu.Unlock()
	if rec.Deletion == nil {
		receipt := &contract.DeletionReceipt{EnvironmentView: rec.EnvironmentView}
		if rec.Launch.RetainEnvironment && !rec.Launch.Variant.UsesWheelImages() && !rec.Launch.Variant.UsesIsolatedImages() &&
			(rec.EnvironmentView == nil || rec.EnvironmentView.Method == "") {
			receipt.Retained = []string{contract.RetainedPublicEnvironment, contract.RetainedPublicDownloads}
		}
		rec = record{Ref: a.ref, Session: w.session, Dirs: a.dirs, PrivateData: true, Pin: rec.Pin,
			PublicEnvironment: rec.PublicEnvironment, RetainedImages: appendUnique(slices.Clone(rec.RetainedImages), rec.ImageViews),
			Deletion: receipt}
		if !w.retryCustody(a, func() error { return w.writeRecord(rec) }) {
			return
		}
	}
	if !rec.Deletion.Verified {
		if !w.retryCustody(a, func() error { return w.removeReleasedTree(a.dirs.Root) }) {
			return
		}
		var retained, artifacts, isolated []string
		if !w.retryCustody(a, func() error {
			retained, artifacts, isolated = nil, nil, nil
			root := filepath.Join(w.cfg.Node.CacheRoot, "environments")
			for _, key := range appendUnique(slices.Clone(rec.RetainedImages), []string{rec.PublicEnvironment}) {
				scopes, ids, err := env.PublicRetention(root, key)
				if err != nil {
					return err
				}
				retained, artifacts = appendUnique(retained, scopes), appendUnique(artifacts, ids)
				if env.IsolatedEnvironmentRetained(root, key) {
					isolated = append(isolated, key)
				}
			}
			return nil
		}) {
			return
		}
		receipt := *rec.Deletion
		receipt.Machine, receipt.At, receipt.Verified = w.cfg.Node.Host, w.clock.Now().UTC(), true
		receipt.Removed = []string{"attempt_tree", "custody_payload"}
		receipt.Retained = appendUnique(slices.Clone(receipt.Retained), retained)
		receipt.RetainedArtifacts = appendUnique(slices.Clone(receipt.RetainedArtifacts), artifacts)
		receipt.IsolatedEnvironments = isolated
		rec.Deletion = &receipt
		rec.Pin = nil
		rec.PublicEnvironment = ""
		rec.RetainedImages = nil
		if !w.retryCustody(a, func() error { return w.writeRecord(rec) }) {
			return
		}
	}
	w.mu.Lock()
	a.rec, a.phase, a.cause, a.checkpoint, a.progress = rec, contract.PhaseReleased, nil, nil, nil
	w.mu.Unlock()
	w.poke()
}

func appendUnique(dst, src []string) []string {
	for _, value := range src {
		if !slices.Contains(dst, value) {
			dst = append(dst, value)
		}
	}
	return dst
}

// A temporary local filesystem error leaves the journal in place. Try at
// the normal contact period and preserve it if this process shuts down.
func (w *worker) retryCustody(a *attempt, op func() error) bool {
	for {
		err := op()
		if err == nil {
			return true
		}
		if w.cfg.Cluster == "" {
			log.Printf("worker: %v: deletion pending: %v", a.ref, err)
		} else {
			log.Printf("worker: %v: custody update pending: %v", a.ref, err)
		}
		select {
		case <-w.ctx.Done():
			return false
		case <-w.clock.After(w.currentPeriod()):
		}
	}
}

// Only after exit and result settlement may a worker ask the platform to
// remove directories that the payload's account left inaccessible.
func (w *worker) removeReleasedTree(root string) error {
	if err := environmentViewsIdle(w.cfg.Runner, root); err != nil {
		return err
	}
	if err := w.releaseImageCopy(root); err != nil {
		return err
	}
	err := removeAttemptTree(root)
	if !errors.Is(err, fs.ErrPermission) {
		return err
	}
	runner, ok := w.cfg.Runner.(interface {
		RemoveReleasedAttempt(context.Context, string) error
	})
	if !ok {
		return err
	}
	if helperErr := runner.RemoveReleasedAttempt(w.ctx, root); helperErr != nil {
		return errors.Join(err, helperErr)
	}
	if _, err := os.Lstat(root); !errors.Is(err, fs.ErrNotExist) {
		return fmt.Errorf("attempt tree still present or unreadable after helper removal: %v", err)
	}
	return nil
}

func (w *worker) imageCopyRoot(attemptRoot string) string {
	cache := env.ProjectWheelCache(filepath.Join(w.cfg.Node.CacheRoot, "environments"))
	return filepath.Join(cache, contract.ImageCopiesDir, filepath.Base(attemptRoot))
}

const releasedCopyKey = "released-launch-copy:"

type releasedImageCopies struct{ root string }

func (w *worker) releasedImageCopies() releasedImageCopies {
	cache := env.ProjectWheelCache(filepath.Join(w.cfg.Node.CacheRoot, "environments"))
	return releasedImageCopies{filepath.Join(cache, "released-launch-copies")}
}

// Only exact release paths can move copies into this worker-owned directory.
// The rename leaves evidence for the sweep if the worker restarts
// before removing the copy, even if the queue has acknowledged the release.
func (w *worker) releaseImageCopy(attemptRoot string) error {
	if attemptRoot == "" || w.cfg.Node.CacheRoot == "" {
		return nil
	}
	name := filepath.Base(attemptRoot)
	if !launchCopyAttemptName(name) {
		return fmt.Errorf("invalid attempt name for launch copy cleanup")
	}
	copies := w.releasedImageCopies()
	source := w.imageCopyRoot(attemptRoot)
	if _, err := os.Lstat(source); err == nil {
		if err := os.MkdirAll(copies.root, 0700); err != nil {
			return err
		}
		if err := os.Rename(source, filepath.Join(copies.root, name)); err != nil {
			return err
		}
	} else if !errors.Is(err, fs.ErrNotExist) {
		return err
	}
	return copies.Remove(w.ctx, releasedCopyKey+name)
}

func launchCopyAttemptName(name string) bool {
	i := strings.LastIndexByte(name, '-')
	if i < 1 {
		return false
	}
	n, err := strconv.Atoi(name[i+1:])
	canonical, ok := attemptName(contract.AttemptRef{Job: name[:i], Attempt: n})
	return err == nil && ok && canonical == name
}

func (c releasedImageCopies) Entries() []contract.CacheEntry {
	dirs, _ := os.ReadDir(c.root)
	var entries []contract.CacheEntry
	for _, d := range dirs {
		if d.IsDir() && launchCopyAttemptName(d.Name()) {
			entries = append(entries, contract.CacheEntry{Key: releasedCopyKey + d.Name(), Volume: c.root})
		}
	}
	return entries
}

func (c releasedImageCopies) Remove(ctx context.Context, key string) error {
	name, ok := strings.CutPrefix(key, releasedCopyKey)
	if !ok || !launchCopyAttemptName(name) {
		return fmt.Errorf("invalid released launch copy key")
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	err := removeAttemptTree(filepath.Join(c.root, name))
	if errors.Is(err, fs.ErrNotExist) {
		return nil // a concurrent release or sweep already removed it
	}
	return err
}

// Try deleting with the installed permissions first. Darwin workers can
// unlink through a directory ACL even if they cannot chmod the directory.
// The fallback walks without following symlinks under the attempts folder.
func removeAttemptTree(root string) error {
	parent, err := os.OpenRoot(filepath.Dir(root))
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	defer parent.Close()
	name := filepath.Base(root)
	if removeErr := parent.RemoveAll(name); removeErr != nil {
		if err := makeDirsRemovable(parent, name); err != nil {
			return errors.Join(removeErr, err)
		}
		if err := parent.RemoveAll(name); err != nil {
			return err
		}
	}
	if _, err := parent.Lstat(name); !errors.Is(err, fs.ErrNotExist) {
		return fmt.Errorf("attempt tree still present or unreadable after removal: %v", err)
	}
	return nil
}

func makeDirsRemovable(parent *os.Root, name string) error {
	return fs.WalkDir(parent.FS(), name, func(path string, d fs.DirEntry, err error) error {
		if err != nil || !d.IsDir() {
			return err
		}
		info, err := d.Info()
		if err != nil {
			return err
		}
		if info.Mode().Perm()&0700 != 0700 {
			return parent.Chmod(path, info.Mode().Perm()|0700)
		}
		return nil
	})
}

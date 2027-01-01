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
	"mycelium/v7/localfs"
)

type preservation struct {
	Path      string    `json:"path"`
	Reason    string    `json:"reason"`
	At        time.Time `json:"at"`
	Escalated bool      `json:"escalated,omitempty"`
}

func (w *worker) preserveAttempt(root, reason string) error {
	dir := filepath.Join(w.cfg.Node.StateRoot, "preserved")
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return err
	}
	path := filepath.Join(dir, filepath.Base(root)+".json")
	if _, err := os.Stat(path); err == nil {
		return nil
	}
	data, err := json.Marshal(preservation{Path: root, Reason: reason, At: w.clock.Now().UTC()})
	if err != nil {
		return err
	}
	log.Printf("worker: preserved %s: %s", root, reason)
	if err := writeAtomic(path, data); err != nil {
		return err
	}
	select {
	case w.diskWake <- struct{}{}:
	default:
	}
	return nil
}

type preservedAttempts struct{ stateRoot string }

func (p preservedAttempts) receipts(visit func(string, contract.AttemptRef, preservation)) {
	dir := filepath.Join(p.stateRoot, "preserved")
	entries, _ := os.ReadDir(dir)
	for _, entry := range entries {
		name, ok := strings.CutSuffix(entry.Name(), ".json")
		if !ok || !launchCopyAttemptName(name) {
			continue
		}
		path := filepath.Join(dir, entry.Name())
		var kept preservation
		data, err := os.ReadFile(path)
		if err != nil || json.Unmarshal(data, &kept) != nil || kept.Path != filepath.Join(attemptsDir(p.stateRoot), name) {
			continue
		}
		i := strings.LastIndexByte(name, '-')
		n, _ := strconv.Atoi(name[i+1:]) // validated by launchCopyAttemptName
		visit(path, contract.AttemptRef{Job: name[:i], Attempt: n}, kept)
	}
}

// Preserved data counts against the lending budget. A sweep can make room
// around it, but only custody reconciliation can authorize removing it.
func (p preservedAttempts) Entries() []contract.CacheEntry {
	var entries []contract.CacheEntry
	add := func(key, dir string) {
		var bytes uint64
		_ = filepath.Walk(dir, func(_ string, info fs.FileInfo, err error) error {
			if err == nil && info.Mode().IsRegular() {
				bytes = contract.AddBytes(bytes, localfs.Allocated(info))
			}
			return nil
		})
		entries = append(entries, contract.CacheEntry{Key: key + filepath.Base(dir), Volume: p.stateRoot, Bytes: bytes, InUse: true})
	}
	p.receipts(func(_ string, _ contract.AttemptRef, kept preservation) {
		add("preserved-attempt:", kept.Path)
	})
	for _, dir := range keptReportDirs(p.stateRoot) {
		add("kept-report:", dir)
	}
	return entries
}

func (p preservedAttempts) Remove(context.Context, string) error {
	return errors.New("preserved attempt requires queue release")
}

// reclaimPreserved needs a release for this attempt, even if another copy
// of the job is still live. Retention can forget a job only after custody
// clears. An unresolved release needs operator evidence, not an age limit.
func (w *worker) reclaimPreserved(ctx context.Context) {
	w.reclaimKeptReports(ctx)
	jobs, ok := w.cfg.API.(interface {
		Job(context.Context, string, string) (contract.Job, error)
	})
	if !ok {
		return
	}
	preservedAttempts{w.cfg.Node.StateRoot}.receipts(func(receipt string, ref contract.AttemptRef, kept preservation) {
		w.mu.Lock()
		held := w.attempts[ref] != nil || w.reclaiming[ref]
		w.mu.Unlock()
		if held {
			return
		}
		job, err := jobs.Job(ctx, ref.Job, "status")
		var api *contract.APIError
		expired := errors.As(err, &api) && api.Status == http.StatusNotFound && api.Code == contract.CodeJobUnknown
		if !expired && (err != nil || job.ID != ref.Job) {
			return
		}
		if !expired && job.ReleasedAttempts[ref.Attempt] != w.cfg.Node.Host {
			if !kept.Escalated && (job.Attempt > ref.Attempt || job.State.Terminal()) {
				kept.Escalated = true
				data, err := json.Marshal(kept)
				if err == nil {
					err = writeAtomic(receipt, data)
				}
				if err != nil {
					log.Printf("worker: %v: record custody escalation: %v", ref, err)
				} else {
					log.Printf("worker: %v: retained attempt needs operator reconciliation: %s; queue has no exact settlement and release for this machine", ref, kept.Reason)
				}
			}
			return
		}
		// The read can overlap the arrival of a directive. Check local
		// custody again and keep the attempt fenced throughout deletion.
		w.mu.Lock()
		if w.attempts[ref] != nil || w.reclaiming[ref] {
			w.mu.Unlock()
			return
		}
		w.reclaiming[ref] = true
		releaseFence := func() {
			w.mu.Lock()
			delete(w.reclaiming, ref)
			w.mu.Unlock()
		}
		if job.Spec.WorkerData == contract.WorkerDataEphemeral {
			// An ephemeral attempt's folder ends with a receipt like any
			// other: the queue shows it pending until one arrives.
			a := w.newAttempt(contract.Launch{Ref: ref}, record{Ref: ref, Session: w.session, Dirs: attemptDirs(w.cfg.Node.StateRoot, filepath.Base(kept.Path)), PrivateData: true})
			a.phase, a.cleaning, a.settled = contract.PhaseExited, true, true
			w.attempts[ref] = a
			w.mu.Unlock()
			// A leftover mount can keep a deletion pending for days.
			// Keep disk maintenance and other preserved releases moving.
			w.preservedCleanup.Go(func() {
				defer releaseFence()
				w.finishDeletionWhile(ctx, a)
				w.mu.Lock()
				deleted := a.phase == contract.PhaseReleased
				w.mu.Unlock()
				if deleted {
					os.Remove(receipt)
				}
			})
			return
		}
		w.mu.Unlock()
		defer releaseFence()
		if err := w.removeReleasedTree(kept.Path); err != nil && !errors.Is(err, fs.ErrNotExist) {
			log.Printf("worker: reclaim preserved %s: %v", kept.Path, err)
			return
		}
		if err := os.Remove(receipt); err == nil {
			log.Printf("worker: reclaimed preserved %s", kept.Path)
		}
	})
}

// finishDeletion keeps a crash-recoverable record with just the attempt
// identity, directories and deletion state. It replaces the data-bearing
// custody record before removing the tree. The queue's acknowledgement
// retires the remaining metadata.
func (w *worker) finishDeletion(a *attempt) {
	w.finishDeletionWhile(w.ctx, a)
}

func (w *worker) finishDeletionWhile(ctx context.Context, a *attempt) {
	w.mu.Lock()
	rec := a.rec
	w.mu.Unlock()
	if rec.Deletion == nil {
		receipt := &contract.DeletionReceipt{EnvironmentView: rec.EnvironmentView}
		if rec.Launch.RetainEnvironment && !rec.Launch.Variant.UsesWheelImages() && !rec.Launch.Variant.UsesIsolatedImages() &&
			(rec.EnvironmentView == nil || rec.EnvironmentView.Method == "") {
			receipt.Retained = []string{contract.RetainedPublicEnvironment, contract.RetainedPublicDownloads}
		}
		if w.keepsEnvironment(&rec.Launch) {
			receipt.Retained = append(receipt.Retained, contract.RetainedProjectEnvironment)
		}
		if len(rec.SharedModels) > 0 {
			receipt.Retained = append(receipt.Retained, contract.RetainedSharedModels)
			for _, model := range rec.SharedModels {
				receipt.RetainedArtifacts = append(receipt.RetainedArtifacts, "model:"+model)
			}
		}
		rec = record{Ref: a.ref, Session: w.session, Dirs: a.dirs, PrivateData: true, Pin: rec.Pin,
			PublicEnvironment: rec.PublicEnvironment, RetainedImages: appendUnique(slices.Clone(rec.RetainedImages), rec.ImageViews),
			Deletion: receipt}
		if !w.retryCustodyWhile(ctx, a, func() error { return w.writeRecord(rec) }) {
			return
		}
	}
	if !rec.Deletion.Verified {
		if !w.retryCustodyWhile(ctx, a, func() error { return w.removeReleasedTree(a.dirs.Root) }) {
			return
		}
		var retained, artifacts, isolated []string
		if !w.retryCustodyWhile(ctx, a, func() error {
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
		if !w.retryCustodyWhile(ctx, a, func() error { return w.writeRecord(rec) }) {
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

// A temporary local filesystem error leaves the journal in place.
func (w *worker) retryCustody(a *attempt, op func() error) bool {
	return w.retryCustodyWhile(w.ctx, a, op)
}

func (w *worker) retryCustodyWhile(ctx context.Context, a *attempt, op func() error) bool {
	var previousReason string
	for failed := false; ; failed = true {
		err := op()
		var mount *localfs.MountBoundaryError
		atMount := errors.As(err, &mount)
		var disk *releasedTreeError
		diskOnly := errors.As(err, &disk)
		reason := ""
		if err != nil {
			reason = err.Error()
		}
		var diskDetail string
		if diskOnly {
			diskDetail = disk.detail()
		}
		w.mu.Lock()
		previous, since := a.held, a.diskCleanupSince
		switch {
		case !diskOnly:
			a.diskCleanupSince = time.Time{}
		case since.IsZero():
			a.diskCleanupSince = w.clock.Now().UTC()
		}
		a.filesStay = diskOnly || atMount || err != nil && failed // other custody errors may clear on their first retry
		if a.held = ""; a.filesStay {
			a.held = reason
		}
		if diskOnly {
			a.held = diskDetail
		}
		changed := a.held != previous || a.diskCleanupSince != since
		w.mu.Unlock()
		if changed {
			w.poke()
		}
		if err == nil {
			return true
		}
		if reason != previousReason {
			if atMount || w.cfg.Cluster == "" {
				log.Printf("worker: %v: deletion pending: %v", a.ref, err)
			} else {
				log.Printf("worker: %v: custody update pending: %v", a.ref, err)
			}
			previousReason = reason
		}
		period := w.currentPeriod()
		if failed && (atMount || errors.Is(err, fs.ErrPermission)) {
			period = max(period, 30*time.Second)
		}
		select {
		case <-ctx.Done():
			return false
		case <-w.clock.After(period):
		}
	}
}

// This error is only produced after the remaining environment views have
// proved idle. Other custody retries can still be waiting on a process.
type releasedTreeError struct {
	root string
	err  error
}

func (e *releasedTreeError) Error() string { return e.err.Error() }
func (e *releasedTreeError) Unwrap() error { return e.err }

func (e *releasedTreeError) detail() string {
	path := e.root
	var mount *localfs.MountBoundaryError
	var failure *fs.PathError
	switch {
	case errors.As(e.err, &mount):
		// Even a stat at the mount point can block on the mounted filesystem.
		return fmt.Sprintf("Owner unknown. %v", e.err)
	case errors.As(e.err, &failure):
		path = failure.Path
	}
	owner := func(path string) string {
		if st, err := os.Lstat(path); err == nil {
			if uid := localfs.OwnerUID(st); uid >= 0 {
				return fmt.Sprintf("UID %d", uid)
			}
		}
		return "unknown"
	}
	return fmt.Sprintf("Owner %s, parent owner %s. %v", owner(path), owner(filepath.Dir(path)), e.err)
}

// Only after exit and result settlement may a worker ask the platform to
// remove directories that the payload's account left inaccessible.
func (w *worker) removeReleasedTree(root string) error {
	if err := environmentViewsIdle(w.cfg.Runner, root); err != nil {
		return err
	}
	if err := w.releaseImageCopy(root); err != nil {
		return &releasedTreeError{root: root, err: err}
	}
	if err := w.removeReleasedAttemptTree(root); err != nil {
		return &releasedTreeError{root: root, err: err}
	}
	return nil
}

func (w *worker) removeReleasedAttemptTree(root string) error {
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
	if _, statErr := os.Lstat(root); !errors.Is(statErr, fs.ErrNotExist) {
		return fmt.Errorf("attempt tree still present or unreadable after helper removal: %w", errors.Join(err, statErr))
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

func removeAttemptTree(root string) error {
	return localfs.RemoveTree(root)
}

// removeAllBut empties an attempt's folder except for the files named.
func removeAllBut(root string, keep ...string) error {
	entries, err := os.ReadDir(root)
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	for _, e := range entries {
		if !slices.Contains(keep, e.Name()) {
			if err := removeAttemptTree(filepath.Join(root, e.Name())); err != nil {
				return err
			}
		}
	}
	return nil
}

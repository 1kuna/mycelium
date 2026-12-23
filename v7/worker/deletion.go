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
	p.receipts(func(_ string, _ contract.AttemptRef, kept preservation) {
		var bytes uint64
		_ = filepath.Walk(kept.Path, func(_ string, info fs.FileInfo, err error) error {
			if err == nil && info.Mode().IsRegular() {
				bytes = contract.AddBytes(bytes, uint64(info.Size()))
			}
			return nil
		})
		entries = append(entries, contract.CacheEntry{Key: "preserved-attempt:" + filepath.Base(kept.Path), Volume: p.stateRoot, Bytes: bytes, InUse: true})
	})
	return entries
}

func (p preservedAttempts) Remove(context.Context, string) error {
	return errors.New("preserved attempt requires queue release")
}

// reclaimPreserved needs a release for this attempt, even if another copy
// of the job is still live. Retention can forget a job only after custody
// clears. An unresolved release needs operator evidence, not an age limit.
func (w *worker) reclaimPreserved(ctx context.Context) {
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
		defer func() {
			w.mu.Lock()
			delete(w.reclaiming, ref)
			w.mu.Unlock()
		}()
		if job.Spec.WorkerData == contract.WorkerDataEphemeral {
			// An ephemeral attempt's folder ends with a receipt like any
			// other: the queue shows it pending until one arrives.
			a := w.newAttempt(contract.Launch{Ref: ref}, record{Ref: ref, Session: w.session, Dirs: attemptDirs(w.cfg.Node.StateRoot, filepath.Base(kept.Path)), PrivateData: true})
			a.phase, a.cleaning, a.settled = contract.PhaseExited, true, true
			w.attempts[ref] = a
			w.mu.Unlock()
			w.release(a, deleteWithReceipt)
			w.mu.Lock()
			deleted := a.phase == contract.PhaseReleased
			w.mu.Unlock()
			if deleted {
				os.Remove(receipt)
			}
			return
		}
		w.mu.Unlock()
		if err := w.removeReleasedTree(kept.Path); err != nil && !errors.Is(err, fs.ErrNotExist) {
			log.Printf("worker: reclaim preserved %s: %v", kept.Path, err)
			return
		}
		if err := os.Remove(receipt); err == nil {
			log.Printf("worker: reclaimed preserved %s", kept.Path)
		}
	})
}

// fate is what a release does with the attempt's folder.
type fate int

const (
	preserveFolder fate = iota // the only copy of something unconfirmed
	deleteFolder
	deleteWithReceipt // private data: the queue needs proof it is gone
)

// release is the only way an attempt leaves this machine. Its result is
// settled, or it never had one. Every step is on disk before the next, and
// a restart resumes from the one reached: container empty, fate stored,
// folder gone or preserved, release reported until acknowledged.
func (w *worker) release(a *attempt, f fate) {
	if a.dirs.Root == "" { // never had a folder, a record or a container
		w.reportReleased(a)
		return
	}
	if a.rec.Container.ID != "" {
		if !w.retryCustody(a, func() error { return w.emptyContainer(a) }) {
			return
		}
	} else if a.rec.PrivateData && a.rec.Custody == nil && a.rec.Deletion == nil && !w.settlePrivateInstall(a) {
		return // a grant from before containers
	}
	if !w.retryCustody(a, func() error { return w.storeFate(a, f) }) {
		return
	}
	w.finishRelease(a)
}

// storeFate replaces the record, launch payload included, with the least a
// successor needs to finish the release.
func (w *worker) storeFate(a *attempt, f fate) error {
	w.lockRecord(a)
	defer w.mu.Unlock()
	old := a.rec
	rec := record{Ref: a.ref, Session: old.Session, Dirs: a.dirs, Pin: old.Pin, Released: true, Preserved: f == preserveFolder, DeleteTree: f == deleteFolder}
	if f == deleteWithReceipt {
		receipt := &contract.DeletionReceipt{EnvironmentView: old.EnvironmentView}
		if old.Launch.RetainEnvironment && !old.Launch.Variant.UsesWheelImages() && !old.Launch.Variant.UsesIsolatedImages() &&
			(old.EnvironmentView == nil || old.EnvironmentView.Method == "") {
			receipt.Retained = []string{contract.RetainedPublicEnvironment, contract.RetainedPublicDownloads}
		}
		if len(old.SharedModels) > 0 {
			receipt.Retained = append(receipt.Retained, contract.RetainedSharedModels)
			for _, model := range old.SharedModels {
				receipt.RetainedArtifacts = append(receipt.RetainedArtifacts, "model:"+model)
			}
		}
		rec = record{Ref: a.ref, Session: w.session, Dirs: a.dirs, PrivateData: true, Pin: old.Pin,
			PublicEnvironment: old.PublicEnvironment, RetainedImages: appendUnique(slices.Clone(old.RetainedImages), old.ImageViews),
			Deletion: receipt}
	}
	if err := w.writeRecordLocked(a, rec); err != nil {
		if w.cfg.Cluster != "" || a.launch.NoRetainedData || rec.Deletion != nil {
			return err
		}
		// The old record names a settled attempt, so a successor would
		// deliver and release it again. Don't hold its folder on a full disk.
		log.Printf("worker: %v: write release custody: %v", a.ref, err)
	}
	a.rec = rec
	return nil
}

// finishRelease carries out the stored fate.
func (w *worker) finishRelease(a *attempt) {
	w.mu.Lock()
	rec := a.rec
	w.mu.Unlock()
	switch {
	case rec.Deletion != nil:
		if !rec.Deletion.Verified && !w.verifyDeletion(a, rec) {
			return
		}
	case rec.DeleteTree && !rec.Preserved:
		if !w.retryCustody(a, func() error { return w.removeReleasedTree(a.dirs.Root) }) {
			return
		}
	default:
		if !w.retryCustody(a, func() error {
			if err := w.releaseImageCopy(a.dirs.Root); err != nil {
				return err
			}
			if _, err := os.Lstat(a.dirs.Root); !rec.Preserved && errors.Is(err, fs.ErrNotExist) {
				return nil // an older record without a fate, already cleaned
			}
			return w.preserveAttempt(a.dirs.Root, "exit or result custody unconfirmed")
		}) {
			return
		}
	}
	w.reportReleased(a)
}

func (w *worker) reportReleased(a *attempt) {
	w.mu.Lock()
	a.phase, a.cause, a.checkpoint, a.progress = contract.PhaseReleased, nil, nil, nil
	w.mu.Unlock()
	w.poke()
}

// verifyDeletion removes a private folder and records the proof.
func (w *worker) verifyDeletion(a *attempt, rec record) bool {
	if !w.retryCustody(a, func() error { return w.removeReleasedTree(a.dirs.Root) }) {
		return false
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
		return false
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
	return w.retryCustody(a, func() error {
		w.lockRecord(a)
		defer w.mu.Unlock()
		if err := w.writeRecordLocked(a, rec); err != nil {
			return err
		}
		a.rec = rec
		return nil
	})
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

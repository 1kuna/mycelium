package worker

import (
	"io/fs"
	"log"
	"path/filepath"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/env"
	"mycelium/v7/files"
	"mycelium/v7/localfs"
)

// diskPromise is the room a command was granted for its own files. Other
// writes leave what it hasn't used alone until it ends.
type diskPromise struct {
	hold contract.DiskReservation
	base uint64 // staged for the command, not written by it
	done chan struct{}
}

const promiseCheck = 10 * time.Second

// promiseDisk holds what the launch declared, and checks for what setup needs
// on top of that.
func (w *worker) promiseDisk(a *attempt) error {
	l := &a.launch
	if l.DiskBytes > 0 {
		hold, err := w.cfg.Sweeper.Need(a.launchCtx, a.dirs.Root, l.DiskBytes)
		if err != nil {
			return err
		}
		a.promise = &diskPromise{hold: hold, done: make(chan struct{})}
	}
	ctx := files.WithReads(a.launchCtx, launchReads(l))
	return files.CheckHeadroom(ctx, w.cfg.Sweeper, a.dirs.Root, l.Variant.MinScratch-min(l.Variant.MinScratch, l.DiskBytes))
}

// launchReads are the cache entries the launch will use.
func launchReads(l *contract.Launch) []string {
	keys := contract.InputKeys(l.Inputs, l.SharedInputs, l.Models)
	if l.Source != nil {
		keys = append(keys, contract.FileKey(*l.Source))
	}
	if r := l.Variant.Environment; r != nil {
		keys = append(keys, env.Keys(*r)...)
	}
	for _, r := range l.Variant.SidecarEnvironments {
		keys = append(keys, env.Keys(r)...)
	}
	return keys
}

// resumePromise takes the hold again for a command that outlived its worker, or
// may have. It is counted on its own time, so check-ins don't wait for it.
func (w *worker) resumePromise(a *attempt, preserved bool) {
	if a.launch.DiskBytes == 0 {
		return
	}
	hold, err := files.Resume(a.launchCtx, w.cfg.Sweeper, a.dirs.Root, a.launch.DiskBytes, preserved)
	if err != nil {
		log.Printf("worker: %v: disk hold after restart: %v", a.ref, err)
		return
	}
	a.promise = &diskPromise{hold: hold, base: a.rec.DiskBase, done: make(chan struct{})}
	go w.settlePromise(a, a.promise)
}

// settlePromise keeps turning what the command has written from promised room
// into used room. Otherwise every byte would count twice against other work.
func (w *worker) settlePromise(a *attempt, p *diskPromise) {
	peak := a.launch.DiskBytes
	first := true
	for settled := uint64(0); ; first = false {
		began := time.Now()
		written := attemptBytes(a.dirs)
		written = min(written-min(written, p.base), peak)
		// Each change replans the machine's work, so skip the small ones.
		if step := max(written, settled) - min(written, settled); first || step > peak/50 || step > 0 && (written == peak || written == 0) {
			files.Settle(p.hold, written)
			settled = written
		}
		select {
		case <-p.done:
			return
		case <-a.ctx.Done():
			return
		case <-w.clock.After(max(promiseCheck, 20*time.Since(began))):
		}
	}
}

// endPromise returns the room once the command and its tree are gone.
func (a *attempt) endPromise() {
	if p := a.promise; p != nil {
		a.promise = nil
		close(p.done)
		p.hold.Release()
	}
}

// attemptBytes is what the files a command can write take on disk. Its
// environment is mounted or read-only.
func attemptBytes(d contract.AttemptDirs) uint64 {
	var n uint64
	linked := map[any]bool{}
	for _, root := range []string{d.Work, d.Tmp, d.Checkpoint, d.Scratch} {
		volume, err := localfs.Device(root)
		if err != nil {
			continue
		}
		_ = filepath.WalkDir(root, func(path string, entry fs.DirEntry, err error) error {
			if err != nil {
				return nil // the command changes its files while this looks
			}
			if entry.IsDir() {
				if path == privateEnvironmentRoot(d) || path == environmentViewsRoot(d) {
					return fs.SkipDir
				}
				if dev, err := localfs.Device(path); err != nil || dev != volume {
					return fs.SkipDir
				}
				return nil
			}
			if info, err := entry.Info(); err == nil && entry.Type().IsRegular() {
				if id := localfs.LinkedInode(info); id != nil {
					if linked[id] {
						return nil
					}
					linked[id] = true
				}
				n += localfs.Allocated(info)
			}
			return nil
		})
	}
	return n
}

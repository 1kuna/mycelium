package env

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"io/fs"
	"log"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"mycelium/v7/files"
)

// Leftover is a stopped build that still holds its folder.
type Leftover struct {
	Name          string
	Since         time.Time
	Reason        string // why it can't be cleared yet, in plain words
	NeedsOperator bool
}

type buildStopReports struct {
	mu    sync.Mutex
	stops map[*BuildCleanupPending]Leftover
}

func (s *buildStopReports) set(pending *BuildCleanupPending, report Leftover) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if report.Reason == "" {
		delete(s.stops, pending)
	} else {
		s.stops[pending] = report
	}
}

// StuckInstaller says why a killed installer is still there.
const StuckInstaller = "an installer was killed and is waiting for the kernel to finish a disk operation"

const buildCleanupBudgetFile = ".myce-build-cleanup-bytes"

// buildStage is the folder a build of key works in. A leftover holds only its
// own folder, so a build beside one gets another. The caller holds key's lock.
func (c *Cache) buildStage(key string) string {
	c.mu.Lock()
	defer c.mu.Unlock()
	first := filepath.Join(c.root, publicBuilds, key)
	stage := first
	for i := 1; c.leftovers[stage] != nil; i++ {
		stage = fmt.Sprintf("%s-%d", first, i)
	}
	return stage
}

// leaveBehind keeps new builds out of stage until done is called.
func (c *Cache) leaveBehind(stage string) (done func()) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.leftovers == nil {
		c.leftovers = map[string]*Leftover{}
	}
	c.leftovers[stage] = &Leftover{}
	return func() {
		c.mu.Lock()
		defer c.mu.Unlock()
		delete(c.leftovers, stage)
	}
}

// Leftovers lists builds this worker is still clearing or waiting to exit.
func (c *Cache) Leftovers() []Leftover {
	var out []Leftover
	if c.buildStops != nil {
		c.buildStops.mu.Lock()
		for _, report := range c.buildStops.stops {
			out = append(out, report)
		}
		c.buildStops.mu.Unlock()
	}
	for _, cache := range []*Cache{c.public, c.project} {
		if cache == nil {
			continue
		}
		cache.mu.Lock()
		for _, l := range cache.leftovers {
			if l.Reason != "" {
				out = append(out, *l)
			}
		}
		cache.mu.Unlock()
	}
	slices.SortFunc(out, func(a, b Leftover) int { return cmp.Compare(a.Name, b.Name) })
	return out
}

// RecoverBuilds clears, in the background, the build folders a previous worker
// process left. It returns once new builds keep out of them, so an installer
// that can't exit yet never holds up the worker.
func (c *Cache) RecoverBuilds(ctx context.Context) {
	for _, cache := range []*Cache{c.public, c.project} {
		if cache == nil {
			continue
		}
		if err := cache.clearShares(); err != nil {
			log.Printf("worker: unfinished image uploads: %v", err)
		}
		for stage, clear := range cache.abandonedStages() {
			cache.clearBuildStageLater(ctx, stage, clear, cache.resumeBuildStageHold(ctx, stage))
		}
	}
}

func (c *Cache) resumeBuildStageHold(ctx context.Context, stage string) func() {
	if runtime.GOOS != "darwin" || c.sweep == nil {
		return func() {}
	}
	if _, err := os.Lstat(filepath.Join(stage, buildVolumeBacking)); errors.Is(err, fs.ErrNotExist) {
		return func() {}
	}
	record, err := os.ReadFile(filepath.Join(stage, buildCleanupBudgetFile))
	budget, readErr := strconv.ParseUint(string(record), 10, 64)
	if readErr != nil {
		budget = 0
	}
	if err != nil && !errors.Is(err, fs.ErrNotExist) || err == nil && readErr != nil {
		log.Printf("worker: environment build %s could not read its staging budget: %v", short(filepath.Base(stage)), errors.Join(err, readErr))
	}
	used, err := allocatedBytes(filepath.Join(stage, buildVolumeBacking))
	if err != nil {
		log.Printf("worker: environment build %s could not measure its staging image: %v", short(filepath.Base(stage)), err)
	}
	hold, err := files.Resume(ctx, c.sweep, stage, max(budget, used), false)
	if err != nil {
		log.Printf("worker: environment build %s could not restore its staging hold: %v", short(filepath.Base(stage)), err)
		return func() {}
	}
	files.Settle(hold, used)
	return hold.Release
}

func (c *Cache) clearBuildStageLater(ctx context.Context, stage string, clear func(context.Context) error, release func()) {
	done := c.leaveBehind(stage)
	go func() {
		if c.recoverStage(ctx, stage, clear) {
			release()
			done()
		}
	}()
}

// abandonedStages is every build folder on disk and how to clear it.
func (c *Cache) abandonedStages() map[string]func(context.Context) error {
	root := filepath.Join(c.root, publicBuilds)
	entries, err := os.ReadDir(root)
	if err != nil && !errors.Is(err, fs.ErrNotExist) {
		// A build settles whatever its own folder holds before using it.
		log.Printf("worker: unfinished environment builds: %v", err)
	}
	stages := map[string]func(context.Context) error{}
	for _, entry := range entries {
		stage := filepath.Join(root, entry.Name())
		key, _, _ := strings.Cut(entry.Name(), "-") // buildStage numbers the later ones
		if entry.IsDir() && wheelDigest.MatchString(key) {
			stages[stage] = func(ctx context.Context) error { return c.cleanPublicBuild(ctx, stage) }
		} else if entry.IsDir() && strings.HasPrefix(entry.Name(), ".view-probe-") {
			stages[stage] = func(context.Context) error { return os.RemoveAll(stage) }
		}
	}
	return stages
}

// freeStalled lets go of whatever a stopped build's disk is holding up. The
// disk is thrown away with the build.
func freeStalled(stage string) {
	if err := abortBuildVolume(stage); err != nil {
		log.Printf("worker: environment build %s: %v", short(filepath.Base(stage)), err)
	}
}

// freeOnceCanceled does that for a build of this process that has not ended
// leftoverRetry after its cancel. The build calls finished when it has.
func freeOnceCanceled(ctx context.Context, stage string) (finished func()) {
	done, ended := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(ended)
		select {
		case <-done:
			return
		case <-ctx.Done():
		}
		select {
		case <-done:
		case <-time.After(leftoverRetry):
			freeStalled(stage)
		}
	}()
	return func() {
		close(done)
		<-ended
	}
}

// leftoverRetry spaces attempts to clear a folder that nothing announces.
const leftoverRetry = 5 * time.Second

func (c *Cache) recoverStage(ctx context.Context, stage string, clear func(context.Context) error) bool {
	name, since := short(filepath.Base(stage)), c.clock.Now()
	waiting := func(reason string) {
		c.mu.Lock()
		defer c.mu.Unlock()
		if l := c.leftovers[stage]; l.Reason != reason {
			*l = Leftover{Name: name, Since: since, Reason: reason}
			log.Printf("worker: environment build %s holds only its own folder: %s", name, reason)
		}
	}
	// A stalled disk holds clear inside one system call, so a watcher reports it.
	attempt := func() error {
		cleared, watched := make(chan struct{}), make(chan struct{})
		go func() {
			defer close(watched)
			select {
			case <-cleared:
			case <-c.clock.After(leftoverRetry):
				waiting("its disk has not answered yet")
				freeStalled(stage)
			}
		}()
		err := clear(ctx)
		close(cleared)
		<-watched
		return err
	}
	for {
		err := attempt()
		if err == nil {
			return true
		}
		if ctx.Err() != nil {
			return false
		}
		var pending *BuildCleanupPending
		if errors.As(err, &pending) {
			reason := "an installer has not exited after the stop request"
			if pending.Stuck() {
				reason = StuckInstaller
			}
			waiting(reason)
			select {
			case <-ctx.Done():
				return false
			case <-pending.Exited:
				continue
			case <-c.clock.After(leftoverRetry):
				freeStalled(stage)
			}
			select {
			case <-ctx.Done():
				return false
			case <-pending.Exited:
				continue
			}
		}
		waiting(fmt.Sprintf("it can't be removed yet: %.512s", err))
		select {
		case <-ctx.Done():
			return false
		case <-c.clock.After(leftoverRetry):
		}
	}
}

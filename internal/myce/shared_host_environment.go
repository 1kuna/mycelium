package myce

import (
	"context"
	"errors"
	"fmt"
	"io"
	"runtime"
	"strconv"
	"strings"
	"time"
)

type sharedEnvironmentKey struct{}

type sharedEnvironment struct {
	worker *Worker
	launch *HostLaunch
}

func (s sharedEnvironment) check(ctx context.Context, r EnvironmentRecipe) error {
	if s.launch == nil || s.launch.Kind != "environment" || s.launch.Key != r.Key ||
		!validMemoryValue(s.launch.PreparationMemoryGB) || s.launch.PreparationMemoryGB <= 0 ||
		s.launch.CPUCores <= 0 || !sharedEnvironmentRecipeFits(r) {
		return errWorkerStartAuthorization
	}
	if s.worker.environmentCache.budget == nil {
		return errors.New("shared host environment preparation requires the worker disk budget")
	}
	live, err := s.worker.sharedHostLiveMemory(ctx)
	if err != nil || live < s.launch.PreparationMemoryGB {
		return errWorkerStartAuthorization
	}
	return nil
}

func (s sharedEnvironment) run(ctx context.Context, argv []string, dir string, env []string, out io.Writer, scope commandScope) (err error) {
	w := s.worker
	limit := int64(s.launch.PreparationMemoryGB * (1 << 30))
	ceilings := w.sharedExecutionCeilings
	if runtime.GOOS == "linux" && ceilings == nil && !w.sharedCPUDev {
		return errors.New("shared host environment preparation requires Linux CPU and RAM controllers")
	}
	guard := w.processMemory
	if ceilings == nil && (guard == nil || guard.OwnedResident == nil) {
		return errors.New("shared host environment preparation requires process memory observations")
	}
	memory, err := ceilings.create("build-"+ID(), limit, 0)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, memory.failure(), memory.cleanup(w.Clock)) }()

	settings := map[string]string{}
	for _, entry := range env {
		k, v, _ := strings.Cut(entry, "=")
		settings[k] = v
	}
	cores := strconv.Itoa(s.launch.CPUCores)
	settings["UV_CONCURRENT_BUILDS"], settings["UV_CONCURRENT_INSTALLS"] = cores, cores
	settings["UV_CONCURRENT_DOWNLOADS"] = cores
	settings["RAYON_NUM_THREADS"], settings["CMAKE_BUILD_PARALLEL_LEVEL"] = cores, cores
	settings["MAKEFLAGS"] = "-j" + cores
	sharedCPUEnvironment(settings, w.Machine.SharedHost, s.launch.CPUCores)

	buildCtx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	var samplerDone chan struct{}
	scope.beforeStart = func(pid int) error {
		if err := applySharedHostPriority(pid, w.Machine.SharedHost); err != nil {
			return err
		}
		if memory != nil {
			return memory.attach(pid)
		}
		birth, err := processBirth(pid)
		if err != nil {
			return err
		}
		samplerDone = make(chan struct{})
		go func() {
			defer close(samplerDone)
			ticker := time.NewTicker(processMemorySamplePeriod)
			defer ticker.Stop()
			roots := map[int]string{pid: birth}
			for {
				select {
				case <-buildCtx.Done():
					return
				case <-ticker.C:
					var bytes uint64
					var err error
					if guard.OwnedFootprint != nil {
						bytes, _, _, err = guard.OwnedFootprint(roots)
					} else {
						bytes, _, err = guard.OwnedResident(roots)
					}
					if err != nil {
						cancel(fmt.Errorf("shared host build memory observation: %w", err))
						return
					}
					if bytes > uint64(limit) {
						cancel(&memoryCeilingExceeded{bytes: limit})
						return
					}
				}
			}
		}()
		return nil
	}
	err = runRecordedCommand(buildCtx, sharedHostCommand(argv, w.Machine.SharedHost), dir, environmentList(settings), out, scope, "build-state.json")
	cause := context.Cause(buildCtx)
	cancel(nil)
	if samplerDone != nil {
		<-samplerDone
	}
	return errors.Join(err, cause)
}

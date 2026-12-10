package worker

import (
	"context"
	"errors"

	"mycelium/v7/contract"
)

var errPreparationPressure = errors.New("CPU, RAM or disk headroom needed by running work")

type preparation struct {
	key    string
	cancel context.CancelCauseFunc
	done   chan struct{}
}

func (w *worker) applyPreparation(reply contract.CheckinReply) {
	w.mu.Lock()
	defer w.mu.Unlock()
	for key := range w.prepFailures {
		if _, needed := reply.Needed[key]; !needed {
			delete(w.prepFailures, key)
		}
	}
	if p := w.preparation; p != nil {
		if _, needed := reply.Needed[p.key]; !needed || reply.Off != "" || reply.Leaving {
			p.cancel(context.Canceled)
		}
		return
	}
	r := reply.Recipe
	if r == nil || r.Key != reply.PrepareKey || reply.Off != "" || reply.Leaving {
		return
	}
	if w.prepFailures[r.Key].Failed() {
		return
	}
	ram := w.preparationRAM(w.sample)
	if ram == 0 || w.clock.Now().Sub(w.memoryAt) > w.period || w.sample.FreeCPUs < 1 || w.diskBelowFloor(w.sample) {
		return
	}
	ctx, cancel := context.WithCancelCause(w.ctx)
	p := &preparation{key: r.Key, cancel: cancel, done: make(chan struct{})}
	w.preparation = p
	go w.buildEnvironment(ctx, p, *r, ram)
}

func (w *worker) buildEnvironment(ctx context.Context, p *preparation, recipe contract.EnvironmentRecipe, ram uint64) {
	defer close(p.done)
	defer p.cancel(context.Canceled)
	act, err := w.cfg.Envs.Prepare(ctx, contract.EnvRequest{Recipe: recipe, BackgroundRAM: ram, OOMScoreAdj: 1000})
	if err == nil {
		w.cfg.Envs.Release(act.Key)
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	w.preparation = nil
	if err != nil {
		detail := "environment build failed; check the lock and worker's package tools"
		var typed *contract.CauseError
		switch {
		case errors.Is(context.Cause(ctx), errPreparationPressure), errors.As(err, &typed) && typed.Cause.Class == "storage_full":
			detail = "background preparation ran out of host or disk headroom"
		case ctx.Err() != nil:
			detail = "background preparation was cancelled"
		}
		if w.prepFailures == nil {
			w.prepFailures = map[string]contract.EnvironmentPreparation{}
		}
		// Keep the failure while this recipe is needed so the queued jobs can
		// prepare in their own attempts without competing with a retry.
		w.prepFailures[p.key] = contract.EnvironmentPreparation{State: contract.EnvironmentFailed, Detail: detail}
	}
	w.poke()
}

func (w *worker) stopPreparation() {
	w.mu.Lock()
	p := w.preparation
	w.mu.Unlock()
	if p != nil {
		p.cancel(context.Canceled)
		<-p.done
	}
}

// preparationRAM is the uncommitted physical RAM. Every live attempt keeps
// its expected growth allowance. The builder's tree is limited to this room.
// The caller holds w.mu.
func (w *worker) preparationRAM(s contract.Sample) uint64 {
	for _, pool := range s.Pools {
		if pool.Name != "ram" || pool.BlocksStart() {
			continue
		}
		free, ceiling := pool.FreeBytes-min(pool.FreeBytes, pool.ReserveBytes), pool.Ceiling()
		for ref, a := range w.attempts {
			if a.phase == contract.PhaseReleased || a.phase == contract.PhaseExited || a.phase == contract.PhaseRefused {
				continue
			}
			var reading contract.AttemptReading
			for _, r := range s.Attempts {
				if r.Ref == ref {
					reading = r
					break
				}
			}
			commit, pending := reading.MemoryCharge("ram", a.launch.Expected["ram"])
			free -= min(free, pending)
			ceiling -= min(ceiling, commit)
		}
		return min(free, ceiling)
	}
	return 0
}

func (w *worker) diskBelowFloor(s contract.Sample) bool {
	for _, vol := range s.Disk {
		if vol.FreeBytes <= vol.FloorBytes {
			return true
		}
	}
	return false
}

// checkPreparation yields only the builder when resources get tight.
// The caller holds w.mu.
func (w *worker) checkPreparation(s contract.Sample) {
	if p := w.preparation; p != nil && (w.preparationRAM(s) == 0 || w.diskBelowFloor(s)) {
		p.cancel(errPreparationPressure)
	}
}

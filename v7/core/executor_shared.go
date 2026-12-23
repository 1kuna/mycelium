package core

import (
	"context"
	"encoding/json"
	"errors"
	"io"

	"mycelium/v7/internal/command"
	"mycelium/v7/internal/paged"
	"mycelium/v7/shared"
)

// The owner supplies the base and term. Both preparation and replay use
// the same executor, including the command's original canonicalizer.
func (e *executor) program() shared.CommandProgram {
	return shared.CommandProgram{Data: e.data, Prepare: e.prepareCommand, Replay: e.replayCommand}
}

func (e *executor) prepareCommand(ctx context.Context, in command.Input, src *io.SectionReader, choices command.Facts) (shared.Candidate, error) {
	prune, err := prunePreparation(ctx, e.data.Current())
	if err != nil {
		return shared.Candidate{}, err
	}
	x, prior, err := e.beginPrepared(ctx, in, src, choices, false, prune)
	if err != nil {
		return shared.Candidate{}, err
	}
	if prior != nil {
		receipt, err := json.Marshal(prior)
		return shared.Candidate{Duplicate: true, Result: receipt}, err
	}
	if in.Op == command.Checkin {
		x.request.custodyBase.spillAllowed = func() error { return shared.RequireCheckinSpill(ctx) }
	}
	f, err := x.finishPrivate(ctx)
	if err != nil {
		return shared.Candidate{}, err
	}
	return shared.Candidate{Facts: f, Seal: x.seal, Receipt: x.key}, nil
}

func (e *executor) replayCommand(ctx context.Context, in command.Input, src *io.SectionReader, f command.Facts) (paged.Seal, error) {
	x, _, err := e.begin(ctx, in, src, f, true)
	if err != nil {
		return paged.Seal{}, err
	}
	_, err = x.finishPrivate(ctx)
	return x.seal, err
}

func (x *execution) finishPrivate(ctx context.Context) (command.Facts, error) {
	for {
		if err := ctx.Err(); err != nil {
			x.request.close()
			return command.Facts{}, err
		}
		f, done, err := x.checkpoint(x.owner.data.AdvanceIndexed(ctx, x.binding, x.facts.Steps, x.run))
		if err != nil || done {
			if errors.Is(err, paged.ErrBusy) {
				x.request.close()
			}
			return f, err
		}
		shared.StepCompleted(ctx)
	}
}

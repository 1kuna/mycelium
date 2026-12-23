package wsl

import (
	"context"
	"crypto/rand"
	"io"
	"maps"
	"strings"
	"time"

	"mycelium/v7/contract"
)

type Runner struct {
	Native contract.Runner
	Guest  *Client
	Clock  contract.Clock
}

func (r *Runner) Start(ctx context.Context, local contract.ProcessSpec) (contract.Process, error) {
	if local.Target.OS != "linux" {
		return r.Native.Start(ctx, local)
	}
	s := local
	s.Dirs, s.Workdir = r.Guest.dirs(s.Dirs), r.Guest.translate(s.Workdir)
	s.Record, s.AuthorizeStart, s.StartBefore, s.Logs, s.Observe = nil, nil, nil, nil, nil
	s.Container = contract.Container{} // names a Windows folder; the guest keeps its own custody
	s.Env = maps.Clone(local.Env)
	for k, v := range s.Env {
		s.Env[k] = r.Guest.translate(v)
	}
	s.Command = append([]string(nil), s.Command...)
	for i, arg := range s.Command {
		s.Command[i] = r.Guest.translate(arg)
	}
	id := rand.Text()
	c, err := startGuest(ctx, r.Guest.Call, Begin{ID: id, Spec: s}, local)
	if err != nil {
		return nil, err
	}
	return r.process(c, id, local.Logs, 0), nil
}

func (r *Runner) Adopt(ctx context.Context, c contract.Custody, logs io.Writer, from int64) (contract.Process, error) {
	if !strings.HasPrefix(c.Group, groupPrefix) {
		return r.Native.Adopt(ctx, c, logs, from)
	}
	id := rand.Text()
	if err := r.Guest.Call(ctx, "Adopt", Resume{id, r.Guest.custody(c)}, new(bool)); err != nil {
		return nil, err
	}
	return r.process(c, id, logs, from), nil
}

// EmptyContainer covers setup, which runs natively. A guest command is
// recorded and adopted by its own custody.
func (r *Runner) EmptyContainer(ctx context.Context, c contract.Container, kill bool) error {
	return r.Native.EmptyContainer(ctx, c, kill)
}

func (r *Runner) Exited(c contract.Custody) bool {
	if !strings.HasPrefix(c.Group, groupPrefix) {
		return r.Native.(interface{ Exited(contract.Custody) bool }).Exited(c)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	var exited bool
	return r.Guest.Call(ctx, "Exited", r.Guest.custody(c), &exited) == nil && exited
}

func (r *Runner) process(c contract.Custody, id string, logs io.Writer, from int64) *process {
	p := newProcess(r.Guest.lifetime, r.Guest.Call, r.Clock, id, c)
	go p.watch(logs, from)
	return p
}

// AcknowledgeExit collects the bridge record named in the worker journal.
func (r *Runner) AcknowledgeExit(ctx context.Context, id string) error {
	return r.Guest.Call(ctx, "Forget", id, new(bool))
}

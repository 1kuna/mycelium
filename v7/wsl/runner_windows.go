package wsl

import (
	"context"
	"crypto/rand"
	"io"
	"maps"
	"os"
	"path/filepath"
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
	s.Record, s.AuthorizeStart, s.Logs, s.Observe = nil, nil, nil, nil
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

func (p *process) watch(logs io.Writer, from int64) {
	drain := make(chan struct{})
	drained := make(chan struct{})
	go func() {
		defer close(drained)
		if logs != nil {
			tailLogs(filepath.Join(p.custody.Dirs.Root, "output.log"), logs, from, drain)
		}
	}()
	settled := false
	defer func() {
		close(drain)
		<-drained
		if settled {
			close(p.finished)
		}
	}()
	for {
		var exit contract.Exit
		err := p.call(p.lifetime, "Wait", p.id, &exit)
		if err == nil {
			p.exit = exit
			break
		}
		if !transportError(err) {
			// A missing bridge record proves nothing about Linux custody.
			return
		}
		select {
		case <-p.lifetime.Done():
			return
		case <-time.After(time.Second):
		}
	}
	_, _ = p.Reading()
	settled = true
	ctx, cancel := context.WithTimeout(p.lifetime, time.Second)
	defer cancel()
	_ = p.call(ctx, "Forget", p.id, new(bool))
}

func tailLogs(path string, logs io.Writer, from int64, drain <-chan struct{}) {
	tick := time.NewTicker(200 * time.Millisecond)
	defer tick.Stop()
	read := func() {
		f, err := os.Open(path)
		if err != nil {
			return
		}
		defer f.Close()
		if _, err := f.Seek(from, io.SeekStart); err != nil {
			return
		}
		n, _ := io.Copy(logs, f)
		from += n
	}
	for {
		select {
		case <-tick.C:
			read()
		case <-drain:
			read()
			return
		}
	}
}

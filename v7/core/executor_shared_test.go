package core

import (
	"bytes"
	"io"
	"testing"

	"mycelium/v7/internal/command"
	"mycelium/v7/internal/paged"
)

func TestSharedCommandProgram(t *testing.T) {
	t.Parallel()
	leader, peer := testExecutor(t, t.TempDir()), testExecutor(t, t.TempDir())
	commandBase(t, leader)
	commandBase(t, peer)
	base := leader.data.Current()
	in, raw := captureAdmin(t, command.Request{Op: command.SetSetting, First: "shared", Epoch: 1, RetryID: "replay"}, true)
	spool := func() *io.SectionReader { return io.NewSectionReader(bytes.NewReader(raw), 0, int64(len(raw))) }
	candidate, err := leader.program().Prepare(t.Context(), in, spool(), testChoices(leader))
	must(t, err)
	seal, err := peer.program().Replay(t.Context(), in, spool(), candidate.Facts)
	must(t, err)
	if candidate.Duplicate || seal != candidate.Seal || base != leader.data.Current() || base != peer.data.Current() {
		t.Fatal("different or published preparation")
	}
	b := paged.Binding{Base: base, Next: seal.Root.Position, Command: in.ExecutionID(candidate.Facts)}
	for _, e := range []*executor{leader, peer} {
		must(t, e.data.Confirm(t.Context(), b, seal))
		must(t, e.data.Publish(t.Context(), b, seal))
		dup, err := e.program().Prepare(t.Context(), in, spool(), testChoices(e))
		must(t, err)
		if !dup.Duplicate || e.data.Current() != seal.Root {
			t.Fatal("lost published receipt")
		}
	}
}

package worker

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"maps"
	"os"
	"strings"
	"testing"
	"time"

	"mycelium/v7/contract"
)

type pipelineReceiver struct {
	contract.PipelineControl
	got contract.PipelineSettlement
}

func (p *pipelineReceiver) SettlePipeline(_ context.Context, r contract.PipelineSettlement) error {
	p.got = r
	if r.Session == "original" {
		return context.Canceled
	}
	return nil
}

func TestPipelineRestartAfterItemDeletion(t *testing.T) {
	dir := t.TempDir()
	root, err := os.OpenRoot(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()
	ref := contract.AttemptRef{Job: "item", Attempt: 1}
	name, _ := attemptName(ref)
	path := pipelineDir + "/" + name
	if err := root.MkdirAll(path, 0700); err != nil {
		t.Fatal(err)
	}
	replica := &attempt{ref: contract.AttemptRef{Job: "resident", Attempt: 1}, dirs: contract.AttemptDirs{Root: dir}}
	api := new(pipelineReceiver)
	finish := func(session string) error {
		w := &worker{session: session, clock: contract.NewFakeClock(time.Unix(100, 0))}
		_, _, err := w.finishPipelineItem(t.Context(), replica, api, root, ref, false, false)
		return err
	}
	// A directory of small files can have more than a checkpoint marker's worth of references.
	outputs := contract.FileManifest{}
	for i := range 11000 {
		outputs[fmt.Sprintf("parts/%05d", i)] = contract.FileRef{SHA256: strings.Repeat("a", 64), SizeBytes: 10}
	}
	journal := pipelineItemJournal{Ref: ref, Settlement: &contract.PipelineSettlement{Ref: ref, Outputs: outputs}}
	if err := pipelineWrite(root, pipelineJournal+name, journal); err != nil {
		t.Fatal(err)
	}
	if err := finish("original"); !errors.Is(err, context.Canceled) {
		t.Fatalf("lost acknowledgement: %v", err)
	}
	if _, err := root.Lstat(path); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("expected deleted item before restart: %v", err)
	}
	if err := finish("successor"); err != nil {
		t.Fatal(err)
	}
	if api.got.Session != "successor" || api.got.Ref != ref || api.got.Replica != replica.ref || api.got.DeletedAt.IsZero() || !maps.Equal(outputs, api.got.Outputs) {
		t.Fatal("successor did not recover the exact settlement")
	}
	if _, err := root.Lstat(pipelineJournal + name); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("journal after acknowledgement: %v", err)
	}
}

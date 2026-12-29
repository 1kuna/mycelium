package worker

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"maps"
	"os"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/files"
)

type pipelineReceiver struct {
	contract.PipelineControl
	got contract.PipelineSettlement
}

func (p *pipelineReceiver) SettlePipeline(_ context.Context, r contract.PipelineSettlement) error {
	p.got = r
	if r.Session == "original" && !r.DeletedAt.IsZero() {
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

func TestPipelineSettlementNamesMissingOutput(t *testing.T) {
	dir := t.TempDir()
	root, err := os.OpenRoot(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()
	ref := contract.AttemptRef{Job: "item", Attempt: 1}
	name, _ := attemptName(ref)
	item := pipelineDir + "/" + name
	if err := root.MkdirAll(item+"/outputs", 0700); err != nil {
		t.Fatal(err)
	}
	now := time.Unix(100, 0)
	if err := pipelineWrite(root, pipelineJournal+name, pipelineItemJournal{Ref: ref, StagedAt: &now}); err != nil {
		t.Fatal(err)
	}
	if err := pipelineWrite(root, item+"/result.json", contract.PipelineTaskResult{Ref: ref, Reset: true}); err != nil {
		t.Fatal(err)
	}
	w := &worker{session: "successor", clock: contract.NewFakeClock(now)}
	replica := &attempt{
		ref:  contract.AttemptRef{Job: "resident", Attempt: 1},
		dirs: contract.AttemptDirs{Root: dir},
		launch: contract.Launch{Pipeline: &contract.PipelineLaunch{
			Outputs: map[string]string{"summary.json": ""},
		}},
	}
	api := new(pipelineReceiver)
	finished, retire, err := w.finishPipelineItem(t.Context(), replica, api, root, ref, false, false)
	if err != nil || !finished || retire {
		t.Fatalf("item did not settle: finished=%t retire=%t err=%v", finished, retire, err)
	}
	const want = `declared output "summary.json" can't be kept: it does not exist`
	if api.got.Error != want {
		t.Fatalf("settlement error = %q, want %q", api.got.Error, want)
	}
}

type pipelineDiskFull struct{ fakeSweeper }

func (s pipelineDiskFull) Need(ctx context.Context, path string, size uint64) (contract.DiskReservation, error) {
	if size >= 10 { // its item's input, not the launch
		return nil, files.ErrNoRoom
	}
	return s.fakeSweeper.Need(ctx, path, size)
}

type stalledSettlement struct {
	*fakeAPI
	received chan contract.PipelineSettlement
	resume   chan struct{}
}

func (s *stalledSettlement) PullPipeline(context.Context, contract.PipelinePull) (contract.PipelineLeases, error) {
	return contract.PipelineLeases{Tasks: []contract.PipelineLease{{
		Ref: contract.AttemptRef{Job: "item", Attempt: 1}, Key: "item",
		Inputs: contract.FileManifest{"data": {SizeBytes: 10}}, Names: []string{"data"},
	}}}, nil
}

func (s *stalledSettlement) SettlePipeline(ctx context.Context, r contract.PipelineSettlement) error {
	select {
	case s.received <- r:
	case <-ctx.Done():
		return ctx.Err()
	}
	select {
	case <-s.resume:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func TestPipelineDiskPressureReleasesComputeBeforeSettlement(t *testing.T) {
	h := makeHarness(t)
	api := &stalledSettlement{fakeAPI: h.api, received: make(chan contract.PipelineSettlement, 1), resume: make(chan struct{})}
	cfg := h.config()
	cfg.API, cfg.Sweeper = api, pipelineDiskFull{}
	h.bootWith(cfg)
	h.api.push(contract.CheckinReply{Directives: []contract.Directive{start(ref1, func(l *contract.Launch) { l.Pipeline = &contract.PipelineLaunch{} })}})
	h.cycle()
	h.until(h.phase(ref1, contract.PhaseRunning), false)
	proc := h.runner.proc(0)
	root, err := os.OpenRoot(proc.dirs.Root)
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()
	if err := pipelineWrite(root, pipelineDir+"/ready.json", contract.PipelineReady{Protocol: 1, MaxItems: 1}); err != nil {
		t.Fatal(err)
	}
	h.until(func() bool { terminated, _, _ := proc.state(); return terminated > 0 }, true)
	// Model a partial download and a volume unable to create another
	// journal. The initial lease record is already durable.
	if err := root.MkdirAll(pipelineStage+"item-1/inputs", 0700); err != nil {
		t.Fatal(err)
	}
	if err := root.WriteFile(pipelineStage+"item-1/inputs/data.myce-part", []byte("part"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := root.MkdirAll(pipelineJournal+"item-1.tmp/occupied", 0700); err != nil {
		t.Fatal(err)
	}
	proc.exit(contract.Exit{Signaled: true})
	select {
	case receipt := <-api.received:
		if !receipt.Abandoned || receipt.DeletedAt.IsZero() {
			t.Fatalf("expected abandoned item with cleanup: %+v", receipt)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("missing settlement")
	}
	if _, err := root.Lstat(pipelineStage + "item-1"); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("partial input survived deletion acknowledgement: %v", err)
	}
	h.cycle()
	report, ok := h.report(ref1)
	if !ok || report.Phase != contract.PhaseExited || report.Refused == nil || report.Cause == nil || report.Cause.Code != contract.CauseDiskHeadroom {
		t.Errorf("missing exit or disk hold during blocked settlement: %+v", report)
	}
	close(api.resume)
	h.until(func() bool { _, ok := h.api.result(); return ok }, true)
	result, _ := h.api.result()
	if result.Outcome != contract.OutcomeHostFault || result.Cause == nil || result.Cause.Code != contract.CauseDiskHeadroom {
		t.Fatalf("disk pressure should retry on fresh capacity: %+v", result)
	}
}

func TestPipelineSettlementPreservesOutputExecutability(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("requires Unix executable permission bits")
	}
	dir := t.TempDir()
	root, err := os.OpenRoot(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()
	ref := contract.AttemptRef{Job: "item", Attempt: 1}
	name, _ := attemptName(ref)
	item := pipelineDir + "/" + name
	if err := root.MkdirAll(item+"/outputs", 0700); err != nil {
		t.Fatal(err)
	}
	for file, mode := range map[string]fs.FileMode{"helper.sh": 0700, "data.txt": 0600} {
		if err := root.WriteFile(item+"/outputs/"+file, []byte("#!/bin/sh\nexit 0\n"), mode); err != nil {
			t.Fatal(err)
		}
	}
	now := time.Unix(100, 0)
	if err := pipelineWrite(root, pipelineJournal+name, pipelineItemJournal{Ref: ref, StagedAt: &now}); err != nil {
		t.Fatal(err)
	}
	if err := pipelineWrite(root, item+"/result.json", contract.PipelineTaskResult{Ref: ref, Reset: true}); err != nil {
		t.Fatal(err)
	}
	h := makeHarness(t)
	w := &worker{session: "successor", clock: h.clock, cfg: h.config()}
	replica := &attempt{
		ref:  contract.AttemptRef{Job: "resident", Attempt: 1},
		dirs: contract.AttemptDirs{Root: dir},
		launch: contract.Launch{Pipeline: &contract.PipelineLaunch{
			Outputs: map[string]string{"helper.sh": "", "data.txt": ""},
		}},
	}
	api := new(pipelineReceiver)
	finished, retire, err := w.finishPipelineItem(t.Context(), replica, api, root, ref, false, false)
	if err != nil || !finished || retire || api.got.Error != "" {
		t.Fatalf("item did not settle: finished=%t retire=%t err=%v settlement=%+v", finished, retire, err, api.got)
	}
	helper, data := api.got.Outputs["helper.sh"], api.got.Outputs["data.txt"]
	if helper.SHA256 == "" || helper.SHA256 != data.SHA256 || !helper.Executable || data.Executable {
		t.Fatalf("output metadata lost file mode: helper=%+v data=%+v", helper, data)
	}
}

func TestPipelineWriteRemovesTempWhenPublishFails(t *testing.T) {
	root, err := os.OpenRoot(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()
	if err := root.Mkdir("request", 0700); err != nil {
		t.Fatal(err)
	}
	if err := pipelineWrite(root, "request", "new request"); err == nil {
		t.Fatal("published file over a directory")
	}
	if _, err := root.Stat("request.tmp"); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("staged file after failed publication: %v", err)
	}
}

type pipelineCustodyReceiver struct {
	contract.PipelineControl
	root *os.Root
	path string
	t    *testing.T
}

func (p pipelineCustodyReceiver) SettlePipeline(_ context.Context, r contract.PipelineSettlement) error {
	if _, err := p.root.Stat(p.path); err != nil {
		p.t.Errorf("only local copy removed before the queue accepted custody: %v", err)
	}
	return context.Canceled
}

func TestPipelineKeepsOutputUntilQueueTakesCustody(t *testing.T) {
	dir := t.TempDir()
	root, err := os.OpenRoot(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()
	ref := contract.AttemptRef{Job: "item", Attempt: 1}
	name, _ := attemptName(ref)
	item := pipelineDir + "/" + name
	if err := root.MkdirAll(item+"/outputs", 0700); err != nil {
		t.Fatal(err)
	}
	path := item + "/outputs/report"
	if err := root.WriteFile(path, []byte("only copy"), 0600); err != nil {
		t.Fatal(err)
	}
	journal := pipelineItemJournal{Ref: ref, Settlement: &contract.PipelineSettlement{Ref: ref,
		Outputs: contract.FileManifest{"report": {SHA256: strings.Repeat("a", 64), SizeBytes: 9}}}}
	if err := pipelineWrite(root, pipelineJournal+name, journal); err != nil {
		t.Fatal(err)
	}
	w := &worker{clock: contract.NewFakeClock(time.Unix(100, 0))}
	replica := &attempt{ref: contract.AttemptRef{Job: "resident", Attempt: 1}, dirs: contract.AttemptDirs{Root: dir}}
	api := pipelineCustodyReceiver{root: root, path: path, t: t}
	if _, _, err := w.finishPipelineItem(t.Context(), replica, api, root, ref, false, false); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected interrupted settlement: %v", err)
	}
	if _, err := root.Stat(path); err != nil {
		t.Fatal(err)
	}
}

type pipelineResendReceiver struct {
	contract.PipelineControl
	t        *testing.T
	root     *os.Root
	path     string
	prepares int
	xfer     *fakeTransfer
}

func (p *pipelineResendReceiver) SettlePipeline(_ context.Context, r contract.PipelineSettlement) error {
	p.t.Helper()
	if r.DeletedAt.IsZero() {
		if !r.Custody {
			p.t.Fatal("preparation did not request custody")
		}
		if _, err := p.root.Stat(p.path); err != nil {
			p.t.Fatal(err)
		}
		p.prepares++
		if p.prepares == 1 {
			return &contract.APIError{Status: 503, Code: contract.CodeFileStoreBusy}
		}
		p.xfer.mu.Lock()
		data := string(p.xfer.blobs[r.Outputs["report"].SHA256])
		p.xfer.mu.Unlock()
		if data != "only copy" {
			p.t.Fatalf("stored result was not repaired: %q", data)
		}
		return nil
	}
	if r.Custody || p.prepares != 2 {
		p.t.Fatalf("deleted without the exact preparation: %+v", r)
	}
	if _, err := p.root.Stat(p.path); !errors.Is(err, fs.ErrNotExist) {
		p.t.Fatalf("acknowledged deletion while the output remained: %v", err)
	}
	return nil
}

func TestPipelineReuploadsBeforeDeletion(t *testing.T) {
	dir := t.TempDir()
	root, err := os.OpenRoot(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()
	ref := contract.AttemptRef{Job: "item", Attempt: 1}
	name, _ := attemptName(ref)
	item := pipelineDir + "/" + name
	if err := root.MkdirAll(item+"/outputs", 0700); err != nil {
		t.Fatal(err)
	}
	path := item + "/outputs/report"
	if err := root.WriteFile(path, []byte("only copy"), 0600); err != nil {
		t.Fatal(err)
	}
	h := makeHarness(t)
	w := &worker{clock: contract.SystemClock{}, cfg: h.config()}
	replica := &attempt{ref: contract.AttemptRef{Job: "resident", Attempt: 1}, dirs: contract.AttemptDirs{Root: dir},
		launch: contract.Launch{Pipeline: &contract.PipelineLaunch{Outputs: map[string]string{"report": "file"}}}}
	out := h.xfer.ref("only copy")
	delete(h.xfer.blobs, out.SHA256)
	if err := pipelineWrite(root, pipelineJournal+name, pipelineItemJournal{Ref: ref,
		Settlement: &contract.PipelineSettlement{Ref: ref, Outputs: contract.FileManifest{"report": out}}}); err != nil {
		t.Fatal(err)
	}
	api := &pipelineResendReceiver{t: t, root: root, path: path, xfer: h.xfer}
	done, retire, err := w.finishPipelineItem(t.Context(), replica, api, root, ref, false, false)
	if err != nil || !done || retire {
		t.Fatalf("repaired item did not settle: done=%t retire=%t err=%v", done, retire, err)
	}
}

type pipelineReviewQueue struct {
	*fakeAPI
	refusal   error
	refuseRef contract.AttemptRef
	received  chan contract.PipelineSettlement
}

func (p *pipelineReviewQueue) PullPipeline(context.Context, contract.PipelinePull) (contract.PipelineLeases, error) {
	return contract.PipelineLeases{}, nil
}

func (p *pipelineReviewQueue) SettlePipeline(_ context.Context, r contract.PipelineSettlement) error {
	if r.DeletedAt.IsZero() {
		if p.refuseRef.Job != "" && p.refuseRef != r.Ref {
			return nil
		}
		return p.refusal
	}
	p.received <- r
	return nil
}

func TestPipelineExitCompletesAfterSettlementRefusal(t *testing.T) {
	for _, tc := range []struct {
		name       string
		prepare    error
		upload     error
		badJournal bool
	}{
		{name: "previous queue", prepare: &contract.APIError{Status: 400, Code: "pipeline_invalid", Field: "deleted_at"}},
		{name: "finished item", prepare: contract.ErrStale},
		{name: "permanent upload error", upload: &contract.APIError{Status: 409, Code: "file_upload_conflict"}},
		{name: "unreadable journal", badJournal: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := makeHarness(t)
			api := &pipelineReviewQueue{fakeAPI: h.api, refusal: tc.prepare, received: make(chan contract.PipelineSettlement, 3)}
			cfg := h.config()
			cfg.API = api
			h.xfer.refuse = tc.upload
			h.bootWith(cfg)
			h.api.push(contract.CheckinReply{Directives: []contract.Directive{start(ref1, func(l *contract.Launch) {
				l.Pipeline = &contract.PipelineLaunch{Outputs: map[string]string{"report": "file"}}
			})}})
			h.cycle()
			h.until(h.phase(ref1, contract.PhaseRunning), false)
			proc := h.runner.proc(0)
			root, err := os.OpenRoot(proc.dirs.Root)
			if err != nil {
				t.Fatal(err)
			}
			defer root.Close()
			ref := contract.AttemptRef{Job: "item", Attempt: 1}
			path := pipelineDir + "/item-1"
			if err := root.MkdirAll(path+"/outputs", 0700); err != nil {
				t.Fatal(err)
			}
			if err := root.WriteFile(path+"/outputs/report", []byte("report"), 0600); err != nil {
				t.Fatal(err)
			}
			if err := pipelineWrite(root, path+"/result.json", contract.PipelineTaskResult{Ref: ref, Reset: true}); err != nil {
				t.Fatal(err)
			}
			if tc.badJournal {
				err = root.WriteFile(pipelineJournal+"item-1", []byte("{"), 0600)
			} else {
				err = pipelineWrite(root, pipelineJournal+"item-1", pipelineItemJournal{Ref: ref})
			}
			if err != nil {
				t.Fatal(err)
			}
			proc.exit(contract.Exit{Code: 37})
			h.until(func() bool { _, ok := h.api.result(); return ok }, true)
			if res, _ := h.api.result(); res.ExitCode == nil || *res.ExitCode != 37 {
				t.Fatalf("resident result lost: %+v", res)
			}
			if tc.badJournal {
				return
			}
			select {
			case r := <-api.received:
				if r.Custody || r.Ref != ref || (r.Error != "") != (tc.upload != nil) {
					t.Fatalf("unexpected deletion receipt: %+v", r)
				}
			default:
				t.Fatal("no deletion receipt")
			}
		})
	}
}

func TestPipelinePermanentHoldRefusal(t *testing.T) {
	for _, tc := range []struct {
		name  string
		items int
		live  bool
	}{
		{name: "after exit with two siblings", items: 3},
		{name: "while live", items: 1, live: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := makeHarness(t)
			api := &pipelineReviewQueue{
				fakeAPI: h.api, received: make(chan contract.PipelineSettlement, tc.items),
				refusal:   &contract.APIError{Status: 400, Code: "pipeline_invalid", Field: "outputs"},
				refuseRef: contract.AttemptRef{Job: "item-a", Attempt: 1},
			}
			cfg := h.config()
			cfg.API = api
			h.bootWith(cfg)
			h.api.push(contract.CheckinReply{Directives: []contract.Directive{start(ref1, func(l *contract.Launch) {
				l.NoRetainedData = true
				l.Pipeline = &contract.PipelineLaunch{Outputs: map[string]string{"report": "file"}}
			})}})
			h.cycle()
			h.until(h.phase(ref1, contract.PhaseRunning), false)
			proc := h.runner.proc(0)
			root, err := os.OpenRoot(proc.dirs.Root)
			if err != nil {
				t.Fatal(err)
			}
			defer root.Close()
			var request contract.PipelineRequest
			for _, name := range []string{"item-a", "item-b", "item-c"}[:tc.items] {
				ref := contract.AttemptRef{Job: name, Attempt: 1}
				dir, _ := attemptName(ref)
				if err := root.MkdirAll(pipelineDir+"/"+dir+"/outputs", 0700); err != nil {
					t.Fatal(err)
				}
				if err := root.WriteFile(pipelineDir+"/"+dir+"/outputs/report", []byte("report"), 0600); err != nil {
					t.Fatal(err)
				}
				journal := pipelineItemJournal{Ref: ref, Settlement: &contract.PipelineSettlement{
					Ref: ref, Outputs: contract.FileManifest{"report": h.xfer.ref("report")},
				}}
				if err := pipelineWrite(root, pipelineJournal+dir, journal); err != nil {
					t.Fatal(err)
				}
				request.Tasks = append(request.Tasks, contract.PipelineRequestTask{Ref: ref, Dir: dir})
			}
			if tc.live {
				if err := pipelineWrite(root, pipelineDir+"/request.json", request); err != nil {
					t.Fatal(err)
				}
				if err := pipelineWrite(root, pipelineDir+"/ready.json", contract.PipelineReady{Protocol: 1, MaxItems: 1}); err != nil {
					t.Fatal(err)
				}
				h.until(func() bool { terminated, killed, _ := proc.state(); return terminated+killed > 0 }, true)
			}
			proc.exit(contract.Exit{Code: 37})
			h.until(func() bool {
				_, completed := h.api.result()
				_, err := os.Stat(proc.dirs.Root)
				return completed && errors.Is(err, fs.ErrNotExist)
			}, true)
			got := map[contract.AttemptRef]bool{}
			for len(api.received) > 0 {
				receipt := <-api.received
				got[receipt.Ref] = receipt.Error == "" && !receipt.Abandoned && !receipt.DeletedAt.IsZero()
			}
			if got[api.refuseRef] || len(got) != tc.items-1 {
				t.Fatalf("expected deletion receipts for the siblings only: %+v", got)
			}
			for _, task := range request.Tasks[1:] {
				if !got[task.Ref] {
					t.Errorf("sibling did not settle: %v", task.Ref)
				}
			}
		})
	}
}

func TestPipelineRetiringResidentSettlesAfterReplacementFails(t *testing.T) {
	a := makeHarness(t)
	q := openContactQueue(t, a.clock)
	boot := func(h *harness, host string) {
		inv, err := h.prober.Inventory(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		inv.Sandbox = []string{"bwrap"}
		h.prober.inv = &inv
		h.prober.set(func(s *contract.Sample) {
			s.FreeCPUs = 8
			s.Pools = []contract.Pool{{Name: "ram", CapacityBytes: 16 << 30, FreeBytes: 12 << 30}}
		})
		cfg := h.config()
		cfg.API, cfg.Node.Host = q, host
		h.bootWith(cfg)
	}
	boot(a, "original")
	workers := []*harness{a}
	step := func() {
		t.Helper()
		for _, h := range workers {
			h.recorded()
		}
		a.clock.Advance(contract.IdlePeriod)
		if err := q.Tick(t.Context()); err != nil {
			t.Fatal(err)
		}
		for _, h := range workers {
			h.cycle()
		}
	}
	step()
	job, err := q.Submit(t.Context(), contract.SubmitRequest{Spec: contract.Spec{
		Name: "replacement", Project: "example", SubmissionKey: "replacement", Pipeline: &contract.PipelineSpec{
			Stages: []contract.PipelineStage{{Name: "stage", Batch: contract.PipelineBatch{Protocol: 1, MaxItems: 1}, Job: contract.Spec{
				Run: contract.RunSpec{Command: []string{"true"}}, Outputs: map[string]string{"report": "file"},
			}}},
			Tasks: []contract.PipelineTask{{Key: "first"}, {Key: "second"}},
		},
	}})
	if err != nil {
		t.Fatal(err)
	}
	waitProcess := func(h *harness, host string) *fakeProc {
		t.Helper()
		for range 300 {
			var proc *fakeProc
			h.runner.mu.Lock()
			if len(h.runner.procs) > 0 {
				proc = h.runner.procs[0]
			}
			h.runner.mu.Unlock()
			if proc != nil && h.phase(proc.ref, contract.PhaseRunning)() {
				return proc
			}
			step()
			time.Sleep(time.Millisecond)
		}
		view, err := q.View(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		for _, row := range view.Jobs {
			t.Logf("job %s: %s (%s) on %s", row.ID, row.State, row.Reason, row.Machine)
		}
		t.Fatalf("resident never ran on %s", host)
		return nil
	}
	original := waitProcess(a, "original")
	hold := make(chan struct{})
	unhold := sync.OnceFunc(func() { close(hold) })
	t.Cleanup(unhold)
	original.mu.Lock()
	original.killHold = hold
	original.mu.Unlock()
	lease, err := q.PullPipeline(t.Context(), contract.PipelinePull{PipelineWorker: contract.PipelineWorker{
		Replica: original.ref, Machine: "original", Session: a.w.session,
	}, Ready: contract.PipelineReady{Protocol: 1, MaxItems: 1}})
	if err != nil || len(lease.Tasks) != 1 {
		t.Fatalf("original lease: %+v, %v", lease, err)
	}
	item := lease.Tasks[0].Ref
	if _, err := q.SetHostOff(t.Context(), contract.HostOff{Machine: "original", Off: true, Stop: true}); err != nil {
		t.Fatal(err)
	}
	b := makeHarness(t)
	b.clock, b.prober.clock = a.clock, a.clock
	boot(b, "replacement")
	workers = append(workers, b)
	replacement := waitProcess(b, "replacement")
	// Publish the replacement's fault at a fixed point in the scenario.
	// Its runtime is unrelated to the retiring worker's late settlement.
	started := b.clock.Now()
	if err := q.Complete(t.Context(), contract.AttemptResult{
		Ref: replacement.ref, Machine: "replacement", Session: b.w.session, StartedAt: &started,
		Outcome: contract.OutcomeJobFault,
		Cause:   &contract.Cause{Operation: "run", Class: "job", Code: "resident_protocol"},
	}); err != nil {
		t.Fatal(err)
	}
	read := func(id string) contract.Job {
		row, err := q.Job(t.Context(), id)
		if err != nil {
			t.Fatal(err)
		}
		return row
	}
	if got := read(item.Job); got.State != contract.StateFailed {
		t.Fatalf("replacement failure left the leased item %s: %s", got.State, got.Reason)
	}
	if got := read(job.ID); got.State != contract.StateFailed {
		t.Fatalf("replacement failure did not settle its pipeline: %s", got.State)
	}
	root, err := os.OpenRoot(original.dirs.Root)
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()
	name, _ := attemptName(item)
	dir := pipelineDir + "/" + name
	if err := root.MkdirAll(dir+"/outputs", 0700); err != nil {
		t.Fatal(err)
	}
	if err := root.WriteFile(dir+"/outputs/report", []byte("report"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := pipelineWrite(root, dir+"/result.json", contract.PipelineTaskResult{Ref: item, Reset: true}); err != nil {
		t.Fatal(err)
	}
	if err := pipelineWrite(root, pipelineJournal+name, pipelineItemJournal{Ref: item}); err != nil {
		t.Fatal(err)
	}
	original.exit(contract.Exit{Code: 15})
	unhold()
	a.wait(func() bool {
		return read(original.ref.Job).ReleasedAttempts[original.ref.Attempt] == "original"
	}, false, step)
	if got := read(item.Job); got.Pipeline.Attempts[0].DeletedAt == nil {
		t.Fatal("the retiring worker did not send the item's deletion receipt")
	}
}

func TestPipelinePreparationRecovery(t *testing.T) {
	for _, tc := range []struct {
		name, data string
		refusal    *contract.APIError
	}{
		{name: "missing original", refusal: &contract.APIError{Status: 503, Code: contract.CodeFileStoreBusy}},
		{name: "changed original", data: "changed", refusal: &contract.APIError{Status: 503, Code: contract.CodeFileStoreBusy}},
		{name: "hold refused", data: "original", refusal: &contract.APIError{Status: 401}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := makeHarness(t)
			w := &worker{clock: contract.SystemClock{}, cfg: h.config()}
			root, err := os.OpenRoot(h.root)
			if err != nil {
				t.Fatal(err)
			}
			defer root.Close()
			ref := contract.AttemptRef{Job: "item", Attempt: 1}
			item := pipelineDir + "/item-1"
			path := item + "/outputs/report"
			if err := root.MkdirAll(item+"/outputs", 0700); err != nil {
				t.Fatal(err)
			}
			if tc.data != "" {
				if err := root.WriteFile(path, []byte(tc.data), 0600); err != nil {
					t.Fatal(err)
				}
			}
			out := h.xfer.ref("original")
			delete(h.xfer.blobs, out.SHA256)
			journal := pipelineItemJournal{Ref: ref, Settlement: &contract.PipelineSettlement{
				Ref: ref, Outputs: contract.FileManifest{"report": out},
			}}
			if err := pipelineWrite(root, pipelineJournal+"item-1", journal); err != nil {
				t.Fatal(err)
			}
			a := &attempt{dirs: contract.AttemptDirs{Root: h.root}, launch: contract.Launch{
				Logs: "none", Pipeline: &contract.PipelineLaunch{Outputs: map[string]string{"report": "file"}},
			}}
			api := &pipelineReviewQueue{refusal: tc.refusal, received: make(chan contract.PipelineSettlement, 2)}
			ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
			defer cancel()
			done, _, err := w.finishPipelineItem(ctx, a, api, root, ref, true, false)
			if tc.refusal.Status == 401 {
				if done || !errors.Is(err, tc.refusal) {
					t.Fatalf("hold refusal changed settlement: done=%t, err=%v", done, err)
				}
				if _, err := root.Stat(path); err != nil {
					t.Fatal(err)
				}
				if _, err := root.Stat(pipelineJournal + "item-1"); err != nil {
					t.Fatal(err)
				}
				api.refusal = nil
				done, _, err = w.finishPipelineItem(t.Context(), a, api, root, ref, true, false)
			}
			if err != nil || !done {
				t.Fatalf("item held after recovery: done=%t, err=%v", done, err)
			}
			var r contract.PipelineSettlement
			select {
			case r = <-api.received:
			default:
				t.Fatal("no deletion receipt")
			}
			if tc.refusal.Status == 401 {
				if r.Error != "" || r.Abandoned || !maps.Equal(r.Outputs, journal.Settlement.Outputs) {
					t.Fatalf("lost good result: %+v", r)
				}
			} else if !r.Abandoned || len(r.Outputs) != 0 {
				t.Fatalf("lost result should rerun: %+v", r)
			}
			if _, err := root.Stat(item); !errors.Is(err, fs.ErrNotExist) {
				t.Fatalf("item tree survived: %v", err)
			}
		})
	}
}

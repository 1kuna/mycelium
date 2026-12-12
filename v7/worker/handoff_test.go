package worker

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"runtime"
	"testing"
	"testing/synctest"
	"time"

	"mycelium/v7/contract"
)

// Existing standalone recovery fixtures create records without a running worker.
func writeRecord(root string, rec record) error {
	w := worker{cfg: Config{Node: contract.NodeConfig{StateRoot: root}}}
	return w.writeRecord(rec)
}

type roundAPI struct {
	*fakeAPI
	term uint64
	sent contract.Checkin
	edit func(*contract.CheckinReply)
}

func (api *roundAPI) Checkin(ctx context.Context, c contract.Checkin) (contract.CheckinReply, error) {
	api.sent = c
	reply, err := api.fakeAPI.Checkin(ctx, c)
	if err != nil {
		return reply, err
	}
	reply.Binding = &contract.CheckinBinding{
		Cluster: "test", Machine: c.Machine, Ledger: c.Ledger,
		Session: c.Session, Round: c.Round, Term: api.term,
	}
	if api.edit != nil {
		api.edit(&reply)
	}
	return reply, nil
}

func replicatedWorker(t *testing.T) (*harness, *roundAPI) {
	h := newHarness(t)
	h.stop()
	h.w.wg.Wait()
	h.root = t.TempDir()
	h.api.custodyProofs = true
	api := &roundAPI{fakeAPI: h.api, term: 4}
	h.bootReplicated(api)
	return h, api
}

func (h *harness) bootReplicated(api *roundAPI) {
	h.t.Helper()
	cfg := h.config()
	cfg.Cluster, cfg.API = "test", api
	w, err := newWorker(cfg)
	if err != nil {
		h.t.Fatal(err)
	}
	ctx, stop := context.WithCancel(h.t.Context())
	h.t.Cleanup(func() { stop(); w.wg.Wait() })
	if err := w.start(ctx); err != nil {
		h.t.Fatal(err)
	}
	h.ctx, h.stop, h.w = ctx, stop, w
}

func (h *harness) crash() {
	h.stop()
	h.w.wg.Wait()
	h.clock.Advance(time.Minute)
}

func (h *harness) expectBound(want bool) {
	h.t.Helper()
	select {
	case <-h.w.bound:
		if !want {
			h.t.Fatal("bound before a confirmed fresh reply")
		}
	default:
		if want {
			h.t.Fatal("worker failed to bind")
		}
	}
}

func packet(t *testing.T, c contract.Checkin) string {
	t.Helper()
	data, err := json.Marshal(c)
	if err != nil {
		t.Fatal(err)
	}
	return string(data)
}

func TestReplicatedHandoff(t *testing.T) {
	for _, failure := range []string{"before-commit", "lost-reply", "confirm-failed"} {
		t.Run(failure, func(t *testing.T) {
			h, api := replicatedWorker(t)
			h.cycle()
			h.expectBound(true)
			first := h.w.session
			h.crash()
			h.bootReplicated(api)
			second := h.w.session
			block := h.w.handoffPath() + ".tmp"
			switch failure {
			case "before-commit":
				api.offline = true
			case "lost-reply":
				api.drop = 1
			case "confirm-failed":
				api.edit = func(r *contract.CheckinReply) {
					if err := os.Mkdir(block, 0o700); err != nil {
						t.Fatal(err)
					}
					r.Directives = []contract.Directive{start(ref1)}
				}
			}
			h.cycle()
			h.expectBound(false)
			if !h.gone(ref1)() {
				t.Fatal("acted before durable confirmation")
			}
			committed := failure != "before-commit"
			if committed && (api.session != second || api.last().PreviousSession != first) {
				t.Fatal("second handoff did not commit")
			}
			if failure == "confirm-failed" {
				if err := os.Remove(block); err != nil {
					t.Fatal(err)
				}
			}
			original := packet(t, api.sent)
			h.crash()
			h.bootReplicated(api)
			third := h.w.session
			api.offline = false
			api.edit = func(r *contract.CheckinReply) {
				r.Binding.Replayed = committed
				r.Directives = []contract.Directive{start(ref1)}
			}
			h.cycle()
			if packet(t, api.last()) != original || api.session != second {
				t.Fatal("restart failed to resolve the exact pending handoff")
			}
			h.expectBound(false)
			if !h.gone(ref1)() {
				t.Fatal("acted on a predecessor's reply")
			}
			api.edit = nil
			h.cycle()
			h.expectBound(true)
			if c := api.last(); api.session != third || c.PreviousSession != second || c.Round != 1 || c.Inventory == nil {
				t.Fatal("successor skipped the committed predecessor or its own inventory")
			}
			h.cycle()
			if c := api.last(); c.Round != 2 || c.PreviousSession != "" {
				t.Fatal("handoff did not settle")
			}
		})
	}
}

func TestReplicatedReplyBinding(t *testing.T) {
	for name, change := range map[string]func(*contract.CheckinReply){
		"missing": func(r *contract.CheckinReply) { r.Binding = nil },
		"cluster": func(r *contract.CheckinReply) { r.Binding.Cluster = "other" },
		"machine": func(r *contract.CheckinReply) { r.Binding.Machine = "other" },
		"ledger":  func(r *contract.CheckinReply) { r.Binding.Ledger = "other" },
		"session": func(r *contract.CheckinReply) { r.Binding.Session = "other" },
		"round":   func(r *contract.CheckinReply) { r.Binding.Round++ },
		"term":    func(r *contract.CheckinReply) { r.Binding.Term = 0 },
		"proofs":  func(r *contract.CheckinReply) { r.CustodyProofs = false },
	} {
		t.Run(name, func(t *testing.T) {
			h, api := replicatedWorker(t)
			api.edit = change
			h.cycle()
			h.expectBound(false)
			api.edit = nil
			h.cycle()
			h.expectBound(true)
		})
	}
}

func TestReplicatedRoundRetry(t *testing.T) {
	h, api := replicatedWorker(t)
	api.drop = 1
	h.w.cycle(h.ctx)
	want := packet(t, api.last())
	h.clock.Advance(time.Minute)
	api.edit = func(r *contract.CheckinReply) {
		r.Binding.Replayed = true
		r.Directives = []contract.Directive{start(ref1)}
	}
	h.cycle()
	if packet(t, api.last()) != want {
		t.Fatal("retry changed the outstanding inventory")
	}
	h.expectBound(false)
	if !h.gone(ref1)() {
		t.Fatal("acted on a replayed directive")
	}
	api.edit = nil
	api.term++
	h.cycle()
	h.expectBound(true)
	if c := api.last(); c.Round != 2 || c.Sample.At.IsZero() {
		t.Fatal("receipt did not advance to a fresh sample")
	}
	h.crash()
	h.bootReplicated(api)
	api.term--
	h.cycle()
	h.expectBound(false)
	api.term++
	h.cycle()
	h.expectBound(true)
}

func TestReplicatedHandoffIdentity(t *testing.T) {
	h, api := replicatedWorker(t)
	h.cycle()
	h.crash()
	for _, field := range []string{"cluster", "machine", "ledger"} {
		cfg := h.w.cfg
		switch field {
		case "cluster":
			cfg.Cluster = "other"
		case "machine":
			cfg.Node.Host = "other"
		case "ledger":
			if err := os.Remove(filepath.Join(custodyDir(h.root), ledgerName)); err != nil {
				t.Fatal(err)
			}
		}
		w, err := newWorker(cfg)
		if err != nil {
			t.Fatal(err)
		}
		if err := w.start(t.Context()); err == nil {
			t.Fatalf("accepted handoff for a different %s", field)
		}
	}
	if len(api.checkins) != 1 {
		t.Fatal("sent inventory from a mismatched ledger")
	}
}

func TestReplicatedJournalSync(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("Linux rejects fsync on the null device")
	}
	h, api := replicatedWorker(t)
	// The temporary file accepts writes but cannot be synced.
	block := h.w.handoffPath() + ".tmp"
	if err := os.Symlink(os.DevNull, block); err != nil {
		t.Fatal(err)
	}
	h.cycle()
	if len(api.checkins) != 0 {
		t.Fatal("sent handoff without syncing the intent")
	}
	h.cycle()
	h.expectBound(true)
	if err := os.Symlink(os.DevNull, recordPath(h.root, ref1)+".tmp"); err != nil {
		t.Fatal(err)
	}
	api.push(contract.CheckinReply{Directives: []contract.Directive{start(ref1)}})
	h.cycle()
	if !h.phase(ref1, contract.PhaseRefused)() {
		t.Fatal("allowed staging without syncing launch custody")
	}
}

func TestReplicatedLedgerDuringCheckin(t *testing.T) {
	h, api := replicatedWorker(t)
	path := filepath.Join(custodyDir(h.root), ledgerName)
	api.edit = func(*contract.CheckinReply) {
		if err := os.Remove(path); err != nil {
			t.Fatal(err)
		}
	}
	h.cycle()
	h.expectBound(false)
	api.edit = nil
	h.cycle()
	if len(api.checkins) != 1 {
		t.Fatal("retried a complete inventory after losing its ledger")
	}
	if err := os.WriteFile(path, []byte(h.w.ledger), 0o600); err != nil {
		t.Fatal(err)
	}
	h.cycle()
	h.expectBound(true)
	api.forgot = true
	h.cycle()
	h.cycle()
	if c := api.last(); c.Inventory == nil || c.Round != 3 {
		t.Fatal("refused round did not refresh inventory")
	}
}

func TestReplicatedRebindFailure(t *testing.T) {
	h, api := replicatedWorker(t)
	api.push(contract.CheckinReply{Directives: []contract.Directive{start(ref1)}})
	h.cycle()
	h.until(h.phase(ref1, contract.PhaseRunning), false)
	h.runner.adopt[ref1] = h.runner.proc(0)
	h.crash()
	h.bootReplicated(api)
	block := recordPath(h.root, ref1) + ".tmp"
	if err := os.Mkdir(block, 0o700); err != nil {
		t.Fatal(err)
	}
	h.cycle()
	h.expectBound(false)
	if err := os.Remove(block); err != nil {
		t.Fatal(err)
	}
	h.cycle()
	h.expectBound(true)
	recs, err := readRecords(h.root)
	if err != nil || len(recs) != 1 || recs[0].Session != h.w.session || h.runner.count() != 1 {
		t.Fatalf("failed to rebind the running attempt exactly once: %v", err)
	}
}

func TestReplicatedResultAndRelease(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h, api := replicatedWorker(t)
		api.push(contract.CheckinReply{Directives: []contract.Directive{start(ref1)}})
		h.cycle()
		synctest.Wait()
		block := recordPath(h.root, ref1) + ".tmp"
		failWrite := func() {
			if err := os.Mkdir(block, 0o700); err != nil {
				t.Fatal(err)
			}
		}
		retry := func() {
			if err := os.Remove(block); err != nil {
				t.Fatal(err)
			}
			h.clock.Advance(firstPeriod)
			synctest.Wait()
		}
		failWrite()
		h.runner.proc(0).exit(contract.Exit{})
		synctest.Wait()
		if _, ok := api.result(); ok {
			t.Fatal("delivered a result before recording it")
		}
		retry()
		if _, ok := api.result(); !ok {
			t.Fatal("lost the result on retry")
		}
		failWrite()
		api.push(contract.CheckinReply{Directives: []contract.Directive{{Ref: ref1, Action: contract.ActRelease}}})
		h.cycle()
		synctest.Wait()
		if !h.phase(ref1, contract.PhaseExited)() {
			t.Fatal("released custody before recording it")
		}
		retry()
		if !h.phase(ref1, contract.PhaseReleased)() {
			t.Fatal("lost release on retry")
		}
		api.drop = 1
		h.cycle()
		if h.gone(ref1)() {
			t.Fatal("forgot release before acknowledgement")
		}
		api.edit = func(r *contract.CheckinReply) { r.Binding.Replayed = true }
		h.cycle()
		if !h.gone(ref1)() {
			t.Fatal("missed the replayed release acknowledgement")
		}
	})
}

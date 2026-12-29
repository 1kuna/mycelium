package worker

import (
	"bytes"
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"mycelium/v7/contract"
)

func TestConfirmedLogPrefixIsReclaimedAcrossRestart(t *testing.T) {
	root := t.TempDir()
	api := &fakeAPI{session: "worker", loseLogReply: true}
	w := &worker{cfg: Config{API: api}, session: api.session}
	sp, err := openSpool(root)
	if err != nil {
		t.Fatal(err)
	}
	defer sp.close()
	a := &attempt{ref: ref1, spool: sp}
	sent := strings.Repeat("x", 9<<20)
	if _, err := sp.Write([]byte(sent)); err != nil {
		t.Fatal(err)
	}
	// The first reply is lost. Keep the chunk until the next contact can
	// establish the stored offset.
	if err := w.flushAttempt(t.Context(), a, false); err == nil {
		t.Fatal("expected lost log reply")
	}
	assertPrefix := func(want byte) {
		t.Helper()
		f, err := os.Open(filepath.Join(root, "log"))
		if err != nil {
			t.Fatal(err)
		}
		defer f.Close()
		first := make([]byte, 4096)
		if _, err := f.ReadAt(first, 0); err != nil || !bytes.Equal(first, bytes.Repeat([]byte{want}, len(first))) {
			t.Fatalf("log prefix was not %d: %v", want, err)
		}
	}
	assertPrefix('x')
	if err := w.flushAttempt(t.Context(), a, true); err != nil {
		t.Fatal(err)
	}
	assertPrefix(0)

	// Output from an offline interval must survive even if the fast
	// cursor file is absent at restart.
	const later = "while offline\n"
	if _, err := sp.Write([]byte(later)); err != nil {
		t.Fatal(err)
	}
	sp.close()
	if err := os.Remove(filepath.Join(root, contract.LogSentFile)); err != nil {
		t.Fatal(err)
	}
	sp, err = openSpool(root)
	if err != nil {
		t.Fatal(err)
	}
	defer sp.close()
	a.spool = sp
	if err := w.flushAttempt(t.Context(), a, true); err != nil {
		t.Fatal(err)
	}
	if got := strings.Join(api.logs, ""); got != sent+later {
		t.Fatalf("log after restart: got %d bytes, want %d", len(got), len(sent)+len(later))
	}
}

func TestRegularLogFlushSendsOneChunk(t *testing.T) {
	root := t.TempDir()
	api := &fakeAPI{session: "worker"}
	w := &worker{cfg: Config{API: api}, session: api.session}
	sp, err := openSpool(root)
	if err != nil {
		t.Fatal(err)
	}
	defer sp.close()
	a := &attempt{ref: ref1, spool: sp}
	if _, err := sp.Write(bytes.Repeat([]byte{'a'}, 9<<20)); err != nil {
		t.Fatal(err)
	}
	if err := w.flushAttempt(t.Context(), a, false); err != nil {
		t.Fatal(err)
	}
	if len(api.logs) != 1 || len(api.logs[0]) != contract.LogSpanLimit {
		t.Fatalf("one wake sent %d chunks", len(api.logs))
	}
}

type gapLogAPI struct {
	*fakeAPI
	end  int64
	from *int64
	text string
}

func (api *gapLogAPI) AppendLogs(_ context.Context, b contract.LogBatch) error {
	s := b.Chunks[0].Span
	// The fixture also runs against workers built before SkipFrom existed.
	wire, err := json.Marshal(s)
	if err != nil {
		return err
	}
	var gap struct {
		From *int64 `json:"skip_from"`
	}
	if err := json.Unmarshal(wire, &gap); err != nil {
		return err
	}
	from := s.Offset
	if gap.From != nil {
		from = *gap.From
	}
	if from != api.end {
		end := api.end
		return &contract.APIError{Code: contract.LogCursorConflict, Status: 409, LogOffset: &end}
	}
	api.end = s.Offset + s.Count
	api.from, api.text = gap.From, string(s.Data)
	return nil
}

func TestLogContinuesAfterQueueRollsBackPastReclaimedPrefix(t *testing.T) {
	sp, err := openSpool(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer sp.close()
	const reclaimed = 8 << 20
	if err := sp.f.Truncate(reclaimed); err != nil {
		t.Fatal(err)
	}
	sp.size, sp.sent, sp.reclaimed = reclaimed, reclaimed, reclaimed
	const later = "retained after rollback\n"
	if _, err := sp.Write([]byte(later)); err != nil {
		t.Fatal(err)
	}
	api := &gapLogAPI{end: 7 << 20}
	w := &worker{cfg: Config{API: api}}
	if err := w.flushAttempt(t.Context(), &attempt{ref: ref1, spool: sp}, true); err != nil {
		t.Fatal(err)
	}
	if api.from == nil || *api.from != 7<<20 || api.end != reclaimed+int64(len(later)) || api.text != later {
		t.Fatalf("queue got end %d and output %q", api.end, api.text)
	}
}

type oldLogAPI struct {
	*fakeAPI
	rejectedGap bool
}

func (api *oldLogAPI) AppendLogs(ctx context.Context, b contract.LogBatch) error {
	span := b.Chunks[0].Span
	if span.Count == 0 {
		api.rejectedGap = span.SkipFrom != nil
		return &contract.APIError{Status: 400, Code: contract.CodeRequestInvalid}
	}
	return api.fakeAPI.AppendLogs(ctx, b)
}

func TestOlderQueueReceivesResultAfterRejectingFinalLogGap(t *testing.T) {
	sp, err := openSpool(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer sp.close()
	if _, err := sp.Write([]byte("before the disk filled\n")); err != nil {
		t.Fatal(err)
	}
	sp.dropped = 42
	api := &oldLogAPI{fakeAPI: &fakeAPI{session: "worker", ev: &events{}}}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	bound := make(chan struct{})
	close(bound)
	w := &worker{cfg: Config{API: api}, ctx: t.Context(), session: api.session, bound: bound}
	a := &attempt{ctx: ctx, cancel: cancel, ref: ref1, spool: sp}
	result := contract.AttemptResult{Ref: ref1, Success: true, Outcome: contract.OutcomeAccepted}
	w.deliver(a, result)
	if !api.rejectedGap || len(api.results) != 1 || api.results[0].Ref != ref1 || !api.results[0].Success {
		t.Fatalf("older queue rejected final gap: %t, received results: %+v", api.rejectedGap, api.results)
	}
}

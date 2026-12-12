package files

import (
	"bytes"
	"errors"
	"io"
	"net/http"
	"testing"

	"mycelium/v7/contract"
	"mycelium/v7/internal/command"
)

func TestCommandRestoreRefusal(t *testing.T) {
	s, cold, _, _ := coldFixture(t)
	legacy, err := OpenStore(cold.path, 1)
	if err != nil {
		t.Fatal(err)
	}
	ref := refOf([]byte("partly uploaded"))
	seedUpload(t, legacy, ref, "part")
	if err := cold.RestoreUploads(); err != nil {
		t.Fatal(err)
	}
	// Retry the same legacy upload with three different capacity verdicts.
	for _, tc := range []struct {
		above, reserved, refused uint64
		remedy                   string
	}{
		{10, 0, 0, "Reduce the input or output size to fit above the file-store floor"},
		{20, 10, 0, "Wait for active uploads to release their reservations"},
		{20, 0, uint64(ref.SizeBytes), "free"},
	} {
		in, err := (command.Event{Op: command.RestoreUpload, Ordinal: 1}).Input()
		if err != nil {
			t.Fatal(err)
		}
		s.disk = func(string) (uint64, uint64, error) { return s.floor, s.floor + tc.above, nil }
		s.inflight = tc.reserved
		var wire bytes.Buffer
		OnCapacityRefused(func(stage, remedy string, n uint64) {
			facts := command.Facts{Executor: 1, Canonicalizer: 1}
			if err := facts.SetRefusal(in.Op, 7, stage, remedy, n); err != nil {
				t.Fatal(err)
			}
			if err := in.Encode(&wire, http.NoBody, facts); err != nil {
				t.Fatal(err)
			}
		})(s)
		var api *contract.APIError
		if err := cold.restoreUploads(t.Context()); !errors.As(err, &api) || api.Code != contract.CodeFileStoreCapacity {
			t.Fatalf("restore: %v", err)
		}
		got, facts, err := command.Decode(io.Discard, &wire)
		if err != nil || got != in || facts.StoreMachine != 7 {
			t.Fatalf("restore callback: %v", err)
		}
		req, err := facts.RefusalRequest(got.Op, "queue")
		want := command.Request{Op: command.RecordStoreRefusal, First: "queue", Second: "upload_restore", Third: tc.remedy, RefusedBytes: tc.refused}
		if err != nil || req != want {
			t.Fatalf("lost restore remedy: %+v want %+v: %v", req, want, err)
		}
	}
}

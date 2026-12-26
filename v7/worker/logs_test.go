package worker

import (
	"errors"
	"io"
	"os"
	"testing"
)

func TestTruncatedLogSpoolSendsNoInventedBytes(t *testing.T) {
	s, err := openSpool(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(s.close)
	if _, err := s.Write([]byte("first line\nsecond line\n")); err != nil {
		t.Fatal(err)
	}
	if err := os.Truncate(s.path, int64(len("first line\n"))); err != nil {
		t.Fatal(err)
	}
	api := &fakeAPI{}
	w := &worker{cfg: Config{API: api}}
	a := &attempt{ref: ref1, spool: s}
	err = w.flushAttempt(t.Context(), a, true)
	if len(api.logs) != 0 || s.sent != 0 {
		t.Fatalf("truncated spool sent %q and advanced to %d", api.logs, s.sent)
	}
	if !errors.Is(err, errSpool) || !errors.Is(err, io.ErrUnexpectedEOF) || retryable(err) {
		t.Fatalf("expected a local short-read error that allows result delivery, got %v", err)
	}
}

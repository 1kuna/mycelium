package paged

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http/httptest"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"

	"mycelium/v7/contract"
)

type boundedSink struct{ bytes.Buffer }

func (w *boundedSink) Write(p []byte) (int, error) {
	if len(p) > PageSize {
		return 0, ErrCorrupt
	}
	return w.Buffer.Write(p)
}

func TestPagedLogWire(t *testing.T) {
	s := open(t, t.TempDir())
	texts := []string{
		"", strings.Repeat("<", PageSize), strings.Repeat("x", PageSize-1) + "🍄\n\\\"<>&\x00",
		strings.Repeat("界", PageSize) + "\u2028\u2029", "\xff\xe2\x82",
	}
	var logs []contract.Log
	update(t, s, func(b *Batch) error {
		for i, text := range texts {
			key := Key{Space: Log, Owner: 7, Seq: uint64(i + 1)}
			logs = append(logs, contract.Log{Seq: int64(key.Seq), Attempt: 3, Text: text})
			if err := b.Put(key, 3, int64(len(text)), strings.NewReader(text)); err != nil {
				return err
			}
		}
		return put(b, Key{Space: Log, Owner: 8, Seq: 1}, "another job")
	})
	for _, after := range []int{0, 1, len(logs)} {
		var expected bytes.Buffer
		if err := json.NewEncoder(&expected).Encode(logs[after:]); err != nil {
			t.Fatal(err)
		}
		var wire boundedSink
		if err := s.Read(t.Context(), func(v *View) error { return v.logs(&wire, 7, uint64(after)) }); err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(wire.Bytes(), expected.Bytes()) {
			t.Fatalf("changed log wire after %d: %d vs %d", after, wire.Len(), expected.Len())
		}
		var row strings.Builder
		cursor, err := consumeLogs(&wire, int64(after), func(seq, attempt int64, text string, last bool) error {
			row.WriteString(text)
			if last {
				encoded, _ := json.Marshal(texts[seq-1])
				var want string
				if err := json.Unmarshal(encoded, &want); err != nil || row.String() != want || attempt != 3 {
					return ErrCorrupt
				}
				row.Reset()
			}
			return nil
		})
		if err != nil || cursor != int64(len(logs)) {
			t.Fatalf("incomplete wire: %d %v", cursor, err)
		}
	}
	checkReleased(t, s)
}

func TestPagedReadDeadline(t *testing.T) {
	s := open(t, t.TempDir())
	s.limits.Lifetime = time.Millisecond
	err := s.Read(t.Context(), func(v *View) error {
		<-v.ctx.Done()
		_, err := v.Next(Key{})
		return err
	})
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expired reader: %v", err)
	}
	checkReleased(t, s)
}

func TestPagedReadBarrier(t *testing.T) {
	s := open(t, t.TempDir())
	handler := s.Logs(func(context.Context, string) (uint64, uint64, error) { return 1, 1, nil })
	srv := httptest.NewServer(handler)
	defer srv.Close()
	for after, status := range map[string]int{"-1": 400, "0": 503} {
		resp, err := srv.Client().Get(srv.URL + "/api/jobs/job/logs?after=" + after)
		if err != nil {
			t.Fatal(err)
		}
		io.Copy(io.Discard, resp.Body)
		resp.Body.Close()
		if resp.StatusCode != status {
			t.Fatalf("cursor %s: %d", after, resp.StatusCode)
		}
	}
	checkReleased(t, s)
}

func TestPagedUnknownLogs(t *testing.T) {
	want, err := os.ReadFile("../../../docs/schemas/examples/error-job-unknown.json")
	if err != nil {
		t.Fatal(err)
	}
	var compact bytes.Buffer
	if err := json.Compact(&compact, want); err != nil {
		t.Fatal(err)
	}
	s := open(t, t.TempDir())
	for _, missing := range []error{ErrMissing, &contract.APIError{Status: 404, Code: contract.CodeJobUnknown}} {
		leader := httptest.NewServer(s.Logs(func(context.Context, string) (uint64, uint64, error) {
			return 0, 0, missing
		}))
		defer leader.Close()
		peer := httptest.NewServer(s.ForwardLogs(leader.URL, leader.Client()))
		defer peer.Close()
		for _, server := range []*httptest.Server{leader, peer} {
			resp, err := server.Client().Get(server.URL + "/api/jobs/example-unknown-id/logs")
			if err != nil {
				t.Fatal(err)
			}
			data, err := io.ReadAll(resp.Body)
			resp.Body.Close()
			if err != nil || resp.StatusCode != 404 || resp.Header.Get("X-Myce-Error-Code") != contract.CodeJobUnknown ||
				!bytes.Equal(bytes.TrimSpace(data), compact.Bytes()) {
				t.Fatalf("unknown job: %d %s %v", resp.StatusCode, data, err)
			}
		}
	}
}

func TestPagedLogErrorCodes(t *testing.T) {
	s := open(t, t.TempDir())
	leader := httptest.NewServer(s.Logs(func(context.Context, string) (uint64, uint64, error) {
		return 0, 0, ErrBusy
	}))
	defer leader.Close()
	peer := httptest.NewServer(s.ForwardLogs(leader.URL, leader.Client()))
	defer peer.Close()
	check := func(server *httptest.Server, after string, status int, code string) {
		t.Helper()
		resp, err := server.Client().Get(server.URL + "/api/jobs/example/logs?after=" + after)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		var body struct{ Code string }
		if err := json.NewDecoder(resp.Body).Decode(&body); err != nil || body.Code != code ||
			resp.StatusCode != status || resp.Header.Get("X-Myce-Error-Code") != code {
			t.Fatalf("log error %s: %d %v %s %v", code, resp.StatusCode, resp.Header, body.Code, err)
		}
	}
	for _, server := range []*httptest.Server{leader, peer} {
		check(server, "-1", 400, "job_logs_invalid_cursor")
		check(server, "0", 503, "status_unavailable")
	}
	leader.Close()
	check(peer, "0", 503, "status_unavailable")
}

// Exercise the wire format across short reads and interrupted responses.
// Text fragments are provisional until complete. On a broken
// stream discard the unfinished row and request after the returned cursor.
func consumeLogs(src io.Reader, after int64, emit func(seq, attempt int64, text string, complete bool) error) (int64, error) {
	reader := bufio.NewReaderSize(src, PageSize/2)
	if !take(reader, "[") {
		return after, ErrCorrupt
	}
	for count := 0; ; count++ {
		next, err := reader.Peek(1)
		if err != nil {
			return after, io.ErrUnexpectedEOF
		}
		if next[0] == ']' {
			if !take(reader, "]\n") {
				return after, ErrCorrupt
			}
			if _, err := reader.ReadByte(); err != io.EOF {
				return after, ErrCorrupt
			}
			return after, nil
		}
		if count >= 1000 || count != 0 && !take(reader, ",") {
			return after, ErrCorrupt
		}
		seq, err := number(reader, `{"seq":`)
		if err != nil || seq <= after {
			return after, ErrCorrupt
		}
		attempt, err := number(reader, `"attempt":`)
		if err != nil || attempt < 0 || !take(reader, `"text":"`) {
			return after, ErrCorrupt
		}
		for {
			text, last, err := fragment(reader)
			if err != nil {
				return after, err
			}
			if last && !take(reader, `"}`) {
				return after, io.ErrUnexpectedEOF
			}
			if err := emit(seq, attempt, text, last); err != nil {
				return after, err
			}
			if last {
				break
			}
		}
		after = seq
	}
}

func number(r *bufio.Reader, prefix string) (int64, error) {
	if !take(r, prefix) {
		return 0, ErrCorrupt
	}
	digits, err := r.ReadSlice(',')
	if err != nil || len(digits) > 20 {
		return 0, ErrCorrupt
	}
	return strconv.ParseInt(string(digits[:len(digits)-1]), 10, 64)
}

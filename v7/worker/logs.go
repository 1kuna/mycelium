package worker

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"unicode/utf8"

	"mycelium/v7/contract"
)

// spool keeps an attempt's output on its own disk, in order, until the
// queue has it. Offline, nothing is lost and memory doesn't grow; after a
// worker restart the sent offset carries on from the file beside it.
type spool struct {
	path, sentPath, aheadPath string

	mu   sync.Mutex // appends
	f    *os.File
	size int64

	send  sync.Mutex // one sender at a time, so chunks arrive in order
	sent  int64      // guarded by send
	base  int64      // bytes of private output excluded from the stream
	ahead int64      // guarded by send: bytes the queue has that this file lost
	apart string     // contract.LogApartFile
	tail  string     // contract.LogTailFile
}

func openSpool(root string) (*spool, error) {
	s := &spool{path: filepath.Join(root, "log"), sentPath: filepath.Join(root, contract.LogSentFile), aheadPath: filepath.Join(root, contract.LogAheadFile), apart: filepath.Join(root, contract.LogApartFile), tail: filepath.Join(root, contract.LogTailFile)}
	f, err := os.OpenFile(s.path, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		return nil, err
	}
	info, err := f.Stat()
	if err != nil {
		f.Close()
		return nil, err
	}
	s.f, s.size = f, info.Size()
	if data, err := os.ReadFile(s.sentPath); err == nil {
		n, err := strconv.ParseInt(strings.TrimSpace(string(data)), 10, 64)
		// Power can fail before this offset or the log's end reaches the
		// disk. The queue's cursor corrects a resend from the start.
		if err == nil && n >= 0 && n <= s.size {
			s.sent = n
		}
	}
	if data, err := os.ReadFile(s.aheadPath); err == nil {
		s.ahead, _ = strconv.ParseInt(string(data), 10, 64)
	}
	return s, nil
}

func openAttemptSpool(rec record) (*spool, error) {
	s, err := openSpool(rec.Dirs.Root)
	if err != nil || rec.PrivateInstallerLogs {
		return s, err
	}
	// An older worker could mix private installer output into everything
	// before the command's logs. Keep those bytes on disk and skip them on
	// upload. The spool's length still tracks how far to resume adoption.
	preparationEnd := rec.LogBase
	if rec.Custody == nil {
		preparationEnd = s.size
	}
	s.base = min(preparationEnd, s.size)
	s.sent = max(s.sent, s.base)
	return s, nil
}

func (s *spool) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.f == nil {
		return 0, os.ErrClosed
	}
	n, err := s.f.Write(p)
	s.size += int64(n)
	return n, err
}

// ours writes what is Mycelium's own beside a job's output.
type ours struct{ *spool }

func (o ours) Write(p []byte) (int, error) {
	if err := contract.AppendApart(o.apart, o.length()-o.base, int64(len(p))); err != nil {
		return 0, err
	}
	return o.spool.Write(p)
}

// apartBefore is LogSpan.Apart for the stream up to end, of which the first
// began bytes came before the job.
func (s *spool) apartBefore(began, end int64) (int64, error) {
	b, err := os.ReadFile(s.apart)
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return 0, err
	}
	return contract.ApartBefore(b, min(began, end), end)
}

// tailFrom is where LogSpan.Tail begins, once the job has ended.
func (s *spool) tailFrom() (int64, bool, error) {
	b, err := os.ReadFile(s.tail)
	if errors.Is(err, os.ErrNotExist) {
		return 0, false, nil
	}
	if err != nil {
		return 0, false, err
	}
	n, err := strconv.ParseInt(string(b), 10, 64)
	return n, err == nil, err
}

// length is the bytes the spool holds.
func (s *spool) length() int64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.size
}

// Only a fixed hint may enter the job receipt. A command's output is
// untrusted and never establishes eligibility, retry policy or evidence.
func (s *spool) commandHint(start int64) string {
	if s == nil || start < s.base {
		return ""
	}
	end := s.length()
	start = max(start, end-8192)
	if start >= end {
		return ""
	}
	f, err := os.Open(s.path)
	if err != nil {
		return ""
	}
	defer f.Close()
	tail := make([]byte, end-start)
	if _, err := f.ReadAt(tail, start); err != nil {
		return ""
	}
	has := func(marker string) bool { return bytes.Contains(tail, []byte(marker)) }
	switch {
	case has("ModuleNotFoundError: No module named "):
		return "check that the missing Python module is committed or installed by the project lock"
	case has("Error [ERR_MODULE_NOT_FOUND]:"), has("Error: Cannot find module '"):
		return "check the Node import path and commit the dependency in package.json and package-lock.json"
	case has("error while loading shared libraries:"), has("cannot open shared object file:"), has("Library not loaded:"):
		return "check the native libraries for the selected OS, architecture and backend"
	case has("no kernel image is available for execution on the device"), has("CUDA error: invalid device function"),
		has("is not currently implemented for the MPS device"), has("with arguments from the 'XPU' backend"):
		return "check accelerator support for this operation and build for the selected device"
	}
	return ""
}

func (s *spool) close() {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.f != nil {
		s.f.Close()
		s.f = nil
	}
}

// next reads the unsent bytes, at most one span, ending at a line break
// when a full chunk holds one, and never inside a character unless the output
// ends there: readers show each chunk as text. Caller holds s.send.
func (s *spool) next(last bool) ([]byte, error) {
	s.mu.Lock()
	size, closed := s.size, s.f == nil
	s.mu.Unlock()
	if closed || size <= s.sent {
		return nil, nil
	}
	f, err := os.Open(s.path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	buf := make([]byte, min(size-s.sent, contract.LogSpanLimit))
	if _, err := f.ReadAt(buf, s.sent); err != nil {
		if errors.Is(err, io.EOF) {
			err = io.ErrUnexpectedEOF
		}
		return nil, fmt.Errorf("%w: read at offset %d: %w", errSpool, s.sent, err)
	}
	if len(buf) == contract.LogSpanLimit {
		if i := bytes.LastIndexByte(buf, '\n'); i >= 0 {
			buf = buf[:i+1]
		}
	}
	if !last || s.sent+int64(len(buf)) < size {
		buf = buf[:len(buf)-splitCharacter(buf)]
	}
	return buf, nil
}

// splitCharacter is how many bytes at the end of b begin a UTF-8 character
// without finishing it.
func splitCharacter(b []byte) int {
	for n := 1; n < utf8.UTFMax && n <= len(b); n++ {
		if tail := b[len(b)-n:]; utf8.RuneStart(tail[0]) {
			if utf8.FullRune(tail) {
				return 0
			}
			return n
		}
	}
	return 0
}

// errSpool marks a fault of the local log. It never holds up a result.
var errSpool = errors.New("log spool")

// The durable server cursor corrects a local offset after a lost reply or
// an interrupted local write. A retry always rereads the spool at that byte.
// Caller holds s.send.
func (s *spool) recordCursor(offset int64) {
	s.sent = offset
	if err := writeAtomic(s.sentPath, []byte(strconv.FormatInt(s.sent, 10))); err != nil {
		log.Printf("worker: log spool: sent offset: %v", err)
	}
}

// flushAttempt sends the attempt's unsent output: one chunk, or everything
// when all is set (before the result, so logs never trail it).
func (w *worker) flushAttempt(ctx context.Context, a *attempt, all bool) error {
	if a.launch.Logs == "none" {
		return nil // also skip any backlog written before an upgrade
	}
	s := a.spool
	s.send.Lock()
	defer s.send.Unlock()
	for {
		chunk, err := s.next(all)
		if err != nil || len(chunk) == 0 {
			return err
		}
		span := &contract.LogSpan{Stream: "combined", Offset: s.sent - s.base, Count: int64(len(chunk)), Data: chunk}
		if a.launch.SavesWhole {
			// It is written before what it is about, so it is there by now.
			if tail, ok, err := s.tailFrom(); err != nil {
				return fmt.Errorf("%w: %w", errSpool, err)
			} else if span.Tail = ok && tail <= span.Offset; ok && !span.Tail && tail < span.Offset+span.Count {
				chunk = chunk[:tail-span.Offset]
				span.Count, span.Data = int64(len(chunk)), chunk
			}
			end := span.Offset + span.Count
			began := end // nothing of the job has run
			w.mu.Lock()
			if a.rec.Custody != nil {
				began = a.rec.LogBase - s.base
			}
			w.mu.Unlock()
			if span.Apart, err = s.apartBefore(began, end); err != nil {
				return fmt.Errorf("%w: %w", errSpool, err)
			}
			span.Apart += s.ahead
		}
		span.Offset += s.ahead
		entry := contract.LogChunk{Ref: a.ref, Span: span}
		batch := contract.LogBatch{Machine: w.cfg.Node.Host, Session: w.session, Chunks: []contract.LogChunk{entry}}
		next := s.sent + int64(len(chunk))
		if err := w.cfg.API.AppendLogs(ctx, batch); err != nil {
			var refusal *contract.APIError
			if !errors.As(err, &refusal) || refusal.Code != contract.LogCursorConflict || refusal.LogOffset == nil {
				return err
			}
			cursor := *refusal.LogOffset
			if cursor < 0 || cursor == span.Offset {
				return fmt.Errorf("%w: the queue refuses offset %d and asks for %d", errSpool, span.Offset, cursor)
			}
			if next = s.base + cursor - s.ahead; next < s.base || next > s.length() {
				// The file lost output that the queue has. What it holds
				// now was written later, so it follows that.
				s.ahead = cursor - (s.sent - s.base)
				if err := replaceFile(s.aheadPath, []byte(strconv.FormatInt(s.ahead, 10)), (*os.File).Sync); err != nil {
					log.Printf("worker: log spool: lost output: %v", err)
				}
				continue
			}
		}
		s.recordCursor(next)
		if !all {
			return nil
		}
	}
}

// flushLogs sends one chunk per held attempt after a check-in got through.
// A refused chunk means the queue no longer owns the attempt: let it go. A
// local spool error is the worker's own bookkeeping: the logs wait for the
// next flush and the attempt carries on.
func (w *worker) flushLogs(ctx context.Context) {
	w.mu.Lock()
	var held []*attempt
	for _, a := range w.attempts {
		if a.spool != nil && !a.letGo && !a.cleaning {
			held = append(held, a)
		}
	}
	w.mu.Unlock()
	for _, a := range held {
		err := w.flushAttempt(a.ctx, a, false)
		switch {
		case err == nil, a.ctx.Err() != nil, ctx.Err() != nil:
		case refused(err):
			w.giveUp(a, "logs", err)
		case retryable(err):
			log.Printf("worker: %v: logs: %v", a.ref, err)
			return // offline again: the rest wait for the next check-in
		default:
			log.Printf("worker: %v: log spool: %v", a.ref, err)
		}
	}
}

package paged

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"unicode/utf8"

	"mycelium/v7/contract"
)

// Barrier resolves the job's stable ordinal and confirms the applied
// index for this read. A resumed request always obtains a new barrier.
type Barrier func(context.Context, string) (owner, index uint64, err error)

func (s *Store) Logs(barrier Barrier) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc(contract.RouteJobLogs, func(w http.ResponseWriter, r *http.Request) {
		after, err := cursor(r)
		if err != nil {
			w.Header().Set("Content-Type", "application/json")
			w.Header().Set("X-Myce-Error-Code", "job_logs_invalid_cursor")
			w.WriteHeader(http.StatusBadRequest)
			io.WriteString(w, `{"code":"job_logs_invalid_cursor","error":"log cursor must be a nonnegative integer"}`+"\n")
			return
		}
		ctx, cancel := context.WithTimeout(r.Context(), s.limits.Lifetime)
		defer cancel()
		if err := deadline(ctx, w); err != nil {
			unavailable(w)
			return
		}
		// Take admission before requesting a barrier, but pin only after
		// confirmation so a slow quorum cannot pin a stale generation.
		if err := s.admit(r.Context(), true); err != nil {
			unavailable(w)
			return
		}
		defer s.release(response, streamBytes)
		owner, index, err := barrier(ctx, r.PathValue("id"))
		if err != nil {
			var api *contract.APIError
			if errors.Is(err, ErrMissing) || errors.As(err, &api) && api.Code == contract.CodeJobUnknown {
				w.Header().Set("Content-Type", "application/json")
				w.Header().Set("X-Myce-Error-Code", contract.CodeJobUnknown)
				w.WriteHeader(http.StatusNotFound)
				json.NewEncoder(w).Encode(map[string]any{
					"code": contract.CodeJobUnknown, "error": "job is unknown",
					"job_id": r.PathValue("id"), "project": nil, "submission_key": nil, "state": "unknown",
					"will_not_run": nil, "release": nil, "acknowledged_at": nil,
				})
				return
			}
			unavailable(w)
			return
		}
		started := false
		err = s.pinned(ctx, s.readers, func(v *View) error {
			if v.gen.Index < index {
				return ErrBase
			}
			w.Header().Set("Content-Type", "application/json")
			started = true
			return v.logs(w, owner, after)
		})
		if err != nil {
			if started {
				panic(http.ErrAbortHandler)
			}
			unavailable(w)
		}
	})
	return mux
}

func cursor(r *http.Request) (uint64, error) {
	raw := r.URL.Query().Get("after")
	if raw == "" {
		return 0, nil
	}
	n, err := strconv.ParseInt(raw, 10, 64)
	if err != nil || n < 0 {
		return 0, ErrBase
	}
	return uint64(n), nil
}

func unavailable(w http.ResponseWriter) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("X-Myce-Error-Code", "status_unavailable")
	w.WriteHeader(http.StatusServiceUnavailable)
	io.WriteString(w, `{"code":"status_unavailable","error":"queue status could not be read"}`+"\n")
}

func deadline(ctx context.Context, w http.ResponseWriter) error {
	until, _ := ctx.Deadline()
	return http.NewResponseController(w).SetWriteDeadline(until)
}

// ForwardLogs uses the member transport supplied by the caller. Neither
// successful replies nor errors are buffered or retried after a short read.
func (s *Store) ForwardLogs(peer string, client *http.Client) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc(contract.RouteJobLogs, func(w http.ResponseWriter, r *http.Request) {
		if err := s.admit(r.Context(), true); err != nil {
			unavailable(w)
			return
		}
		defer s.release(response, streamBytes)
		ctx, cancel := context.WithTimeout(r.Context(), s.limits.Lifetime)
		defer cancel()
		if err := deadline(ctx, w); err != nil {
			unavailable(w)
			return
		}
		endpoint := peer + "/api/jobs/" + url.PathEscape(r.PathValue("id")) + "/logs?" + r.URL.RawQuery
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
		if err != nil {
			unavailable(w)
			return
		}
		resp, err := client.Do(req)
		if err != nil {
			unavailable(w)
			return
		}
		defer resp.Body.Close()
		w.Header().Set("Content-Type", "application/json")
		if code := resp.Header.Get("X-Myce-Error-Code"); code != "" {
			w.Header().Set("X-Myce-Error-Code", code)
		}
		w.WriteHeader(resp.StatusCode)
		buf := make([]byte, PageSize)
		for {
			n, err := resp.Body.Read(buf)
			if n > 0 && write(w, buf[:n]) != nil {
				panic(http.ErrAbortHandler)
			}
			if err == io.EOF {
				return
			}
			if err != nil {
				panic(http.ErrAbortHandler)
			}
		}
	})
	return mux
}

func (v *View) logs(dst io.Writer, owner, after uint64) error {
	w := bufio.NewWriterSize(dst, PageSize)
	if err := w.WriteByte('['); err != nil {
		return err
	}
	key := Key{Space: Log, Owner: owner, Seq: after}
	for i := 0; i < 1000; i++ {
		row, err := v.Next(key)
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return err
		}
		if row.Space != Log || row.Owner != owner {
			break
		}
		if i != 0 {
			if err := w.WriteByte(','); err != nil {
				return err
			}
		}
		if _, err := fmt.Fprintf(w, `{"seq":%d,"attempt":%d,"text":"`, row.Seq, row.Attribute); err != nil {
			return err
		}
		text := stringWriter{out: w}
		if err := v.Copy(row.Key, &text); err != nil {
			return err
		}
		if err := text.escape(text.tail); err != nil {
			return err
		}
		if _, err := w.WriteString(`"}`); err != nil {
			return err
		}
		key = row.Key
	}
	if _, err := w.WriteString("]\n"); err != nil {
		return err
	}
	return w.Flush()
}

// Split before escaping. No fragment can expand past one page even when
// every byte needs a six-byte escape. Preserve incomplete UTF-8 at a seam.
type stringWriter struct {
	out  io.Writer
	tail []byte
}

func (w *stringWriter) Write(p []byte) (int, error) {
	n := len(p)
	if len(w.tail) > 0 {
		p = append(w.tail, p...)
		w.tail = nil
	}
	for len(p) > 0 {
		end := runePrefix(p[:min(8192, len(p))])
		if end == 0 {
			w.tail = append(w.tail, p...)
			break
		}
		if err := w.escape(p[:end]); err != nil {
			return 0, err
		}
		p = p[end:]
	}
	return n, nil
}

func runePrefix(p []byte) int {
	if len(p) == 0 {
		return 0
	}
	start := len(p) - 1
	for start > 0 && len(p)-start < utf8.UTFMax && !utf8.RuneStart(p[start]) {
		start--
	}
	if !utf8.FullRune(p[start:]) {
		return start
	}
	return len(p)
}

func (w *stringWriter) escape(p []byte) error {
	if len(p) == 0 {
		return nil
	}
	quoted, err := json.Marshal(string(p))
	if err != nil {
		return err
	}
	return write(w.out, quoted[1:len(quoted)-1])
}

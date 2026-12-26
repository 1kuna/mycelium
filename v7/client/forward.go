package client

import (
	"io"
	"net/http"
	"strings"

	"mycelium/v7/contract"
)

// Forward answers r with the queue's reply to the same read of path, with any query it carries, once.
// The caller's own credentials and cookies never reach the queue.
func (c *Client) Forward(w http.ResponseWriter, r *http.Request, path string) {
	u := *c.base
	path, query, _ := strings.Cut(path, "?")
	u.Path, u.RawQuery = u.Path+path, query
	req, err := http.NewRequestWithContext(r.Context(), http.MethodGet, u.String(), nil)
	if err != nil {
		http.Error(w, "bad request", http.StatusBadRequest)
		return
	}
	req.Header.Set("Authorization", "Bearer "+c.token)
	req.Header.Set("Accept-Encoding", "gzip") // passed on as it comes; every browser reads it
	if tag := r.Header.Get("If-None-Match"); tag != "" {
		req.Header.Set("If-None-Match", tag)
	}
	resp, err := c.hc.Do(req)
	if err != nil {
		http.Error(w, "the queue isn't answering", http.StatusBadGateway)
		return
	}
	defer resp.Body.Close()
	for _, name := range []string{"Content-Type", "Content-Encoding", "Content-Security-Policy", "Cache-Control", "ETag", "Vary", contract.QueueHeader} {
		if v := resp.Header.Get(name); v != "" {
			w.Header().Set(name, v)
		}
	}
	w.WriteHeader(resp.StatusCode)
	if _, err := io.Copy(w, resp.Body); err != nil {
		// The status may already be on the wire. Abort the response so a
		// truncated upstream body cannot look like a complete page.
		panic(http.ErrAbortHandler)
	}
}

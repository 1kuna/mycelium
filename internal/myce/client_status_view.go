package myce

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/url"
)

type StatusView struct {
	Compact  *CompactStatus
	Idle     *IdleReport
	Evidence any
}

func statusViewPath(query url.Values) string {
	if len(query) == 0 {
		return "/api/status"
	}
	return "/api/status?" + query.Encode()
}

func (c Client) StreamStatus(ctx context.Context, query url.Values, out io.Writer) error {
	return c.Call(ctx, http.MethodGet, statusViewPath(query), nil, out)
}

// ReadStatusView projects the same response from current and previous queues.
func (c Client) ReadStatusView(ctx context.Context, query url.Values, asJSON, history, compactEvidence bool) (StatusView, error) {
	var raw json.RawMessage
	if err := c.Call(ctx, http.MethodGet, statusViewPath(query), nil, &raw); err != nil {
		return StatusView{}, err
	}
	view := StatusView{Evidence: raw}
	if history {
		return view, nil
	}
	if len(query) == 0 {
		var compact CompactStatus
		if err := json.Unmarshal(raw, &compact); err != nil {
			return StatusView{}, err
		}
		if compact.Hyphas != nil {
			return StatusView{Compact: &compact}, nil
		}
	}
	var snapshot Snapshot
	if err := json.Unmarshal(raw, &snapshot); err != nil {
		return StatusView{}, err
	}
	if snapshot.Summary != nil || len(query) == 0 && !asJSON {
		compact := NewCompactStatus(snapshot)
		return StatusView{Compact: &compact}, nil
	}
	if compactEvidence {
		SummarizeStatusEvidence(&snapshot)
		return StatusView{Evidence: snapshot}, nil
	}
	if !asJSON && query.Get("sections") == "idle" && snapshot.Idle != nil {
		return StatusView{Idle: snapshot.Idle}, nil
	}
	return view, nil
}

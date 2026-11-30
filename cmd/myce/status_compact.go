package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"runtime"
	"strconv"
	"strings"

	"mycelium/internal/myce"
)

func statusCommand(ctx context.Context, args []string, out, errOut io.Writer) error {
	flags := flag.NewFlagSet("status", flag.ContinueOnError)
	flags.SetOutput(errOut)
	clientFlags := installedClientFlags(flags)
	full := flags.Bool("full", false, "show full job IDs in the text summary")
	asJSON := flags.Bool("json", false, "write JSON")
	history := flags.Bool("history", false, "show retained evidence as JSON")
	sections := flags.String("sections", "", "select jobs,machines,storage,work,alerts,health,efficiency,usage,diagnostics,idle")
	sectionDetail := flags.Bool("section-detail", false, "include retained evidence for the selected sections")
	idleSince := flags.String("idle-since", "", "start of the idle history window (RFC3339)")
	idleIntervals := flags.Bool("idle-intervals", false, "include idle interval evidence")
	jobs := flags.String("jobs", "", "select active,recent,all jobs")
	limit := flags.Int("limit", 0, "job history page size")
	before := flags.String("before", "", "job history cursor")
	hideFlags(flags)
	if err := parseJobFlags(flags, args); err != nil {
		return err
	}
	if flags.NArg() > 1 {
		return errors.New("usage: myce status [job]")
	}
	if *sectionDetail && (*sections == "" || flags.NArg() != 0 || *history) {
		return errors.New("--section-detail requires --sections without a job ID or --history")
	}

	authority := runAuthority{Config: *clientFlags.config, Joining: *clientFlags.joining}
	token := *clientFlags.token
	if token == "" {
		token = os.Getenv("MYCE_TOKEN")
	}
	client, err := authority.client(*clientFlags.queue, token)
	if runtime.GOOS == "darwin" && myce.JoiningLocalNetworkBlocked(authority.Joining) {
		fmt.Fprintln(errOut, myce.JoiningLocalNetworkHint)
	}
	if err != nil {
		return err
	}
	if client.HTTP != nil {
		defer client.HTTP.CloseIdleConnections()
	}

	encoder := json.NewEncoder(out)
	if !*asJSON {
		encoder.SetIndent("", "  ")
	}
	if flags.NArg() == 1 {
		get := client.GetJobForStatus
		if *history {
			get = client.GetJob
		}
		job, err := get(ctx, flags.Arg(0))
		if err != nil {
			return err
		}
		if *asJSON || *history {
			return encoder.Encode(job)
		}
		id := job.ID
		if !*full {
			id = myce.ShortID(id)
		}
		_, err = fmt.Fprintf(out, "%s %s\n", id, myce.JobStatusLine(job))
		return err
	}

	query := url.Values{}
	compactEvidence := *asJSON && *sections != "" && !*history && !*sectionDetail
	if compactEvidence {
		query.Set("compact_evidence", "true")
	}
	if *history {
		query.Set("detail", "full")
	}
	for key, value := range map[string]string{"sections": *sections, "idle_since": *idleSince, "jobs": *jobs, "before": *before} {
		if value != "" {
			query.Set(key, value)
		}
	}
	if *idleIntervals {
		query.Set("idle_intervals", "true")
	}
	flags.Visit(func(option *flag.Flag) {
		if option.Name == "limit" {
			query.Set("limit", strconv.Itoa(*limit))
		}
	})
	path := "/api/status"
	if len(query) != 0 {
		path += "?" + query.Encode()
	}
	if *asJSON && (*history || myce.IsScopedQueueCredential(client.Token)) {
		return client.Call(ctx, http.MethodGet, path, nil, out)
	}
	var raw json.RawMessage
	if err := client.Call(ctx, http.MethodGet, path, nil, &raw); err != nil {
		return err
	}
	if *history {
		return encoder.Encode(raw)
	}
	var shape struct {
		Hyphas json.RawMessage `json:"hyphas"`
	}
	if len(query) == 0 && json.Unmarshal(raw, &shape) == nil && shape.Hyphas != nil {
		var view myce.CompactStatus
		if err := json.Unmarshal(raw, &view); err != nil {
			return err
		}
		return writeCompactStatus(out, encoder, view, authority, client, *full, *asJSON)
	}

	var snapshot myce.Snapshot
	if err := json.Unmarshal(raw, &snapshot); err != nil {
		return err
	}
	if snapshot.Summary != nil || len(query) == 0 && !*asJSON {
		// The previous release returned a snapshot instead of CompactStatus.
		return writeCompactStatus(out, encoder, myce.NewCompactStatus(snapshot), authority, client, *full, *asJSON)
	}
	if compactEvidence {
		// The previous release can ignore compact_evidence.
		myce.SummarizeStatusEvidence(&snapshot)
		return encoder.Encode(snapshot)
	}
	if !*asJSON && *sections == "idle" && snapshot.Idle != nil {
		return writeStatusLines(out, snapshot.Idle.Lines())
	}
	return encoder.Encode(raw)
}

func writeCompactStatus(out io.Writer, encoder *json.Encoder, view myce.CompactStatus, authority runAuthority, client myce.Client, full, asJSON bool) error {
	if asJSON {
		view.Local = localStatus(authority, client)
		return encoder.Encode(view)
	}
	return writeStatusLines(out, view.Lines(full))
}

func writeStatusLines(out io.Writer, lines []string) error {
	for _, line := range lines {
		if _, err := fmt.Fprintln(out, line); err != nil {
			return err
		}
	}
	return nil
}

// localStatus tells a local reader, such as the macOS menu-bar app, which queue
// serves the status page at its root and which host this machine's installed
// worker reports as. The CLI fills it; the queue never does. No credential.
func localStatus(authority runAuthority, client myce.Client) *myce.CompactLocal {
	local := &myce.CompactLocal{}
	if !strings.Contains(client.URL, ",") {
		local.Queue = strings.TrimRight(client.URL, "/")
	}
	if authority.Config != "" {
		if c, err := myce.ReadServiceConfig(authority.Config); err == nil && c.Role == "worker" {
			local.Host = c.HostID
		}
	}
	return local
}

package cli

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"net/url"
	"os"

	"mycelium/internal/myce"
)

func (a CLI) status(ctx context.Context, args []string) error {
	f, auth := a.flags("status")
	f.Usage = func() {
		fmt.Fprintln(a.Err, "Usage of myce status [flags]:")
		f.PrintDefaults()
	}
	full := f.Bool("full", false, "show full job IDs in the text summary")
	asJSON := f.Bool("json", false, "write JSON")
	history := f.Bool("history", false, "show retained evidence as JSON")
	sectionDetail := f.Bool("section-detail", false, "include retained evidence for the selected sections")
	intervals := f.Bool("idle-intervals", false, "include idle interval evidence")
	limit := f.Int("limit", 0, "job history page size")
	query := url.Values{}
	for _, option := range []struct{ flag, key, help string }{
		{"sections", "sections", "status sections to show"},
		{"idle-since", "idle_since", "start of the idle history window (RFC3339)"},
		{"jobs", "jobs", "select active,recent,all jobs"},
		{"before", "before", "job history cursor"},
	} {
		f.Func(option.flag, option.help, func(value string) error {
			if value == "" {
				query.Del(option.key)
			} else {
				query.Set(option.key, value)
			}
			return nil
		})
	}
	if err := ParseFlags(f, args); err != nil {
		return err
	}
	if f.NArg() > 1 {
		return errors.New("usage: myce status [job]")
	}
	if *sectionDetail && (query.Get("sections") == "" || f.NArg() != 0 || *history) {
		return errors.New("--section-detail requires --sections without a job ID or --history")
	}
	if !*asJSON && !*history && f.NArg() == 0 {
		// Local checks come first, so they still report during a queue outage.
		home, _ := os.UserHomeDir()
		if err := a.lines(myce.LocalHealthFindings(ctx, home, myce.LocalMachineProbe())); err != nil {
			return err
		}
	}
	c, err := a.connect(*auth)
	if err != nil {
		return err
	}
	defer c.close()

	encoder := json.NewEncoder(a.Out)
	if !*asJSON {
		encoder.SetIndent("", "  ")
	}
	if f.NArg() == 1 {
		get := c.GetJobForStatus
		if *history {
			get = c.GetJob
		}
		job, err := get(ctx, f.Arg(0))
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
		_, err = fmt.Fprintf(a.Out, "%s %s\n", id, myce.JobStatusLine(job))
		return err
	}

	compactEvidence := *asJSON && query.Get("sections") != "" && !*history && !*sectionDetail
	if compactEvidence {
		query.Set("compact_evidence", "true")
	}
	if *history {
		query.Set("detail", "full")
	}
	if *intervals {
		query.Set("idle_intervals", "true")
	}
	f.Visit(func(option *flag.Flag) {
		if option.Name == "limit" {
			query.Set("limit", fmt.Sprint(*limit))
		}
	})
	if *asJSON && (*history || myce.IsScopedQueueCredential(c.Token)) {
		return c.StreamStatus(ctx, query, a.Out)
	}
	view, err := c.ReadStatusView(ctx, query, *asJSON, *history, compactEvidence)
	if err != nil {
		return err
	}
	if view.Compact != nil {
		return a.compactStatus(encoder, *view.Compact, c.Local, *asJSON, *full)
	}
	if view.Idle != nil {
		return a.lines(view.Idle.Lines())
	}
	return encoder.Encode(view.Evidence)
}

func (a CLI) compactStatus(encoder *json.Encoder, view myce.CompactStatus, local *myce.CompactLocal, asJSON, full bool) error {
	if asJSON {
		view.Local = local
		return encoder.Encode(view)
	}
	return a.lines(view.Lines(full))
}

func (a CLI) lines(lines []string) error {
	for _, line := range lines {
		if _, err := fmt.Fprintln(a.Out, line); err != nil {
			return err
		}
	}
	return nil
}

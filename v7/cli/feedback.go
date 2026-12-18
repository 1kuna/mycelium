package cli

import (
	"bytes"
	"context"
	"crypto/rand"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"time"

	"mycelium/v7/client"
	"mycelium/v7/feedback"
	"mycelium/v7/feedback/state"
)

const feedbackUsage = `Usage: myce feedback [queue options] < report.json
       myce feedback flush [queue options]
       myce feedback review [--config QUEUE_CONFIG | --db QUEUE_DB]
       myce feedback resolve GROUP_ID REPORT_ID... --category CATEGORY --note NOTE [--config QUEUE_CONFIG | --db QUEUE_DB]

Submit one short JSON object with outcome, observed and impact.
Optional fields are expectation, workaround, job, suggestion and topic.
Leave out credentials, customer content, paths, prompts and raw logs.
Review and resolve require local access to the queue inbox.`

func feedbackCmd(ctx context.Context, s stdio, args []string) error {
	action := "submit"
	if len(args) > 0 {
		switch args[0] {
		case "flush", "review", "resolve":
			action, args = args[0], args[1:]
		}
	}
	if action == "review" || action == "resolve" {
		return reviewFeedback(ctx, s, action, args)
	}
	f, a := newFlags(s, "feedback")
	f.Usage = func() {
		fmt.Fprintln(s.err, feedbackUsage)
		f.PrintDefaults()
	}
	if err := positionals(f, args, 0, feedbackUsage); err != nil {
		return err
	}
	var report feedback.Report
	if action == "submit" {
		body, err := io.ReadAll(io.LimitReader(s.in, feedback.BodyLimit+1))
		if err != nil || len(body) > feedback.BodyLimit {
			return errors.New("could not read short feedback from stdin")
		}
		if err := feedback.Decode(bytes.NewReader(body), &report.Observation); err != nil {
			return err
		}
		report.Version, report.Submission = Version, rand.Text()
		if err := report.Validate(); err != nil {
			return err
		}
	}
	c, err := a.client()
	if err != nil {
		return err
	}
	if err := c.CheckFeedbackTransport(); err != nil {
		return err
	}
	outbox, err := state.Pending(c.FeedbackScope())
	if err != nil {
		return err
	}
	if action == "submit" {
		if c.FeedbackHasCredential(report) {
			return errors.New("feedback contains the fleet credential")
		}
		if err := outbox.Save(report); err != nil {
			return fmt.Errorf("save private feedback: %w", err)
		}
	}
	// Feedback stays out of the job retry loop. A short delivery window keeps
	// reporting cheap even if the queue is unresponsive.
	ctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	if action == "flush" {
		sent, pending, err := flushFeedback(ctx, c, outbox)
		if err != nil {
			return err
		}
		if err := printJSON(s.out, map[string]int{"received": sent, "pending": pending}); err != nil {
			return err
		}
		if pending > 0 {
			return errors.New("feedback is still pending; check queue access and run myce feedback flush again")
		}
		return nil
	}
	id := report.ID()
	state := "pending"
	if err := c.SendFeedback(ctx, report); err == nil {
		state = "received"
		if err := outbox.Ack(id); err != nil {
			return errors.Join(printJSON(s.out, feedback.Receipt{ID: id, State: state}), err)
		}
		// A later report can deliver previous observations within the same budget.
		_, _, _ = flushFeedback(ctx, c, outbox)
	}
	return printJSON(s.out, feedback.Receipt{ID: id, State: state})
}

func flushFeedback(ctx context.Context, c *client.Client, outbox state.Outbox) (sent, pending int, err error) {
	ids, err := outbox.IDs()
	if err != nil {
		return 0, 0, err
	}
	for i, id := range ids {
		if ctx.Err() != nil {
			return sent, pending + len(ids) - i, nil
		}
		r, err := outbox.Read(id)
		if errors.Is(err, os.ErrNotExist) {
			continue // another submitter flushed it
		}
		if err != nil || c.SendFeedback(ctx, r) != nil || outbox.Ack(id) != nil {
			pending++
			continue
		}
		sent++
	}
	return sent, pending, nil
}

func reviewFeedback(ctx context.Context, s stdio, action string, args []string) error {
	f := flag.NewFlagSet("feedback "+action, flag.ContinueOnError)
	f.SetOutput(s.err)
	config := f.String("config", "", "local queue config")
	db := f.String("db", "", "absolute queue database path (for a local fixture or non-default state)")
	var disposition state.Disposition
	if action == "resolve" {
		f.StringVar(&disposition.Category, "category", "", state.Categories)
		f.StringVar(&disposition.Note, "note", "", "short private finding and verification")
	}
	if err := parseMixed(f, args); err != nil {
		return err
	}
	if (action == "review" && f.NArg() != 0) || (action == "resolve" && f.NArg() < 2) || (*db != "" && *config != "") {
		return errors.New(feedbackUsage)
	}
	if *db == "" {
		path := *config
		if path == "" {
			path = client.DefaultConfigs()[1]
		}
		cfg, err := client.ReadInstalled(path)
		if err != nil {
			return err
		}
		*db = cfg.DB
	}
	if !filepath.IsAbs(*db) {
		return errors.New("feedback review requires an absolute local queue database path")
	}
	dir := state.InboxDir(*db)
	if action == "resolve" {
		return state.Resolve(ctx, dir, f.Arg(0), f.Args()[1:], disposition)
	}
	groups, err := state.Review(ctx, dir)
	if err != nil {
		return err
	}
	return printJSON(s.out, groups)
}

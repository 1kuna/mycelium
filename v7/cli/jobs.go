package cli

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"maps"
	"net/http"
	"net/url"
	"os"
	"path"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode"

	"github.com/dustin/go-humanize"

	"mycelium/v7/author"
	"mycelium/v7/client"
	"mycelium/v7/contract"
)

// status prints a state, one sentence and one action; --json, --history
// and --sections print the queue's documents.
func status(ctx context.Context, s stdio, args []string) error {
	f, a := newFlags(s, "status")
	asJSON := f.Bool("json", false, "print the queue's status document")
	history := f.Bool("history", false, "print full fleet status or one job's event ledger as JSON")
	sections := f.String("sections", "", "select status sections as JSON (jobs, machines, health, alerts, work, idle, usage, storage, diagnostics)")
	summary := f.Bool("summary", false, "print the usual human-readable status")
	project := f.String("project", "", "print one short report of this project's retained jobs: counts, then what failed or stalled")
	since := f.Duration("since", 0, "with --project, only jobs submitted within this long")
	if err := parseMixed(f, args); err != nil {
		return err
	}
	if *summary && (*asJSON || *history || *sections != "") {
		return errors.New("--summary cannot be combined with --json, --history or --sections")
	}
	if f.NArg() > 0 && *sections != "" || f.NArg() > 1 && *history {
		return errors.New("usage: myce status [JOB_ID...] [--json] | myce status JOB_ID --history | myce status --sections LIST")
	}
	if *project != "" && (f.NArg() > 0 || *history || *sections != "") || isSet(f, "since") && (*project == "" || *since <= 0) {
		return errors.New("usage: myce status --project PROJECT [--since DURATION]")
	}
	ctx = context.WithValue(ctx, recoveryFlagsKey{}, f)
	c, err := a.client()
	if err != nil {
		return err
	}
	if *project != "" {
		return projectOutcome(ctx, s.out, c, *project, *since, *asJSON)
	}
	if *history && f.NArg() == 1 {
		return jobHistory(ctx, s.out, c, client.JobPath(f.Arg(0))+"/ledger")
	}
	if f.NArg() > 0 {
		return statusJobs(ctx, s, c, f.Args(), *asJSON)
	}
	q := url.Values{}
	if *sections != "" {
		q.Set("sections", *sections)
	}
	if *history {
		q.Set("detail", "full")
	}
	raw, err := c.Status(ctx, q.Encode())
	if err != nil {
		return err
	}
	if *history || *sections != "" {
		return printRaw(s.out, raw)
	}
	if *asJSON {
		return printLocal(s.out, raw, c.Queue(), a.config)
	}
	var view contract.CompactStatus
	if err := json.Unmarshal(raw, &view); err != nil {
		return err
	}
	// Whoever asks from a project wants its jobs and what they need. Everyone
	// else's are a count.
	home := author.CheckoutProject(ctx)
	mine := func(j contract.CompactJob) bool { return j.Project == home }
	jobs, own := append(slices.Clone(view.Jobs), view.Paused...), ""
	if home != "" && len(jobs) > 0 {
		own = projectLines(home, jobs)
		other := func(j contract.CompactJob) bool { return !mine(j) }
		jobs = slices.DeleteFunc(jobs, other)
		view.Jobs, view.Paused = slices.DeleteFunc(view.Jobs, other), slices.DeleteFunc(view.Paused, other)
	}
	state, sentence, next := fleetSummary(view)
	if _, err := fmt.Fprintf(s.out, "%s: %s.\n", state, sentence); err != nil {
		return err
	}
	if _, err := fmt.Fprint(s.out, machineLines(view.Machines)); err != nil {
		return err
	}
	_, err = fmt.Fprintf(s.out, "next: %s\n", next)
	if err == nil && own != "" {
		_, err = fmt.Fprintln(s.out, own)
	}
	var held []outcome
	for _, j := range jobs {
		if j.Hold != nil || len(j.PieceHolds) > 0 {
			line := waitLine(contract.WaitState{ID: j.ID, State: j.State, Reason: j.Reason, Hold: j.Hold, PieceHolds: j.PieceHolds})
			held = append(held, outcome{j.ID, strings.TrimPrefix(line, j.ID+" ")})
		}
	}
	if err == nil && len(held) > 0 {
		_, err = fmt.Fprintln(s.out, strings.Join(groupLines(held, 12, 5, "myce status --sections jobs"), "\n"))
	}
	if err == nil {
		err = printPipelines(s.out, view.Pipelines)
	}
	for _, row := range view.Replicas {
		if err != nil {
			return err
		}
		detail := "not loaded"
		switch {
		case row.Running > 0:
			detail = "loaded"
		case row.Starting > 0:
			detail = "loading"
		case row.Draining > 0:
			detail = "draining"
		case row.Reason != "":
			detail += " (" + row.Reason + ")"
		}
		_, err = fmt.Fprintf(s.out, "service %s (%s) %s/%s: %s\n", row.Name, row.Parent, row.Machine, row.Device, detail)
	}
	return err
}

// statusJobs answers for every job named, so a caller with several needs one
// call. A failed command's own explanation comes with it.
func statusJobs(ctx context.Context, s stdio, c *client.Client, ids []string, asJSON bool) error {
	var open []string
	var problems []error
	// Overlap lookups, keeping replies bounded and rendering in argument order.
	for batch := range slices.Chunk(ids, 12) {
		replies := jobStatusReplies(ctx, c, batch)
		for i, id := range batch {
			var j contract.Job
			err := replies[i].err
			if err == nil && !asJSON {
				err = json.Unmarshal(replies[i].raw, &j)
			}
			if err != nil {
				if len(ids) == 1 || ctx.Err() != nil {
					return err
				}
				problems = append(problems, fmt.Errorf("%s: %w", id, err)) // the others still have answers
				continue
			}
			if asJSON {
				if err := printRaw(s.out, replies[i].raw); err != nil {
					return err
				}
				continue
			}
			if !j.State.Terminal() {
				j.Hold = resumeHold(ctx, c, j.Hold)
				for i := range j.PieceHolds {
					j.PieceHolds[i].Hold = *resumeHold(ctx, c, &j.PieceHolds[i].Hold)
				}
			}
			if _, err := fmt.Fprintln(s.out, j.ID, statusLine(j)); err != nil {
				return err
			}
			for _, notice := range j.CheckpointNotices {
				if _, err := fmt.Fprintln(s.out, notice); err != nil {
					return err
				}
			}
			if j.State == contract.StateFailed && j.ExitCode != nil && *j.ExitCode > 0 && j.Next == "" {
				if _, err := fmt.Fprintln(s.out, explain(ctx, c, j, statusBytes/len(ids))); err != nil {
					return err
				}
			} else if guidance := jobGuidance(j); guidance != "" {
				if _, err := fmt.Fprintln(s.err, guidance); err != nil {
					return err
				}
			}
			if !j.State.Terminal() {
				open = append(open, j.ID)
			}
		}
	}
	if len(open) > 0 {
		fmt.Fprintln(s.err, waitAdvice(open))
	}
	return errors.Join(problems...)
}

type jobStatusReply struct {
	raw json.RawMessage
	err error
}

func jobStatusReplies(ctx context.Context, c *client.Client, ids []string) []jobStatusReply {
	replies := make([]jobStatusReply, len(ids))
	get := func(i int, id string) {
		if err := c.Call(ctx, http.MethodGet, client.JobPath(id)+"?view=status", nil, &replies[i].raw); err != nil {
			replies[i].err = err
		} else if len(replies[i].raw) == 0 || replies[i].raw[0] != '{' {
			replies[i].err = errors.New("job status reply is not a JSON object")
		}
	}
	if len(ids) == 1 {
		get(0, ids[0])
		return replies
	}
	var pending sync.WaitGroup
	for i, id := range ids {
		pending.Go(func() { get(i, id) })
	}
	pending.Wait()
	return replies
}

// projectOutcome is the one lookup for an agent that lost its wait or its
// job IDs: what the project's jobs came to, for the tokens of a wait report.
func projectOutcome(ctx context.Context, out io.Writer, c *client.Client, project string, since time.Duration, asJSON bool) error {
	q := url.Values{"jobs": {"all"}, "sections": {"jobs"}, "project": {project}}
	if since > 0 {
		q.Set("since", since.String())
	}
	raw, err := c.Status(ctx, q.Encode())
	var rejected *contract.APIError
	if since > 0 && errors.As(err, &rejected) && rejected.Code == "status_query_invalid" {
		// Older queues only accept an absolute cutoff. Use their own clock.
		var clock struct{ Now time.Time }
		if readErr := c.Call(ctx, http.MethodGet, "/api/status?sections=work", nil, &clock); readErr != nil {
			return readErr
		}
		if clock.Now.IsZero() {
			return err
		}
		q.Set("since", clock.Now.Add(-since).UTC().Format(time.RFC3339Nano))
		raw, err = c.Status(ctx, q.Encode())
	}
	if err != nil {
		return err
	}
	if asJSON {
		return printRaw(out, raw)
	}
	var view contract.CompactStatus
	if err := json.Unmarshal(raw, &view); err != nil {
		return err
	}
	counts := map[string]int{}
	var problems []outcome
	jobs := append(view.Jobs, view.Paused...)
	reports := map[string]bool{} // a fan-out that names its refused pieces itself
	for _, j := range jobs {
		reports[j.ID] = j.State == contract.StateSucceeded || j.State == contract.StateFailed
	}
	for _, j := range jobs {
		refused := j.State == contract.StateSucceeded && slices.ContainsFunc(j.RebuiltBy, func(r contract.RebuiltBy) bool { return r.Refused != "" })
		if refused && (j.Parent == "" || !reports[j.Parent]) {
			problems = append(problems, outcome{j.ID, clauses("; next: ", clauses(" ", j.Name, "must not be used:", oneLine(j.Reason)), oneLine(j.Next))})
		}
		if j.Parent != "" {
			continue // its fan-out reports it
		}
		state := string(j.State)
		if j.Stall != nil {
			state = "stalled"
		}
		counts[state]++
		if state == "stalled" || j.State == contract.StateFailed {
			problems = append(problems, outcome{j.ID, clauses("; next: ", clauses(" ", j.Name, "failed.", oneLine(j.Reason)), cmpOr(oneLine(j.Next), "check myce status "+j.ID))})
			if j.Stall != nil {
				problems[len(problems)-1].text = clauses("; next: ", clauses(" ", j.Name, j.Stall.String()), j.Stall.Action(j.ID))
			}
		}
	}
	var parts []string
	for _, state := range []string{"succeeded", "failed", "stalled", "cancelled", "running", "stopping", "queued", "paused"} {
		if counts[state] > 0 || state == "succeeded" || state == "failed" {
			parts = append(parts, fmt.Sprintf("%d %s", counts[state], state))
		}
	}
	_, err = fmt.Fprintln(out, clauses("\n", project+": "+strings.Join(parts, ", "), strings.Join(groupLines(problems, 12, 5, "add --json"), "\n")))
	return err
}

// outcome is one job that needs its owner: what happened and what to do.
type outcome struct{ id, text string }

// outcomeLines says a shared cause once. A batch usually fails for one
// reason, and repeating it for every job costs its reader for nothing.
func outcomeLines(rows []outcome) []string {
	slices.SortFunc(rows, func(a, b outcome) int { return strings.Compare(a.id, b.id) })
	return groupLines(rows, len(rows), len(rows), "")
}

// groupLines joins the jobs that share a text, in the order given. It shows
// at most groups lines with at most names IDs on each. rest says where the
// other rows are.
func groupLines(rows []outcome, groups, names int, rest string) []string {
	ids := map[string][]string{}
	var order []string
	for _, r := range rows {
		text := r.text
		// Multi-line reports contain literal log text and copyable commands.
		if !strings.Contains(text, "\n") {
			text = strings.ReplaceAll(text, r.id, "JOB_ID")
		}
		if ids[text] == nil {
			order = append(order, text)
		}
		ids[text] = append(ids[text], r.id)
	}
	var lines []string
	left := 0
	for i, text := range order {
		jobs := ids[text]
		if i >= groups {
			left += len(jobs)
			continue
		}
		who := strings.Join(jobs[:min(names, len(jobs))], " ")
		if len(jobs) > names {
			who += fmt.Sprintf(" and %d more", len(jobs)-names)
		}
		if len(jobs) == 1 {
			text = strings.ReplaceAll(text, "JOB_ID", jobs[0])
		}
		lines = append(lines, who+" "+text)
	}
	if left > 0 {
		lines = append(lines, fmt.Sprintf("%d more: %s", left, rest))
	}
	return lines
}

func jobHistory(ctx context.Context, out io.Writer, c *client.Client, path string) error {
	history, err := readJobHistory(ctx, c, path)
	if err != nil {
		return err
	}
	return printJSON(out, history)
}

// readJobHistory reads through the first page's high-water mark.
func readJobHistory(ctx context.Context, c *client.Client, path string) (contract.LedgerPage, error) {
	var history contract.LedgerPage
	if err := c.Call(ctx, http.MethodGet, path, nil, &history); err != nil {
		return history, err
	}
	q := url.Values{"high_water": {strconv.Itoa(history.HighWater)}}
	for history.HasMore {
		q.Set("after", strconv.Itoa(history.Next))
		var next contract.LedgerPage
		if err := c.Call(ctx, http.MethodGet, path+"?"+q.Encode(), nil, &next); err != nil {
			return history, err
		}
		if next.Next <= history.Next && next.HasMore {
			return history, errors.New("job history pagination did not advance")
		}
		history.Entries = append(history.Entries, next.Entries...)
		history.Next, history.HasMore = next.Next, next.HasMore
	}
	return history, nil
}

// printLocal adds this machine's view (local.{queue,host}) to the status
// document; the menu-bar app reads it. The queue never fills it.
func printLocal(w io.Writer, raw []byte, queue, config string) error {
	var doc map[string]json.RawMessage
	if err := json.Unmarshal(raw, &doc); err != nil {
		return err
	}
	local := contract.CompactLocal{Queue: queue}
	if cfg, err := client.ReadInstalled(config); err == nil {
		local.Host = cfg.Host
	}
	doc["local"], _ = json.Marshal(local)
	return printJSON(w, doc)
}

// A single job can get many revisions while waiting for the same resources.
type waitProgress struct {
	waiting, announced bool
	starts             int
}

func (p *waitProgress) show(out io.Writer, w contract.WaitState) {
	if w.State == contract.StateRunning && w.StartedAt != nil {
		starts := 1
		if w.Timing != nil {
			starts = max(starts, w.Timing.CommandStarts)
		}
		if starts > p.starts {
			p.starts = starts
			p.line(out, clauses(" ", w.ID+" running", timingText(w.State, "", w.Timing)))
		}
		return
	}
	if p.waiting || w.State.Terminal() || len(waitActions(w)) > 0 {
		return
	}
	p.waiting = true
	state := displayState(w.State)
	if w.State == contract.StateRunning {
		state = "starting"
	}
	if w.Hold != nil && w.Hold.Code != "" {
		state += " (" + w.Hold.Code + ")"
	}
	p.line(out, w.ID+" "+state)
}

func (p *waitProgress) line(out io.Writer, state string) error {
	if !p.announced {
		p.announced = true
		state += ". " + waitPromise
	}
	_, err := fmt.Fprintln(out, state)
	return err
}

var errWaitTimeout = errors.New("wait timed out; jobs continue")

const waitPromise = "This command reports the outcome when ready."
const waitNotice = "Waiting. " + waitPromise + "\n"

// wait is the one way to wait. Exit codes: 0 succeeded, 1 failed or
// cancelled, 2 usage or API error, 3 timeout, 4 interrupted, 5 action needed. Jobs keep
// running whenever wait stops.
func wait(ctx context.Context, s stdio, args []string) error {
	f, a := newFlags(s, "wait")
	timeout := f.Duration("timeout", 0, "maximum wait, including downloads (default: no time limit)")
	summary := f.Bool("summary", false, "for several job IDs, print totals with details only for failures")
	verbose := f.Bool("verbose", false, "show state and retry notices; keep waiting through holds")
	outDir := f.String("out", "", "fetch verified results from succeeded jobs into DIR")
	f.Usage = func() {
		fmt.Fprintln(s.err, "Usage: myce wait JOB_ID [JOB_ID...] [--out DIR] [--summary | --verbose] [--timeout DURATION]")
		fmt.Fprintln(s.err, "Wait once for results or a hold that needs attention. You can run this in the background.")
		fmt.Fprintln(s.err, "Exit codes: 0 succeeded, 1 failed or cancelled, 2 usage, API or download error, 3 timeout, 4 interrupted, 5 action needed.")
		f.PrintDefaults()
	}
	if err := parseMixed(f, args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return nil
		}
		return &exitError{2, err}
	}
	if f.NArg() == 0 || isSet(f, "timeout") && *timeout <= 0 {
		return fail(2, "wait requires at least one job ID and any explicit timeout must be positive")
	}
	if *summary && *verbose {
		return fail(2, "--summary and --verbose cannot be combined")
	}
	compact := *summary && f.NArg() > 1
	if *timeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeoutCause(ctx, *timeout, errWaitTimeout)
		defer cancel()
	}
	if !*verbose {
		a.err = io.Discard
	}
	ctx = context.WithValue(ctx, recoveryFlagsKey{}, f)
	c, err := a.client()
	if err != nil {
		return &exitError{2, err}
	}
	var succeeded []string
	var timedSuccesses []string
	resultFiles := map[string]*contract.WaitResultFiles{}
	var ended []outcome
	var endStates []contract.WaitState
	var overflow string
	var progress waitProgress
	checkpointWarned := map[string]bool{}
	open := map[string]contract.WaitState{}
	failed, err := waitJobs(ctx, c, f.Args(), !*verbose, func(w contract.WaitState, changed bool) error {
		if open[w.ID] = w; w.State.Terminal() {
			delete(open, w.ID)
		}
		switch w.State {
		case contract.StateSucceeded:
			succeeded = append(succeeded, w.ID)
			if timing := timingText(w.State, "", w.Timing); timing != "" {
				timedSuccesses = append(timedSuccesses, w.ID+" succeeded "+timing)
			}
			if *outDir == "" && w.ResultFiles != nil {
				resultFiles[w.ID] = w.ResultFiles
			}
		case contract.StateFailed, contract.StateCancelled:
			endStates = append(endStates, w)
			ended = append(ended, outcome{w.ID, strings.TrimPrefix(waitFailure(w), w.ID+" ")})
		}
		if w.CheckpointWarning == "" {
			delete(checkpointWarned, w.ID)
		} else if !checkpointWarned[w.ID] {
			checkpointWarned[w.ID] = true
			if err := progress.line(s.err, w.ID+" "+oneLine(w.CheckpointWarning)); err != nil {
				return err
			}
		}
		if !*verbose {
			if f.NArg() == 1 {
				progress.show(s.err, w)
			} else if !progress.announced && !w.State.Terminal() && w.Stall == nil && len(waitActions(w)) == 0 {
				progress.announced = true
				fmt.Fprint(s.err, waitNotice)
			}
		}
		if !*verbose || !changed {
			return nil
		}
		if !w.State.Terminal() {
			return progress.line(s.err, detailedWait(w))
		}
		_, err := fmt.Fprintln(s.out, detailedWait(w))
		return err
	})
	var action *waitIntervention
	switch {
	case err != nil && errors.Is(context.Cause(ctx), errWaitTimeout):
		return fail(3, "%s", clauses("\n", errWaitTimeout.Error(), cutShort(succeeded, ended, open), waitAgain(f)))
	case err != nil && ctx.Err() != nil:
		return fail(4, "%s", clauses("\n", "wait interrupted; jobs continue", cutShort(succeeded, ended, open), waitAgain(f)))
	case errors.As(err, &action):
		if len(succeeded)+len(ended)+action.stalled == 0 {
			return &exitError{5, action}
		}
		details, overflow := explainAll(ctx, c, ended, endStates)
		failures := append(outcomeLines(details), overflow)
		stalled := ""
		if action.stalled > 0 {
			stalled = fmt.Sprintf(", %d stalled", action.stalled)
		}
		return fail(5, "%d succeeded, %d failed or cancelled%s so far. %s",
			len(succeeded), len(ended), stalled, clauses("\n", action.Error(), clauses("\n", failures...)))
	case err != nil:
		return &exitError{2, fmt.Errorf("wait: %w", err)}
	}

	verdict := fmt.Sprintf("%d succeeded, %d failed or cancelled", len(succeeded), len(ended))
	if len(succeeded) == 1 && !failed && f.NArg() == 1 {
		verdict = succeeded[0] + " succeeded"
		if len(timedSuccesses) != 0 {
			verdict = timedSuccesses[0]
		}
	} else if !*verbose {
		for _, line := range timedSuccesses {
			fmt.Fprintln(s.err, line)
		}
	}
	outcome := verdict
	sources := author.JobSources(f.Args())
	retrieving := *outDir != "" && len(succeeded) > 0
	var downloadErrors []string
	if *outDir != "" {
		var files int
		for _, id := range succeeded {
			prefix := ""
			if f.NArg() > 1 {
				prefix = id + "/"
			}
			n, err := fetchResultFiles(ctx, s.err, c, id, *outDir, prefix, 0, true, "")
			if err != nil {
				downloadErrors = append(downloadErrors, resultRecovery(id, err))
			}
			files += n
			if ctx.Err() != nil {
				break
			}
		}
		if f.NArg() > 1 && !compact && !*verbose && !failed && len(downloadErrors) == 0 {
			outcome = fmt.Sprintf("%d succeeded. Verified %d %s.", len(succeeded), files, plural(files, "file"))
		} else {
			outcome += fmt.Sprintf(". Outputs verified: %d file(s) in %s", files, *outDir)
		}
	}
	for _, line := range sourceLines(f.Args(), sources) {
		fmt.Fprintln(s.err, line)
	}
	for _, id := range f.Args() {
		if *outDir != "" || !sources[id].Returns {
			continue
		}
		retrieving = true
		if ctx.Err() != nil {
			break
		}
		var note string
		j, err := c.Job(ctx, id, "")
		if err == nil {
			var jobs []ran
			if jobs, err = runs(ctx, c, j); err == nil {
				note, err = bringBack(ctx, c, id, jobs, "", false)
			}
		}
		if err != nil {
			downloadErrors = append(downloadErrors, fmt.Sprintf("%s: its files are not here: %s", id, err))
		} else if note != "" {
			fmt.Fprintln(s.err, note)
		}
	}
	switch {
	case retrieving && errors.Is(context.Cause(ctx), errWaitTimeout):
		return fail(3, "%s\nwait timed out during output retrieval\n%s", verdict, waitAgain(f))
	case retrieving && ctx.Err() != nil:
		return fail(4, "%s\nwait interrupted during output retrieval\n%s", verdict, waitAgain(f))
	}
	// Once the jobs and file transfers settle, log readback is best effort.
	if !*verbose && ctx.Err() == nil {
		ended, overflow = explainAll(ctx, c, ended, endStates)
		if !compact && *outDir == "" {
			outcome = withOutput(ctx, c, s.err, outcome, succeeded, f.NArg() == 1)
		}
	}
	if f.NArg() <= contract.WaitResultDetailsLimit {
		for _, id := range succeeded {
			if !sources[id].Returns {
				showResultFiles(s.err, id, resultFiles[id])
			}
		}
	} else if len(resultFiles) > 0 {
		retained := false
		for _, files := range resultFiles {
			retained = retained || !files.Expired
		}
		if retained {
			fmt.Fprintln(s.err, "To fetch retained files, repeat the wait with --out DIR.")
		} else {
			fmt.Fprintln(s.err, "The result files expired.")
		}
	}
	failures := outcomeLines(ended)
	if overflow != "" {
		failures = append(failures, overflow)
	}
	switch {
	case len(downloadErrors) > 0:
		return fail(2, "%s\n%s", strings.Join(append(failures, downloadErrors...), "\n"), outcome)
	case *verbose && *outDir == "":
		if failed {
			return fail(1, "%s", strings.Join(failures, "\n"))
		}
		return nil
	case compact && failed: // preserve batch summary's stdout counts
		if _, err := fmt.Fprintln(s.out, outcome); err != nil {
			return &exitError{2, err}
		}
		return fail(1, "%s", strings.Join(failures, "\n"))
	case failed:
		return fail(1, "%s\n%s", strings.Join(failures, "\n"), outcome)
	}
	if _, err := fmt.Fprintln(s.out, outcome); err != nil {
		return &exitError{2, err}
	}
	return nil
}

// sourceLines says which edits the jobs ran with, once for jobs sent together.
func sourceLines(ids []string, sources map[string]author.JobSourceInfo) []string {
	var rows []outcome
	for _, id := range ids {
		if note := sourceNote(sources[id].Source); note != "" {
			rows = append(rows, outcome{id, "submitted " + note})
		}
	}
	return outcomeLines(rows)
}

func failureNext(w contract.WaitState) string {
	return cmpOr(oneLine(w.Next), "check myce status "+w.ID)
}

func waitFailure(w contract.WaitState) string {
	reason := oneLine(w.Reason)
	if w.NoStartRecorded {
		reason = clauses(". ", reason, "No command start recorded")
	}
	if w.Hold != nil {
		reason = clauses(". ", reason, "Last wait: "+oneLine(endedHold(*w.Hold)))
	}
	for _, piece := range w.PieceHolds {
		reason = clauses(". ", reason, fmt.Sprintf("%d %s, last wait: %s", piece.Count, plural(piece.Count, "piece"), oneLine(endedHold(piece.Hold))))
	}
	return w.ID + " " + clauses("; next: ", clauses(". ", clauses(" ", displayState(w.State), timingText(w.State, "", w.Timing)), reason), oneLine(w.Next))
}

// waitIntervention ends a compact wait early: jobs need a fix, or only
// stalled jobs remain and waiting longer would tell the caller nothing.
type waitIntervention struct {
	details []string
	stalled int
}

func (e *waitIntervention) Error() string {
	if e.stalled > 0 {
		return "Stalled jobs keep running.\n" +
			strings.Join(e.details, "\n")
	}
	return "Action needed. Jobs continue or stay paused. After addressing the hold, repeat the wait with the same IDs. To drop a job instead: myce cancel JOB_ID\n" +
		strings.Join(e.details, "\n")
}

// These holds name a fix the submitter can apply. Ordinary pauses can have
// an automatic resume time and operator holds can clear on another route.
func waitActions(w contract.WaitState) []string {
	if w.State.Terminal() {
		return nil
	}
	var details []string
	add := func(h contract.Hold, scope string) {
		if h.Owner == contract.OwnerYou && (h.Code == contract.ReasonNeedsYou || h.Code == contract.ReasonCantRunAnywhere || h.Code == contract.ReasonParityRequired) {
			detail := clauses("; next: ", oneLine(h.Summary()), h.Next)
			if h.Code == contract.ReasonCantRunAnywhere {
				if tool := unavailableJobTool(h.Detail); tool != "" {
					detail = "No available worker can run this job with " + tool + "."
				}
			}
			line := w.ID + scope + ": " + detail
			if !slices.Contains(details, line) {
				details = append(details, line)
			}
		}
	}
	if w.Hold != nil {
		add(*w.Hold, "")
	}
	for _, piece := range w.PieceHolds {
		add(piece.Hold, fmt.Sprintf(" (%d %s)", piece.Count, plural(piece.Count, "piece")))
	}
	return details
}

func unavailableJobTool(detail string) string {
	var tool string
	for reason := range strings.SplitSeq(detail, "; ") {
		missing, ok := strings.CutPrefix(reason, "missing tool ")
		if !ok {
			continue
		}
		name, _, hasWorkers := strings.Cut(missing, " on ")
		if !hasWorkers || name == "" || tool != "" && name != tool {
			return ""
		}
		tool = name
	}
	return tool
}

func resultRecovery(id string, err error) string {
	next := "retry myce result " + id + " --out DIR"
	var result *resultError
	if errors.Is(err, author.ErrReturnedPathCollision) {
		next = "use myce result " + id + " --out DIR on a filesystem that distinguishes both names"
	} else if errors.As(err, &result) && result.code == contract.CodeResultExpired {
		next = "look for an earlier download or rerun the job with a new key"
	}
	return fmt.Sprintf("%s output retrieval: %s; next: %s", id, oneLine(err.Error()), next)
}

// waitJobs follows revisions until every job has ended. observe sees each
// reply, with changed set when its status line changed. A compact waiter
// collects actionable holds across the whole wait before returning.
func waitJobs(ctx context.Context, c *client.Client, ids []string, stopForAction bool, observe func(contract.WaitState, bool) error) (failed bool, err error) {
	pending := map[string]uint64{}
	for _, id := range ids {
		pending[id] = 0
	}
	shown, ended := map[string]string{}, map[string]bool{}
	var actions []string
	stalled := map[string]outcome{}
	releases := map[string]func(){}
	defer func() {
		for _, release := range releases {
			release()
		}
	}()
	observeBatch := func(ids []string, reply contract.WaitReply) error {
		if len(reply.Jobs) != len(ids) {
			return fmt.Errorf("wait reply names %d jobs for %d IDs", len(reply.Jobs), len(ids))
		}

		for i, w := range reply.Jobs {
			if !strings.HasPrefix(w.ID, ids[i]) {
				return fmt.Errorf("wait reply names %q for requested ID %q", w.ID, ids[i])
			}
			if !w.State.Terminal() {
				w.Hold = resumeHold(ctx, c, w.Hold)
				for i := range w.PieceHolds {
					w.PieceHolds[i].Hold = *resumeHold(ctx, c, &w.PieceHolds[i].Hold)
				}
			}
			if !ended[w.ID] { // a prefix and the full ID can name one job
				// Compare stable facts. Running durations change on every read.
				untimed := w
				untimed.Timing = nil
				line := waitLine(untimed)
				if w.Timing != nil {
					line += fmt.Sprintf(" %d", w.Timing.CommandStarts)
				}
				if err := observe(w, shown[w.ID] != line); err != nil {
					return err
				}
				shown[w.ID], ended[w.ID] = line, w.State.Terminal()
				if stopForAction {
					actions = append(actions, waitActions(w)...)
				}
			}
			if !w.State.Terminal() {
				delete(pending, ids[i])
				pending[w.ID] = w.Revision
				if releases[w.ID] == nil {
					releases[w.ID] = watching(w.ID)
				}
				delete(stalled, w.ID)
				if w.Stall != nil {
					stalled[w.ID] = outcome{w.ID, w.Stall.String() + "; next: " + w.Stall.Action(w.ID)}
				}
				continue
			}
			if release := releases[w.ID]; release != nil {
				release()
				delete(releases, w.ID)
			}
			delete(stalled, w.ID)
			delete(pending, ids[i])
			failed = failed || w.State != contract.StateSucceeded
		}
		return nil
	}
	var last string
	for len(pending) > 0 {
		ids := slices.Sorted(maps.Keys(pending))
		batches := 1 + (len(ids)-1)/contract.WaitBatchSize
		start, found := slices.BinarySearch(ids, last)
		if found {
			start++
		}
		if start == len(ids) {
			start = 0
		}
		end := min(len(ids), start+contract.WaitBatchSize)
		last = ids[end-1]
		after := map[string]uint64{}
		for _, id := range ids[start:end] {
			if pending[id] != 0 {
				after[id] = pending[id]
			}
		}
		reply, err := c.Wait(ctx, contract.WaitRequest{IDs: ids[start:end], After: after, Seconds: max(1, client.WaitSeconds/batches)})
		if err != nil {
			return failed, err
		}
		if err := observeBatch(ids[start:end], reply); err != nil {
			return failed, err
		}
		if len(actions) > 0 {
			// Earlier batches may have changed while we waited. Read each
			// other pending ID once without waiting for a revision.
			for batch := range slices.Chunk(slices.Delete(ids, start, end), contract.WaitBatchSize) {
				snapshot, err := c.WaitSnapshot(ctx, batch)
				if err == nil {
					err = observeBatch(batch, snapshot)
				}
				if err != nil {
					// Keep the known intervention even if another job expired.
					actions = append(actions, "Could not check all remaining jobs: "+oneLine(err.Error()))
					break
				}
			}
			slices.Sort(actions)
			return failed, &waitIntervention{details: slices.Compact(actions)}
		}
		if stopForAction && len(pending) > 0 && len(stalled) == len(pending) {
			return failed, &waitIntervention{details: outcomeLines(slices.Collect(maps.Values(stalled))), stalled: len(stalled)}
		}
	}
	return failed, nil
}

func result(ctx context.Context, s stdio, args []string) error {
	f, a := newFlags(s, "result")
	out := f.String("out", "", "directory for verified outputs")
	attempt := f.Int("attempt", 0, "fetch the files a failed attempt kept")
	project := projectCheckFlag(f)
	if err := parseMixed(f, args); err != nil {
		return err
	}
	if f.NArg() != 1 || *out == "" {
		return errors.New("usage: myce result JOB_ID [--attempt N] [--project PROJECT] --out DIR")
	}
	if err := checkProjectFlag(f, *project); err != nil {
		return err
	}
	c, err := a.client()
	if err != nil {
		return err
	}
	_, err = fetchResultFiles(ctx, s.err, c, f.Arg(0), *out, "", *attempt, false, *project)
	return err
}

// resultError gives shell callers a stable code with its cause.
type resultError struct {
	code string
	err  error
}

func (e *resultError) Error() string { return e.code + ": " + e.err.Error() }
func (e *resultError) Unwrap() error { return e.err }

func showResultFiles(notices io.Writer, id string, files *contract.WaitResultFiles) {
	if files == nil || len(files.Names) == 0 {
		return
	}
	var names []string
	for _, name := range files.Names {
		if strings.IndexFunc(name, unicode.IsControl) >= 0 {
			name = strconv.Quote(name)
		}
		names = append(names, name)
	}
	list := strings.Join(names, ", ")
	if files.More > 0 {
		list += fmt.Sprintf(" and %d more", files.More)
	}
	if files.Expired {
		fmt.Fprintf(notices, "%s: Its files expired: %s.\n", id, list)
		return
	}
	fmt.Fprintf(notices, "%s: Its files: %s (%s total). To get them: myce result %s --out DIR\n", id, list, humanize.Bytes(files.Bytes), id)
}

// fetchResult downloads a job's accepted outputs (a fan-out parent's as
// KEY/NAME), or a failed attempt's kept files, verifying each file's size
// and SHA-256 before it appears in out.
func fetchResult(ctx context.Context, notices io.Writer, c *client.Client, id, out string, attempt int, allowEmpty bool) (int, error) {
	return fetchResultFiles(ctx, notices, c, id, out, "", attempt, allowEmpty, "")
}

func fetchResultFiles(ctx context.Context, notices io.Writer, c *client.Client, id, out, prefix string, attempt int, allowEmpty bool, project string) (int, error) {
	failed := func(code string, err error) error {
		var api *contract.APIError
		if errors.As(err, &api) {
			code = api.Code
		}
		return &resultError{cmpOr(code, "result_download_failed"), err}
	}
	j, err := c.Job(ctx, id, "")
	if err != nil {
		return 0, failed("", err)
	}
	if err := checkJobProject(j, project); err != nil {
		return 0, err
	}
	if j.FilesExpired {
		return 0, failed(contract.CodeResultExpired, errors.New("retained result files expired"))
	}
	files, err := resultFiles(ctx, c, j, attempt)
	if err != nil {
		return 0, failed("", err)
	}
	if attempt == 0 && (j.State != contract.StateSucceeded || len(files) == 0 && !allowEmpty) {
		reason, _ := jobReason(j)
		return 0, failed("result_not_accepted", fmt.Errorf("job has no accepted result (state %s); %s", j.State, reason))
	}
	root, err := filepath.Abs(out)
	if err != nil {
		return 0, failed("", err)
	}
	verified := map[string]struct{}{}
	var invalid []error
	for _, name := range slices.Sorted(maps.Keys(files)) {
		if !cleanName(name) || !cleanName(prefix+name) {
			invalid = append(invalid, fmt.Errorf("result name %q must be a clean relative path", prefix+name))
			continue
		}
		dest := filepath.Join(root, filepath.FromSlash(prefix+name))
		for p := filepath.Dir(dest); p != root; p = filepath.Dir(p) {
			if info, err := os.Lstat(p); err == nil && !info.IsDir() {
				return len(verified), failed("result_invalid", errors.New("result parent must be a directory"))
			}
		}
		if path.Base(name) == author.WrittenFiles {
			dir := filepath.Dir(dest)
			names, err := unpackResult(ctx, notices, c, files[name], dir)
			if err != nil {
				return len(verified), failed("", err)
			}
			// A declared output may also be present in the returned files.
			for _, name := range names {
				verified[filepath.Join(dir, filepath.FromSlash(name))] = struct{}{}
			}
			continue
		}
		if err := c.Get(ctx, files[name], dest); err != nil {
			return len(verified), failed("", err)
		}
		verified[dest] = struct{}{}
	}
	if err := errors.Join(invalid...); err != nil {
		return len(verified), failed("result_invalid", err)
	}
	return len(verified), nil
}

func unpackResult(ctx context.Context, notices io.Writer, c *client.Client, ref contract.FileRef, out string) ([]string, error) {
	if err := os.MkdirAll(out, 0o700); err != nil {
		return nil, err
	}
	// Prefer staging on the destination's volume, as for other results.
	// A sibling keeps the archive out of its own extraction tree.
	parent := filepath.Dir(filepath.Clean(out))
	var tmp string
	var err error
	if parent != filepath.Clean(out) {
		tmp, err = os.MkdirTemp(parent, ".myce-result-")
	}
	if tmp == "" {
		tmp, err = os.MkdirTemp("", "myce-result-")
		if err != nil {
			return nil, err
		}
	}
	defer os.RemoveAll(tmp)
	archive := filepath.Join(tmp, author.WrittenFiles)
	if err := c.Get(ctx, ref, archive); err != nil {
		return nil, err
	}
	names, left, err := author.Unpack(archive, out)
	_, notes := returnNotes(left)
	for _, note := range notes {
		fmt.Fprintln(notices, note)
	}
	return names, err
}

// resultFiles names every file to fetch: the accepted outputs, each piece's
// under its key, or one failed attempt's kept files under kept/.
func resultFiles(ctx context.Context, c *client.Client, j contract.Job, attempt int) (contract.FileManifest, error) {
	if attempt != 0 {
		files, ok := j.KeptFiles[attempt]
		if !ok {
			return nil, fmt.Errorf("attempt %d kept no files", attempt)
		}
		named := contract.FileManifest{}
		for name, ref := range files {
			named["kept/"+name] = ref
		}
		return named, nil
	}
	if j.FanOut == nil {
		return j.OutputRefs, nil
	}
	files := contract.FileManifest{}
	if len(j.FanOut.Results) > 0 && len(j.FanOut.Results) == len(j.FanOut.Children) {
		for key, piece := range j.FanOut.Results {
			for name, ref := range piece.OutputRefs {
				files[key+"/"+name] = ref
			}
		}
		return files, nil
	}
	// Some older replies only listed child IDs.
	for _, id := range j.FanOut.Children {
		piece, err := c.Job(ctx, id, "")
		if err != nil {
			return nil, err
		}
		if piece.Batch == nil || len(piece.Batch.Pieces) != 1 || piece.Batch.Pieces[0].Key == "" {
			return nil, fmt.Errorf("piece %s reply does not name its key", id)
		}
		for name, ref := range piece.OutputRefs {
			files[piece.Batch.Pieces[0].Key+"/"+name] = ref
		}
	}
	return files, nil
}

func logs(ctx context.Context, s stdio, args []string) error {
	f, a := newFlags(s, "logs")
	followFlag := f.Bool("follow", false, "follow until the job ends")
	after := f.Int64("after", 0, "resume after this sequence number")
	tail := f.Int("tail", 0, "show the last N lines before following")
	project := projectCheckFlag(f)
	if err := positionals(f, args, 1, "usage: myce logs JOB_ID [--follow] [--after SEQ | --tail N] [--project PROJECT]"); err != nil {
		return err
	}
	if *after < 0 {
		return errors.New("logs --after must be nonnegative")
	}
	tailSet := isSet(f, "tail")
	if *tail < 0 || tailSet && isSet(f, "after") {
		return errors.New("logs --tail requires a nonnegative line count and cannot be combined with --after")
	}
	if err := checkProjectFlag(f, *project); err != nil {
		return err
	}
	ctx = context.WithValue(ctx, recoveryFlagsKey{}, f)
	c, err := a.client()
	if err != nil {
		return err
	}
	j, err := c.Job(ctx, f.Arg(0), "")
	if err != nil {
		return err
	}
	if err := checkJobProject(j, *project); err != nil {
		return err
	}
	showKept := func(job contract.Job) {
		if action := job.KeptFileAction(); action != "" && *after == 0 {
			fmt.Fprintln(s.err, "next:", action)
		}
	}
	retries := retryNotes{client: c, job: j.ID}
	if j.Spec.Logs == "none" {
		if *after == 0 {
			if err := retries.show(ctx, s.err, retryAttempt(j.Attempt, j.State)); err != nil {
				return err
			}
		}
		_, err := fmt.Fprintln(s.out, "logs are disabled for this job (logs: none)")
		showKept(j)
		return err
	}
	cursor := *after
	output := s.out
	// The job's text comes out as it was printed. A chunk can end anywhere in
	// a line, so only a change of attempt puts a line of ours between two.
	shown, midLine := -1, false
	print := func(l contract.Log) error {
		text := l.Text
		if text == "" {
			return nil
		}
		if l.Attempt != shown {
			label := ""
			if reason := retries.take(ctx, l.Attempt); reason != "" {
				label = attemptReasonLine(l.Attempt, reason)
			} else if l.Attempt == 0 {
				label = "[attempt 0: environment failure]\n"
			} else if shown >= 0 {
				label = fmt.Sprintf("[attempt %d]\n", l.Attempt)
			}
			if label != "" && midLine {
				label = "\n" + label
			}
			text = label + text
		}
		shown, midLine = l.Attempt, !strings.HasSuffix(text, "\n")
		_, err := fmt.Fprint(output, text)
		return err
	}
	if tailSet {
		err := readLogTail(s.out, *tail, func(w io.Writer) error {
			output = w
			return drainLogs(ctx, c, j.ID, &cursor, print)
		})
		if err != nil {
			return err
		}
		output = s.out
		if *tail == 0 {
			midLine = false
		}
	} else {
		err = drainLogs(ctx, c, j.ID, &cursor, print)
	}
	if err == nil && *after == 0 {
		err = retries.show(ctx, s.err, retryAttempt(j.Attempt, j.State))
	}
	var failed bool
	if err == nil && *followFlag {
		failed, err = waitJobs(ctx, c, []string{j.ID}, false, func(w contract.WaitState, changed bool) error {
			if err := reportHold(s, w, changed); err != nil {
				return err
			}
			if err := drainLogs(ctx, c, j.ID, &cursor, print); err != nil {
				return err
			}
			if *after == 0 {
				return retries.show(ctx, s.err, retryAttempt(w.Attempt, w.State))
			}
			return nil
		})
	}
	if err != nil {
		return fmt.Errorf("%w; resume with: myce logs %s --after %d", err, j.ID, cursor)
	}
	if cursor != 0 {
		return nil
	}
	// Follow may predate publication. An optional hint must not turn a
	// successful log read into a failure if the job expires meanwhile.
	if failed && !j.State.Terminal() {
		if ended, err := c.Job(ctx, j.ID, "status"); err == nil {
			showKept(ended)
		}
		return nil
	}
	showKept(j)
	return nil
}

func reportHold(s stdio, w contract.WaitState, changed bool) error {
	if !changed || w.Hold == nil && len(w.PieceHolds) == 0 {
		return nil
	}
	_, err := fmt.Fprintln(s.err, waitLine(w))
	return err
}

// drainLogs visits every log chunk after the cursor, with the fleet token
// redacted from job output.
func drainLogs(ctx context.Context, c *client.Client, id string, cursor *int64, visit func(contract.Log) error) error {
	for {
		page, err := c.LogPage(ctx, id, *cursor)
		if err != nil {
			return err
		}
		for _, l := range page.Chunks {
			l.Text = c.Redact(l.Text)
			if err := visit(l); err != nil {
				return err
			}
			*cursor = l.Seq
		}
		if page.Next == 0 {
			return nil
		}
	}
}

func pause(ctx context.Context, s stdio, args []string) error {
	f, a := newFlags(s, "pause")
	var r contract.PauseJobRequest
	f.StringVar(&r.Reason, "reason", "", "required reason for starting or updating a pause")
	until := f.String("until", "", "absolute RFC3339 resume time")
	f.BoolVar(&r.Yield, "yield", false, "pause a running attempt after releasing it")
	f.BoolVar(&r.ConfirmRestart, "confirm-restart", false, "allow --yield to discard non-resumable progress")
	f.StringVar(&r.Project, "project", "", "owning project when outside its checkout")
	if err := positionals(f, args, 1, "usage: myce pause JOB_ID --reason TEXT [--project PROJECT] [--until RFC3339] [--yield [--confirm-restart]]"); err != nil {
		return err
	}
	if isSet(f, "project") && r.Project == "" {
		return errors.New("--project requires the owning project name")
	}
	if r.ConfirmRestart && !r.Yield {
		return errors.New("--confirm-restart requires --yield")
	}
	if *until != "" {
		t, err := time.Parse(time.RFC3339, *until)
		if err != nil {
			return fmt.Errorf("--until must be an absolute RFC3339 time: %w", err)
		}
		r.Until = &t
	}
	c, err := a.client()
	if err != nil {
		return err
	}
	j, err := c.Job(ctx, f.Arg(0), "")
	if err != nil {
		return err
	}
	if r.Project == "" {
		r.Project = author.KnownCheckoutProject(ctx)
	}
	if r.Project == "" || r.Project != j.Spec.Project {
		return fmt.Errorf("job %s belongs to project %q. To pause it, run %s", j.ID, j.Spec.Project,
			projectControlRetry(f, j.Spec.Project, []string{j.ID}))
	}
	r.IfRevision = &j.PauseRevision
	if r.Yield { // a yield applies only to the attempt observed here
		r.IfAttempt = &j.Attempt
	}
	var raw []byte
	path := client.JobPath(j.ID, "/pause")
	err = c.Call(ctx, http.MethodPost, path, r, &raw)
	var api *contract.APIError
	if errors.As(err, &api) && api.Code == contract.CodeRequestInvalid && api.Field == "if_revision" {
		// The previous queue rejects unknown fields before making any change.
		r.IfRevision = nil
		err = c.Call(ctx, http.MethodPost, path, r, &raw)
	}
	if err != nil {
		return err
	}
	return printRaw(s.out, raw)
}

func priority(ctx context.Context, s stdio, args []string) error {
	f, a := newFlags(s, "priority")
	var r contract.PriorityRequest
	f.StringVar(&r.Project, "project", "", "owning project")
	f.StringVar(&r.Priority, "priority", "", "urgent, normal or low")
	if err := positionals(f, args, 1, "usage: myce priority JOB_ID --project PROJECT --priority urgent|normal|low"); err != nil {
		return err
	}
	if r.Project == "" || !contract.ValidPriority(r.Priority) {
		return fail(exitUsage, "specify --project and --priority urgent|normal|low")
	}
	c, err := a.client()
	if err != nil {
		return err
	}
	var raw []byte
	if err := c.Call(ctx, http.MethodPost, client.JobPath(f.Arg(0), "/priority"), r, &raw); err != nil {
		return err
	}
	return printRaw(s.out, raw)
}

func resume(ctx context.Context, s stdio, args []string) error {
	f, a := newFlags(s, "resume")
	project := projectCheckFlag(f)
	if err := positionals(f, args, 1, "usage: myce resume JOB_ID [--project PROJECT]"); err != nil {
		return err
	}
	if err := checkProjectFlag(f, *project); err != nil {
		return err
	}
	c, err := a.client()
	if err != nil {
		return err
	}
	j, err := c.Job(ctx, f.Arg(0), "") // resume only the pause observed here
	if err != nil {
		return err
	}
	if err := checkJobProject(j, *project); err != nil {
		return err
	}
	var raw []byte
	if err := c.Call(ctx, http.MethodPost, client.JobPath(j.ID, "/resume"), contract.ResumeJobRequest{IfRevision: j.PauseRevision}, &raw); err != nil {
		return err
	}
	return printRaw(s.out, raw)
}

func projectCheckFlag(f *flag.FlagSet) *string {
	return f.String("project", "", "check that the job belongs to this project")
}

func checkProjectFlag(f *flag.FlagSet, project string) error {
	if isSet(f, "project") && project == "" {
		return errors.New("--project requires the owning project name")
	}
	return nil
}

func checkJobProject(j contract.Job, project string) error {
	if project != "" && project != j.Spec.Project {
		return fmt.Errorf("job %s belongs to project %q. Check the job ID and --project", j.ID, j.Spec.Project)
	}
	return nil
}

func cancel(ctx context.Context, s stdio, args []string) error {
	f, a := newFlags(s, "cancel")
	project := f.String("project", "", "owning project for the job IDs or submission key")
	key := f.String("key", "", "submission key to cancel")
	confirm := f.Bool("wait", false, "wait for release confirmation (exit 75 while unconfirmed)")
	timeout := f.Duration("timeout", 0, "maximum wait for release")
	if err := parseMixed(f, args); err != nil {
		return err
	}
	keyed := isSet(f, "key")
	if keyed && (*project == "" || *key == "" || f.NArg() != 0) || !keyed && f.NArg() == 0 || isSet(f, "project") && *project == "" {
		return fail(2, "usage: myce cancel (JOB_ID... [--project PROJECT] | --project PROJECT --key KEY) [--wait [--timeout DURATION]]")
	}
	if isSet(f, "timeout") && (!*confirm || *timeout <= 0) {
		return fail(2, "--timeout requires --wait and a positive duration")
	}
	c, err := a.client()
	if err != nil {
		return err
	}
	if *timeout > 0 {
		var stop context.CancelFunc
		ctx, stop = context.WithTimeout(ctx, *timeout)
		defer stop()
	}
	if keyed {
		ack, err := c.CancelKey(ctx, *project, *key)
		if err != nil {
			return err
		}
		return finishCancellation(ctx, s.out, c, ack, *project, *confirm)
	}
	if *project == "" {
		*project = author.KnownCheckoutProject(ctx)
	}
	// Resolve and check all targets before sending any cancellation. Send
	// exact IDs so an ambiguous prefix cannot change meaning after the check.
	ids := make([]string, 0, f.NArg())
	seen := make(map[string]bool)
	byProject := make(map[string][]string)
	var projects []string
	var mismatch string
	for _, id := range f.Args() {
		j, err := c.Job(ctx, id, "")
		if err != nil {
			return err
		}
		if !seen[j.ID] {
			seen[j.ID] = true
			ids = append(ids, j.ID)
			if len(byProject[j.Spec.Project]) == 0 {
				projects = append(projects, j.Spec.Project)
			}
			byProject[j.Spec.Project] = append(byProject[j.Spec.Project], j.ID)
		}
		if mismatch == "" && (*project == "" || *project != j.Spec.Project) {
			mismatch = fmt.Sprintf("job %s belongs to project %q.", j.ID, j.Spec.Project)
		}
	}
	if mismatch != "" {
		var retries []string
		for _, name := range projects {
			retries = append(retries, projectControlRetry(f, name, byProject[name]))
		}
		if len(retries) == 1 {
			return fmt.Errorf("%s To cancel, run %s", mismatch, retries[0])
		}
		return fmt.Errorf("%s To cancel, run one command per project:\n%s", mismatch, strings.Join(retries, "\n"))
	}
	acks := make([]contract.Cancellation, 0, len(ids))
	var result error
	for _, id := range ids {
		ack, err := c.CancelInProject(ctx, id, *project)
		if err != nil {
			result = err
			break
		}
		acks = append(acks, ack)
	}
	for _, ack := range acks {
		result = errors.Join(result, finishCancellation(ctx, s.out, c, ack, *project, *confirm))
	}
	return result
}

func projectControlRetry(f *flag.FlagSet, project string, ids []string) string {
	command := append([]string{"myce", f.Name()}, ids...)
	command = append(command, "--project", project)
	f.Visit(func(option *flag.Flag) {
		switch option.Name {
		case "project", "token":
		case "wait", "yield", "confirm-restart":
			if option.Value.String() == "true" {
				command = append(command, "--"+option.Name)
			}
		default:
			command = append(command, "--"+option.Name, option.Value.String())
		}
	})
	// Keep a caller-supplied multiline pause reason inside its shell quotes.
	for i, word := range command {
		command[i] = shellWord(word)
	}
	return strings.Join(command, " ")
}

func finishCancellation(ctx context.Context, out io.Writer, c *client.Client, ack contract.Cancellation, project string, confirm bool) error {
	released := func() bool {
		return ack.WillNotRun && ack.Release != nil && (*ack.Release == "confirmed" || *ack.Release == "not_applicable")
	}
	// Release is exact: the queue confirms it once the worker reports it. A
	// waiting cancel follows the job's revisions instead of polling.
	settle := func(id string) error {
		j, err := c.Job(ctx, id, "")
		if err != nil {
			return err
		}
		// The release may already be reflected in this revision. Check
		// it before waiting for another change, using the acknowledged ID.
		next, err := c.CancelInProject(ctx, id, project)
		if err != nil {
			return err
		}
		ack = next
		if released() || ack.Release == nil {
			return nil
		}
		_, err = c.Wait(ctx, contract.WaitRequest{IDs: []string{id}, After: map[string]uint64{id: j.Revision}, Seconds: client.WaitSeconds})
		return err
	}
	for confirm && ack.Release != nil && !released() && ack.JobID != nil {
		err := settle(*ack.JobID)
		if err != nil && ctx.Err() != nil {
			break
		}
		if err != nil {
			return err
		}
	}
	if ack.WillNotRun {
		if err := printJSON(out, ack); err != nil {
			return err
		}
	}
	if released() {
		return nil
	}
	release, message := "unknown", "release not confirmed"
	if ack.Release != nil {
		release = *ack.Release
	}
	if errors.Is(ctx.Err(), context.DeadlineExceeded) {
		message = "timed out waiting for release"
	}
	retry := "Repeat the same cancellation with --wait."
	if ack.JobID != nil && *ack.JobID != "" {
		retry = "Run " + shellWords([]string{"myce", "cancel", "--wait", *ack.JobID, "--project", project})
	}
	return fail(exitBusy, "cancel acknowledged but %s (release=%s). %s", message, release, retry)
}

func submit(ctx context.Context, s stdio, args []string) error {
	f, a := newFlags(s, "submit")
	filesFrom := f.String("files-from", "", "upload inputs: {destination: relative/path} from this directory")
	target := notifyFlag(f)
	if err := positionals(f, args, 1, "usage: myce submit [--files-from DIR] [--notify TARGET] job.yaml"); err != nil {
		return err
	}
	if err := checkNotify(*target); err != nil {
		return err
	}
	sub, err := author.Batch(f.Arg(0))
	if err != nil {
		return err
	}
	if err := batchInputs(&sub, *filesFrom); err != nil {
		return err
	}
	c, err := a.client()
	if err != nil {
		return err
	}
	if _, err := upload(ctx, c, &sub.Spec, sub.LocalInputs, sub.Source, sub.Receipt != ""); err != nil {
		return err
	}
	job, err := c.Submit(ctx, sub.Spec, *target)
	if err != nil {
		return err
	}
	freshKey := ""
	if sub.Spec.SubmissionKey != "" {
		freshKey = "a new submission_key in the YAML"
	}
	submissionNotice(s.err, job, sub.Spec, freshKey)
	_ = printPortability(s.err, job.Portability)
	printHostHold(s.err, job)
	_, err = fmt.Fprintln(s.out, job.ID)
	if err == nil && *target == "" && !job.State.Terminal() {
		fmt.Fprintf(s.err, "wake: myce wait %s\n", job.ID)
	}
	return err
}

// batchInputs checks the same local files before advice and upload.
// Keep the original input mapping for existing keyed submissions without a root.
func batchInputs(sub *contract.Submission, folder string) error {
	if folder != "" {
		if len(sub.Spec.Files) > 0 {
			return errors.New("--files-from uploads local inputs; omit it for uploaded files or declare inputs: {destination: relative/path}")
		}
		root, err := filepath.EvalSymlinks(folder)
		if err != nil {
			return err
		}
		folder, err = filepath.Abs(root)
		if err != nil {
			return err
		}
		sub.Spec.Inputs = nil
	}
	for _, dest := range slices.Sorted(maps.Keys(sub.LocalInputs)) {
		source := sub.LocalInputs[dest]
		if folder != "" {
			if filepath.IsAbs(source) {
				return fmt.Errorf("inputs.%s must be relative to --files-from", dest)
			}
			real, err := filepath.EvalSymlinks(filepath.Join(folder, source))
			if err != nil {
				return fmt.Errorf("inputs.%s: %w", dest, err)
			}
			if rel, err := filepath.Rel(folder, real); err != nil || !filepath.IsLocal(rel) {
				return fmt.Errorf("inputs.%s escapes --files-from folder", dest)
			}
			source = real
			sub.LocalInputs[dest] = real
		}
		info, err := os.Stat(source)
		if err != nil {
			return fmt.Errorf("inputs.%s: %w", dest, err)
		}
		if !info.Mode().IsRegular() {
			return fmt.Errorf("inputs.%s must be a regular file", dest)
		}
		f, err := os.Open(source)
		if err != nil {
			return fmt.Errorf("inputs.%s: %w", dest, err)
		}
		if err := f.Close(); err != nil {
			return err
		}
	}
	return nil
}

const notifyUsage = "usage: myce notify set NAME --project PROJECT < URL_FILE  (the receiver URL is read from stdin, never from arguments)"

const attachUsage = "usage: myce notify attach JOB_ID TARGET"

func attachNotify(ctx context.Context, s stdio, args []string) error {
	f, a := newFlags(s, "notify attach")
	if err := positionals(f, args, 2, attachUsage); err != nil {
		return err
	}
	if !contract.ValidReceiverName(f.Arg(1)) {
		return errors.New(attachUsage)
	}
	c, err := a.client()
	if err != nil {
		return err
	}
	j, err := c.Job(ctx, f.Arg(0), "")
	if err != nil {
		return err
	}
	req := contract.AttachNotifyRequest{Project: j.Spec.Project, Target: f.Arg(1)}
	var raw []byte
	if err := c.Call(ctx, http.MethodPost, client.JobPath(j.ID, "/notify"), req, &raw); err != nil {
		return err
	}
	return printRaw(s.out, raw)
}

// notify registers or rotates a project's completion receiver. The URL is a
// secret: it comes from stdin and is never printed.
func notify(ctx context.Context, s stdio, args []string) error {
	if len(args) > 0 && args[0] == "attach" {
		return attachNotify(ctx, s, args[1:])
	}
	if len(args) == 0 || args[0] != "set" {
		return errors.New(notifyUsage + "\n" + attachUsage)
	}
	f, a := newFlags(s, "notify set")
	project := f.String("project", "", "project that owns the receiver")
	if err := parseMixed(f, args[1:]); err != nil {
		return err
	}
	if f.NArg() != 1 || *project == "" || !contract.ValidReceiverName(f.Arg(0)) {
		return errors.New(notifyUsage)
	}
	line, err := bufio.NewReader(io.LimitReader(s.in, 4096)).ReadString('\n')
	if err != nil && err != io.EOF {
		return err
	}
	receiver := strings.TrimSpace(line)
	if receiver == "" {
		return errors.New(notifyUsage)
	}
	c, err := a.client()
	if err != nil {
		return err
	}
	var raw []byte
	path := "/api/notify/receivers/" + url.PathEscape(*project) + "/" + url.PathEscape(f.Arg(0))
	if err := c.Call(ctx, http.MethodPut, path, contract.Receiver{URL: receiver}, &raw); err != nil {
		return errors.New(strings.ReplaceAll(err.Error(), receiver, "[receiver]"))
	}
	return printRaw(s.out, raw)
}

func file(ctx context.Context, s stdio, args []string) error {
	const usage = "usage: myce file put [--project NAME --wheel] FILE | get --size-bytes N SHA256 DEST | holdings"
	if showSubcommandHelp(s, args, usage) {
		return nil
	}
	if len(args) == 0 {
		return errors.New(usage)
	}
	if args[0] == "holdings" {
		return holdings(ctx, s, args[1:])
	}
	if args[0] != "put" && args[0] != "get" {
		return fail(2, "unknown command %q", "file "+args[0])
	}
	f, a := newFlags(s, "file "+args[0])
	var size int64
	if args[0] == "get" {
		f.Int64Var(&size, "size-bytes", -1, "expected file byte count")
	}
	project := f.String("project", "", "project the wheel belongs to")
	wheel := f.Bool("wheel", false, "upload a private Python wheel")
	if err := f.Parse(args[1:]); err != nil {
		return err
	}
	if f.NArg() != map[string]int{"put": 1, "get": 2}[args[0]] {
		return errors.New(usage)
	}
	if args[0] == "get" && size < 0 {
		return errors.New("get requires --size-bytes, SHA256 and a new destination")
	}
	if !*wheel {
		var projectSet bool
		f.Visit(func(flag *flag.Flag) { projectSet = projectSet || flag.Name == "project" })
		if projectSet {
			return errors.New("--project requires --wheel")
		}
	}
	if *wheel && (args[0] != "put" || strings.TrimSpace(*project) == "" || strings.Contains(*project, "/") || !strings.HasSuffix(f.Arg(0), ".whl")) {
		return errors.New("--wheel requires file put, a project and a .whl file")
	}
	c, err := a.client()
	if err != nil {
		return err
	}
	if args[0] == "get" {
		if _, err := os.Lstat(f.Arg(1)); err == nil {
			return errors.New("destination exists")
		}
		return c.Get(ctx, contract.FileRef{SHA256: f.Arg(0), SizeBytes: size}, f.Arg(1))
	}
	if *wheel {
		ref, err := c.PutProjectWheel(ctx, *project, f.Arg(0))
		if err != nil {
			return err
		}
		return printJSON(s.out, ref)
	}
	ref, err := c.PutPath(ctx, f.Arg(0))
	if err != nil {
		return err
	}
	return printJSON(s.out, ref)
}

// holdings prints where files are held and the bytes each path moved
// since the queue started: the transfer baseline.
func holdings(ctx context.Context, s stdio, args []string) error {
	f, a := newFlags(s, "file holdings")
	if err := f.Parse(args); err != nil {
		return err
	}
	if f.NArg() != 0 {
		return errors.New("usage: myce file holdings")
	}
	c, err := a.client()
	if err != nil {
		return err
	}
	var out contract.HoldingsSummary
	if err := c.Call(ctx, "GET", "/api/files/holdings", nil, &out); err != nil {
		return err
	}
	enc := json.NewEncoder(s.out)
	enc.SetIndent("", "  ")
	return enc.Encode(out)
}

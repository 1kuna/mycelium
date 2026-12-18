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
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"

	"mycelium/v7/author"
	"mycelium/v7/client"
	"mycelium/v7/contract"
)

// status prints a state, one sentence and one action; --json, --history
// and --sections print the queue's documents.
func status(ctx context.Context, s stdio, args []string) error {
	f, a := newFlags(s, "status")
	asJSON := f.Bool("json", false, "print the queue's status document")
	history := f.Bool("history", false, "print retained evidence as JSON")
	sections := f.String("sections", "", "print these status sections as JSON (jobs, machines, alerts, idle, usage, storage)")
	if err := parseMixed(f, args); err != nil {
		return err
	}
	if f.NArg() > 1 || f.NArg() == 1 && *sections != "" {
		return errors.New("usage: myce status [JOB_ID] [--json | --history] | myce status --sections LIST")
	}
	c, err := a.client()
	if err != nil {
		return err
	}
	if f.NArg() == 1 {
		path := client.JobPath(f.Arg(0))
		if *history {
			return jobHistory(ctx, s.out, c, path+"/ledger")
		}
		var raw []byte
		if err := c.Call(ctx, http.MethodGet, path+"?view=status", nil, &raw); err != nil {
			return err
		}
		if *asJSON {
			return printRaw(s.out, raw)
		}
		var j contract.Job
		if err := json.Unmarshal(raw, &j); err != nil {
			return err
		}
		if _, err := fmt.Fprintln(s.out, j.ID, statusLine(j)); err != nil {
			return err
		}
		if guidance := jobGuidance(j, time.Now()); guidance != "" {
			if _, err := fmt.Fprintln(s.err, guidance); err != nil {
				return err
			}
		}
		// statusLine already printed comparisons in the variant advice.
		if j.Portability != nil {
			j.Portability.Comparisons = nil
		}
		return printPortability(s.out, j.Portability)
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
	state, sentence, next := fleetSummary(view)
	if _, err := fmt.Fprintf(s.out, "%s: %s.\n", state, sentence); err != nil {
		return err
	}
	for _, m := range view.Machines {
		if m.Version != "" || m.WorkerService != "" {
			if _, err := fmt.Fprintf(s.out, "%s reported binary %s · worker service %s\n",
				m.ID, cmpOr(oneLine(m.Version), "unknown"), cmpOr(oneLine(m.WorkerService), "unknown")); err != nil {
				return err
			}
		}
		if reason := oneLine(m.WheelImageViewFailure); reason != "" {
			if _, err := fmt.Fprintf(s.out, "%s wheel images unavailable: %s\n", m.ID, reason); err != nil {
				return err
			}
		}
	}
	_, err = fmt.Fprintf(s.out, "next: %s\n", next)
	for _, j := range append(view.Jobs, view.Paused...) {
		if err == nil && (j.Hold != nil || len(j.PieceHolds) > 0) {
			_, err = fmt.Fprintln(s.out, waitLine(contract.WaitState{ID: j.ID, State: j.State, Reason: j.Reason, Hold: j.Hold, PieceHolds: j.PieceHolds}))
		}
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

// jobHistory reads through the first page's high-water mark, so a busy job
// cannot keep moving the end of the history while the CLI is reading it.
func jobHistory(ctx context.Context, out io.Writer, c *client.Client, path string) error {
	var history contract.LedgerPage
	if err := c.Call(ctx, http.MethodGet, path, nil, &history); err != nil {
		return err
	}
	q := url.Values{"high_water": {strconv.Itoa(history.HighWater)}}
	for history.HasMore {
		q.Set("after", strconv.Itoa(history.Next))
		var next contract.LedgerPage
		if err := c.Call(ctx, http.MethodGet, path+"?"+q.Encode(), nil, &next); err != nil {
			return err
		}
		if next.Next <= history.Next && next.HasMore {
			return errors.New("job history pagination did not advance")
		}
		history.Entries = append(history.Entries, next.Entries...)
		history.Next, history.HasMore = next.Next, next.HasMore
	}
	return printJSON(out, history)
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

var errWaitTimeout = errors.New("wait timed out; jobs continue")

// wait is the one way to wait. Exit codes: 0 succeeded, 1 failed or
// cancelled, 2 usage or API error, 3 timeout, 4 interrupted. Jobs keep
// running whenever wait stops.
func wait(ctx context.Context, s stdio, args []string) error {
	f, a := newFlags(s, "wait")
	timeout := f.Duration("timeout", 0, "maximum wait (jobs continue)")
	summary := f.Bool("summary", false, "print counts and any failures once all jobs finish")
	f.Usage = func() {
		fmt.Fprintln(s.err, "Usage: myce wait JOB_ID [JOB_ID...] [--summary] [--timeout DURATION]")
		fmt.Fprintln(s.err, "Exit codes: 0 succeeded, 1 failed or cancelled, 2 usage or API error, 3 timeout, 4 interrupted.")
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
	if *timeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeoutCause(ctx, *timeout, errWaitTimeout)
		defer cancel()
	}
	if *summary {
		a.err = io.Discard
	}
	c, err := a.client()
	if err != nil {
		return &exitError{2, err}
	}
	var succeeded int
	failures := map[string]string{}
	failed, err := waitJobs(ctx, c, f.Args(), func(w contract.WaitState, changed bool) error {
		if *summary {
			switch w.State {
			case contract.StateSucceeded:
				succeeded++
			case contract.StateFailed, contract.StateCancelled:
				reason := clauses(". ", displayState(w.State), oneLine(w.Reason))
				next := cmpOr(oneLine(w.Next), "check myce status "+w.ID)
				failures[w.ID] = fmt.Sprintf("%s %s; next: %s", w.ID, reason, next)
			}
			return nil
		}
		if !changed {
			return nil
		}
		out := s.err
		if w.State.Terminal() {
			out = s.out
		}
		if w.State == contract.StateFailed && w.Next == "" {
			fmt.Fprintln(s.err, "check myce status", w.ID, "for the failure and next action")
		}
		_, err := fmt.Fprintln(out, waitLine(w))
		return err
	})
	switch {
	case errors.Is(context.Cause(ctx), errWaitTimeout):
		return &exitError{3, errWaitTimeout}
	case ctx.Err() != nil:
		return fail(4, "wait interrupted; jobs continue")
	case err != nil:
		return &exitError{2, fmt.Errorf("wait: %w", err)}
	}
	if *summary {
		if _, err := fmt.Fprintf(s.out, "%d succeeded, %d failed or cancelled\n", succeeded, len(failures)); err != nil {
			return &exitError{2, err}
		}
		if failed {
			lines := make([]string, 0, len(failures))
			for _, id := range slices.Sorted(maps.Keys(failures)) {
				lines = append(lines, failures[id])
			}
			return fail(1, "%s", strings.Join(lines, "\n"))
		}
	}
	if failed {
		return fail(1, "one or more jobs failed or were cancelled")
	}
	return nil
}

// waitJobs follows revisions until every job has ended. observe sees each
// reply, with changed set when its status line changed.
func waitJobs(ctx context.Context, c *client.Client, ids []string, observe func(contract.WaitState, bool) error) (failed bool, err error) {
	pending := map[string]uint64{}
	for _, id := range ids {
		pending[id] = 0
	}
	shown, ended := map[string]string{}, map[string]bool{}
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
		ids = ids[start:min(len(ids), start+contract.WaitBatchSize)]
		last = ids[len(ids)-1]
		after := map[string]uint64{}
		for _, id := range ids {
			if pending[id] != 0 {
				after[id] = pending[id]
			}
		}
		reply, err := c.Wait(ctx, contract.WaitRequest{IDs: ids, After: after, Seconds: max(1, client.WaitSeconds/batches)})
		if err != nil {
			return failed, err
		}
		if len(reply.Jobs) != len(ids) {
			return failed, fmt.Errorf("wait reply names %d jobs for %d IDs", len(reply.Jobs), len(ids))
		}
		for i, w := range reply.Jobs {
			if !ended[w.ID] { // a prefix and the full ID can name one job
				line := waitLine(w)
				if err := observe(w, shown[w.ID] != line); err != nil {
					return failed, err
				}
				shown[w.ID], ended[w.ID] = line, w.State.Terminal()
			}
			if !w.State.Terminal() {
				delete(pending, ids[i])
				pending[w.ID] = w.Revision
				continue
			}
			delete(pending, ids[i])
			failed = failed || w.State != contract.StateSucceeded
		}
	}
	return failed, nil
}

func result(ctx context.Context, s stdio, args []string) error {
	f, a := newFlags(s, "result")
	out := f.String("out", "", "directory for verified outputs")
	attempt := f.Int("attempt", 0, "fetch the files a failed attempt kept")
	if err := parseMixed(f, args); err != nil {
		return err
	}
	if f.NArg() != 1 || *out == "" {
		return errors.New("usage: myce result JOB_ID [--attempt N] --out DIR")
	}
	c, err := a.client()
	if err != nil {
		return err
	}
	_, err = fetchResult(ctx, c, f.Arg(0), *out, *attempt, false)
	return err
}

// resultError gives shell callers a stable code with its cause.
type resultError struct {
	code string
	err  error
}

func (e *resultError) Error() string { return e.code + ": " + e.err.Error() }
func (e *resultError) Unwrap() error { return e.err }

// fetchResult downloads a job's accepted outputs (a fan-out parent's as
// KEY/NAME), or a failed attempt's kept files, verifying each file's size
// and SHA-256 before it appears in out.
func fetchResult(ctx context.Context, c *client.Client, id, out string, attempt int, allowEmpty bool) (int, error) {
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
	for _, name := range slices.Sorted(maps.Keys(files)) {
		if !cleanName(name) {
			return 0, failed("result_invalid", errors.New("result names must be clean relative paths"))
		}
		dest := filepath.Join(root, filepath.FromSlash(name))
		for p := filepath.Dir(dest); p != root; p = filepath.Dir(p) {
			if info, err := os.Lstat(p); err == nil && !info.IsDir() {
				return 0, failed("result_invalid", errors.New("result parent must be a directory"))
			}
		}
		if err := c.Get(ctx, files[name], dest); err != nil {
			return 0, failed("", err)
		}
	}
	return len(files), nil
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
	// Each piece's reply names its own key; the parent's spec (and its
	// pieces' arguments) is never in a reply.
	files := contract.FileManifest{}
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
	if err := positionals(f, args, 1, "usage: myce logs JOB_ID [--follow] [--after SEQ]"); err != nil {
		return err
	}
	if *after < 0 {
		return errors.New("logs --after must be nonnegative")
	}
	c, err := a.client()
	if err != nil {
		return err
	}
	j, err := c.Job(ctx, f.Arg(0), "")
	if err != nil {
		return err
	}
	if j.Spec.Logs == "none" {
		_, err := fmt.Fprintln(s.out, "logs are disabled for this job (logs: none)")
		return err
	}
	cursor := *after
	print := func(l contract.Log) error {
		label := fmt.Sprintf("attempt %d", l.Attempt)
		if l.Attempt == 0 {
			label = "attempt 0: environment failure"
		}
		text := "[" + label + "]\n" + l.Text
		if !strings.HasSuffix(text, "\n") {
			text += "\n"
		}
		_, err := fmt.Fprint(s.out, text)
		return err
	}
	err = drainLogs(ctx, c, j.ID, &cursor, print)
	if err == nil && *followFlag {
		_, err = waitJobs(ctx, c, []string{j.ID}, func(w contract.WaitState, changed bool) error {
			if err := reportHold(s, w, changed); err != nil {
				return err
			}
			return drainLogs(ctx, c, j.ID, &cursor, print)
		})
	}
	if err != nil {
		return fmt.Errorf("%w; resume with: myce logs %s --after %d", err, j.ID, cursor)
	}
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
		chunks, err := c.Logs(ctx, id, *cursor)
		if err != nil {
			return err
		}
		for _, l := range chunks {
			l.Text = c.Redact(l.Text)
			if err := visit(l); err != nil {
				return err
			}
			*cursor = l.Seq
		}
		if len(chunks) < 256 {
			return nil
		}
	}
}

func pause(ctx context.Context, s stdio, args []string) error {
	f, a := newFlags(s, "pause")
	var r contract.PauseJobRequest
	f.StringVar(&r.Reason, "reason", "", "required pause reason")
	until := f.String("until", "", "absolute RFC3339 resume time")
	f.BoolVar(&r.Yield, "yield", false, "pause a running attempt after releasing it")
	f.BoolVar(&r.ConfirmRestart, "confirm-restart", false, "allow --yield to discard non-resumable progress")
	f.StringVar(&r.Project, "project", "", "owning project (required for --yield)")
	if err := positionals(f, args, 1, "usage: myce pause JOB_ID --reason TEXT [--until RFC3339] [--yield [--confirm-restart] --project PROJECT]"); err != nil {
		return err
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
	id := f.Arg(0)
	if r.Yield { // a yield applies only to the attempt observed here
		j, err := c.Job(ctx, id, "")
		if err != nil {
			return err
		}
		id, r.IfAttempt = j.ID, &j.Attempt
	}
	var raw []byte
	if err := c.Call(ctx, http.MethodPost, client.JobPath(id, "/pause"), r, &raw); err != nil {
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
	if err := positionals(f, args, 1, "usage: myce resume JOB_ID"); err != nil {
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
	var raw []byte
	if err := c.Call(ctx, http.MethodPost, client.JobPath(j.ID, "/resume"), contract.ResumeJobRequest{IfRevision: j.PauseRevision}, &raw); err != nil {
		return err
	}
	return printRaw(s.out, raw)
}

func cancel(ctx context.Context, s stdio, args []string) error {
	f, a := newFlags(s, "cancel")
	project := f.String("project", "", "project owning the submission key")
	key := f.String("key", "", "submission key to cancel")
	confirm := f.Bool("wait", false, "wait for release confirmation (exit 75 while unconfirmed)")
	timeout := f.Duration("timeout", 0, "maximum wait for release")
	if err := parseMixed(f, args); err != nil {
		return err
	}
	keyed := *project != "" || *key != ""
	if keyed && (*project == "" || *key == "" || f.NArg() != 0) || !keyed && f.NArg() != 1 {
		return fail(2, "usage: myce cancel (JOB_ID | --project PROJECT --key KEY) [--wait [--timeout DURATION]]")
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
	send := func() (contract.Cancellation, error) {
		if keyed {
			return c.CancelKey(ctx, *project, *key)
		}
		return c.Cancel(ctx, f.Arg(0))
	}
	ack, err := send()
	if err != nil {
		return err
	}
	released := func() bool {
		return ack.WillNotRun && ack.Release != nil && (*ack.Release == "confirmed" || *ack.Release == "not_applicable")
	}
	// Release is exact: the queue confirms it once the worker reports it. A
	// waiting cancel follows the job's revisions instead of polling.
	settle := func(id string) (contract.Cancellation, error) {
		j, err := c.Job(ctx, id, "")
		if err == nil {
			_, err = c.Wait(ctx, contract.WaitRequest{IDs: []string{j.ID}, After: map[string]uint64{j.ID: j.Revision}, Seconds: client.WaitSeconds})
		}
		if err != nil {
			return contract.Cancellation{}, err
		}
		return send()
	}
	for *confirm && ack.Release != nil && !released() && ack.JobID != nil {
		next, err := settle(*ack.JobID)
		if err != nil && ctx.Err() != nil {
			break
		}
		if err != nil {
			return err
		}
		ack = next
	}
	if ack.WillNotRun {
		if err := printJSON(s.out, ack); err != nil {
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
	return fail(exitBusy, "cancel acknowledged but %s (release=%s). Run myce cancel --wait.", message, release)
}

func submit(ctx context.Context, s stdio, args []string) error {
	f, a := newFlags(s, "submit")
	filesFrom := f.String("files-from", "", "upload declared inputs from this directory")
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
	if *filesFrom != "" {
		if len(sub.Spec.Files) > 0 {
			return errors.New("files-from cannot be combined with files")
		}
		if sub.LocalInputs, err = inputsFrom(*filesFrom, sub.Spec.Inputs); err != nil {
			return err
		}
		sub.Spec.Inputs = nil
	}
	c, err := a.client()
	if err != nil {
		return err
	}
	if err := registerExtension(ctx, c, sub.Extension); err != nil {
		return err
	}
	if _, err := upload(ctx, c, &sub.Spec, sub.LocalInputs, sub.Source); err != nil {
		return err
	}
	job, err := c.Submit(ctx, sub.Spec, *target)
	if err != nil {
		return err
	}
	_ = printPortability(s.err, job.Portability)
	_, err = fmt.Fprintln(s.out, job.ID)
	return err
}

// inputsFrom resolves a batch file's inputs inside folder, refusing any
// path that escapes it.
func inputsFrom(folder string, inputs map[string]string) (map[string]string, error) {
	root, err := filepath.EvalSymlinks(folder)
	if err == nil {
		root, err = filepath.Abs(root)
	}
	if err != nil {
		return nil, err
	}
	local := map[string]string{}
	for dest, source := range inputs {
		if filepath.IsAbs(source) {
			return nil, errors.New("input source must be relative")
		}
		real, err := filepath.EvalSymlinks(filepath.Join(root, source))
		if err != nil {
			return nil, err
		}
		if rel, err := filepath.Rel(root, real); err != nil || !filepath.IsLocal(rel) {
			return nil, errors.New("input escapes files-from folder")
		}
		local[dest] = real
	}
	return local, nil
}

const notifyUsage = "usage: myce notify set NAME --project PROJECT < URL_FILE  (the receiver URL is read from stdin, never from arguments)"

// notify registers or rotates a project's completion receiver. The URL is a
// secret: it comes from stdin and is never printed.
func notify(ctx context.Context, s stdio, args []string) error {
	if len(args) == 0 || args[0] != "set" {
		return errors.New(notifyUsage)
	}
	f, a := newFlags(s, "notify set")
	project := f.String("project", "", "project that owns the receiver")
	if err := parseMixed(f, args[1:]); err != nil {
		return err
	}
	if f.NArg() != 1 || *project == "" || !targetPattern.MatchString(f.Arg(0)) {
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
	size := f.Int64("size-bytes", -1, "expected file byte count for get")
	project := f.String("project", "", "project the wheel belongs to")
	wheel := f.Bool("wheel", false, "upload a private Python wheel")
	if err := f.Parse(args[1:]); err != nil {
		return err
	}
	if f.NArg() != map[string]int{"put": 1, "get": 2}[args[0]] {
		return errors.New(usage)
	}
	if args[0] == "get" && *size < 0 {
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
		return c.Get(ctx, contract.FileRef{SHA256: f.Arg(0), SizeBytes: *size}, f.Arg(1))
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

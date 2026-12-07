package command

import (
	"bufio"
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"io/fs"
	"maps"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"time"

	"mycelium/internal/authoring"
	"mycelium/internal/jobfiles"
	"mycelium/internal/myce"
)

func jobPath(id string, rest ...string) string {
	return "/api/jobs/" + url.PathEscape(id) + strings.Join(rest, "")
}

// status prints a state, one sentence and one action. Job and fleet detail
// is the queue's own JSON: --json for the current view, --history for every
// retained record.
func status(ctx context.Context, std stdio, args []string) error {
	f, a := newFlags(std, "status")
	asJSON := f.Bool("json", false, "print the queue's status document")
	history := f.Bool("history", false, "print retained evidence as JSON")
	sections := f.String("sections", "", "print these status sections as JSON (jobs, machines, alerts, idle, usage, storage)")
	if err := parseMixed(f, args); err != nil {
		return err
	}
	if f.NArg() > 1 || f.NArg() == 1 && *sections != "" {
		return errors.New("usage: myce status [JOB_ID] [--json | --history] | myce status --sections LIST")
	}
	if runtime.GOOS == "darwin" && myce.JoiningLocalNetworkBlocked(a.joining) {
		fmt.Fprintln(std.Err, myce.JoiningLocalNetworkHint)
	}
	if f.NArg() == 0 && !*asJSON && !*history && *sections == "" {
		// Local checks come first, so they still report during a queue outage.
		home, _ := os.UserHomeDir()
		for _, line := range myce.LocalHealthFindings(ctx, home, myce.LocalMachineProbe()) {
			fmt.Fprintln(std.Out, line)
		}
	}
	c, err := a.client()
	if err != nil {
		return err
	}
	defer closeClient(c)
	if f.NArg() == 1 {
		path := jobPath(f.Arg(0))
		if !*history {
			path += "?view=status"
		}
		if *asJSON || *history {
			return c.Call(ctx, http.MethodGet, path, nil, std.Out)
		}
		var j myce.Job
		if err := c.Call(ctx, http.MethodGet, path, nil, &j); err != nil {
			return err
		}
		_, err = fmt.Fprintln(std.Out, j.ID, myce.JobStatusLine(&j))
		return err
	}
	query := url.Values{}
	if *sections != "" {
		query.Set("sections", *sections)
		if !*history {
			query.Set("compact_evidence", "true")
		}
	}
	if *history {
		query.Set("detail", "full")
	}
	path := "/api/status"
	if len(query) != 0 {
		path += "?" + query.Encode()
	}
	if *asJSON || *history || *sections != "" {
		return c.Call(ctx, http.MethodGet, path, nil, std.Out)
	}
	var view myce.CompactStatus
	if err := c.Call(ctx, http.MethodGet, path, nil, &view); err != nil {
		return err
	}
	state, sentence, next := fleetSummary(view)
	_, err = fmt.Fprintf(std.Out, "%s: %s.\nnext: %s\n", state, sentence, next)
	return err
}

// fleetSummary is the queue's state, its counts and the first thing that
// needs someone, with that thing's next action.
func fleetSummary(s myce.CompactStatus) (state, sentence, next string) {
	available := 0
	for _, h := range s.Hyphas {
		if strings.HasPrefix(h.Availability, "available for work") {
			available++
		}
	}
	state, next = "ok", "none"
	sentence = fmt.Sprintf("%d running, %d waiting, %d paused; %d of %d hyphae available",
		s.Counts["running"], s.Counts["waiting"], s.Counts["paused"], available, len(s.Hyphas))
	attention := func(reason, action string) {
		if state == "ok" {
			state, sentence, next = "attention", sentence+"; "+strings.Join(strings.Fields(reason), " "), action
		}
	}
	if s.Warning != "" {
		attention(s.Warning, "myce status --history")
	}
	for _, finding := range s.Operator {
		attention("operator: "+finding, "myce status --history")
	}
	for _, host := range slices.Sorted(maps.Keys(s.HostStates)) {
		attention("host "+host+" is "+s.HostStates[host], "myce host status "+host)
	}
	for _, j := range s.Jobs {
		if j.Next != "" {
			attention("job "+j.ID+" "+j.State+": "+j.Reason, j.Next)
		}
	}
	for _, p := range s.Paused {
		if p.Next != "" {
			attention(fmt.Sprintf("%d %s jobs paused: %s", p.Count, p.Project, p.Reason), p.Next)
		}
	}
	for _, n := range s.Notify {
		attention("notify "+n.Target+" failed for job "+n.JobID, "myce status --history")
	}
	if len(s.Alerts) != 0 {
		attention(fmt.Sprintf("alerts active in %d kinds", len(s.Alerts)), "myce status --sections alerts")
	}
	return state, sentence, next
}

var errWaitTimeout = errors.New("wait timed out; jobs continue")

// wait is the one way to wait: it ends when every job has ended.
// Exit codes: 0 succeeded, 1 failed or cancelled, 2 usage or API error,
// 3 timeout, 4 interrupted. A job keeps running whenever wait stops.
func wait(ctx context.Context, std stdio, args []string) error {
	f, a := newFlags(std, "wait")
	timeout := f.Duration("timeout", 0, "maximum wait (jobs continue)")
	f.Usage = func() {
		fmt.Fprintln(std.Err, "Usage: myce wait JOB_ID [JOB_ID...] [--timeout DURATION]")
		fmt.Fprintln(std.Err, "Exit codes: 0 succeeded, 1 failed or cancelled, 2 usage or API error, 3 timeout, 4 interrupted.")
		f.PrintDefaults()
	}
	if err := parseMixed(f, args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return nil
		}
		return &ExitError{2, err}
	}
	if f.NArg() == 0 || f.NArg() > 256 || flagSet(f, "timeout") && *timeout <= 0 {
		return failure(2, "wait takes 1 to 256 job IDs and any explicit timeout must be positive")
	}
	ctx, cancel := parentContext(ctx)
	defer cancel()
	if *timeout > 0 {
		ctx, cancel = context.WithTimeoutCause(ctx, *timeout, errWaitTimeout)
		defer cancel()
	}
	c, err := a.client()
	if err != nil {
		return &ExitError{2, err}
	}
	defer closeClient(c)
	failed, err := waitJobs(ctx, c, f.Args(), func(s myce.WaitState, changed bool) error {
		if !changed {
			return nil
		}
		out := std.Err
		if s.Terminal() {
			out = std.Out
		}
		_, err := fmt.Fprintln(out, s.ID, s.StatusLine())
		return err
	})
	switch {
	case err != nil:
		return waitError(ctx, err)
	case failed:
		return failure(1, "one or more jobs failed or were cancelled")
	}
	return nil
}

func waitError(ctx context.Context, err error) error {
	switch {
	case errors.Is(context.Cause(ctx), errWaitTimeout):
		return &ExitError{3, errWaitTimeout}
	case ctx.Err() != nil:
		return failure(4, "wait interrupted; jobs continue")
	}
	// The cause is classified; the queue's message and address stay private.
	return failure(2, "wait: "+myce.ClientErrorCause(err))
}

// waitJobs follows the queue's revisions until every job has ended. observe
// sees each reply, with changed set when the job's status line changed.
func waitJobs(ctx context.Context, c myce.Client, ids []string, observe func(myce.WaitState, bool) error) (failed bool, err error) {
	pending := map[string]uint64{}
	for _, id := range ids {
		pending[id] = 0
	}
	shown, ended := map[string]string{}, map[string]bool{}
	for len(pending) != 0 {
		ids := slices.Sorted(maps.Keys(pending))
		after := map[string]uint64{}
		for _, id := range ids {
			if pending[id] != 0 {
				after[id] = pending[id]
			}
		}
		reply, err := c.WaitBatch(ctx, ids, after, myce.WaitBatchMaxSeconds)
		if err != nil {
			// A queue restart outlasts one request's retries. Keep waiting
			// until the caller's own deadline; a refusal still ends the wait.
			var api *myce.HTTPError
			if ctx.Err() != nil || errors.As(err, &api) && api.Status < 500 && api.Status != 429 {
				return failed, err
			}
			select {
			case <-ctx.Done():
				return failed, err
			case <-time.After(time.Second):
			}
			continue
		}
		for i, s := range reply.Jobs {
			// Two IDs, such as a prefix and the full ID, can name one job.
			if !ended[s.ID] {
				line := s.StatusLine()
				if err := observe(s, shown[s.ID] != line); err != nil {
					return failed, err
				}
				shown[s.ID], ended[s.ID] = line, s.Terminal()
			}
			if !s.Terminal() {
				pending[ids[i]] = s.Revision
				continue
			}
			delete(pending, ids[i])
			failed = failed || s.State != "succeeded"
		}
	}
	return failed, nil
}

func result(ctx context.Context, std stdio, args []string) error {
	f, a := newFlags(std, "result")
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
	defer closeClient(c)
	_, err = fetchResult(ctx, c, f.Arg(0), *out, *attempt, false)
	return err
}

// fetchResult downloads a job's accepted outputs, or a failed attempt's kept
// files, verifying each file's size and SHA-256 before it appears in out.
func fetchResult(ctx context.Context, c myce.Client, id, out string, attempt int, allowEmpty bool) (int, error) {
	fail := func(code string, err error) error {
		var api *myce.HTTPError
		if errors.As(err, &api) {
			code = api.Code
			if api.Status == http.StatusGone {
				code = "result_expired"
			}
		}
		if code == "" {
			code = "result_download_failed"
		}
		return &resultError{code, err}
	}
	var j myce.Job
	if err := c.Call(ctx, http.MethodGet, jobPath(id), nil, &j); err != nil {
		return 0, fail("", err)
	}
	if j.FilesExpired {
		return 0, fail("result_expired", errors.New("retained result files expired"))
	}
	files := j.OutputRefs
	if attempt != 0 {
		var err error
		if files, err = myce.DiagnosticFiles(&j, attempt); err != nil {
			return 0, fail("", err)
		}
	} else if j.State != "succeeded" || len(files) == 0 && !allowEmpty {
		message := "job has no accepted result (state " + j.State + ")"
		if j.Finding != nil {
			message += "; " + j.Finding.Text()
		}
		return 0, fail("result_not_accepted", errors.New(message))
	}
	root, err := filepath.Abs(out)
	if err != nil {
		return 0, fail("", err)
	}
	for _, name := range slices.Sorted(maps.Keys(files)) {
		if name == "." || !fs.ValidPath(name) || strings.ContainsAny(name, `\:`) {
			return 0, fail("result_invalid", errors.New("result names must be clean relative paths"))
		}
		dest := filepath.Join(root, filepath.FromSlash(name))
		// A symlink or file in the path must not redirect where outputs land.
		for parent := filepath.Dir(dest); parent != root; parent = filepath.Dir(parent) {
			if info, err := os.Lstat(parent); err == nil && !info.IsDir() {
				return 0, fail("result_invalid", errors.New("result parent must be a directory"))
			} else if err != nil && !os.IsNotExist(err) {
				return 0, fail("", err)
			}
		}
		if attempt != 0 {
			err = c.DownloadDiagnostic(ctx, j.ID, attempt, name, dest)
		} else {
			err = downloadReplacing(ctx, c, files[name], dest)
		}
		if err != nil {
			return 0, fail("", err)
		}
	}
	return len(files), nil
}

// downloadReplacing verifies one file in a temporary sibling, then renames it.
// resultError gives shell callers a stable failure code with its cause.
type resultError struct {
	code string
	err  error
}

func (e *resultError) Error() string { return e.code + ": " + e.err.Error() }
func (e *resultError) Unwrap() error { return e.err }

func downloadReplacing(ctx context.Context, c myce.Client, ref myce.FileRef, dest string) error {
	if err := os.MkdirAll(filepath.Dir(dest), 0700); err != nil {
		return err
	}
	f, err := os.CreateTemp(filepath.Dir(dest), ".myce-result-*")
	if err != nil {
		return err
	}
	temporary := f.Name()
	defer os.Remove(temporary)
	if err = f.Close(); err != nil {
		return err
	}
	if err = c.DownloadFile(ctx, ref, temporary); err != nil {
		return err
	}
	return os.Rename(temporary, dest)
}

func logs(ctx context.Context, std stdio, args []string) error {
	f, a := newFlags(std, "logs")
	follow := f.Bool("follow", false, "follow until the job ends")
	after := f.Int64("after", 0, "resume after this sequence number")
	if err := parsePositionals(f, args, 1, "usage: myce logs JOB_ID [--follow] [--after SEQ]"); err != nil {
		return err
	}
	if *after < 0 {
		return errors.New("logs --after must be nonnegative")
	}
	c, err := a.client()
	if err != nil {
		return err
	}
	defer closeClient(c)
	var j myce.Job
	if err := c.Call(ctx, http.MethodGet, jobPath(f.Arg(0)), nil, &j); err != nil {
		return err
	}
	if j.Spec.Logs == "none" {
		_, err := fmt.Fprintln(std.Out, "logs are disabled for this job (logs: none)")
		return err
	}
	cursor := *after
	print := func(chunk myce.Log) error {
		label := fmt.Sprintf("attempt %d", chunk.Attempt)
		if chunk.Attempt == 0 {
			label = "attempt 0: environment failure"
		}
		text := "[" + label + "]\n" + chunk.Text
		if !strings.HasSuffix(text, "\n") {
			text += "\n"
		}
		_, err := fmt.Fprint(std.Out, text)
		return err
	}
	err = drainLogs(ctx, c, j.ID, &cursor, print)
	if err == nil && *follow {
		_, err = waitJobs(ctx, c, []string{j.ID}, func(myce.WaitState, bool) error {
			return drainLogs(ctx, c, j.ID, &cursor, print)
		})
	}
	if err != nil {
		return fmt.Errorf("%w; resume with: myce logs %s --after %d", err, j.ID, cursor)
	}
	return nil
}

// drainLogs prints every log page after the cursor. The fleet credential
// never reaches the terminal.
func drainLogs(ctx context.Context, c myce.Client, id string, cursor *int64, visit func(myce.Log) error) error {
	for {
		var chunks []myce.Log
		if err := c.Call(ctx, http.MethodGet, fmt.Sprintf("%s?after=%d", jobPath(id, "/logs"), *cursor), nil, &chunks); err != nil {
			return err
		}
		for _, chunk := range chunks {
			if c.Token != "" {
				chunk.Text = strings.ReplaceAll(chunk.Text, c.Token, "[redacted]")
			}
			if err := visit(chunk); err != nil {
				return err
			}
			*cursor = chunk.Seq
		}
		if len(chunks) < 256 {
			return nil
		}
	}
}

func pause(ctx context.Context, std stdio, args []string) error {
	f, a := newFlags(std, "pause")
	var request myce.PauseJobRequest
	f.StringVar(&request.Reason, "reason", "", "required pause reason")
	until := f.String("until", "", "absolute RFC3339 resume time")
	f.BoolVar(&request.Yield, "yield", false, "pause a running attempt after releasing it")
	f.BoolVar(&request.ConfirmRestart, "confirm-restart", false, "allow --yield to discard non-resumable progress")
	f.StringVar(&request.Project, "project", "", "owning project (required for --yield)")
	if err := parsePositionals(f, args, 1, "usage: myce pause JOB_ID --reason TEXT [--until RFC3339] [--yield [--confirm-restart] --project PROJECT]"); err != nil {
		return err
	}
	if request.ConfirmRestart && !request.Yield {
		return errors.New("--confirm-restart requires --yield")
	}
	if *until != "" {
		t, err := time.Parse(time.RFC3339, *until)
		if err != nil {
			return fmt.Errorf("--until must be an absolute RFC3339 time: %w", err)
		}
		request.Until = &t
	}
	c, err := a.client()
	if err != nil {
		return err
	}
	defer closeClient(c)
	id := f.Arg(0)
	if request.Yield {
		// A yield applies only to the attempt observed here.
		var j myce.Job
		if err := c.Call(ctx, http.MethodGet, jobPath(id), nil, &j); err != nil {
			return err
		}
		id, request.IfAttempt = j.ID, &j.Attempt
	}
	return c.Call(ctx, http.MethodPost, jobPath(id, "/pause"), request, std.Out)
}

func resume(ctx context.Context, std stdio, args []string) error {
	f, a := newFlags(std, "resume")
	if err := parsePositionals(f, args, 1, "usage: myce resume JOB_ID"); err != nil {
		return err
	}
	c, err := a.client()
	if err != nil {
		return err
	}
	defer closeClient(c)
	// Resume only the pause observed here.
	var j myce.Job
	if err := c.Call(ctx, http.MethodGet, jobPath(f.Arg(0)), nil, &j); err != nil {
		return err
	}
	return c.Call(ctx, http.MethodPost, jobPath(j.ID, "/resume"), myce.ResumeJobRequest{IfRevision: j.PauseRevision}, std.Out)
}

func cancel(ctx context.Context, std stdio, args []string) error {
	f, a := newFlags(std, "cancel")
	project := f.String("project", "", "project owning the submission key")
	key := f.String("key", "", "submission key to cancel")
	confirm := f.Bool("wait", false, "wait for release confirmation (exit 75 while unconfirmed)")
	timeout := f.Duration("timeout", 0, "maximum wait for release")
	if err := parseMixed(f, args); err != nil {
		return err
	}
	keyed := *project != "" || *key != ""
	if keyed && (*project == "" || *key == "" || f.NArg() != 0) || !keyed && f.NArg() != 1 {
		return failure(2, "usage: myce cancel (JOB_ID | --project PROJECT --key KEY) [--wait [--timeout DURATION]]")
	}
	if flagSet(f, "timeout") && (!*confirm || *timeout <= 0) {
		return failure(2, "--timeout requires --wait and a positive duration")
	}
	c, err := a.client()
	if err != nil {
		return err
	}
	defer closeClient(c)
	if *timeout > 0 {
		var stop context.CancelFunc
		ctx, stop = context.WithTimeout(ctx, *timeout)
		defer stop()
	}
	send := func() (myce.Cancellation, error) {
		if keyed {
			return c.CancelSubmission(ctx, *project, *key)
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
	// Cancelling again is idempotent and reports the release as it stands.
	for delay := 100 * time.Millisecond; *confirm && ack.Release != nil && !released(); delay = min(3*time.Second, 2*delay) {
		timer := time.NewTimer(delay)
		select {
		case <-ctx.Done():
			timer.Stop()
		case <-timer.C:
		}
		if ctx.Err() != nil {
			break
		}
		if ack, err = send(); err != nil {
			return err
		}
	}
	if ack.WillNotRun {
		if err := printJSON(std.Out, ack); err != nil {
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
	return failure(75, fmt.Sprintf("cancel acknowledged but %s (release=%s). Run myce cancel --wait.", message, release))
}

func submit(ctx context.Context, std stdio, args []string) error {
	f, a := newFlags(std, "submit")
	files := f.String("files-from", "", "upload declared inputs from this directory")
	target := notifyFlag(f)
	if err := parsePositionals(f, args, 1, "usage: myce submit [--files-from DIR] [--notify TARGET] job.yaml"); err != nil {
		return err
	}
	ctx, err := withNotify(ctx, *target)
	if err != nil {
		return err
	}
	spec, err := authoring.ReadJobSpec(f.Arg(0))
	if err != nil {
		return err
	}
	c, err := a.client()
	if err != nil {
		return err
	}
	defer closeClient(c)
	if *files != "" {
		if err := uploadInputs(ctx, c, &spec, *files); err != nil {
			return err
		}
	}
	job, err := c.Submit(ctx, spec)
	if err != nil {
		return err
	}
	_, err = fmt.Fprintln(std.Out, job.ID)
	return err
}

// uploadInputs replaces the spec's local inputs, which must stay inside
// folder, with the identities of their uploaded copies.
func uploadInputs(ctx context.Context, c myce.Client, spec *myce.Spec, folder string) error {
	if len(spec.Files) > 0 {
		return errors.New("files-from cannot be combined with files")
	}
	resolved, err := filepath.EvalSymlinks(folder)
	if err == nil {
		resolved, err = filepath.Abs(resolved)
	}
	if err != nil {
		return err
	}
	root, err := os.OpenRoot(resolved)
	if err != nil {
		return err
	}
	defer root.Close()
	ctx = myce.WithFileStoreSubmission(ctx, *spec)
	files := myce.FileManifest{}
	for name, source := range spec.Inputs {
		if filepath.IsAbs(source) {
			return errors.New("input source must be relative")
		}
		real, err := filepath.EvalSymlinks(filepath.Join(resolved, source))
		if err != nil {
			return err
		}
		relative, err := filepath.Rel(resolved, real)
		if err != nil || !filepath.IsLocal(relative) {
			return errors.New("input escapes files-from folder")
		}
		file, err := jobfiles.OpenRegular(root, relative)
		if err != nil {
			return err
		}
		ref, err := myce.IdentifyOpenFile(ctx, file)
		if err == nil {
			err = c.UploadJobInputFile(ctx, file, ref)
		}
		if err = errors.Join(err, file.Close()); err != nil {
			return err
		}
		files[name] = ref
	}
	spec.Files, spec.Inputs = files, nil
	return nil
}

func notifyFlag(f *flag.FlagSet) *string {
	return f.String("notify", os.Getenv("MYCE_NOTIFY"), "completion webhook target registered for this project")
}

func withNotify(ctx context.Context, target string) (context.Context, error) {
	if target == "" {
		return ctx, nil
	}
	if !myce.ValidCompletionTarget(target) {
		return ctx, failure(64, "--notify requires a registered target name")
	}
	return myce.WithCompletionTarget(ctx, target), nil
}

const notifyUsage = "usage: myce notify set NAME --project PROJECT < URL_FILE  (the receiver URL is read from stdin, never from arguments)"

// notify registers or rotates a project's completion receiver. The URL is
// a secret, so it comes from stdin and is never printed.
func notify(ctx context.Context, std stdio, args []string) error {
	if len(args) == 0 || args[0] != "set" {
		return errors.New(notifyUsage)
	}
	f, a := newFlags(std, "notify set")
	project := f.String("project", "", "project that owns the receiver")
	if err := parseMixed(f, args[1:]); err != nil {
		return err
	}
	name := f.Arg(0)
	if f.NArg() != 1 || *project == "" || !myce.ValidCompletionTarget(name) {
		return errors.New(notifyUsage)
	}
	line, err := bufio.NewReader(io.LimitReader(std.In, 4096)).ReadString('\n')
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
	defer closeClient(c)
	receipt, err := c.RegisterNotifyReceiver(ctx, *project, name, receiver)
	if err != nil {
		return err
	}
	return printJSON(std.Out, receipt)
}

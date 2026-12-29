package cli

import (
	"cmp"
	"context"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"mycelium/v7/author"
	"mycelium/v7/client"
	"mycelium/v7/contract"
)

// outcomeBytes is what one finished command may cost its reader. The whole
// log stays one command away.
const outcomeBytes = contract.LogTailBytes

// statusBytes is what the failures in one status reply may cost.
const statusBytes = 3000

// readBack is how many ended jobs get a full report. Further failures
// are grouped by the cause in their terminal snapshot.
const readBack = 8

var (
	ansi = regexp.MustCompile(`\x1b\[[0-9;?]*[A-Za-z]`)
	// How test tools print totals: pytest, node, jest, vitest, cargo, swift, unittest.
	countLine = regexp.MustCompile(`(?i)\b\d+ (passed|failed|failures?|errors?|skipped)\b|^(ℹ|#) (tests|pass|fail|skipped) \d+|^Ran \d+ tests?`)
	// The first line of one failure.
	failLine = regexp.MustCompile(`^\s*(--- FAIL|FAIL\b|FAILED\b|ERROR\b|E  |not ok\b|✖|✗|×|●|panic:|fatal:|error(\[\w+\])?:)|(?i)\b(command not found|no such file or directory|missing required|modulenotfounderror|cannot find (module|package))|: error: |: Test.* failed`)
	// How shells and languages report a program they can't find.
	missingTool = regexp.MustCompile(`(?m)([\w.+-]+): (?:command )?not found$|No such file or directory: ['"]([\w.+-]+)['"]|exec: "([\w.+-]+)": executable file not found|spawn ([\w.+-]+) ENOENT|missing[\w ]*: ?([\w.+-]+)`)
	fileName    = regexp.MustCompile(`[A-Za-z0-9_.@+-]+(/[A-Za-z0-9_.@+-]+)+`)
)

// outcomeText reduces a command's log to its totals and, after a failure, what
// failed and why. Unfamiliar output keeps its last lines.
func outcomeText(log string, failed bool, limit int) (counts, detail string, shortened bool) {
	if strings.TrimSpace(log) == "" {
		return "", "", false
	}
	lines := strings.Split(strings.TrimSpace(log), "\n")
	counts = testCounts(lines)
	if !failed && counts != "" {
		return counts, "", false
	}
	if !failed && len(strings.TrimSpace(log)) <= limit {
		return "", strings.TrimSpace(log), false
	}

	kept := make([]bool, len(lines))
	const gapCost = len("… 999999 more lines\n")
	lineLimit := min(400, max(0, limit-gapCost-1))
	size := 0
	keep := func(i int) {
		if kept[i] {
			return
		}
		// Each selected line can introduce one gap in the output.
		cost := min(len(lines[i]), lineLimit) + gapCost + 1
		if size+cost <= limit {
			kept[i] = true
			size += cost
		}
	}
	summary := slices.IndexFunc(lines, func(line string) bool { return strings.Contains(line, "short test summary info") })
	// Prioritize actual failures over cleanup and success lines. Walk backward
	// so a long log of repeated failures keeps the last ones.
	firstFailure := -1
	if failed {
		for i := len(lines) - 1; i > summary; i-- {
			if failLine.MatchString(lines[i]) {
				firstFailure = i
				keep(i)
				break
			}
		}
	}
	if summary < 0 {
		keep(len(lines) - 1)
	}
	for i := firstFailure - 1; i > summary; i-- {
		if failLine.MatchString(lines[i]) {
			keep(i)
		}
	}
	if summary >= 0 {
		for i := len(lines) - 1; i > summary; i-- {
			if !strings.HasPrefix(lines[i], "SKIPPED") {
				keep(i)
			}
		}
	} else {
		for i, line := range lines {
			if failed && failLine.MatchString(line) {
				for j := i + 1; j < min(i+4, len(lines)); j++ {
					keep(j)
				}
			}
		}
		for i := len(lines) - 1; i >= max(0, len(lines)-12); i-- {
			keep(i)
		}
	}

	var out []string
	omitted := 0
	flush := func() {
		if omitted > 0 {
			if failed {
				out = append(out, fmt.Sprintf("… %d more lines", omitted))
			}
			shortened, omitted = true, 0
		}
	}
	for i, line := range lines {
		if !kept[i] {
			omitted++
			continue
		}
		flush()
		if len(line) > lineLimit {
			line = strings.ToValidUTF8(line[:lineLimit], "")
			if failed {
				line += "…"
			}
			shortened = true
		}
		out = append(out, line)
	}
	flush()
	return counts, strings.Join(out, "\n"), shortened
}

func reportLog(log string) string {
	log = strings.ReplaceAll(ansi.ReplaceAllString(log, ""), "\r\n", "\n")
	if strings.ContainsRune(log, '\r') {
		lines := strings.Split(log, "\n")
		for i, line := range lines {
			// A progress display rewrites the line from its beginning.
			_, after, ok := strings.Cut(line, "\r")
			for ok {
				if after == "" {
					line = strings.TrimSuffix(line, "\r")
					break
				}
				if r, _ := utf8.DecodeRuneInString(after); unicode.IsPrint(r) {
					line = after
				}
				_, after, ok = strings.Cut(after, "\r")
			}
			lines[i] = line
		}
		log = strings.Join(lines, "\n")
	}
	var text strings.Builder
	for _, r := range log {
		if r != '\n' && r != '\t' && (unicode.IsControl(r) || (unicode.Is(unicode.Cf, r) && r != '\u200c' && r != '\u200d')) {
			quoted := strconv.QuoteRuneToASCII(r)
			text.WriteString(quoted[1 : len(quoted)-1])
		} else {
			text.WriteRune(r)
		}
	}
	return text.String()
}

// What the worker says while it prepares the tools isn't the command's output.
var setupLine = regexp.MustCompile(`(?m)^environment [0-9a-f]{12}: .*\n`)

// jobLog reads the displayed suffix of the last attempt. When talking to
// a previous queue, consume its pages while retaining only that suffix.
func jobLog(ctx context.Context, c *client.Client, id string, limit int) (string, bool, error) {
	page, legacy, err := c.LogTail(ctx, id, limit)
	if err != nil {
		return "", false, err
	}
	if !legacy {
		var text strings.Builder
		for _, l := range page.Chunks {
			text.WriteString(c.Redact(l.Text))
		}
		return setupLine.ReplaceAllString(text.String(), ""), page.Shortened, nil
	}

	var text string
	var shortened bool
	var cursor int64
	attempt := -1
	consume := func(l contract.Log) error {
		if l.Attempt != attempt {
			attempt, text, shortened = l.Attempt, "", false
		}
		if len(l.Text) >= limit {
			shortened = shortened || len(text)+len(l.Text) > limit
			text = strings.Clone(l.Text[len(l.Text)-limit:])
		} else {
			drop := max(0, len(text)+len(l.Text)-limit)
			shortened = shortened || drop > 0
			text = text[drop:] + l.Text
		}
		return nil
	}
	for _, l := range page.Chunks {
		l.Text = c.Redact(l.Text)
		_ = consume(l)
		cursor = l.Seq
	}
	if len(page.Chunks) >= contract.LogPageRows {
		page = contract.LogPage{}
		err = drainLogs(ctx, c, id, &cursor, consume)
	}
	for len(text) > 0 && !utf8.RuneStart(text[0]) {
		text = text[1:]
	}
	return setupLine.ReplaceAllString(text, ""), shortened, err
}

// commandOutcome is the whole answer to an attached run: the result, where
// it ran and how long it took, then the command's own output within limit
// bytes, or what explains a failure.
func commandOutcome(ctx context.Context, c *client.Client, j contract.Job, limit int) (head, detail, note string) {
	ok := j.State == contract.StateSucceeded
	head = j.ID + " " + displayState(j.State)
	if code := reportedExit(j); code != nil && *code != 0 {
		head += fmt.Sprintf(" with exit code %d", *code)
	}
	if started := j.StartedAt; started != nil && j.FinishedAt != nil {
		// The queue hears of a short command's start late, sometimes only with
		// its result. The worker noted when it really began.
		if at := j.WorkerStartedAt; at != nil && at.Before(*started) && j.AssignedAt != nil && at.After(*j.AssignedAt) {
			started = at
		}
		head += " in " + j.FinishedAt.Sub(*started).Round(time.Second).String()
	}
	if j.Machine != "" {
		head += " on " + j.Machine
		if t := j.ExecutionTarget; t != nil {
			head += fmt.Sprintf(" (%s/%s/%s)", t.OS, t.Arch, t.Platform)
		}
	}
	if j.Spec.Logs == "none" || limit <= 0 {
		return head, "", ""
	}
	log, tailShortened, err := jobLog(ctx, c, j.ID, limit)
	if err != nil {
		if ctx.Err() != nil {
			return head, "", "log read interrupted; " + fullLog(j.ID)
		}
		return head, "", "log unavailable: " + oneLine(reportLog(err.Error())) + "; " + fullLog(j.ID)
	}
	log = reportLog(log)
	counts, detail, shortened := outcomeText(log, !ok, limit)
	shortened = shortened || tailShortened
	if shortened {
		note = fullLog(j.ID)
	}
	head = clauses(": ", head, counts)
	if ok {
		if shortened {
			note = "output shortened; " + note
		}
		return head, detail, note
	}
	if file := missingInput(log); file != "" && author.RetryInput(ctx, file) {
		command, _ := author.JobCommand(j.ID)
		if argv := unwrapCommand(command); len(argv) > 0 {
			return head, clauses("\n", detail, retryLine(file+" stayed here.", append([]string{"myce", "run", "--input", file, "--"}, argv...))), note
		}
	}
	if missingModule.MatchString(log) {
		command, lock := author.JobCommand(j.ID)
		if next := moduleRetry(log, command, lock); next != "" {
			return head, clauses("\n", detail, next), note
		}
	}
	parts := []string{detail}
	if root, err := os.Getwd(); err == nil {
		id := j.ID
		if j.Batch != nil {
			id = j.Batch.Parent
		}
		for _, name := range author.Unsent(ctx, root, id, fileName.FindAllString(log, -1)) {
			parts = append(parts, fmt.Sprintf("%s is here but Git ignores it, so it wasn't sent. If the command needs it, add --input %s", name, name))
		}
	}
	if missing := missingTools(log); len(missing) > 0 {
		add := make([]string, len(missing))
		for i, tool := range missing {
			add[i] = cmp.Or(author.ToolPackage(tool), tool)
		}
		// A generated pixi.lock exists only in the job.
		lock := j.Spec.Environment.LockFile
		_, err := os.Stat(lock)
		how := "pixi add --no-install " + strings.Join(add, " ")
		switch {
		case path.Base(lock) == "pixi.lock" && err == nil:
			how += " --manifest-path " + path.Join(path.Dir(lock), "pixi.toml")
		case lock == "" || path.Base(lock) == "pixi.lock":
			how = "pixi init --platform linux-64 --platform linux-aarch64 --platform osx-arm64 && " + how
		default: // two locks in one project would be ambiguous
			how = fmt.Sprintf("myce run --needs '{tools: [%s]}' -- COMMAND", strings.Join(missing, ", "))
		}
		parts = append(parts, fmt.Sprintf("On this machine but not on the worker: %s. To declare what the project needs: %s", strings.Join(missing, ", "), how))
	}
	return head, clauses("\n", parts...), note
}

func summaryLogLimit(spec contract.Spec, limit int) int {
	if spec.Logs == "none" || spec.EffectiveClass() == "production" || spec.WorkerData == contract.WorkerDataEphemeral {
		return 0
	}
	return limit
}

// missingTools names programs a failed command couldn't find that this
// machine has, so the same command can pass here and fail there.
func missingTools(log string) []string {
	var names []string
	for _, m := range missingTool.FindAllStringSubmatch(ansi.ReplaceAllString(log, ""), -1) {
		name := strings.Join(m[1:], "")
		if _, err := exec.LookPath(name); err == nil && !slices.Contains(names, name) {
			names = append(names, name)
		}
	}
	return names
}

// sourceNote names the edits a job ran with and the commit beneath them.
func sourceNote(sent *author.Sent) string {
	if !sent.Uncommitted() {
		return ""
	}
	var changes []string
	for _, group := range []struct {
		label string
		names []string
	}{{"edited", sent.Changed}, {"new", sent.Added}, {"deleted", sent.Deleted}} {
		if len(group.names) > 0 {
			changes = append(changes, fmt.Sprintf("%d %s (%s)", len(group.names), group.label, shortList(group.names)))
		}
	}
	base := "with no commit yet"
	if sent.Base != "" {
		base = "on top of commit " + sent.Base[:min(12, len(sent.Base))]
	}
	return "uncommitted changes " + base + ": " + strings.Join(changes, ", ")
}

func shortList(names []string) string {
	if n := author.ShortListLength; len(names) > n {
		return strings.Join(names[:n], ", ") + fmt.Sprintf(" and %d more", len(names)-n)
	}
	return strings.Join(names, ", ")
}

// explain is why a job's command failed, in its own words.
func explain(ctx context.Context, c *client.Client, j contract.Job, limit int) string {
	_, detail, note := commandOutcome(ctx, c, j, limit)
	return clauses("\n", detail, note)
}

// explainAll gives each failed command's own explanation, so its reader need
// not ask status and then logs. Reading back is a courtesy: a job that can't
// be read keeps the wait's reason.
func explainAll(ctx context.Context, c *client.Client, ended []outcome, states []contract.WaitState, summary bool) ([]outcome, string) {
	ctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	n := min(len(ended), readBack)
	out := slices.Clone(ended[:n])
	overflow := failureGroups{}
	for _, w := range states[n:] {
		overflow.add(w, "", false)
	}
	limit := outcomeBytes
	if len(states) > n {
		limit -= overflowBytes
	}
	for i := range out {
		j, err := c.Job(ctx, out[i].id, "")
		if err != nil {
			out[i].text = clauses("\n", out[i].text, fullLog(out[i].id))
			continue
		}
		if j.State != contract.StateFailed {
			continue
		}
		budget := limit / n
		if j.FanOut != nil {
			pieces, codes := pieceFailures(ctx, c, j, budget, summary, false)
			text := strings.Replace(out[i].text, oneLine(j.Reason), oneLine(pieceReason(j, codes)), 1)
			out[i].text = clauses("\n", text, pieces)
			continue
		}
		if reportedExit(j) == nil && j.StartedAt == nil && j.Starts == 0 && j.ExecutionCause == nil && j.Attempt == 0 {
			continue
		}
		if summary {
			budget = summaryLogLimit(j.Spec, budget)
		}
		head, detail := failedCommandOutcome(ctx, c, j, budget, len(out) == 1)
		out[i].text = clauses("\n", strings.TrimPrefix(head, j.ID+" "), detail)
	}
	return out, overflow.report("", overflowBytes)
}

func fullLog(id string) string {
	return "full log: myce logs " + id
}

// pieceFailures skips the accepted children, then reads full jobs and logs
// for the first few failures. The rest need only a batched terminal snapshot.
func pieceFailures(ctx context.Context, c *client.Client, parent contract.Job, limit int, summary, filesReturned bool) (string, map[int]bool) {
	succeeded := make(map[string]bool, len(parent.FanOut.Results))
	for _, result := range parent.FanOut.Results {
		succeeded[result.Execution.Job] = true
	}
	keys := map[string]string{}
	if parent.CancellationScope != nil {
		for _, piece := range parent.CancellationScope.Pieces {
			keys[piece.WaveID] = piece.Key
		}
	}
	var candidates []string
	for _, id := range parent.FanOut.Children {
		if !succeeded[id] {
			candidates = append(candidates, id)
		}
	}
	var lines []string
	codes := map[int]bool{}
	overflow := failureGroups{}
	n := min(len(candidates), readBack)
	overflowLimit := min(overflowBytes, limit/3)
	if len(candidates) > n {
		limit -= overflowLimit
	}
	for _, id := range candidates[:n] {
		j, err := c.Job(ctx, id, "")
		if err != nil {
			if parent.Spec.Logs != "none" {
				lines = append(lines, fullLog(id))
			}
			continue
		}
		if j.State != contract.StateFailed && j.State != contract.StateCancelled {
			continue
		}
		if parent.Spec.Logs == "none" {
			j.Spec.Logs = "none"
		}
		budget := limit / n
		if summary {
			budget = summaryLogLimit(j.Spec, budget)
		}
		if filesReturned {
			j = afterFileReturn(j)
		}
		head, detail := failedCommandOutcome(ctx, c, j, budget, false)
		if code := reportedExit(j); code != nil && *code != 0 {
			codes[*code] = true
		}
		key := keys[id]
		if j.Batch != nil && len(j.Batch.Pieces) == 1 {
			key = j.Batch.Pieces[0].Key
		}
		if key != "" {
			head = key + ": " + head
		}
		lines = append(lines, clauses("\n", head, detail))
	}
	for ids := range slices.Chunk(candidates[n:], contract.WaitBatchSize) {
		reply, err := c.WaitSnapshot(ctx, ids)
		if err != nil || len(reply.Jobs) != len(ids) {
			for _, id := range ids {
				overflow.add(contract.WaitState{ID: id}, keys[id], true)
			}
			continue
		}
		for _, w := range reply.Jobs {
			if w.State != contract.StateFailed && w.State != contract.StateCancelled {
				continue
			}
			if w.ExitCode != nil && *w.ExitCode != 0 {
				codes[*w.ExitCode] = true
			}
			overflow.add(w, keys[w.ID], parent.Spec.Logs == "none")
		}
	}
	if text := overflow.report(parent.ID, max(overflowLimit, 256)); text != "" {
		lines = append(lines, text)
	}
	return strings.Join(lines, "\n"), codes
}

// pieceReason keeps the parent's aggregate findings unless the same exit
// code is already printed beside a child.
func pieceReason(j contract.Job, codes map[int]bool) string {
	if j.DiagnosticCode != "pieces_failed" || len(codes) == 0 {
		return j.Reason
	}
	findings := strings.Split(j.Reason, "; ")
	return strings.Join(slices.DeleteFunc(findings, func(finding string) bool {
		code, matched := strings.CutPrefix(finding, "command_failed: the command exited with code ")
		n, err := strconv.Atoi(code)
		return matched && err == nil && codes[n]
	}), "; ")
}

// afterFileReturn hides a diagnostic download when bringBack already
// retrieved the only kept file for this attempt.
func afterFileReturn(j contract.Job) contract.Job {
	files := j.KeptFiles[j.Attempt]
	_, returned := files[author.WrittenFiles]
	_, hasOutput := j.OutputRefs[author.WrittenFiles]
	if len(files) == 1 && returned && !hasOutput {
		for attempt := range j.KeptFiles {
			if attempt > j.Attempt {
				return j
			}
		}
		j.KeptFiles = nil
	}
	return j
}

func reportedExit(j contract.Job) *int {
	if j.ExitCode == nil && j.ExecutionCause != nil && j.ExecutionCause.Class == "command_exit" {
		return j.ExecutionCause.ExitCode
	}
	return j.ExitCode
}

func failedCommandOutcome(ctx context.Context, c *client.Client, j contract.Job, limit int, single bool) (head, detail string) {
	code := reportedExit(j)
	noStart := j.NoStartRecorded() && (j.ExecutionCause == nil || j.ExecutionCause.Class != "command_exit")
	if noStart {
		limit = 0
	}
	head, output, note := commandOutcome(ctx, c, j, limit)
	detail = clauses("\n", output, note)
	if !single { // leave out times, so one shared cause is said once
		head = j.ID + " " + displayState(j.State)
		if code != nil && *code != 0 {
			head += fmt.Sprintf(" with exit code %d", *code)
		}
	}
	reason, _ := jobReason(j)
	if j.ExecutionCause != nil && j.ExecutionCause.Reason != "" && j.Hold == nil {
		reason = j.ExecutionCause.Reason
	}
	if noStart {
		reason = clauses(". ", reason, "No command start recorded")
	}
	for _, piece := range j.PieceHolds {
		reason = clauses(". ", reason, fmt.Sprintf("%d %s, last wait: %s", piece.Count, plural(piece.Count, "piece"), endedHold(piece.Hold)))
	}
	reason = withoutExitReason(reason, code)
	next := ""
	if j.State == contract.StateFailed {
		next = j.FailureRecovery()
	}
	if output == "" && note == "" && j.Spec.Logs != "none" && (j.Attempt > 0 || code != nil || j.ExecutionCause != nil && j.ExecutionCause.Class == "command_exit") {
		detail = fullLog(j.ID)
	}
	if next != "" {
		detail = clauses("\n", detail, "next: "+oneLine(next))
	}
	return clauses(". ", head, oneLine(reason)), detail
}

// withOutput adds what a few finished commands printed to a wait's outcome.
func withOutput(ctx context.Context, c *client.Client, diagnostic io.Writer, outcome string, ids []string, alone bool) string {
	if len(ids) == 0 || len(ids) > readBack {
		return outcome
	}
	ctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	var said []string
	for _, id := range ids {
		j, err := c.Job(ctx, id, "")
		if err != nil || j.FanOut != nil || j.State != contract.StateSucceeded {
			continue
		}
		head, detail, note := commandOutcome(ctx, c, j, outcomeBytes/len(ids))
		if note != "" {
			fmt.Fprintln(diagnostic, note)
		}
		switch {
		case alone:
			return clauses("\n", detail, head)
		case detail != "" || j.FinishedAt != nil:
			said = append(said, clauses("\n", "== "+head, detail))
		}
	}
	return strings.Join(append(said, outcome), "\n")
}

var missingModule = regexp.MustCompile(`(?m)^ModuleNotFoundError: No module named '([A-Za-z_][A-Za-z_0-9]*)'\s*$`)
var simpleWord = regexp.MustCompile(`^[a-zA-Z0-9_./+-]+$`)

// Suggest only known distribution names. An import is never permission to
// install a package of the same name, especially for private modules.
func moduleRetry(log string, command []string, lock string) string {
	m := missingModule.FindStringSubmatch(log)
	if m == nil {
		return ""
	}
	command = unwrapCommand(command)
	if len(command) < 2 || command[0] != "python3" && command[0] != "python" {
		return ""
	}
	pkg := map[string]string{"numpy": "numpy", "yaml": "PyYAML", "PIL": "Pillow", "cv2": "opencv-python-headless", "pandas": "pandas", "requests": "requests", "sklearn": "scikit-learn", "scipy": "scipy", "matplotlib": "matplotlib", "torch": "torch", "pytest": "pytest"}[m[1]]
	if pkg == "" {
		return fmt.Sprintf("Missing %s. Check its local distribution with python3 -c 'import importlib.metadata as m; print(m.packages_distributions().get(\"%s\"))'", m[1], m[1])
	}
	args := []string{"myce", "run"}
	if lock == "uv.lock" {
		args = append(args, "--lock", "none")
	}
	args = append(args, "--", "uv", "run", "--with", pkg)
	return retryLine("Missing "+m[1]+".", append(args, command...))
}

func unwrapCommand(command []string) []string {
	for len(command) > 4 && command[0] == "sh" && command[1] == "-c" {
		switch command[3] {
		case "myce-files", "myce-git":
			command = command[4:]
		case "myce-cd":
			command = command[5:]
		default:
			return nil
		}
	}
	return command
}
func retryLine(problem string, command []string) string {
	if args := shellWords(command); args != "" {
		return problem + " Try " + args
	}
	return ""
}

func shellWords(command []string) string {
	var args []string
	for _, word := range command {
		if strings.ContainsAny(word, "\n\r") {
			return ""
		}
		if !simpleWord.MatchString(word) {
			word = "'" + strings.ReplaceAll(word, "'", `'\''`) + "'"
		}
		args = append(args, word)
	}
	return strings.Join(args, " ")
}

var missingInputPatterns = []*regexp.Regexp{
	regexp.MustCompile(`FileNotFoundError: \[Errno 2\] No such file or directory: ['"]([^'"\r\n]+)['"]`),
	regexp.MustCompile(`ENOENT: no such file or directory, open ['"]([^'"\r\n]+)['"]`),
	regexp.MustCompile(`(?m)^(?:cat|sh|bash): (?:line [0-9]+: )?([^:\r\n]+): No such file or directory`),
}

func missingInput(log string) string {
	for _, pattern := range missingInputPatterns {
		if m := pattern.FindStringSubmatch(log); m != nil {
			return strings.TrimPrefix(m[1], "./")
		}
	}
	return ""
}

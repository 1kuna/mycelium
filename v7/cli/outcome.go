package cli

import (
	"cmp"
	"context"
	"fmt"
	"os"
	"os/exec"
	"path"
	"regexp"
	"slices"
	"strings"
	"time"

	"mycelium/v7/author"
	"mycelium/v7/client"
	"mycelium/v7/contract"
)

// outcomeBytes is what one finished command may cost its reader. The whole
// log stays one command away.
const outcomeBytes = 6000

// statusBytes is what the failures in one status reply may cost.
const statusBytes = 3000

// readBack is how many ended jobs one wait looks into. A larger batch keeps
// its counts and causes, and the rest stays one command away.
const readBack = 8

var (
	ansi = regexp.MustCompile(`\x1b\[[0-9;?]*[A-Za-z]`)
	// How test tools print totals: pytest, node, jest, vitest, cargo, swift, unittest.
	countLine = regexp.MustCompile(`(?i)\b\d+ (passed|failed|failures?|errors?|skipped)\b|^(ℹ|#) (tests|pass|fail|skipped) \d+|^Ran \d+ tests?|^Executed \d+ tests?|^Test run with \d+ tests?`)
	// The first line of one failure.
	failLine = regexp.MustCompile(`^\s*(--- FAIL|FAIL\b|FAILED\b|ERROR\b|E  |not ok\b|✖|✗|×|●|panic:|fatal:|error(\[\w+\])?:)|(?i)\b(command not found|no such file or directory|missing required|modulenotfounderror|cannot find (module|package))|: error: |: Test.* failed`)
	// How shells and languages report a program they can't find.
	missingTool = regexp.MustCompile(`(?m)([\w.+-]+): (?:command )?not found$|No such file or directory: ['"]([\w.+-]+)['"]|exec: "([\w.+-]+)": executable file not found|spawn ([\w.+-]+) ENOENT|missing[\w ]*: ?([\w.+-]+)`)
	fileName    = regexp.MustCompile(`[A-Za-z0-9_.@+-]+(/[A-Za-z0-9_.@+-]+)+`)
)

// outcomeText reduces a command's log to its totals and, after a failure, what
// failed and why. Unfamiliar output keeps its last lines.
func outcomeText(log string, failed bool, limit int) (counts, detail string) {
	log = strings.ReplaceAll(ansi.ReplaceAllString(log, ""), "\r\n", "\n")
	lines := strings.Split(strings.TrimSpace(log), "\n")
	var totals []string
	for _, line := range lines[max(0, len(lines)-40):] {
		if countLine.MatchString(line) && !failLine.MatchString(line) {
			totals = append(totals, strings.Trim(line, "= \t"))
		}
	}
	counts = strings.Join(slices.Compact(totals), "; ")
	if !failed && counts != "" {
		return counts, ""
	}
	if whole := strings.TrimSpace(log); !failed && len(whole) <= limit {
		return "", whole
	}
	pick := map[int]bool{}
	summary := slices.IndexFunc(lines, func(line string) bool { return strings.Contains(line, "short test summary info") })
	if summary >= 0 {
		for i := summary + 1; i < len(lines); i++ {
			pick[i] = !strings.HasPrefix(lines[i], "SKIPPED")
		}
	} else {
		for i, line := range lines {
			if failed && failLine.MatchString(line) {
				for j := i; j < min(i+4, len(lines)); j++ {
					pick[j] = true
				}
			}
		}
		for i := max(0, len(lines)-12); i < len(lines); i++ {
			pick[i] = true
		}
	}
	// Spend the budget from the end so early errors cannot crowd out the
	// final lines of a failed command.
	var out []string
	size, hidden := 0, 0
	for i := len(lines) - 1; i >= 0; i-- {
		line := lines[i]
		if !pick[i] || strings.TrimSpace(line) == "" {
			continue
		}
		if len(line) > 400 {
			line = strings.ToValidUTF8(line[:400], "") + "…"
		}
		if size+len(line)+1 > limit {
			hidden++
			continue
		}
		size += len(line) + 1
		out = append(out, line)
	}
	slices.Reverse(out)
	if hidden > 0 {
		out = append(out, fmt.Sprintf("… %d more lines", hidden))
	}
	return counts, strings.Join(out, "\n")
}

// What the worker says while it prepares the tools isn't the command's output.
var setupLine = regexp.MustCompile(`(?m)^environment [0-9a-f]{12}: .*\n`)

// jobLog reads the last attempt's whole log.
func jobLog(ctx context.Context, c *client.Client, id string) (string, error) {
	var text strings.Builder
	var cursor int64
	attempt := 0
	err := drainLogs(ctx, c, id, &cursor, func(l contract.Log) error {
		if l.Attempt != attempt {
			attempt = l.Attempt
			text.Reset()
		}
		text.WriteString(l.Text)
		return nil
	})
	return setupLine.ReplaceAllString(text.String(), ""), err
}

// commandOutcome is the whole answer to an attached run: the result, where
// it ran and how long it took, then the command's own output within limit
// bytes, or what explains a failure.
func commandOutcome(ctx context.Context, c *client.Client, j contract.Job, limit int) (string, string) {
	ok := j.State == contract.StateSucceeded
	head := j.ID + " " + map[bool]string{true: "succeeded", false: displayState(j.State)}[ok]
	if j.ExitCode != nil && *j.ExitCode != 0 {
		head += fmt.Sprintf(" with exit code %d", *j.ExitCode)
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
	log, err := jobLog(ctx, c, j.ID)
	if err != nil {
		return head, "log unavailable: " + err.Error()
	}
	counts, detail := outcomeText(log, !ok, limit)
	head = clauses(": ", head, counts)
	if ok {
		if detail != "" && len(strings.TrimSpace(log)) > limit {
			head += ". Last lines only, full log: myce logs " + j.ID
		}
		return head, detail
	}
	if file := missingInput(log); file != "" && author.RetryInput(ctx, file) {
		command, _ := author.JobCommand(j.ID)
		if argv := unwrapCommand(command); len(argv) > 0 {
			return head, clauses("\n", detail, retryLine(file+" stayed here.", append([]string{"myce", "run", "--input", file, "--"}, argv...)))
		}
	}
	if missingModule.MatchString(log) {
		command, lock := author.JobCommand(j.ID)
		if next := moduleRetry(log, command, lock); next != "" {
			return head, clauses("\n", detail, next)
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
	if len(strings.TrimSpace(log)) > limit {
		parts = append(parts, "full log: myce logs "+j.ID)
	}
	return head, clauses("\n", parts...)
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
	_, detail := commandOutcome(ctx, c, j, limit)
	return detail
}

// explainAll gives each failed command's own explanation, so its reader need
// not ask status and then logs. Reading back is a courtesy: a job that can't
// be read keeps the wait's reason.
func explainAll(ctx context.Context, c *client.Client, ended []outcome) []outcome {
	ctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	out := slices.Clone(ended)
	n := min(len(out), readBack)
	for i := range out[:n] {
		j, err := c.Job(ctx, out[i].id, "")
		if err != nil || j.State != contract.StateFailed || j.ExitCode == nil || *j.ExitCode <= 0 {
			continue
		}
		out[i].text = strings.TrimPrefix(failedCommandOutcome(ctx, c, j, outcomeBytes/n, len(out) == 1), j.ID+" ")
	}
	return out
}

func failedCommandOutcome(ctx context.Context, c *client.Client, j contract.Job, limit int, single bool) string {
	head, detail := commandOutcome(ctx, c, j, limit)
	if !single { // leave out times, so one shared cause is said once
		head = fmt.Sprintf("%s failed with exit code %d", j.ID, *j.ExitCode)
	}
	reason, _ := jobReason(j)
	next := j.FailureAction()
	if next == "read myce logs "+j.ID+", fix the reported cause and resubmit" && detail != "" && !strings.HasPrefix(detail, "log unavailable:") {
		next = "fix the reported cause and resubmit"
	}
	return clauses("\n", clauses(". ", head, oneLine(reason)), detail, "next: "+oneLine(next))
}

// withOutput adds what a few finished commands printed to a wait's outcome.
func withOutput(ctx context.Context, c *client.Client, outcome string, ids []string, alone bool) string {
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
		head, detail := commandOutcome(ctx, c, j, outcomeBytes/len(ids))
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
	return problem + " Try " + strings.Join(args, " ")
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

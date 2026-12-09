// Command cutover imports an r6.77 export into a fresh v7 queue state root
// and checks it (docs/v7/cutover.md). scripts/v7-cutover.sh builds and runs
// it on the queue host; it is not part of the myce binary.
//
//	cutover -dump DUMP -summary SUMMARY -files R677_FILE_STORE -root V7_QUEUE_STATE -out DIR [-check-only]
//
// It prints counts and IDs, never file contents or credentials, and writes
// DIR/cutover-report.json and DIR/cutover-expected-jobs.txt (both 0600).
// Only when every check passes (the export read r6.77's queue state, counts
// match, every unfinished job's frozen environment was read, no unfinished
// production job needs a missing file or job, no production blocker) does it
// seal the database and its
// copied files (cutover.Seal), the evidence the installer requires before it
// replaces the r6.77 queue. A rejected import leaves no seal. Each missing
// file is reported with every record that names it.
// Exit 0: imported and checked. Exit 1: an error, an export that read no
// r6.77 queue state, an import of no job from an r6.77 that held some, a
// count mismatch, an unfinished job whose frozen environment r6.77 could not
// read, or an unfinished production job that needs a file r6.77's store
// lacks or a job the export lacks, directly or through a job it depends on
// (an after: producer, a fan-out piece) (cutover.Report.Stranded).
// Exit 3: a production blocker (a production job running or due within the
// hour, on a retired format, or open production work r6.77 refuses to let the
// cutover drain strand): wait for it and run again.
package main

import (
	"bufio"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/cutover"
)

type job struct {
	Kind  string            `json:"kind"`
	ID    string            `json:"id"`
	State contract.JobState `json:"state"`
	Spec  struct {
		Class       string     `json:"class"`
		Priority    string     `json:"priority"`
		StartBy     *time.Time `json:"start_by"`
		StartWindow string     `json:"start_window"`
	} `json:"spec"`
	Queued  time.Time  `json:"queued"`
	StartBy *time.Time `json:"start_by"`
	Pause   *struct{}  `json:"pause"`
}

func (j job) production() bool {
	return j.Spec.Class == "production" || j.Spec.Priority == "production"
}

func (j job) terminal() bool {
	switch j.State {
	case "succeeded", "failed", "cancelled":
		return true
	}
	return false
}

// due is when a queued production job must start, if it says.
func (j job) due() *time.Time {
	if j.StartBy != nil {
		return j.StartBy
	}
	if j.Spec.StartBy != nil {
		return j.Spec.StartBy
	}
	if d, err := time.ParseDuration(j.Spec.StartWindow); err == nil && d > 0 {
		t := j.Queued.Add(d)
		return &t
	}
	return nil
}

// r677StateMarker is the committed state marker of an r6.77 queue
// database (its queue row): the export reports the one it read.
const r677StateMarker = "myce-normalized-state-v3"

type summary struct {
	// StateMarker is the committed queue state marker the export read from
	// the backup before r6.77 opened it; empty for a backup holding no r6.77
	// state, which r6.77 would open as a new, empty queue.
	StateMarker string `json:"state_marker"`
	// Jobs is every job record r6.77 holds, and SubmissionAnswer every job
	// kept only as a keyed answer, exported or not.
	Jobs             int            `json:"jobs"`
	SubmissionAnswer int            `json:"submission_answers"`
	Exported         map[string]int `json:"exported"`
	Machines         int            `json:"machines"`
	Extensions       int            `json:"extensions"`
	Parity           int            `json:"parity"`
	Receivers        int            `json:"receivers"`
	Observations     int            `json:"observations"`
	Submissions      map[string]int `json:"submissions"`
	// Unfinished jobs whose frozen lock files r6.77's hydrate could not read
	// or verify: v7 cannot compile their environment.
	EnvironmentUnreadable []string `json:"unfinished_environment_unreadable"`
	// Extensions (name@version) whose frozen files r6.77's hydrate could
	// not read or verify: v7 runs an extension from its inline files.
	ExtensionsUnreadable []string `json:"extensions_unreadable"`
	// Hosts r6.77 refuses to drain for the cutover (the export's
	// MYCE_EXPORT_DRAIN plan): the drain would stop partway.
	DrainRefusals []struct {
		Host   string `json:"host"`
		Reason string `json:"reason"`
	} `json:"drain_refusals"`
}

func main() {
	dump := flag.String("dump", "", "dump.jsonl from the export overlay")
	sumPath := flag.String("summary", "", "export-summary.json from the export overlay")
	files := flag.String("files", "", "the r6.77 queue file store (holds blobs/)")
	root := flag.String("root", "", "the fresh v7 queue state root (queue.db and blobs go here)")
	out := flag.String("out", "", "private directory for the report and the expected job list")
	checkOnly := flag.Bool("check-only", false, "dry run: import, check and report, then the caller discards root")
	window := flag.Duration("window", time.Hour, "a production job due within this long blocks the cutover")
	flag.Parse()
	if *dump == "" || *sumPath == "" || *files == "" || *root == "" || *out == "" {
		flag.Usage()
		os.Exit(2)
	}
	code, err := run(*dump, *sumPath, *files, *root, *out, *window, *checkOnly)
	if err != nil {
		fmt.Fprintln(os.Stderr, "cutover:", err)
		if code == 0 {
			code = 1
		}
	}
	os.Exit(code)
}

func run(dump, sumPath, files, root, out string, window time.Duration, checkOnly bool) (int, error) {
	if entries, err := os.ReadDir(root); err == nil && len(entries) > 0 {
		return 1, fmt.Errorf("%s is not empty", root)
	}
	if err := os.MkdirAll(root, 0o700); err != nil {
		return 1, err
	}
	jobs, err := readJobs(dump)
	if err != nil {
		return 1, err
	}
	start := time.Now()
	rep, err := cutover.Import(dump, filepath.Join(root, "queue.db"), contract.SystemClock{})
	if err != nil {
		return 1, err
	}
	imported := time.Since(start)
	if err := cutover.CopyBlobs(&rep, files, root); err != nil {
		return 1, err
	}
	copied := time.Since(start) - imported
	if err := os.WriteFile(filepath.Join(root, ".myce-format"), []byte(contract.StateFormat+"\n"), 0o600); err != nil {
		return 1, err
	}

	var sum summary
	raw, err := os.ReadFile(sumPath)
	if err == nil {
		err = json.Unmarshal(raw, &sum)
	}
	if err != nil {
		return 1, fmt.Errorf("export summary: %w", err)
	}
	fmt.Printf("snapshot %s from %s; import %s, files %s\n", rep.Snapshot.Format(time.RFC3339), rep.Release, imported.Round(time.Millisecond), copied.Round(time.Millisecond))
	fmt.Printf("dump lines by kind: %s\n", counts(rep.Kinds))
	fmt.Printf("v7 jobs by state:   %s\n", counts(rep.States))
	exported := 0
	for _, n := range sum.Exported {
		exported += n
	}
	submissions := 0
	for _, n := range sum.Submissions {
		submissions += n
	}
	var bad []string
	// An export that read no r6.77 state exported a new, empty queue: the
	// backup failed or holds something else.
	if sum.StateMarker != r677StateMarker {
		fmt.Printf("the export read no r6.77 queue state (state marker %q): the backup failed or is not r6.77's queue database\n", sum.StateMarker)
		bad = append(bad, "no r6.77 queue state")
	}
	if rep.Kinds["job"] == 0 && sum.Jobs+sum.SubmissionAnswer > 0 {
		fmt.Printf("the import holds no job, and r6.77 holds %d\n", sum.Jobs+sum.SubmissionAnswer)
		bad = append(bad, "imported no job")
	}
	for _, c := range []struct {
		what      string
		r677, got int
	}{
		{"jobs", exported, rep.Kinds["job"]}, {"machines", sum.Machines, rep.Kinds["machine"]},
		{"extensions", sum.Extensions, rep.Kinds["extension"]}, {"parity", sum.Parity, rep.Kinds["parity"]},
		{"receivers", sum.Receivers, rep.Kinds["receiver"]}, {"observations", sum.Observations, rep.Kinds["observation"]},
		{"submissions", submissions, rep.Kinds["submission"]},
	} {
		mark := "ok"
		if c.r677 != c.got {
			mark = "MISMATCH"
			bad = append(bad, c.what)
		}
		fmt.Printf("  %-13s r6.77 exported %6d  v7 imported %6d  %s\n", c.what, c.r677, c.got, mark)
	}
	for _, id := range sum.EnvironmentUnreadable {
		fmt.Printf("unfinished %s: r6.77 could not read its frozen environment files; restore them in r6.77's store or end the job, then run again\n", id)
	}
	if len(sum.EnvironmentUnreadable) > 0 {
		bad = append(bad, "frozen environments unreadable")
	}
	for _, x := range sum.ExtensionsUnreadable {
		fmt.Printf("extension %s: r6.77 could not read its frozen files; restore them in r6.77's store, then run again\n", x)
	}
	if len(sum.ExtensionsUnreadable) > 0 {
		bad = append(bad, "frozen extensions unreadable")
	}
	if len(rep.Requeued) > 0 {
		fmt.Printf("requeued from running (with their accepted checkpoint): %s\n", strings.Join(rep.Requeued, " "))
	}
	if len(rep.Missing) > 0 {
		fmt.Printf("file references missing from the r6.77 store: %d\n", len(rep.Missing))
		for _, m := range rep.Missing {
			fmt.Printf("  missing %s %d: %s\n", m.SHA256, m.SizeBytes, holders(m.Holders))
		}
	}
	if len(rep.MissingJobs) > 0 {
		fmt.Printf("jobs an unfinished job depends on that the export lacks: %d\n", len(rep.MissingJobs))
		for _, m := range rep.MissingJobs {
			fmt.Printf("  missing job %s: %s\n", m.ID, holders(m.Holders))
		}
	}
	stranded := rep.Stranded()
	for _, id := range stranded {
		fmt.Printf("unfinished production %s needs files or jobs the export lacks (above), directly or through a job it depends on: restore them in r6.77 or end the job, then run again\n", id)
	}
	if len(stranded) > 0 {
		bad = append(bad, "production jobs need missing files or jobs")
	}

	// Production blockers (spec §6.2 step 1; retired formats, §6.1 step 4).
	byID := map[string]job{}
	for _, j := range jobs {
		byID[j.ID] = j
	}
	now := time.Now()
	var blockers []string
	for _, r := range rep.Retired {
		cls := "restarts from scratch in the current format (accepted)"
		if byID[r.ID].production() {
			cls = "PRODUCTION: wait for it"
			blockers = append(blockers, r.ID)
		}
		fmt.Printf("retired format %s (%s): %s\n", r.ID, r.Why, cls)
	}
	for _, r := range sum.DrainRefusals {
		fmt.Printf("r6.77 refuses to drain host %s: %s: wait for it\n", r.Host, r.Reason)
		blockers = append(blockers, "host:"+r.Host)
	}
	for _, j := range jobs {
		if !j.production() || j.terminal() {
			continue
		}
		switch {
		case j.State == "running" || j.State == "stopping" || j.State == "preparing" || j.State == "starting":
			fmt.Printf("production %s is %s: wait for it\n", j.ID, j.State)
			blockers = append(blockers, j.ID)
		case j.Pause == nil && j.due() != nil && j.due().Before(now.Add(window)):
			fmt.Printf("production %s is due by %s: wait for it\n", j.ID, j.due().Format(time.RFC3339))
			blockers = append(blockers, j.ID)
		default:
			fmt.Printf("production %s is %s and carries over\n", j.ID, j.State)
		}
	}

	// The jobs v7 must hold after start: every non-terminal job, same ID.
	expected := filepath.Join(out, "cutover-expected-jobs.txt")
	var lines []string
	for _, j := range jobs {
		if !j.terminal() {
			lines = append(lines, j.ID+" "+string(j.State))
		}
	}
	slices.Sort(lines)
	reportJSON, _ := json.MarshalIndent(rep, "", "  ")
	if err := errors.Join(os.WriteFile(expected, []byte(strings.Join(lines, "\n")+"\n"), 0o600),
		os.WriteFile(filepath.Join(out, "cutover-report.json"), reportJSON, 0o600)); err != nil {
		return 1, err
	}
	fmt.Printf("non-terminal jobs to verify after start: %d (%s)\n", len(lines), expected)
	if len(blockers) > 0 {
		slices.Sort(blockers)
		blockers = slices.Compact(blockers)
		return 3, fmt.Errorf("production blockers: %s", strings.Join(blockers, " "))
	}
	if len(bad) > 0 {
		return 1, fmt.Errorf("the import does not match r6.77's export: %s", strings.Join(bad, ", "))
	}
	if (len(rep.Missing) > 0 || len(rep.MissingJobs) > 0) && !checkOnly {
		fmt.Println("note: missing files and jobs were already missing in r6.77; an unfinished job above that needs one fails the same way in v7")
	}
	// The evidence `myce install queue` requires, written only once every
	// check above accepted this import.
	if err := cutover.Seal(rep, filepath.Join(root, "queue.db")); err != nil {
		return 1, err
	}
	return 0, nil
}

func readJobs(path string) ([]job, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	var jobs []job
	r := bufio.NewReaderSize(f, 1<<20)
	for {
		raw, err := r.ReadBytes('\n')
		if len(raw) > 0 {
			var j job
			if err := json.Unmarshal(raw, &j); err != nil {
				return nil, err
			}
			if j.Kind == "job" {
				jobs = append(jobs, j)
			}
		}
		if err != nil {
			break
		}
	}
	return jobs, nil
}

// holders says who names a missing file: first the unfinished jobs that
// need it, then every other record.
func holders(hs []cutover.Holder) string {
	var need, rest []string
	for _, h := range hs {
		who := h.Use
		if h.Job != "" {
			who = h.Job + " " + h.Use
		}
		if h.Via != "" {
			who += " via " + h.Via
		}
		switch {
		case h.Needs() && h.Production:
			need = append(need, "PRODUCTION "+who)
		case h.Needs():
			need = append(need, who)
		default:
			rest = append(rest, who)
		}
	}
	var out []string
	if len(need) > 0 {
		out = append(out, "needed by unfinished "+strings.Join(need, ", "))
	} else {
		out = append(out, "no unfinished job needs it")
	}
	if len(rest) > 0 {
		out = append(out, "also named by "+strings.Join(rest, ", "))
	}
	return strings.Join(out, "; ")
}

func counts(m map[string]int) string {
	var out []string
	for _, k := range slices.Sorted(func(yield func(string) bool) {
		for k := range m {
			if !yield(k) {
				return
			}
		}
	}) {
		out = append(out, fmt.Sprintf("%s=%d", k, m[k]))
	}
	return strings.Join(out, " ")
}
